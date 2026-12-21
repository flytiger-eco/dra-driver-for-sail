/*
Copyright 2026 flytiger.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package observability

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/go-logr/logr"
)

const (
	DefaultControlSocket = "/var/run/dra-driver-for-sail/control.sock"
	defaultTTL           = 30 * time.Minute
	minTTL               = time.Minute
	maxTTL               = 2 * time.Hour
	maxVerbosity         = 6
	maxRequestBytes      = 1 << 20
	requestTimeout       = 2 * time.Second
	responseTimeout      = 2 * time.Second
	channelViewTimeout   = 30 * time.Second
	maxConnections       = 4
)

// ChannelViewWriter writes one complete JSON value to output. Implementations
// must finish when ctx is canceled.
type ChannelViewWriter interface {
	WriteChannelView(context.Context, io.Writer) error
}

type controlRequest struct {
	Operation string `json:"op"`
	Verbosity *int   `json:"verbosity,omitempty"`
	TTL       string `json:"ttl,omitempty"`
}

type LogControlResponse struct {
	Current   int        `json:"current"`
	Startup   int        `json:"startup"`
	ExpiresAt *time.Time `json:"expiresAt,omitempty"`
	Error     string     `json:"error,omitempty"`
}

type controlErrorResponse struct {
	Code  string `json:"errorCode"`
	Error string `json:"error"`
}

type ControlServer struct {
	path        string
	verbosity   flag.Value
	startup     int
	logger      logr.Logger
	channelView ChannelViewWriter
	defaultTTL  time.Duration
	minTTL      time.Duration
	maxTTL      time.Duration

	mu           sync.Mutex
	expiresAt    time.Time
	timer        *time.Timer
	timerVersion uint64

	channelViewMu     sync.Mutex
	channelViewActive bool
}

type ControlRunnable struct {
	Server *ControlServer
}

func (r ControlRunnable) Start(ctx context.Context) error {
	backoff := time.Second
	for ctx.Err() == nil {
		if err := r.Server.Start(ctx); err != nil && ctx.Err() == nil {
			r.Server.logger.Error(err, "run diagnostic control socket", "retryAfter", backoff)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
			if backoff > 30*time.Second {
				backoff = 30 * time.Second
			}
		}
	}
	return nil
}

func (ControlRunnable) NeedLeaderElection() bool { return false }

func NewControlServer(
	path string,
	fs *flag.FlagSet,
	logger logr.Logger,
	channelView ChannelViewWriter,
) (*ControlServer, error) {
	if path == "" {
		path = DefaultControlSocket
	}
	verbosityFlag := fs.Lookup("v")
	if verbosityFlag == nil {
		return nil, fmt.Errorf("klog verbosity flag -v is not registered")
	}
	startup, err := strconv.Atoi(verbosityFlag.Value.String())
	if err != nil {
		return nil, fmt.Errorf("parse startup verbosity: %w", err)
	}
	return &ControlServer{
		path:        path,
		verbosity:   verbosityFlag.Value,
		startup:     startup,
		logger:      logger,
		channelView: channelView,
		defaultTTL:  defaultTTL,
		minTTL:      minTTL,
		maxTTL:      maxTTL,
	}, nil
}

func (s *ControlServer) Start(ctx context.Context) error {
	defer s.stopAndRestore()
	if err := os.MkdirAll(filepath.Dir(s.path), 0o750); err != nil {
		return fmt.Errorf("create diagnostic control directory: %w", err)
	}
	if err := removeStaleSocket(s.path); err != nil {
		return err
	}
	listener, err := net.Listen("unix", s.path)
	if err != nil {
		return fmt.Errorf("listen on diagnostic control socket %q: %w", s.path, err)
	}
	defer listener.Close()
	defer os.Remove(s.path)
	if err := os.Chmod(s.path, 0o600); err != nil {
		return fmt.Errorf("set diagnostic control socket permissions: %w", err)
	}
	s.logger.Info("diagnostic control socket is ready", "path", s.path, "startupVerbosity", s.startup)

	stopClosing := make(chan struct{})
	defer close(stopClosing)
	go func() {
		select {
		case <-ctx.Done():
			listener.Close()
		case <-stopClosing:
		}
	}()

	semaphore := make(chan struct{}, maxConnections)
	var handlers sync.WaitGroup
	defer handlers.Wait()
	for {
		connection, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("accept diagnostic control connection: %w", err)
		}
		s.serveAcceptedConnection(ctx, connection, semaphore, &handlers)
	}
}

func (s *ControlServer) serveAcceptedConnection(
	ctx context.Context,
	connection net.Conn,
	semaphore chan struct{},
	handlers *sync.WaitGroup,
) {
	select {
	case semaphore <- struct{}{}:
		handlers.Add(1)
		go func() {
			defer handlers.Done()
			defer func() { <-semaphore }()
			s.handle(ctx, connection)
		}()
	default:
		_ = connection.SetWriteDeadline(time.Now().Add(responseTimeout))
		_ = writeJSON(connection, controlErrorResponse{
			Code: "too_many_connections", Error: "too many concurrent requests",
		})
		connection.Close()
	}
}

func (s *ControlServer) stopAndRestore() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.timerVersion++
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	if !s.expiresAt.IsZero() {
		if err := s.verbosity.Set(strconv.Itoa(s.startup)); err != nil {
			s.logger.Error(err, "restore startup log verbosity while stopping diagnostic control socket")
		}
	}
	s.expiresAt = time.Time{}
}

func removeStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect existing diagnostic control path: %w", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("refuse to remove non-socket path %q", path)
	}
	connection, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond)
	if dialErr == nil {
		connection.Close()
		return fmt.Errorf("diagnostic control socket %q is already in use", path)
	}
	// A leftover filesystem entry with no listener fails with ECONNREFUSED.
	// Other errors (timeout, permission denial, descriptor exhaustion, and so
	// on) do not prove that the owner is gone, so deleting the path could split
	// traffic between two live servers.
	if !errors.Is(dialErr, syscall.ECONNREFUSED) {
		return fmt.Errorf("probe existing diagnostic control socket %q: %w", path, dialErr)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove stale diagnostic control socket: %w", err)
	}
	return nil
}

func (s *ControlServer) handle(serverCtx context.Context, connection net.Conn) {
	defer connection.Close()
	stopClosing := context.AfterFunc(serverCtx, func() { connection.Close() })
	defer stopClosing()
	defer func() {
		if recovered := recover(); recovered != nil {
			s.logger.Error(fmt.Errorf("panic: %v", recovered), "diagnostic control request panicked")
		}
	}()

	_ = connection.SetReadDeadline(time.Now().Add(requestTimeout))
	request, err := readControlRequest(connection)
	if err != nil {
		_ = connection.SetWriteDeadline(time.Now().Add(responseTimeout))
		_ = writeJSON(connection, controlErrorResponse{Code: "invalid_request", Error: "invalid request"})
		return
	}
	_ = connection.SetReadDeadline(time.Time{})

	if request.Operation == "channel-view" {
		s.handleChannelView(serverCtx, connection, request)
		return
	}

	_ = connection.SetWriteDeadline(time.Now().Add(responseTimeout))
	response, err := s.processLogControl(request)
	if err != nil {
		response.Error = err.Error()
	}
	_ = writeJSON(connection, response)
}

func readControlRequest(input io.Reader) (controlRequest, error) {
	limited := &io.LimitedReader{R: input, N: maxRequestBytes + 1}
	reader := bufio.NewReader(limited)
	raw, err := reader.ReadBytes('\n')
	if len(raw) > maxRequestBytes {
		return controlRequest{}, fmt.Errorf("request exceeds %d bytes", maxRequestBytes)
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return controlRequest{}, fmt.Errorf("read request: %w", err)
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return controlRequest{}, fmt.Errorf("request is empty")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var request controlRequest
	if err := decoder.Decode(&request); err != nil {
		return controlRequest{}, fmt.Errorf("decode request: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return controlRequest{}, fmt.Errorf("request must contain exactly one JSON object")
	}
	return request, nil
}

func (s *ControlServer) processLogControl(request controlRequest) (LogControlResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch request.Operation {
	case "get":
		if request.Verbosity != nil || request.TTL != "" {
			return s.responseLocked(), fmt.Errorf("get does not accept verbosity or ttl")
		}
		return s.responseLocked(), nil
	case "set":
		if request.Verbosity == nil {
			return s.responseLocked(), fmt.Errorf("verbosity is required")
		}
		verbosity := *request.Verbosity
		if verbosity < 0 || verbosity > maxVerbosity {
			return s.responseLocked(), fmt.Errorf("verbosity must be between 0 and %d", maxVerbosity)
		}
		ttl := s.defaultTTL
		if request.TTL != "" {
			var err error
			ttl, err = time.ParseDuration(request.TTL)
			if err != nil {
				return s.responseLocked(), fmt.Errorf("parse ttl: %w", err)
			}
		}
		if ttl < s.minTTL || ttl > s.maxTTL {
			return s.responseLocked(), fmt.Errorf("ttl must be between %s and %s", s.minTTL, s.maxTTL)
		}
		if err := s.verbosity.Set(strconv.Itoa(verbosity)); err != nil {
			return s.responseLocked(), fmt.Errorf("set verbosity: %w", err)
		}
		if s.timer != nil {
			s.timer.Stop()
		}
		s.timerVersion++
		timerVersion := s.timerVersion
		s.expiresAt = time.Now().Add(ttl)
		s.timer = time.AfterFunc(ttl, func() { s.restoreStartup(timerVersion) })
		s.logger.Info("changed log verbosity", "verbosity", verbosity, "expiresAt", s.expiresAt)
		return s.responseLocked(), nil
	default:
		return s.responseLocked(), fmt.Errorf("operation must be get, set, or channel-view")
	}
}

func (s *ControlServer) handleChannelView(
	serverCtx context.Context,
	connection net.Conn,
	request controlRequest,
) {
	if request.Verbosity != nil || request.TTL != "" {
		_ = connection.SetWriteDeadline(time.Now().Add(responseTimeout))
		_ = writeJSON(connection, controlErrorResponse{
			Code: "invalid_request", Error: "channel-view does not accept verbosity or ttl",
		})
		return
	}
	if s.channelView == nil {
		_ = connection.SetWriteDeadline(time.Now().Add(responseTimeout))
		_ = writeJSON(connection, controlErrorResponse{
			Code: "channel_view_unavailable", Error: "channel view is unavailable",
		})
		return
	}
	if !s.beginChannelView() {
		_ = connection.SetWriteDeadline(time.Now().Add(responseTimeout))
		_ = writeJSON(connection, controlErrorResponse{
			Code: "channel_view_busy", Error: "another channel view export is running",
		})
		return
	}
	defer s.endChannelView()

	ctx, cancel := context.WithTimeout(serverCtx, channelViewTimeout)
	defer cancel()
	go cancelWhenClientDisconnects(ctx, connection, cancel)
	_ = connection.SetWriteDeadline(time.Now().Add(channelViewTimeout))
	output := &trackingWriter{Writer: connection}
	if err := s.channelView.WriteChannelView(ctx, output); err != nil {
		s.logger.Error(err, "export channel view", "reason", "channel_view_failed")
		if !output.wrote {
			_ = writeJSON(connection, controlErrorResponse{
				Code: "channel_view_failed", Error: "failed to export channel view",
			})
		}
	}
}

func cancelWhenClientDisconnects(ctx context.Context, connection net.Conn, cancel context.CancelFunc) {
	var buffer [1]byte
	for ctx.Err() == nil {
		if _, err := connection.Read(buffer[:]); err != nil {
			cancel()
			return
		}
	}
}

func (s *ControlServer) beginChannelView() bool {
	s.channelViewMu.Lock()
	defer s.channelViewMu.Unlock()
	if s.channelViewActive {
		return false
	}
	s.channelViewActive = true
	return true
}

func (s *ControlServer) endChannelView() {
	s.channelViewMu.Lock()
	s.channelViewActive = false
	s.channelViewMu.Unlock()
}

type trackingWriter struct {
	io.Writer
	wrote bool
}

func (w *trackingWriter) Write(raw []byte) (int, error) {
	n, err := w.Writer.Write(raw)
	if n != 0 {
		w.wrote = true
	}
	return n, err
}

func (s *ControlServer) restoreStartup(timerVersion uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if timerVersion != s.timerVersion {
		return
	}
	if err := s.verbosity.Set(strconv.Itoa(s.startup)); err != nil {
		s.logger.Error(err, "restore startup log verbosity")
		return
	}
	s.timerVersion++
	s.expiresAt = time.Time{}
	s.timer = nil
	s.logger.Info("restored startup log verbosity", "verbosity", s.startup)
}

func (s *ControlServer) responseLocked() LogControlResponse {
	current, _ := strconv.Atoi(s.verbosity.String())
	response := LogControlResponse{Current: current, Startup: s.startup}
	if !s.expiresAt.IsZero() {
		expiresAt := s.expiresAt
		response.ExpiresAt = &expiresAt
	}
	return response
}

func writeJSON(output io.Writer, value any) error {
	return json.NewEncoder(output).Encode(value)
}

func requestLogControl(ctx context.Context, path string, request controlRequest) (LogControlResponse, error) {
	connection, stop, err := dialControl(ctx, path)
	if err != nil {
		return LogControlResponse{}, err
	}
	defer connection.Close()
	defer stop()
	if err := writeJSON(connection, request); err != nil {
		return LogControlResponse{}, fmt.Errorf("send log control request: %w", err)
	}
	var response LogControlResponse
	if err := json.NewDecoder(connection).Decode(&response); err != nil {
		return LogControlResponse{}, fmt.Errorf("read log control response: %w", err)
	}
	if response.Error != "" {
		return response, errors.New(response.Error)
	}
	return response, nil
}

func dialControl(ctx context.Context, path string) (net.Conn, func() bool, error) {
	if path == "" {
		path = DefaultControlSocket
	}
	dialer := net.Dialer{}
	connection, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, nil, fmt.Errorf("connect to diagnostic control socket %q: %w", path, err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = connection.SetDeadline(deadline)
	}
	stop := context.AfterFunc(ctx, func() { connection.Close() })
	return connection, stop, nil
}

func GetLogLevel(ctx context.Context, path string) (LogControlResponse, error) {
	return requestLogControl(ctx, path, controlRequest{Operation: "get"})
}

func SetLogLevel(ctx context.Context, path string, verbosity int, ttl time.Duration) (LogControlResponse, error) {
	request := controlRequest{Operation: "set", Verbosity: &verbosity, TTL: ttl.String()}
	return requestLogControl(ctx, path, request)
}

func GetChannelView(ctx context.Context, path string, output io.Writer) error {
	connection, stop, err := dialControl(ctx, path)
	if err != nil {
		return err
	}
	defer connection.Close()
	defer stop()
	if err := writeJSON(connection, controlRequest{Operation: "channel-view"}); err != nil {
		return fmt.Errorf("send channel view request: %w", err)
	}
	reader := bufio.NewReader(connection)
	errorPrefix := []byte(`{"errorCode":`)
	prefix, peekErr := reader.Peek(len(errorPrefix))
	if len(prefix) == len(errorPrefix) && bytes.Equal(prefix, errorPrefix) {
		decoder := json.NewDecoder(reader)
		var response controlErrorResponse
		if err := decoder.Decode(&response); err != nil {
			return fmt.Errorf("read channel view error response: %w", err)
		}
		if err := requireJSONEOF(decoder); err != nil {
			return fmt.Errorf("read channel view error response: %w", err)
		}
		return fmt.Errorf("%s: %s", response.Code, response.Error)
	}
	if peekErr != nil && len(prefix) == 0 {
		return fmt.Errorf("read channel view response: %w", peekErr)
	}
	if err := copySingleJSONValue(reader, output); err != nil {
		return fmt.Errorf("read channel view response: %w", err)
	}
	return nil
}

func copySingleJSONValue(input io.Reader, output io.Writer) error {
	decoder := json.NewDecoder(io.TeeReader(input, output))
	decoder.UseNumber()

	token, err := decoder.Token()
	if err != nil {
		return fmt.Errorf("decode JSON: %w", err)
	}
	depth := 0
	if _, ok := token.(json.Delim); ok {
		depth = 1
	}
	for depth > 0 {
		token, err = decoder.Token()
		if err != nil {
			return fmt.Errorf("decode JSON: %w", err)
		}
		if delimiter, ok := token.(json.Delim); ok {
			switch delimiter {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
		}
	}
	return requireJSONEOF(decoder)
}

func requireJSONEOF(decoder *json.Decoder) error {
	if _, err := decoder.Token(); errors.Is(err, io.EOF) {
		return nil
	} else if err != nil {
		return fmt.Errorf("invalid trailing data: %w", err)
	}
	return fmt.Errorf("response must contain exactly one JSON value")
}
