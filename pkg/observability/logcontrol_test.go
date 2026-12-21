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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

type fakeVerbosity struct {
	mu    sync.Mutex
	level int
}

func (v *fakeVerbosity) Set(raw string) error {
	level, err := strconv.Atoi(raw)
	if err != nil {
		return err
	}
	v.mu.Lock()
	v.level = level
	v.mu.Unlock()
	return nil
}

func (v *fakeVerbosity) String() string {
	v.mu.Lock()
	defer v.mu.Unlock()
	return strconv.Itoa(v.level)
}

type channelViewWriterFunc func(context.Context, io.Writer) error

func (f channelViewWriterFunc) WriteChannelView(ctx context.Context, output io.Writer) error {
	return f(ctx, output)
}

func TestControlServerGetSetAndRestore(t *testing.T) {
	path := filepath.Join(shortTempDir(t), "control.sock")
	verbosity := &fakeVerbosity{level: 2}
	server := &ControlServer{
		path:       path,
		verbosity:  verbosity,
		startup:    2,
		logger:     logr.Discard(),
		defaultTTL: 40 * time.Millisecond,
		minTTL:     10 * time.Millisecond,
		maxTTL:     time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := runControlServer(t, ctx, server)
	waitForSocket(t, path)

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("socket mode = %o, want 600", got)
	}

	response, err := GetLogLevel(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	if response.Current != 2 || response.Startup != 2 {
		t.Fatalf("get response = %#v, want current/startup 2", response)
	}

	response, err = SetLogLevel(context.Background(), path, 5, 30*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if response.Current != 5 || response.ExpiresAt == nil {
		t.Fatalf("set response = %#v, want temporary verbosity 5", response)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		response, err = GetLogLevel(context.Background(), path)
		if err == nil && response.Current == 2 && response.ExpiresAt == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if response.Current != 2 || response.ExpiresAt != nil {
		t.Fatalf("verbosity was not restored: %#v", response)
	}

	if _, err := SetLogLevel(context.Background(), path, 7, 30*time.Millisecond); err == nil {
		t.Fatal("verbosity 7 was accepted")
	}
	if _, err := SetLogLevel(context.Background(), path, 4, time.Millisecond); err == nil {
		t.Fatal("ttl below the minimum was accepted")
	}
	if _, err := SetLogLevel(context.Background(), path, 4, 0); err == nil {
		t.Fatal("zero ttl was accepted")
	}
	if _, err := SetLogLevel(context.Background(), path, 4, -time.Minute); err == nil {
		t.Fatal("negative ttl was accepted")
	}

	errors := make(chan error, maxConnections)
	var requests sync.WaitGroup
	for range maxConnections {
		requests.Add(1)
		go func() {
			defer requests.Done()
			_, err := GetLogLevel(context.Background(), path)
			errors <- err
		}()
	}
	requests.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatalf("concurrent get failed: %v", err)
		}
	}
	if _, err := SetLogLevel(context.Background(), path, 4, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	stopControlServer(t, cancel, done)
	if got := verbosity.String(); got != "2" {
		t.Fatalf("verbosity after shutdown = %s, want startup level 2", got)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("socket remains after shutdown: %v", err)
	}
}

func TestControlServerIgnoresSupersededTimerCallback(t *testing.T) {
	verbosity := &fakeVerbosity{level: 2}
	server := &ControlServer{
		verbosity:  verbosity,
		startup:    2,
		logger:     logr.Discard(),
		defaultTTL: defaultTTL,
		minTTL:     minTTL,
		maxTTL:     3 * time.Hour,
	}
	defer server.stopAndRestore()

	firstLevel := 4
	if _, err := server.processLogControl(controlRequest{
		Operation: "set", Verbosity: &firstLevel, TTL: time.Hour.String(),
	}); err != nil {
		t.Fatal(err)
	}
	server.mu.Lock()
	firstTimerVersion := server.timerVersion
	server.mu.Unlock()

	secondLevel := 5
	response, err := server.processLogControl(controlRequest{
		Operation: "set", Verbosity: &secondLevel, TTL: (2 * time.Hour).String(),
	})
	if err != nil {
		t.Fatal(err)
	}
	server.restoreStartup(firstTimerVersion)

	if got := verbosity.String(); got != "5" {
		t.Fatalf("verbosity after stale callback = %s, want replacement level 5", got)
	}
	if response.ExpiresAt == nil {
		t.Fatal("replacement expiration is missing")
	}
	server.mu.Lock()
	gotExpiration := server.expiresAt
	server.mu.Unlock()
	if !gotExpiration.Equal(*response.ExpiresAt) {
		t.Fatalf("expiration after stale callback = %s, want %s", gotExpiration, *response.ExpiresAt)
	}
}

func TestControlServerStreamsLargeChannelView(t *testing.T) {
	payload := strings.Repeat("x", 2<<20)
	writer := channelViewWriterFunc(func(_ context.Context, output io.Writer) error {
		return json.NewEncoder(output).Encode(struct {
			Payload string `json:"payload"`
		}{Payload: payload})
	})
	server, path, cancel, done := startTestControlServer(t, writer)
	defer stopControlServer(t, cancel, done)

	var output bytes.Buffer
	ctx, requestCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer requestCancel()
	if err := GetChannelView(ctx, path, &output); err != nil {
		t.Fatal(err)
	}
	var response struct {
		Payload string `json:"payload"`
	}
	if err := json.Unmarshal(output.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Payload != payload {
		t.Fatalf("payload length = %d, want %d", len(response.Payload), len(payload))
	}
	if server.channelViewActive {
		t.Fatal("channel view export remained active")
	}
}

func TestControlServerLimitsChannelViewConcurrency(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	writer := channelViewWriterFunc(func(ctx context.Context, output io.Writer) error {
		close(started)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return json.NewEncoder(output).Encode(map[string]any{"pools": []any{}})
		}
	})
	_, path, cancel, done := startTestControlServer(t, writer)
	defer stopControlServer(t, cancel, done)

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- GetChannelView(context.Background(), path, io.Discard)
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first channel view export did not start")
	}

	err := GetChannelView(context.Background(), path, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "channel_view_busy") {
		t.Fatalf("second channel view error = %v, want channel_view_busy", err)
	}
	close(release)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("first channel view export did not finish")
	}
}

func TestControlServerClassifiesChannelViewFailure(t *testing.T) {
	writer := channelViewWriterFunc(func(context.Context, io.Writer) error {
		return errors.New("sensitive cache failure detail")
	})
	_, path, cancel, done := startTestControlServer(t, writer)
	defer stopControlServer(t, cancel, done)

	err := GetChannelView(context.Background(), path, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "channel_view_failed") {
		t.Fatalf("channel view error = %v, want fixed classification", err)
	}
	if strings.Contains(err.Error(), "sensitive") {
		t.Fatalf("channel view error leaked internal detail: %v", err)
	}
}

func TestControlServerCancelsChannelViewWhenClientDisconnects(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	writer := channelViewWriterFunc(func(ctx context.Context, _ io.Writer) error {
		close(started)
		<-ctx.Done()
		close(canceled)
		return ctx.Err()
	})
	_, path, cancel, done := startTestControlServer(t, writer)
	defer stopControlServer(t, cancel, done)

	connection, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewEncoder(connection).Encode(controlRequest{Operation: "channel-view"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("channel view export did not start")
	}
	connection.Close()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("channel view context was not canceled after disconnect")
	}
}

func TestControlServerShutdownClosesAcceptedChannelViewConnection(t *testing.T) {
	started := make(chan struct{})
	writeReturned := make(chan error, 1)
	writer := channelViewWriterFunc(func(_ context.Context, output io.Writer) error {
		close(started)
		payload := bytes.Repeat([]byte("x"), 64<<10)
		for {
			if _, err := output.Write(payload); err != nil {
				writeReturned <- err
				return err
			}
		}
	})
	_, path, cancel, done := startTestControlServer(t, writer)

	connection, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if err := json.NewEncoder(connection).Encode(controlRequest{Operation: "channel-view"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("channel view export did not start")
	}

	cancel()
	select {
	case err := <-writeReturned:
		if err == nil {
			t.Fatal("blocked channel view write unexpectedly succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("channel view write remained blocked after server cancellation")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("diagnostic control server did not stop after canceling a blocked channel view")
	}
}

func TestControlServerCancellationClosesSlowRequest(t *testing.T) {
	serverConnection, clientConnection := net.Pipe()
	defer clientConnection.Close()
	server := &ControlServer{logger: logr.Discard()}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		server.handle(ctx, serverConnection)
		close(done)
	}()

	if _, err := clientConnection.Write([]byte(`{"op":`)); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("slow request remained active after server cancellation")
	}
}

func TestControlServerRejectsExcessConnections(t *testing.T) {
	semaphore := make(chan struct{}, maxConnections)
	for range maxConnections {
		semaphore <- struct{}{}
	}
	serverConnection, clientConnection := net.Pipe()
	defer clientConnection.Close()
	done := make(chan struct{})
	go func() {
		server := &ControlServer{}
		var handlers sync.WaitGroup
		server.serveAcceptedConnection(
			context.Background(), serverConnection, semaphore, &handlers,
		)
		if got := len(semaphore); got != maxConnections {
			t.Errorf("semaphore use = %d, want %d", got, maxConnections)
		}
		close(done)
	}()

	var response controlErrorResponse
	if err := json.NewDecoder(clientConnection).Decode(&response); err != nil {
		t.Fatal(err)
	}
	if response.Code != "too_many_connections" {
		t.Fatalf("response = %#v, want too_many_connections", response)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("server did not close the excess connection")
	}
}

func TestControlServerTimesOutSlowRequest(t *testing.T) {
	_, path, cancel, done := startTestControlServer(t, nil)
	defer stopControlServer(t, cancel, done)

	connection, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	if _, err := connection.Write([]byte(`{"op":`)); err != nil {
		t.Fatal(err)
	}
	_ = connection.SetReadDeadline(time.Now().Add(requestTimeout + time.Second))
	var response controlErrorResponse
	if err := json.NewDecoder(connection).Decode(&response); err != nil {
		t.Fatal(err)
	}
	if response.Code != "invalid_request" {
		t.Fatalf("response = %#v, want invalid_request", response)
	}
}

func TestGetChannelViewRejectsInvalidResponseFraming(t *testing.T) {
	tests := map[string]string{
		"truncated": `{"pools":[`,
		"multiple":  `{"pools":[]} {"pools":[]}`,
	}
	for name, response := range tests {
		t.Run(name, func(t *testing.T) {
			path := serveChannelViewResponse(t, response)
			var output bytes.Buffer
			if err := GetChannelView(context.Background(), path, &output); err == nil {
				t.Fatalf("GetChannelView accepted %s response %q", name, response)
			}
		})
	}
}

func TestGetChannelViewAcceptsShortJSONResponse(t *testing.T) {
	path := serveChannelViewResponse(t, `{}`)
	var output bytes.Buffer
	if err := GetChannelView(context.Background(), path, &output); err != nil {
		t.Fatal(err)
	}
	if got := output.String(); got != `{}` {
		t.Fatalf("response = %q, want %q", got, `{}`)
	}
}

func TestControlServerEnforcesRequestLimit(t *testing.T) {
	_, path, cancel, done := startTestControlServer(t, nil)
	defer stopControlServer(t, cancel, done)

	connection, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	request := append([]byte(`{"op":"get","padding":"`), bytes.Repeat([]byte("x"), maxRequestBytes)...)
	request = append(request, []byte("\"}\n")...)
	if _, err := connection.Write(request); err != nil {
		t.Fatal(err)
	}
	var response controlErrorResponse
	if err := json.NewDecoder(connection).Decode(&response); err != nil {
		t.Fatal(err)
	}
	if response.Code != "invalid_request" {
		t.Fatalf("response = %#v, want invalid_request", response)
	}
}

func TestControlServerRefusesNonSocketPath(t *testing.T) {
	path := filepath.Join(shortTempDir(t), "control.sock")
	if err := os.WriteFile(path, []byte("do not remove"), 0o600); err != nil {
		t.Fatal(err)
	}
	server := &ControlServer{
		path:      path,
		verbosity: &fakeVerbosity{level: 2},
		startup:   2,
		logger:    logr.Discard(),
	}
	if err := server.Start(context.Background()); err == nil {
		t.Fatal("server replaced a non-socket path")
	}
	raw, err := os.ReadFile(path)
	if err != nil || string(raw) != "do not remove" {
		t.Fatalf("non-socket path changed: %q, %v", raw, err)
	}
}

func TestControlServerRecreatesStaleSocketAndRestarts(t *testing.T) {
	path := filepath.Join(shortTempDir(t), "control.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("inspect stale socket: %v", err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("stale path mode = %v, want socket", info.Mode())
	}

	server := &ControlServer{
		path:       path,
		verbosity:  &fakeVerbosity{level: 2},
		startup:    2,
		logger:     logr.Discard(),
		defaultTTL: defaultTTL,
		minTTL:     minTTL,
		maxTTL:     maxTTL,
	}
	for run := 1; run <= 2; run++ {
		ctx, cancel := context.WithCancel(context.Background())
		done := runControlServer(t, ctx, server)
		waitForSocket(t, path)
		response, err := GetLogLevel(context.Background(), path)
		if err != nil {
			stopControlServer(t, cancel, done)
			t.Fatalf("run %d did not accept a new connection: %v", run, err)
		}
		if response.Current != 2 {
			t.Fatalf("run %d response = %#v, want current verbosity 2", run, response)
		}
		stopControlServer(t, cancel, done)
	}
}

func TestControlServerDoesNotReplaceLiveSocket(t *testing.T) {
	_, path, cancel, done := startTestControlServer(t, nil)
	defer stopControlServer(t, cancel, done)
	second := &ControlServer{
		path:      path,
		verbosity: &fakeVerbosity{level: 2},
		startup:   2,
		logger:    logr.Discard(),
	}
	if err := second.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "already in use") {
		t.Fatalf("second server error = %v, want already in use", err)
	}
	if _, err := GetLogLevel(context.Background(), path); err != nil {
		t.Fatalf("original server stopped serving after collision: %v", err)
	}
}

func startTestControlServer(
	t *testing.T,
	writer ChannelViewWriter,
) (*ControlServer, string, context.CancelFunc, <-chan error) {
	t.Helper()
	path := filepath.Join(shortTempDir(t), "control.sock")
	server := &ControlServer{
		path:        path,
		verbosity:   &fakeVerbosity{level: 2},
		startup:     2,
		logger:      logr.Discard(),
		channelView: writer,
		defaultTTL:  defaultTTL,
		minTTL:      minTTL,
		maxTTL:      maxTTL,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := runControlServer(t, ctx, server)
	waitForSocket(t, path)
	return server, path, cancel, done
}

func runControlServer(t *testing.T, ctx context.Context, server *ControlServer) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- server.Start(ctx) }()
	return done
}

func stopControlServer(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("diagnostic control server did not stop")
	}
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "dra-control-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(directory) })
	return directory
}

func waitForSocket(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		info, statErr := os.Stat(path)
		if statErr != nil || info.Mode().Perm() != 0o600 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		connection, err := net.DialTimeout("unix", path, 10*time.Millisecond)
		if err == nil {
			connection.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("socket %s did not become ready", path)
}

func serveChannelViewResponse(t *testing.T, response string) string {
	t.Helper()
	path := filepath.Join(shortTempDir(t), "response.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	served := make(chan struct{})
	go func() {
		defer close(served)
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		defer connection.Close()
		_ = connection.SetDeadline(time.Now().Add(time.Second))
		var request controlRequest
		if err := json.NewDecoder(connection).Decode(&request); err != nil {
			return
		}
		_, _ = io.WriteString(connection, response)
	}()
	t.Cleanup(func() {
		select {
		case <-served:
		case <-time.After(time.Second):
			t.Error("fake channel view server did not finish")
		}
	})
	return path
}
