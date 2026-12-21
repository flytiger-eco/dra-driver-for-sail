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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/observability"

	"github.com/go-logr/logr"
)

func TestRunLogLevelCommandGetsCurrentLevel(t *testing.T) {
	directory, err := os.MkdirTemp("/tmp", "dra-logctl-main-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(directory) })
	path := filepath.Join(directory, "control.sock")
	fs := flag.NewFlagSet("control-test", flag.ContinueOnError)
	fs.Int("v", 2, "verbosity")
	server, err := observability.NewControlServer(path, fs, logr.Discard(), nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- server.Start(ctx) }()
	waitForLogControl(t, path)

	var output bytes.Buffer
	if err := runLogLevelCommand([]string{"get", "--socket=" + path}, &output); err != nil {
		t.Fatal(err)
	}
	var response observability.LogControlResponse
	if err := json.Unmarshal(output.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response.Current != 2 || response.Startup != 2 {
		t.Fatalf("response = %#v, want current/startup 2", response)
	}
	if err := runLogLevelCommand(
		[]string{"set", "4", "--ttl=0", "--socket=" + path},
		io.Discard,
	); err == nil {
		t.Fatal("log-level CLI accepted an explicit zero TTL")
	}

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

type staticChannelViewWriter struct{}

func (staticChannelViewWriter) WriteChannelView(_ context.Context, output io.Writer) error {
	_, err := io.WriteString(output, `{"generatedAt":"2026-08-18T00:00:00Z","pools":[]}`+"\n")
	return err
}

func TestRunChannelViewCommandStreamsSnapshot(t *testing.T) {
	directory, err := os.MkdirTemp("/tmp", "dra-control-main-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(directory) })
	path := filepath.Join(directory, "control.sock")
	fs := flag.NewFlagSet("control-test", flag.ContinueOnError)
	fs.Int("v", 2, "verbosity")
	server, err := observability.NewControlServer(path, fs, logr.Discard(), staticChannelViewWriter{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Start(ctx) }()
	waitForLogControl(t, path)

	var output bytes.Buffer
	if err := runChannelViewCommand([]string{"get", "--socket=" + path}, &output); err != nil {
		t.Fatal(err)
	}
	if got, want := output.String(), `{"generatedAt":"2026-08-18T00:00:00Z","pools":[]}`+"\n"; got != want {
		t.Fatalf("channel view = %q, want %q", got, want)
	}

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

func waitForLogControl(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		connection, err := net.DialTimeout("unix", path, 10*time.Millisecond)
		if err == nil {
			connection.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("diagnostic control socket %s did not become ready", path)
}
