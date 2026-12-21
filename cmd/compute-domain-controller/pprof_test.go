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
	"compress/gzip"
	"context"
	"flag"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
)

// Hold cache synchronization open to reproduce the stage at which startup
// profiling is needed, without connecting to a Kubernetes API server.
type unsyncedProfilingCache struct {
	cache.Cache
	waiting chan struct{}
	release chan struct{}
}

func (c *unsyncedProfilingCache) Start(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func (c *unsyncedProfilingCache) WaitForCacheSync(ctx context.Context) bool {
	close(c.waiting)
	select {
	case <-c.release:
		return true
	case <-ctx.Done():
		return false
	}
}

func profilingManagerOptions(t *testing.T, address string) ctrl.Options {
	t.Helper()
	fs := flag.NewFlagSet("controller", flag.ContinueOnError)
	options := controllerOptions{}
	options.addFlags(fs, "default")
	if err := fs.Parse([]string{
		"--pprof",
		"--metrics-bind-address=0",
		"--health-probe-bind-address=0",
		"--leader-elect=false",
	}); err != nil {
		t.Fatal(err)
	}
	managerOptions := options.managerOptions(nil)
	// Use a test-specific loopback port to avoid contention for port 6060.
	managerOptions.PprofBindAddress = address
	managerOptions.Logger = logr.Discard()
	return managerOptions
}

func TestControllerPprofAvailableBeforeCacheSync(t *testing.T) {
	reservation, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reservation.Addr().String()
	if err := reservation.Close(); err != nil {
		t.Fatal(err)
	}

	blockedCache := &unsyncedProfilingCache{
		waiting: make(chan struct{}),
		release: make(chan struct{}),
	}
	options := profilingManagerOptions(t, address)
	options.NewCache = func(*rest.Config, cache.Options) (cache.Cache, error) {
		return blockedCache, nil
	}
	manager, err := ctrl.NewManager(&rest.Config{Host: "http://127.0.0.1:1"}, options)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- manager.Start(ctx) }()
	t.Cleanup(func() {
		// Let manager startup finish before testing its normal shutdown path.
		close(blockedCache.release)
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("stop manager: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("manager did not stop after cancellation")
		}
		connection, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
		if err == nil {
			connection.Close()
			t.Error("pprof listener remained open after manager shutdown")
		}
	})

	select {
	case <-blockedCache.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("manager did not reach cache synchronization")
	}

	client := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	for _, profile := range []string{"heap", "allocs", "goroutine", "profile?seconds=1"} {
		t.Run(profile, func(t *testing.T) {
			response, err := client.Get("http://" + address + "/debug/pprof/" + profile)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				t.Fatalf("profile status = %d, want 200", response.StatusCode)
			}
			reader, err := gzip.NewReader(response.Body)
			if err != nil {
				t.Fatalf("profile is not gzip encoded: %v", err)
			}
			defer reader.Close()
			data, err := io.ReadAll(reader)
			if err != nil || len(data) == 0 {
				t.Fatalf("read profile: bytes=%d, error=%v", len(data), err)
			}
		})
	}
}

func TestControllerPprofRejectsOccupiedAddress(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	options := profilingManagerOptions(t, listener.Addr().String())
	_, err = ctrl.NewManager(&rest.Config{Host: "http://127.0.0.1:1"}, options)
	if err == nil {
		t.Fatal("manager accepted an occupied pprof address")
	}
}
