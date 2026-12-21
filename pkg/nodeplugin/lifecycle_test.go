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

package nodeplugin

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
)

func TestDriverWaitOnSIGTERM(t *testing.T) {
	ctx, stop := signal.NotifyContext(t.Context(), syscall.SIGTERM)
	defer stop()
	runContext, cancel := context.WithCancelCause(ctx)
	driver := &Driver{runContext: runContext, cancel: cancel}
	defer driver.Stop()

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-runContext.Done():
		if err := driver.Wait(); err != nil {
			t.Fatalf("Wait() after SIGTERM = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SIGTERM did not cancel the driver context")
	}
}

func TestDriverWaitOnParentCancellationWithOpaqueCause(t *testing.T) {
	parent, stop := context.WithCancelCause(t.Context())
	ctx, cancel := context.WithCancelCause(parent)
	driver := &Driver{runContext: ctx, cancel: cancel}
	defer driver.Stop()

	// Simulate Go 1.26.1 signal cancellation even on newer toolchains.
	stop(errors.New("signal received"))
	if err := driver.Wait(); err != nil {
		t.Fatalf("Wait() after parent cancellation = %v, want nil", err)
	}
}

func TestDriverWaitPreservesDeadlineCause(t *testing.T) {
	cause := errors.New("parent deadline expired")
	parent, stop := context.WithDeadlineCause(t.Context(), time.Now().Add(-time.Second), cause)
	defer stop()
	ctx, cancel := context.WithCancelCause(parent)
	driver := &Driver{runContext: ctx, cancel: cancel}
	defer driver.Stop()

	if err := driver.Wait(); !errors.Is(err, cause) {
		t.Fatalf("Wait() = %v, want deadline cause %v", err, cause)
	}
}

func TestDriverWaitOnStop(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	driver := &Driver{runContext: ctx, cancel: cancel}
	driver.Stop()
	if err := driver.Wait(); err != nil {
		t.Fatalf("Wait() after Stop = %v, want nil", err)
	}
}

func TestDriverWaitReportsFatalHelperCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	driver := &Driver{runContext: ctx, cancel: cancel}
	defer driver.Stop()

	failure := fmt.Errorf("server failed: %w", context.Canceled)
	driver.HandleError(ctx, failure, "background server error")
	if err := driver.Wait(); !errors.Is(err, failure) {
		t.Fatalf("Wait() = %v, want fatal helper error %v", err, failure)
	}
}

func TestDriverLifecycleReportsFatalErrorsAndPreservesCDI(t *testing.T) {
	for _, fatal := range []bool{false, true} {
		t.Run(fmt.Sprintf("fatal=%t", fatal), func(t *testing.T) {
			root, err := os.MkdirTemp("/tmp", "dra-life-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(root) })
			registrar := filepath.Join(root, "registry")
			if err := os.MkdirAll(registrar, 0o750); err != nil {
				t.Fatal(err)
			}
			apiServer := httptest.NewServer(http.HandlerFunc(testResourceSliceAPI))
			defer apiServer.Close()
			client, err := kubernetes.NewForConfig(&rest.Config{Host: apiServer.URL, ContentConfig: rest.ContentConfig{AcceptContentTypes: "application/json", ContentType: "application/json"}})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			driver, err := Start(ctx, Config{
				NodeName:               "worker-0",
				RegistrarDirectoryPath: registrar, PluginsDirectoryPath: filepath.Join(root, "plugins"), CDIRoot: filepath.Join(root, "cdi"),
			}, client, testProvider(testNodeInfo()))
			if err != nil {
				t.Fatal(err)
			}
			defer driver.Stop()
			claim := testClaim(t, "claim-uid")
			prepareOne(t, driver, claim)

			done := make(chan error, 1)
			go func() { done <- driver.Wait() }()
			failure := errors.New("test server failure")
			reported := failure
			if !fatal {
				reported = fmt.Errorf("%w: %w", kubeletplugin.ErrRecoverable, failure)
			}
			driver.HandleError(t.Context(), reported, "background server error")
			if !fatal {
				select {
				case err := <-done:
					t.Fatalf("recoverable error stopped plugin: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
				cancel()
			}
			select {
			case err := <-done:
				if fatal && !errors.Is(err, failure) {
					t.Fatalf("Wait() = %v, want fatal cause", err)
				}
				if !fatal && err != nil {
					t.Fatalf("parent cancellation = %v, want nil", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("plugin did not report lifecycle completion")
			}
			if fatal && ctx.Err() != nil {
				t.Fatal("test must detect child failure without canceling the parent")
			}
			driver.Stop()
			if spec, err := readClaimCDIMetadata(driver.config.CDIRoot, testNodeInfo().DriverName, claim.UID); err != nil || spec == nil {
				t.Fatalf("shutdown must preserve prepared CDI: %v, %v", spec, err)
			}
		})
	}
}
