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
	"testing"
	"time"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"
)

func TestNodeOperationLockCancellationAndRelease(t *testing.T) {
	for _, sharedInstance := range []bool{true, false} {
		name := "overlapping plugin instances"
		if sharedInstance {
			name = "same plugin instance"
		}
		t.Run(name, func(t *testing.T) {
			config := Config{CDIRoot: t.TempDir()}
			info := channelprovider.NodeInfo{DriverName: "test.example.com"}
			first := newDriver(config, info, nil)
			second := first
			if !sharedInstance {
				second = newDriver(config, info, nil)
			}
			unlock, err := first.lockNodeOperation(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			_, err = second.lockNodeOperation(ctx)
			unlock()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("contending lock error = %v, want deadline", err)
			}
			ctx, cancel = context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			unlock, err = second.lockNodeOperation(ctx)
			if err != nil {
				t.Fatalf("lock after cancellation and release: %v", err)
			}
			unlock()
		})
	}
}

func TestNodeOperationLockIsPerDriver(t *testing.T) {
	config := Config{CDIRoot: t.TempDir()}
	first := newDriver(config, channelprovider.NodeInfo{DriverName: "one.example.com"}, nil)
	second := newDriver(config, channelprovider.NodeInfo{DriverName: "two.example.com"}, nil)
	unlockFirst, err := first.lockNodeOperation(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer unlockFirst()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	unlockSecond, err := second.lockNodeOperation(ctx)
	if err != nil {
		t.Fatalf("another driver's lock is blocked: %v", err)
	}
	unlockSecond()
}
