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
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

// lockNodeOperation protects CDI reads, identity checks, writes and deletions
// against concurrent RPCs and cleanup. This is the only operation lock. It
// contains no resource state; closing its descriptor releases the lock.
func (d *Driver) lockNodeOperation(ctx context.Context) (func(), error) {
	if err := os.MkdirAll(d.config.CDIRoot, 0o755); err != nil {
		return nil, fmt.Errorf("create CDI directory: %w", err)
	}
	path := filepath.Join(d.config.CDIRoot, "."+cdiVendor(d.nodeInfo.DriverName)+".lock")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open CDI operation lock: %w", err)
	}
	if err := lockFile(ctx, file); err != nil {
		file.Close()
		return nil, err
	}
	return func() {
		file.Close()
	}, nil
}

// Nonblocking flock attempts keep shutdown and RPC deadlines effective while
// another plugin instance is preparing or cleaning a Claim.
func lockFile(ctx context.Context, file *os.File) error {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			return fmt.Errorf("lock CDI operations: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
