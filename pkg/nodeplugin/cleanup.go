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
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/klog/v2"
)

const (
	resourceCleanupInterval = 30 * time.Minute
	resourceCleanupTimeout  = 30 * time.Second
)

func (d *Driver) runPeriodicCleanup(ctx context.Context) {
	ticker := time.NewTicker(resourceCleanupInterval)
	defer ticker.Stop()
	d.runCleanupOnTicks(ctx, ticker.C)
}

// runCleanupOnTicks waits for the first tick to avoid extra API traffic while
// plugin Pods are rolling out.
func (d *Driver) runCleanupOnTicks(ctx context.Context, ticks <-chan time.Time) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			if err := d.cleanupStaleResources(ctx); err != nil {
				klog.ErrorS(err, "periodic ResourceClaim cleanup failed")
			}
		}
	}
}

func (d *Driver) cleanupStaleResources(ctx context.Context) error {
	cleanupCtx, cancel := context.WithTimeout(ctx, resourceCleanupTimeout)
	defer cancel()

	entries, scanErr := listClaimCDIMetadata(cleanupCtx, d.config.CDIRoot, d.nodeInfo.DriverName)
	var errs []error
	if scanErr != nil {
		errs = append(errs, scanErr)
	}
	for _, entry := range entries {
		if err := cleanupCtx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if err := d.cleanupClaimCDI(cleanupCtx, entry); err != nil {
			errs = append(errs, fmt.Errorf("clean CDI for ResourceClaim %s (%s): %w", entry.Claim.NamespacedName, entry.Claim.UID, err))
		}
	}
	return errors.Join(errs...)
}

func (d *Driver) cleanupClaimCDI(ctx context.Context, entry claimCDIMetadata) error {
	exists, err := d.resourceClaimInstanceExists(ctx, entry.Claim)
	if err != nil || exists {
		return err
	}

	unlock, err := d.lockNodeOperation(ctx)
	if err != nil {
		return err
	}
	defer unlock()

	// Prepare or Unprepare may have changed the spec during the API lookup.
	// Only remove the ownership record for which we confirmed the Claim is gone.
	root, driver, uid := d.config.CDIRoot, d.nodeInfo.DriverName, entry.Claim.UID
	current, err := readClaimCDIMetadata(root, driver, uid)
	if err != nil || current == nil || *current != entry {
		return err
	}
	if err := deleteClaimCDISpec(root, driver, uid); err != nil {
		return err
	}
	klog.InfoS("cleaned stale ResourceClaim CDI spec",
		"namespace", entry.Claim.Namespace, "name", entry.Claim.Name,
		"claimUID", uid, "path", claimCDISpecPath(root, driver, uid))
	return nil
}

func (d *Driver) resourceClaimInstanceExists(ctx context.Context, ref kubeletplugin.NamespacedObject) (bool, error) {
	claim, err := d.getClaim(ctx, ref.Namespace, ref.Name)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return claim.UID == ref.UID, nil
}
