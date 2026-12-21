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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
)

var resourceClaimResource = schema.GroupResource{Group: "resource.k8s.io", Resource: "resourceclaims"}

func TestRunCleanupOnTicksWaitsForFirstTick(t *testing.T) {
	root := t.TempDir()
	uid := types.UID("stale-claim")
	writeCleanupTestSpec(t, root, cleanupTestMetadata(uid, "3"))

	provider := testProvider(testNodeInfo())
	driver := newDriver(Config{CDIRoot: root}, testNodeInfo(), provider)
	driver.getClaim = func(context.Context, string, string) (*resourceapi.ResourceClaim, error) {
		return nil, apierrors.NewNotFound(resourceClaimResource, string(uid))
	}

	canceledCtx, cancelCanceled := context.WithCancel(context.Background())
	cancelCanceled()
	driver.runCleanupOnTicks(canceledCtx, make(chan time.Time))
	assertCleanupTestSpecPresent(t, root, uid, true)

	called := make(chan struct{})
	driver.getClaim = func(context.Context, string, string) (*resourceapi.ResourceClaim, error) {
		close(called)
		return nil, apierrors.NewNotFound(resourceClaimResource, string(uid))
	}
	ticks := make(chan time.Time)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		driver.runCleanupOnTicks(ctx, ticks)
		close(done)
	}()
	ticks <- time.Now()
	select {
	case <-called:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup did not run after the first tick")
	}
	// The ticker loop can accept a second tick only after the first cleanup returns.
	select {
	case ticks <- time.Now():
	case <-time.After(5 * time.Second):
		t.Fatal("first cleanup did not finish")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("periodic cleanup did not stop after cancellation")
	}
	assertCleanupTestSpecPresent(t, root, uid, false)
}

func TestCleanupStaleResourcesUsesExactClaimIdentity(t *testing.T) {
	root := t.TempDir()
	for uid, channelID := range map[types.UID]string{
		"claim-live":        "3",
		"claim-replaced":    "4",
		"claim-missing":     "5",
		"claim-api-failure": "6",
	} {
		writeCleanupTestSpec(t, root, cleanupTestMetadata(uid, channelID))
	}

	provider := testProvider(testNodeInfo())
	driver := newDriver(Config{CDIRoot: root}, testNodeInfo(), provider)
	driver.getClaim = func(_ context.Context, namespace, name string) (*resourceapi.ResourceClaim, error) {
		if namespace != "default" {
			t.Fatalf("ResourceClaim namespace = %q, want default", namespace)
		}
		switch name {
		case "claim-claim-live":
			claim := cleanupTestClaim(namespace, name, "claim-live")
			deletionTimestamp := metav1.NewTime(time.Now())
			claim.DeletionTimestamp = &deletionTimestamp
			return claim, nil
		case "claim-claim-replaced":
			return cleanupTestClaim(namespace, name, "replacement-uid"), nil
		case "claim-claim-missing":
			return nil, apierrors.NewNotFound(resourceClaimResource, name)
		case "claim-claim-api-failure":
			return nil, errors.New("API unavailable")
		default:
			t.Fatalf("unexpected ResourceClaim lookup %s/%s", namespace, name)
			return nil, nil
		}
	}

	err := driver.cleanupStaleResources(context.Background())
	if err == nil || !strings.Contains(err.Error(), "API unavailable") {
		t.Fatalf("cleanup error = %v, want API failure", err)
	}

	assertCleanupTestSpecPresent(t, root, "claim-live", true)
	assertCleanupTestSpecPresent(t, root, "claim-api-failure", true)
	assertCleanupTestSpecPresent(t, root, "claim-replaced", false)
	assertCleanupTestSpecPresent(t, root, "claim-missing", false)

}

func TestCleanupPreservesInvalidChannelMetadata(t *testing.T) {
	root := t.TempDir()
	path := claimCDISpecPath(root, constants.PPUDriverName, "claim-a")
	raw := strings.Replace(validClaimCDIYAML, `channel-id: "3"`, `channel-id: "03"`, 1)
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	driver := newDriver(Config{CDIRoot: root}, testNodeInfo(), testProvider(testNodeInfo()))
	driver.getClaim = func(context.Context, string, string) (*resourceapi.ResourceClaim, error) {
		t.Fatal("invalid metadata must not trigger a Claim lookup")
		return nil, nil
	}
	if err := driver.cleanupStaleResources(t.Context()); err == nil {
		t.Fatal("cleanup accepted invalid channel metadata")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("invalid CDI must remain: %v", err)
	}
}

func TestCleanupReportsMalformedFilesAndDeletesValidOrphans(t *testing.T) {
	root := t.TempDir()
	driver := newDriver(Config{CDIRoot: root}, testNodeInfo(), testProvider(testNodeInfo()))
	for _, uid := range []types.UID{"a-stale", "z-stale"} {
		writeCleanupTestSpec(t, root, cleanupTestMetadata(uid, "3"))
	}
	badPaths := []string{
		claimCDISpecPath(root, constants.PPUDriverName, ""), // driver-owned prefix with missing UID
		claimCDISpecPath(root, constants.PPUDriverName, "m-bad"),
	}
	for _, path := range badPaths {
		if err := os.WriteFile(path, []byte("not: [valid"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	driver.getClaim = func(_ context.Context, _, name string) (*resourceapi.ResourceClaim, error) {
		if name != "claim-a-stale" && name != "claim-z-stale" {
			t.Fatalf("unexpected lookup for %q", name)
		}
		return nil, apierrors.NewNotFound(resourceClaimResource, name)
	}

	err := driver.cleanupStaleResources(t.Context())
	for _, path := range badPaths {
		if err == nil || !strings.Contains(err.Error(), filepath.Base(path)) {
			t.Errorf("cleanup error = %v, want filename %s", err, path)
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("malformed CDI spec was removed: %v", err)
		}
	}
	assertCleanupTestSpecPresent(t, root, "a-stale", false)
	assertCleanupTestSpecPresent(t, root, "z-stale", false)
}

func TestCleanupHonorsCancellationWhileWaitingForNodeOperation(t *testing.T) {
	root := t.TempDir()
	driver := newDriver(Config{CDIRoot: root}, testNodeInfo(), testProvider(testNodeInfo()))
	writeCleanupTestSpec(t, root, cleanupTestMetadata("stale", "8"))
	unlock, err := driver.lockNodeOperation(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	driver.getClaim = func(context.Context, string, string) (*resourceapi.ResourceClaim, error) {
		cancel()
		return nil, apierrors.NewNotFound(resourceClaimResource, "stale")
	}
	if err := driver.cleanupStaleResources(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cleanup error = %v, want context canceled", err)
	}
	assertCleanupTestSpecPresent(t, root, "stale", true)
}

func TestCleanupSlowLookupAllowsPrepareAndUnprepare(t *testing.T) {
	root := t.TempDir()
	driver := newTestDriver(t, root, testProvider(testNodeInfo()))
	writeCleanupTestSpec(t, root, cleanupTestMetadata("stale", "3"))
	entered, resume := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	driver.getClaim = func(ctx context.Context, _, name string) (*resourceapi.ResourceClaim, error) {
		close(entered)
		select {
		case <-resume:
			return nil, apierrors.NewNotFound(resourceClaimResource, name)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	done := make(chan error, 1)
	go func() { done <- driver.cleanupStaleResources(ctx) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup did not start the Claim GET")
	}
	rpc, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	claim := testClaim(t, "other")
	if _, err := driver.prepareClaim(rpc, claim); err != nil {
		t.Fatalf("Prepare during cleanup GET: %v", err)
	}
	if err := driver.unprepareClaim(rpc, claim.UID); err != nil {
		t.Fatalf("Unprepare during cleanup GET: %v", err)
	}
	close(resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	assertCleanupTestSpecPresent(t, root, "stale", false)
}

func TestCleanupRevalidatesChangedSpecBeforeDeletion(t *testing.T) {
	root := t.TempDir()
	driver := newTestDriver(t, root, testProvider(testNodeInfo()))
	original := cleanupTestMetadata("claim-stale", "8")
	writeCleanupTestSpec(t, root, original)
	// Replace the spec at the same UID path after the scan. The NotFound
	// response below only establishes absence for the original Claim identity.
	current := original
	current.Claim.Name = "different-claim"
	driver.getClaim = func(ctx context.Context, _, name string) (*resourceapi.ResourceClaim, error) {
		if name != original.Claim.Name {
			t.Fatalf("unexpected lookup for %q", name)
		}
		rpc, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		unlock, err := driver.lockNodeOperation(rpc)
		if err != nil {
			t.Fatalf("replace CDI during GET: %v", err)
		}
		defer unlock()
		writeCleanupTestSpec(t, root, current)
		return nil, apierrors.NewNotFound(resourceClaimResource, name)
	}
	if err := driver.cleanupStaleResources(t.Context()); err != nil {
		t.Fatal(err)
	}
	got, err := readClaimCDIMetadata(root, driver.nodeInfo.DriverName, original.Claim.UID)
	if err != nil || got == nil || *got != current {
		t.Fatalf("replacement CDI = %v, %v; want %v", got, err, current)
	}
}

func cleanupTestMetadata(uid types.UID, channelID string) claimCDIMetadata {
	return claimCDIMetadata{
		Claim: kubeletplugin.NamespacedObject{
			NamespacedName: types.NamespacedName{Namespace: "default", Name: "claim-" + string(uid)},
			UID:            uid,
		},
		ComputeDomainUID: "domain-uid",
		ShareID:          "share-a",
		ChannelID:        channelID,
	}
}

func writeCleanupTestSpec(t *testing.T, root string, metadata claimCDIMetadata) {
	t.Helper()
	if err := writeClaimCDISpec(newCDIWriter(root), constants.PPUDriverName, metadata, testContainerEdits()); err != nil {
		t.Fatal(err)
	}
}

func assertCleanupTestSpecPresent(t *testing.T, root string, uid types.UID, want bool) {
	t.Helper()
	spec, err := readClaimCDIMetadata(root, constants.PPUDriverName, uid)
	if err != nil {
		t.Fatalf("read CDI spec for %s: %v", uid, err)
	}
	if (spec != nil) != want {
		t.Fatalf("CDI spec for %s present = %t, want %t", uid, spec != nil, want)
	}
}

func cleanupTestClaim(namespace, name string, uid types.UID) *resourceapi.ResourceClaim {
	return &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{
		Namespace: namespace,
		Name:      name,
		UID:       uid,
	}}
}
