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
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/computedomain"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	drapbv1 "k8s.io/kubelet/pkg/apis/dra/v1"
	"tags.cncf.io/container-device-interface/pkg/cdi"
	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

func TestStartDoesNotRequirePodUID(t *testing.T) {
	_, err := Start(context.Background(), Config{NodeName: "worker-0"}, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "Kubernetes client must not be nil") {
		t.Fatalf("Start() error = %v, want client validation without a Pod UID", err)
	}
}

func TestStartRejectsInvalidProviderSnapshot(t *testing.T) {
	client, err := kubernetes.NewForConfig(&rest.Config{Host: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	info := testNodeInfo()
	info.ChannelCapacity = 0
	_, err = Start(t.Context(), Config{
		NodeName:             "worker-0",
		PluginsDirectoryPath: t.TempDir(),
	}, client, testProvider(info))
	code, classified := channelprovider.ErrorCodeOf(err)
	if !classified || code != channelprovider.ErrorCodeInvalidArgument || !strings.Contains(err.Error(), "validate provider node info") {
		t.Fatalf("invalid provider snapshot = %v, want startup validation failure", err)
	}
}

func TestRPCsUseFixedSocketsAndOnlyTheCDILock(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "dra-ru-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	registrarDirectory := filepath.Join(root, "plugins_registry")
	if err := os.MkdirAll(registrarDirectory, 0o750); err != nil {
		t.Fatal(err)
	}
	claim := testClaim(t, "claim-uid")
	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/apis/resource.k8s.io/v1/namespaces/default/resourceclaims/"+claim.Name {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(claim)
			return
		}
		testResourceSliceAPI(w, r)
	}))
	defer apiServer.Close()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: apiServer.URL, ContentConfig: rest.ContentConfig{AcceptContentTypes: "application/json", ContentType: "application/json"}})
	if err != nil {
		t.Fatalf("create Kubernetes client: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cdiRoot := filepath.Join(root, "cdi")
	startDriver := func(provider channelprovider.Provider) (*Driver, string) {
		driver, err := Start(ctx, Config{NodeName: "worker-0", RegistrarDirectoryPath: registrarDirectory, PluginsDirectoryPath: filepath.Join(root, "plugins"), CDIRoot: cdiRoot}, client, provider)
		if err != nil {
			t.Fatalf("Start(): %v", err)
		}
		socketPath := filepath.Join(root, "plugins", constants.PPUDriverName, "dra.sock")
		for _, path := range []string{filepath.Join(registrarDirectory, constants.PPUDriverName+"-reg.sock"), socketPath} {
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("fixed socket %q: %v", path, err)
			}
		}
		return driver, socketPath
	}

	aEnteredProvider, allowA := make(chan struct{}), make(chan struct{})
	var releaseAOnce sync.Once
	releaseA := func() { releaseAOnce.Do(func() { close(allowA) }) }
	defer releaseA()
	providerA := testProvider(testNodeInfo())
	providerA.PrepareChannelFunc = func(ctx context.Context, _ string) (cdispec.ContainerEdits, error) {
		close(aEnteredProvider)
		select {
		case <-ctx.Done():
			return cdispec.ContainerEdits{}, ctx.Err()
		case <-allowA:
			return testContainerEdits(), nil
		}
	}
	driverA, socketA := startDriver(providerA)
	defer driverA.Stop()

	dial := func(socketPath string) drapbv1.DRAPluginClient {
		conn, err := grpc.NewClient("passthrough:///dra-plugin", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
		}))
		if err != nil {
			t.Fatalf("create gRPC client for %q: %v", socketPath, err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return drapbv1.NewDRAPluginClient(conn)
	}
	clientA := dial(socketA)
	request := &drapbv1.NodeUnprepareResourcesRequest{Claims: []*drapbv1.Claim{{Namespace: claim.Namespace, Name: claim.Name, Uid: string(claim.UID)}}}
	aDone := make(chan error, 1)
	go func() {
		callCtx, callCancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer callCancel()
		response, err := clientA.NodePrepareResources(callCtx, &drapbv1.NodePrepareResourcesRequest{Claims: request.Claims})
		if err == nil {
			result := response.Claims[string(claim.UID)]
			if result == nil || result.Error != "" {
				err = fmt.Errorf("unexpected prepare result: %#v", response)
			}
		}
		aDone <- err
	}()
	select {
	case <-aEnteredProvider:
	case <-time.After(2 * time.Second):
		t.Fatal("Prepare RPC did not enter provider while holding the CDI lock")
	}
	blockedCtx, blockedCancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	// An empty RPC needs no CDI lock and must not wait for another RPC batch.
	_, emptyErr := clientA.NodeUnprepareResources(blockedCtx, &drapbv1.NodeUnprepareResourcesRequest{})
	blockedCancel()
	if emptyErr != nil {
		t.Fatalf("empty RPC was serialized behind Prepare RPC: %v", emptyErr)
	}
	blockedCtx, blockedCancel = context.WithTimeout(t.Context(), 250*time.Millisecond)
	_, blockedErr := clientA.NodeUnprepareResources(blockedCtx, request)
	blockedCancel()
	if status.Code(blockedErr) != codes.DeadlineExceeded {
		t.Fatalf("unprepare during locked Prepare = %v, want deadline exceeded", blockedErr)
	}

	releaseA()
	if err := <-aDone; err != nil {
		t.Fatalf("Prepare RPC after release: %v", err)
	}
	finalCtx, finalCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer finalCancel()
	if _, err := clientA.NodeUnprepareResources(finalCtx, request); err != nil {
		t.Fatalf("Unprepare RPC after release: %v", err)
	}
}

func testResourceSliceAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/apis/resource.k8s.io/v1/resourceslices" && r.URL.Query().Get("watch") != "true":
		_, _ = w.Write([]byte(`{"apiVersion":"resource.k8s.io/v1","kind":"ResourceSliceList","metadata":{"resourceVersion":"1"},"items":[]}`))
	case r.Method == http.MethodGet && r.URL.Path == "/apis/resource.k8s.io/v1/resourceslices":
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"type":"BOOKMARK","object":{"apiVersion":"resource.k8s.io/v1","kind":"ResourceSlice","metadata":{"resourceVersion":"1","annotations":{"k8s.io/initial-events-end":"true"}}}}` + "\n"))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		<-r.Context().Done()
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes/worker-0":
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Node","metadata":{"name":"worker-0","uid":"node-uid"}}`))
	case r.Method == http.MethodPost && r.URL.Path == "/apis/resource.k8s.io/v1/resourceslices":
		var resourceSlice resourceapi.ResourceSlice
		if err := json.NewDecoder(r.Body).Decode(&resourceSlice); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resourceSlice.TypeMeta = metav1.TypeMeta{APIVersion: "resource.k8s.io/v1", Kind: "ResourceSlice"}
		resourceSlice.Name, resourceSlice.UID, resourceSlice.ResourceVersion = resourceSlice.GenerateName+"test", "resource-slice-uid", "1"
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(&resourceSlice)
	default:
		http.NotFound(w, r)
	}
}

func TestPrepareReusesCDIAcrossPluginRestart(t *testing.T) {
	root, info := t.TempDir(), testNodeInfo()
	provider, claim := testProvider(info), testClaim(t, "claim-uid")
	prepared := newTestDriver(t, root, provider)
	device := prepareOne(t, prepared, claim)
	if got := device.CDIDeviceIDs; len(got) != 1 || got[0] != claimCDIDeviceID(info.DriverName, claim.UID) {
		t.Fatalf("prepared CDI IDs = %v", got)
	}
	if got := len(provider.PrepareRequests()); got != 1 {
		t.Fatalf("provider prepare calls = %d, want 1", got)
	}
	path := claimCDISpecPath(root, info.DriverName, claim.UID)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	restarted := newTestDriver(t, root, provider)
	device = prepareOne(t, restarted, claim)
	if got := len(provider.PrepareRequests()); got != 2 {
		t.Fatalf("provider calls = %d, want registration checked on both prepares", got)
	}
	if after, err := os.Stat(path); err != nil || !os.SameFile(before, after) {
		t.Fatalf("matching device edits should reuse the original CDI file: %v", err)
	}
	if device.PoolName != "worker-0" {
		t.Fatalf("reused CDI device pool = %q, want current Claim allocation", device.PoolName)
	}
	spec, err := readClaimCDIMetadata(root, info.DriverName, claim.UID)
	if err != nil || spec == nil {
		t.Fatalf("read CDI spec = %#v, %v", spec, err)
	}
	if spec.Claim != testClaimRef(claim) || spec.ComputeDomainUID != "domain-uid" || spec.ShareID != *claim.Status.Allocation.Devices.Results[0].ShareID || spec.ChannelID != "3" {
		t.Fatalf("unexpected CDI ownership metadata: %+v", spec)
	}
}

func TestPrepareRejectsStaleRegistrationWithPersistedCDI(t *testing.T) {
	root, info := t.TempDir(), testNodeInfo()
	provider, claim := testProvider(info), testClaim(t, "claim-uid")
	driver := newTestDriver(t, root, provider)
	prepareOne(t, driver, claim)

	stale := channelprovider.NewError(channelprovider.ErrorCodeStaleTopology, "device major changed")
	provider.PrepareChannelFunc = func(context.Context, string) (cdispec.ContainerEdits, error) {
		return cdispec.ContainerEdits{}, stale
	}
	if devices, err := driver.prepareClaim(t.Context(), claim); !errors.Is(err, stale) || retryable(err) || len(devices) != 0 {
		t.Fatalf("Prepare = %v, %v, want permanent registration failure", devices, err)
	}
	_, edits, err := readClaimCDISpec(root, info.DriverName, claim.UID)
	if err != nil || edits == nil || !reflect.DeepEqual(*edits, testContainerEdits()) {
		t.Fatalf("failed Prepare must preserve the existing CDI device, got %v, %v", edits, err)
	}
}

func TestPrepareRefreshesPersistedDeviceAfterMajorChange(t *testing.T) {
	root, info := t.TempDir(), testNodeInfo()
	claim := testClaim(t, "claim-uid")
	prepareOne(t, newTestDriver(t, root, testProvider(info)), claim)
	provider := testProvider(info)
	provider.PrepareChannelFunc = func(context.Context, string) (cdispec.ContainerEdits, error) {
		edits := testContainerEdits()
		edits.DeviceNodes[0].Major = 600
		return edits, nil
	}
	restarted := newTestDriver(t, root, provider)
	prepareOne(t, restarted, claim)
	_, edits, err := readClaimCDISpec(root, info.DriverName, claim.UID)
	if err != nil || edits == nil || len(edits.DeviceNodes) != 1 || edits.DeviceNodes[0].Major != 600 {
		t.Fatalf("persisted edits = %+v, err = %v; want updated device major", edits, err)
	}
}

func TestPrepareReconstructsAfterCDIDirectoryLoss(t *testing.T) {
	root, info := filepath.Join(t.TempDir(), "cdi"), testNodeInfo()
	claim := testClaim(t, "claim-uid")
	before := prepareOne(t, newTestDriver(t, root, testProvider(info)), claim)
	// Simulate loss of the runtime directory during a host reboot,
	// including the lock file. No node operation is running here.
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	provider := testProvider(info)
	provider.PrepareChannelFunc = func(context.Context, string) (cdispec.ContainerEdits, error) {
		edits := testContainerEdits()
		// Device majors may change after reboot. Rebuild from the
		// current provider result instead of retaining old edits.
		edits.DeviceNodes[0].Major = 600
		return edits, nil
	}
	restarted := newTestDriver(t, root, provider)
	after := prepareOne(t, restarted, claim)
	repeated := prepareOne(t, restarted, claim)
	if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(after, repeated) {
		t.Fatalf("kubelet devices changed: before=%+v, rebuilt=%+v, repeated=%+v", before, after, repeated)
	}
	requests := provider.PrepareRequests()
	if !reflect.DeepEqual(requests, []string{"3", "3"}) {
		t.Fatalf("provider requests = %+v, want both prepares to validate channel 3", requests)
	}
	spec, err := readClaimCDIMetadata(root, info.DriverName, claim.UID)
	if err != nil || spec == nil {
		t.Fatalf("reconstructed CDI = %#v, %v", spec, err)
	}
	if spec.ComputeDomainUID != "domain-uid" || spec.ShareID != *claim.Status.Allocation.Devices.Results[0].ShareID || spec.ChannelID != "3" {
		t.Fatalf("reconstructed CDI ownership = %+v", spec)
	}
	stored, err := cdi.ReadSpec(claimCDISpecPath(root, info.DriverName, claim.UID), 0)
	if err != nil {
		t.Fatal(err)
	}
	nodes := stored.Spec.Devices[0].ContainerEdits.DeviceNodes
	if len(nodes) != 1 || nodes[0].Major != 600 {
		t.Fatalf("reconstructed device nodes = %+v, want current major 600", nodes)
	}
}

func TestPrepareAllowsReusedChannelBeforeOldCDICleanup(t *testing.T) {
	for _, cleanup := range []string{"unprepare", "gc"} {
		t.Run(cleanup, func(t *testing.T) {
			root, info := t.TempDir(), testNodeInfo()
			provider := testProvider(info)
			oldClaim := testClaimForDomain(t, "claim-old", "domain-old", "domain-old-uid")
			newClaim := testClaimForDomain(t, "claim-new", "domain-new", "domain-new-uid")
			oldDriver := newTestDriver(t, root, provider)
			prepareOne(t, oldDriver, oldClaim)
			oldPath := claimCDISpecPath(root, info.DriverName, oldClaim.UID)
			oldBefore, err := os.ReadFile(oldPath)
			if err != nil {
				t.Fatal(err)
			}

			// The controller has released the old binding after its final Claim
			// disappeared, then assigned the channel to a different Domain.
			current := newTestDriver(t, root, provider)
			if _, err := current.prepareClaim(t.Context(), newClaim); err != nil {
				t.Fatalf("old CDI must not block the new binding: %v", err)
			}
			oldAfter, err := os.ReadFile(oldPath)
			if err != nil || string(oldAfter) != string(oldBefore) {
				t.Fatalf("Prepare changed the old Claim CDI: %v", err)
			}
			newPath := claimCDISpecPath(root, info.DriverName, newClaim.UID)
			before, err := os.ReadFile(newPath)
			if err != nil {
				t.Fatal(err)
			}
			oldDriver.getClaim = func(_ context.Context, namespace, name string) (*resourceapi.ResourceClaim, error) {
				if namespace == newClaim.Namespace && name == newClaim.Name {
					return newClaim, nil
				}
				return nil, apierrors.NewNotFound(resourceClaimResource, name)
			}
			for range 2 {
				if cleanup == "gc" {
					err = oldDriver.cleanupStaleResources(t.Context())
				} else {
					err = oldDriver.unprepareClaim(t.Context(), oldClaim.UID)
				}
				if err != nil {
					t.Fatalf("late %s: %v", cleanup, err)
				}
			}
			if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
				t.Fatalf("old CDI after cleanup: %v, want absent", err)
			}
			after, err := os.ReadFile(newPath)
			if err != nil || string(after) != string(before) {
				t.Fatalf("late %s changed the new Claim CDI: %v", cleanup, err)
			}
			prepareOne(t, current, newClaim)
			if got := len(provider.PrepareRequests()); got != 3 {
				t.Fatalf("provider calls = %d, want all three prepares validated", got)
			}
		})
	}
}

func TestPrepareIgnoresMalformedUnrelatedCDI(t *testing.T) {
	root, info := t.TempDir(), testNodeInfo()
	path := claimCDISpecPath(root, info.DriverName, "unrelated-claim")
	malformed := []byte("not: [valid")
	if err := os.WriteFile(path, malformed, 0o600); err != nil {
		t.Fatal(err)
	}
	driver := newTestDriver(t, root, testProvider(info))
	if _, err := driver.prepareClaim(t.Context(), testClaim(t, "claim-uid")); err != nil {
		t.Fatalf("unrelated CDI must not block Prepare: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(malformed) {
		t.Fatalf("unrelated CDI was changed: %v", err)
	}
}

func TestPrepareAllowsChannelSharingWithinComputeDomain(t *testing.T) {
	driver := newTestDriver(t, t.TempDir(), testProvider(testNodeInfo()))
	prepareOne(t, driver, testClaim(t, "claim-a"))
	prepareOne(t, driver, testClaim(t, "claim-b"))
}

func TestUnprepareDeletesCDIAndIsIdempotent(t *testing.T) {
	root, info := t.TempDir(), testNodeInfo()
	provider := testProvider(info)
	driver, claim := newTestDriver(t, root, provider), testClaim(t, "claim-uid")
	prepareOne(t, driver, claim)
	results, err := driver.UnprepareResourceClaims(t.Context(), []kubeletplugin.NamespacedObject{testClaimRef(claim)})
	if err != nil || results[claim.UID] != nil {
		t.Fatalf("UnprepareResourceClaims() = %#v, %v", results, err)
	}

	if spec, err := readClaimCDIMetadata(root, info.DriverName, claim.UID); err != nil || spec != nil {
		t.Fatalf("CDI after unprepare = %#v, %v", spec, err)
	}
	results, err = driver.UnprepareResourceClaims(t.Context(), []kubeletplugin.NamespacedObject{testClaimRef(claim)})
	if err != nil || results[claim.UID] != nil {
		t.Fatalf("repeated unprepare = %#v, %v", results, err)
	}

}

func TestUnprepareKeepsInvalidCDI(t *testing.T) {
	for _, raw := range []string{"not: [valid", strings.Replace(validClaimCDIYAML, `channel-id: "3"`, `channel-id: "03"`, 1)} {
		root := t.TempDir()
		path := claimCDISpecPath(root, constants.PPUDriverName, "claim-a")
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		driver := newTestDriver(t, root, testProvider(testNodeInfo()))
		if err := driver.unprepareClaim(t.Context(), "claim-a"); err == nil {
			t.Fatal("unprepare accepted invalid CDI")
		}
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("invalid CDI must remain: %v", err)
		}
	}
}

func TestPrepareRejectsMismatchedOrMalformedCDIWithoutProviderCall(t *testing.T) {
	root, info := t.TempDir(), testNodeInfo()
	provider := testProvider(info)
	claim := testClaim(t, "claim-uid")
	metadata := claimCDIMetadata{
		Claim:            testClaimRef(claim),
		ComputeDomainUID: "another-domain",
		ShareID:          *claim.Status.Allocation.Devices.Results[0].ShareID,
		ChannelID:        "3",
	}
	if err := writeClaimCDISpec(newCDIWriter(root), info.DriverName, metadata, testContainerEdits()); err != nil {
		t.Fatal(err)
	}
	driver := newTestDriver(t, root, provider)
	if _, err := driver.prepareClaim(t.Context(), claim); err == nil || retryable(err) {
		t.Fatalf("mismatched CDI error = %v, want permanent identity failure", err)
	}
	if got := len(provider.PrepareRequests()); got != 0 {
		t.Fatalf("provider calls after metadata mismatch = %d, want 0", got)
	}
	if err := deleteClaimCDISpec(root, info.DriverName, claim.UID); err != nil {
		t.Fatal(err)
	}
	name := cdi.GenerateTransientSpecName(cdiVendor(info.DriverName), constants.CDIChannelClass, string(claim.UID)) + ".yaml"
	if err := os.WriteFile(filepath.Join(root, name), []byte("not CDI"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := driver.prepareClaim(t.Context(), claim); err == nil {
		t.Fatal("malformed CDI was overwritten")
	}
	if got := len(provider.PrepareRequests()); got != 0 {
		t.Fatalf("provider calls after malformed CDI = %d, want 0", got)
	}
}

func TestProviderPrepareFailureRetriesWithinRequest(t *testing.T) {
	info, calls := testNodeInfo(), 0
	provider := testProvider(info)
	provider.PrepareChannelFunc = func(context.Context, string) (cdispec.ContainerEdits, error) {
		calls++
		if calls == 1 {
			return cdispec.ContainerEdits{}, channelprovider.NewError(channelprovider.ErrorCodeUnavailable, "retry")
		}
		return testContainerEdits(), nil
	}
	prepareOne(t, newTestDriver(t, t.TempDir(), provider), testClaim(t, "claim-uid"))
	if calls != 2 {
		t.Fatalf("provider calls = %d, want 2", calls)
	}
}

func TestPrepareBatchKeepsSuccessfulResultsWhenAnotherClaimFails(t *testing.T) {
	driver := newTestDriver(t, t.TempDir(), testProvider(testNodeInfo()))
	first, invalid, last := testClaim(t, "first"), testClaim(t, "invalid"), testClaim(t, "last")
	delete(invalid.Labels, constants.ComputeDomainUIDLabel)
	results, err := driver.PrepareResourceClaims(t.Context(), []*resourceapi.ResourceClaim{first, invalid, last})
	if err != nil || len(results) != 3 {
		t.Fatalf("prepare batch = %#v, %v", results, err)
	}
	for _, claim := range []*resourceapi.ResourceClaim{first, last} {
		if result := results[claim.UID]; result.Err != nil || len(result.Devices) != 1 {
			t.Fatalf("claim %s result = %+v", claim.UID, result)
		}
	}
	if result := results[invalid.UID]; result.Err == nil || len(result.Devices) != 0 {
		t.Fatalf("invalid result = %+v", result)
	}
}

func TestPrepareRetryDeadlineReturnsResultForEveryClaim(t *testing.T) {
	provider := testProvider(testNodeInfo())
	provider.PrepareChannelFunc = func(context.Context, string) (cdispec.ContainerEdits, error) {
		return cdispec.ContainerEdits{}, channelprovider.NewError(channelprovider.ErrorCodeUnavailable, "still initializing")
	}
	driver, claim := newTestDriver(t, t.TempDir(), provider), testClaim(t, "claim-uid")
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	results, err := driver.PrepareResourceClaims(ctx, []*resourceapi.ResourceClaim{claim})
	if err != nil || !errors.Is(results[claim.UID].Err, context.DeadlineExceeded) {
		t.Fatalf("prepare = %#v, %v", results, err)
	}
}

func newTestDriver(t *testing.T, cdiRoot string, provider channelprovider.Provider) *Driver {
	t.Helper()
	return newDriver(
		Config{NodeName: "worker-0", CDIRoot: cdiRoot},
		testNodeInfo(),
		provider,
	)
}

func prepareOne(t *testing.T, driver *Driver, claim *resourceapi.ResourceClaim) kubeletplugin.Device {
	t.Helper()
	results, err := driver.PrepareResourceClaims(t.Context(), []*resourceapi.ResourceClaim{claim})
	if err != nil || results[claim.UID].Err != nil || len(results[claim.UID].Devices) != 1 {
		t.Fatalf("prepare %s = %#v, %v", claim.UID, results[claim.UID], err)
	}
	return results[claim.UID].Devices[0]
}

func testNodeInfo() channelprovider.NodeInfo {
	return channelprovider.NodeInfo{
		DriverName:      constants.PPUDriverName,
		ChannelCapacity: 8,
	}
}

func testProvider(info channelprovider.NodeInfo) *fakeProvider {
	return &fakeProvider{
		Info: info,
		PrepareChannelFunc: func(context.Context, string) (cdispec.ContainerEdits, error) {
			return testContainerEdits(), nil
		},
	}
}

func testContainerEdits() cdispec.ContainerEdits {
	mode := os.FileMode(0o666)
	return cdispec.ContainerEdits{
		DeviceNodes: []*cdispec.DeviceNode{{
			Path:        "/dev/alixpu-caps-imex-channels/channel3",
			Type:        "c",
			Major:       509,
			Minor:       3,
			FileMode:    &mode,
			Permissions: "rw",
		}},
	}
}

func testClaim(t *testing.T, uid types.UID) *resourceapi.ResourceClaim {
	t.Helper()
	return testClaimForDomain(t, uid, "domain", "domain-uid")
}

func testClaimForDomain(t *testing.T, uid types.UID, domainName string, domainUID types.UID) *resourceapi.ResourceClaim {
	t.Helper()
	shareID := types.UID("11111111-1111-1111-1111-111111111111")
	statusShareID := string(shareID)
	data, err := (computedomain.ChannelData{ChannelID: "3", ComputeDomainUID: domainUID}).Encode()
	if err != nil {
		t.Fatal(err)
	}
	return &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "claim-" + string(uid),
			Namespace: "default",
			UID:       uid,
			Labels: map[string]string{
				constants.ComputeDomainUIDLabel:  string(domainUID),
				constants.ComputeDomainNameLabel: domainName,
			},
		},
		Status: resourceapi.ResourceClaimStatus{
			Devices: []resourceapi.AllocatedDeviceStatus{{
				Driver:     constants.PPUDriverName,
				Pool:       "worker-0",
				Device:     constants.ChannelDeviceName,
				ShareID:    &statusShareID,
				Conditions: []metav1.Condition{{Type: constants.ChannelBoundCondition, Status: metav1.ConditionTrue}},
				Data:       data,
			}},
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{{
						Request:                  "channel",
						Driver:                   constants.PPUDriverName,
						Pool:                     "worker-0",
						Device:                   constants.ChannelDeviceName,
						ShareID:                  &shareID,
						BindingConditions:        []string{constants.ChannelBoundCondition},
						BindingFailureConditions: []string{constants.ChannelBindingFailedCondition},
					}},
				},
			},
		},
	}
}

func testClaimRef(claim *resourceapi.ResourceClaim) kubeletplugin.NamespacedObject {
	return kubeletplugin.NamespacedObject{
		NamespacedName: types.NamespacedName{Namespace: claim.Namespace, Name: claim.Name},
		UID:            claim.UID,
	}
}
