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

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/observability"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestValidateChannelAllocationRejectsMismatchedDriver(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	allocation := &resourceapi.DeviceRequestAllocationResult{
		Driver: "other.example.com",
	}

	err := validateChannelAllocation(cd, allocation, "", false)
	if err == nil || !strings.Contains(err.Error(), constants.PPUDriverName) {
		t.Fatalf("validateChannelAllocation() error = %v, want mismatched ComputeDomain driver", err)
	}
}

func TestBuildCliqueTargetsKeepsClaimWithEachTarget(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	firstClaim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	secondClaim := testAllocatedChannelClaim(cd, "claim-b", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice(
		"worker-a",
		constants.PPUDriverName,
		"worker-a",
		1,
		1,
		testAbstractChannelDevice(2),
	)
	inventory := buildNodeInventory(
		[]resourceapi.ResourceSlice{slice},
		[]corev1.Node{node},
		constants.DefaultCliqueLabel,
	)

	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	targets := buildCliqueTargets(
		cd,
		[]resourceapi.ResourceClaim{*firstClaim, *secondClaim},
		inventory,
		key,
	)
	if len(targets) != 2 {
		t.Fatalf("targets = %#v, want one channel target for each claim", targets)
	}
	for i, wantClaim := range []*resourceapi.ResourceClaim{firstClaim, secondClaim} {
		if targets[i].Claim == nil || targets[i].Claim.Name != wantClaim.Name {
			t.Fatalf("target %d Claim = %#v, want %q", i, targets[i].Claim, wantClaim.Name)
		}
	}
}

func TestBuildCliqueTargetsFiltersOtherCliques(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	firstClaim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	secondClaim := testAllocatedChannelClaim(cd, "claim-b", "worker-b", nil)
	firstNode := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	secondNode := testChannelNode("worker-b", constants.DefaultCliqueLabel, "clique-b")
	firstSlice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	secondSlice := testChannelSlice("worker-b", constants.PPUDriverName, "worker-b", 1, 1, testAbstractChannelDevice(1))
	inventory := buildNodeInventory(
		[]resourceapi.ResourceSlice{firstSlice, secondSlice},
		[]corev1.Node{firstNode, secondNode},
		constants.DefaultCliqueLabel,
	)
	firstKey := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	targets := buildCliqueTargets(cd, []resourceapi.ResourceClaim{*firstClaim, *secondClaim}, inventory, firstKey)
	if len(targets) != 1 || targets[0].Claim == nil || targets[0].Claim.Name != firstClaim.Name {
		t.Fatalf("clique-a targets = %#v, want only claim-a", targets)
	}
}

func TestPatchClaimDeviceStatusSkipsStaleAllocationTuple(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	targets := buildCliqueTargets(cd, []resourceapi.ResourceClaim{*claim}, view.inventory, key)
	if len(targets) != 1 {
		t.Fatalf("targets = %#v, want one", targets)
	}
	decision := planBinding(cd, key, view, bindingReferenceView{}, true)
	if decision.action != allocateBinding {
		t.Fatalf("decision = %+v, want allocate", decision)
	}
	decision.apply(cd)
	targets[0].applyBinding(findBinding(cd.Status.Bindings, key), key)
	reconciler := testChannelReconciler(t, cd, claim, &node, &slice)
	var current resourceapi.ResourceClaim
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
		t.Fatal(err)
	}
	current.Status.Allocation = nil
	if err := reconciler.Status().Update(context.Background(), &current); err != nil {
		t.Fatal(err)
	}
	if status, err := reconciler.patchClaimDeviceStatus(context.Background(), cd, targets[0]); err != nil {
		t.Fatal(err)
	} else if status != nil {
		t.Fatalf("persisted status = %#v, want none for stale allocation tuple", status)
	}
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
		t.Fatal(err)
	}
	if len(current.Status.Devices) != 0 {
		t.Fatalf("device statuses = %#v, want none for removed allocation", current.Status.Devices)
	}
}

func TestReconcileCliqueKeepsFailedClaimOutOfSharedBindingResult(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	validClaim := testAllocatedChannelClaim(cd, "claim-valid", "worker-a", nil)
	invalidClaim := testAllocatedChannelClaim(cd, "claim-invalid", "worker-a", nil)
	invalidClaim.Status.Allocation.Devices.Results[0].ShareID = nil
	// A failed allocation must never expose preparation data, even if a
	// nonterminal status for this device already existed.
	invalidStatus := allocatedDeviceStatus(invalidClaim, &invalidClaim.Status.Allocation.Devices.Results[0])
	invalidStatus.Data = &runtime.RawExtension{Raw: []byte(`{"channelID":"9"}`)}
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
	reconciler := testChannelReconciler(t, cd, validClaim, invalidClaim, &node, &slice)

	if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
	}); err != nil {
		t.Fatal(err)
	}

	var persistedDomain resourcev1alpha1.ComputeDomain
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persistedDomain); err != nil {
		t.Fatal(err)
	}
	if len(persistedDomain.Status.Bindings) != 1 {
		t.Fatalf("bindings = %#v, want one binding for the valid Claim", persistedDomain.Status.Bindings)
	}
	for _, test := range []struct {
		claim     *resourceapi.ResourceClaim
		condition string
		wantTrue  bool
	}{
		{claim: validClaim, condition: constants.ChannelBoundCondition, wantTrue: true},
		{claim: invalidClaim, condition: constants.ChannelBindingFailedCondition, wantTrue: true},
	} {
		var persistedClaim resourceapi.ResourceClaim
		if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(test.claim), &persistedClaim); err != nil {
			t.Fatal(err)
		}
		if len(persistedClaim.Status.Devices) != 1 {
			t.Fatalf("Claim %q statuses = %#v, want one", test.claim.Name, persistedClaim.Status.Devices)
		}
		status := persistedClaim.Status.Devices[0]
		condition := meta.FindStatusCondition(status.Conditions, test.condition)
		if condition == nil || (condition.Status == metav1.ConditionTrue) != test.wantTrue {
			t.Fatalf("Claim %q condition %q = %#v, want True", test.claim.Name, test.condition, condition)
		}
		if test.condition == constants.ChannelBindingFailedCondition {
			if status.Data != nil {
				t.Fatalf("failed Claim retained device data: %s", status.Data.Raw)
			}
			continue
		}
		if status.Data == nil {
			t.Fatal("Bound Claim has no channel data")
		}
		var data map[string]string
		if err := json.Unmarshal(status.Data.Raw, &data); err != nil {
			t.Fatal(err)
		}
		want := map[string]string{
			"channelID":        persistedDomain.Status.Bindings[0].ChannelID,
			"computeDomainUID": string(cd.UID),
		}
		if !reflect.DeepEqual(data, want) {
			t.Fatalf("Bound Claim data = %v, want %v", data, want)
		}
	}
}

func TestReconcileCliqueKeepsBoundClaimAndFailsNewClaimWithoutSlice(t *testing.T) {
	ctx := context.Background()
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
	}}
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
	boundClaim := testAllocatedChannelClaim(cd, "bound-claim", node.Name, nil)
	boundClaim.Status.Devices = []resourceapi.AllocatedDeviceStatus{{
		Driver:  key.DriverName,
		Pool:    node.Name,
		Device:  constants.ChannelDeviceName,
		ShareID: allocationStatusShareID(boundClaim.Status.Allocation.Devices.Results[0].ShareID),
		Conditions: []metav1.Condition{{
			Type: constants.ChannelBoundCondition, Status: metav1.ConditionTrue,
			Reason: reasonChannelBound, Message: "bound before ResourceSlice was removed",
		}},
	}}
	newClaim := testAllocatedChannelClaim(cd, "new-claim", node.Name, nil)
	if *boundClaim.Status.Allocation.Devices.Results[0].ShareID == *newClaim.Status.Allocation.Devices.Results[0].ShareID {
		t.Fatal("test requires distinct ShareIDs for bound and new allocations")
	}
	reconciler := testChannelReconciler(t, cd, boundClaim, newClaim, &node)

	if _, err := reconciler.reconcileClique(ctx, key); err != nil {
		t.Fatal(err)
	}
	var persistedBound resourceapi.ResourceClaim
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(boundClaim), &persistedBound); err != nil {
		t.Fatal(err)
	}
	bound := meta.FindStatusCondition(persistedBound.Status.Devices[0].Conditions, constants.ChannelBoundCondition)
	if bound == nil || bound.Status != metav1.ConditionTrue {
		t.Fatalf("previously bound Claim condition = %#v, want True retained", bound)
	}
	var persistedNew resourceapi.ResourceClaim
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(newClaim), &persistedNew); err != nil {
		t.Fatal(err)
	}
	failed := meta.FindStatusCondition(persistedNew.Status.Devices[0].Conditions, constants.ChannelBindingFailedCondition)
	if failed == nil || failed.Status != metav1.ConditionTrue || failed.Reason != reasonInvalidAllocation {
		t.Fatalf("new Claim without ResourceSlice failure condition = %#v, want InvalidAllocation=True", failed)
	}
	var persistedDomain resourcev1alpha1.ComputeDomain
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(cd), &persistedDomain); err != nil {
		t.Fatal(err)
	}
	if findBinding(persistedDomain.Status.Bindings, key) == nil {
		t.Fatal("live Claims released the existing binding")
	}

	if err := reconciler.Delete(ctx, newClaim); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.reconcileClique(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(cd), &persistedDomain); err != nil {
		t.Fatal(err)
	}
	if findBinding(persistedDomain.Status.Bindings, key) == nil {
		t.Fatal("remaining bound Claim released the existing binding")
	}

	if err := reconciler.Delete(ctx, boundClaim); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.reconcileClique(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(cd), &persistedDomain); err != nil {
		t.Fatal(err)
	}
	if findBinding(persistedDomain.Status.Bindings, key) != nil {
		t.Fatalf("last Claim deletion retained binding %#v", persistedDomain.Status.Bindings)
	}
}

func TestReconcileUnroutableClaimFailsWhenNodeCannotBeAllocated(t *testing.T) {
	for _, test := range []struct {
		name    string
		objects func(*resourcev1alpha1.ComputeDomain, *resourceapi.ResourceClaim) []ctrlclient.Object
	}{
		{
			name: "known Node without clique label",
			objects: func(cd *resourcev1alpha1.ComputeDomain, claim *resourceapi.ResourceClaim) []ctrlclient.Object {
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
				delete(node.Labels, constants.DefaultCliqueLabel)
				slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
				return []ctrlclient.Object{cd, claim, &node, &slice}
			},
		},
		{
			name: "unknown Node",
			objects: func(cd *resourcev1alpha1.ComputeDomain, claim *resourceapi.ResourceClaim) []ctrlclient.Object {
				slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
				return []ctrlclient.Object{cd, claim, &slice}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
			reconciler := testChannelReconciler(t, test.objects(cd, claim)...)

			if err := reconciler.reconcileUnroutableChannelClaims(context.Background(), cd); err != nil {
				t.Fatal(err)
			}
			var persisted resourceapi.ResourceClaim
			if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &persisted); err != nil {
				t.Fatal(err)
			}
			failure := meta.FindStatusCondition(persisted.Status.Devices[0].Conditions, constants.ChannelBindingFailedCondition)
			if failure == nil || failure.Status != metav1.ConditionTrue || failure.Reason != reasonInvalidAllocation {
				t.Fatalf("unallocatable Node failure = %#v, want InvalidAllocation=True", failure)
			}
		})
	}
}

func TestReconcileKeepsExactBoundStatusWhenAllocationBecomesUnusable(t *testing.T) {
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	for _, test := range []struct {
		name      string
		objects   func(*resourcev1alpha1.ComputeDomain, *resourceapi.ResourceClaim) []ctrlclient.Object
		lifecycle bool
	}{
		{
			name: "Node missing clique label",
			objects: func(cd *resourcev1alpha1.ComputeDomain, claim *resourceapi.ResourceClaim) []ctrlclient.Object {
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
				delete(node.Labels, constants.DefaultCliqueLabel)
				slice := testChannelSlice("worker-a", key.DriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
				return []ctrlclient.Object{cd, claim, &node, &slice}
			},
			lifecycle: true,
		},
		{
			name: "missing Node",
			objects: func(cd *resourcev1alpha1.ComputeDomain, claim *resourceapi.ResourceClaim) []ctrlclient.Object {
				slice := testChannelSlice("worker-a", key.DriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
				return []ctrlclient.Object{cd, claim, &slice}
			},
			lifecycle: true,
		},
		{
			name: "missing ResourceSlice",
			objects: func(cd *resourcev1alpha1.ComputeDomain, claim *resourceapi.ResourceClaim) []ctrlclient.Object {
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
				return []ctrlclient.Object{cd, claim, &node}
			},
		},
		{
			name: "invalid channel device",
			objects: func(cd *resourcev1alpha1.ComputeDomain, claim *resourceapi.ResourceClaim) []ctrlclient.Object {
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
				slice := testChannelSlice("worker-a", key.DriverName, node.Name, 1, 1)
				return []ctrlclient.Object{cd, claim, &node, &slice}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			acceptSchedulingDomain(cd)
			claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
			allocation := claim.Status.Allocation.Devices.Results[0]
			claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{{
				Driver: allocation.Driver, Pool: allocation.Pool, Device: allocation.Device,
				ShareID: allocationStatusShareID(allocation.ShareID),
				Conditions: []metav1.Condition{{
					Type: constants.ChannelBoundCondition, Status: metav1.ConditionTrue,
					Reason: reasonChannelBound, Message: "bound before resource changed",
				}},
			}}
			reconciler := testChannelReconciler(t, test.objects(cd, claim)...)
			var err error
			if test.lifecycle {
				err = reconciler.reconcileUnroutableChannelClaims(context.Background(), cd)
			} else {
				_, err = reconciler.reconcileClique(context.Background(), key)
			}
			if err != nil {
				t.Fatal(err)
			}
			var persisted resourceapi.ResourceClaim
			if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &persisted); err != nil {
				t.Fatal(err)
			}
			bound := meta.FindStatusCondition(persisted.Status.Devices[0].Conditions, constants.ChannelBoundCondition)
			if bound == nil || bound.Status != metav1.ConditionTrue {
				t.Fatalf("bound condition after %s = %#v, want True retained", test.name, bound)
			}
		})
	}
}

func TestReconcileCliqueMatchesBoundStatusByShareID(t *testing.T) {
	ctx := context.Background()
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
	}}
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
	claim := testAllocatedChannelClaim(cd, "claim-a", node.Name, nil)
	oldAllocation := claim.Status.Allocation.Devices.Results[0]
	newAllocation := oldAllocation.DeepCopy()
	newShareID := types.UID("new-share")
	newAllocation.ShareID = &newShareID
	claim.Status.Allocation.Devices.Results[0] = *newAllocation
	claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{{
		Driver:  oldAllocation.Driver,
		Pool:    oldAllocation.Pool,
		Device:  oldAllocation.Device,
		ShareID: allocationStatusShareID(oldAllocation.ShareID),
		Conditions: []metav1.Condition{{
			Type: constants.ChannelBoundCondition, Status: metav1.ConditionTrue,
			Reason: reasonChannelBound, Message: "old allocation was already bound",
		}},
	}}
	reconciler := testChannelReconciler(t, cd, claim, &node)

	if _, err := reconciler.reconcileClique(ctx, key); err != nil {
		t.Fatal(err)
	}
	var persisted resourceapi.ResourceClaim
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &persisted); err != nil {
		t.Fatal(err)
	}
	if len(persisted.Status.Devices) != 2 {
		t.Fatalf("device statuses = %#v, want retained old and failed current ShareID statuses", persisted.Status.Devices)
	}
	oldStatus := allocatedDeviceStatus(&persisted, &oldAllocation)
	oldBound := meta.FindStatusCondition(oldStatus.Conditions, constants.ChannelBoundCondition)
	if oldBound == nil || oldBound.Status != metav1.ConditionTrue {
		t.Fatalf("old ShareID bound condition = %#v, want True retained", oldBound)
	}
	newStatus := allocatedDeviceStatus(&persisted, newAllocation)
	newFailure := meta.FindStatusCondition(newStatus.Conditions, constants.ChannelBindingFailedCondition)
	if newFailure == nil || newFailure.Status != metav1.ConditionTrue || newFailure.Reason != reasonInvalidAllocation {
		t.Fatalf("new ShareID failure condition = %#v, want InvalidAllocation=True", newFailure)
	}
}

func TestUnroutableClaimCheckSkipsUnallocatedDomains(t *testing.T) {
	domain := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(domain, "claim-a", "worker-a", nil)
	claim.Status.Allocation = nil
	reconciler := testChannelReconciler(t, domain, claim)
	base := reconciler.Client.(ctrlclient.WithWatch)
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			switch list.(type) {
			case *corev1.NodeList, *resourceapi.ResourceSliceList:
				return fmt.Errorf("unallocated domain must not read inventory: %T", list)
			}
			return reader.List(ctx, list, opts...)
		},
	})
	if err := reconciler.reconcileUnroutableChannelClaims(context.Background(), domain); err != nil {
		t.Fatal(err)
	}
}

func TestUnroutableClaimCheckDoesNotResolveCompletePoolsAgain(t *testing.T) {
	domain := testSchedulingDomain("domain-a")
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	claim := testAllocatedChannelClaim(domain, "claim-a", node.Name, nil)
	reconciler := testChannelReconciler(t, domain, claim, testAllocatedChannelClaim(domain, "claim-b", node.Name, nil), &node, &slice)
	base := reconciler.Client.(ctrlclient.WithWatch)
	nodeGets := 0
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c ctrlclient.WithWatch, key ctrlclient.ObjectKey, obj ctrlclient.Object, opts ...ctrlclient.GetOption) error {
			if _, ok := obj.(*corev1.Node); ok {
				nodeGets++
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			switch list.(type) {
			case *corev1.NodeList, *resourceapi.ResourceSliceList:
				return fmt.Errorf("unexpected inventory LIST for routability: %T", list)
			case *resourcev1alpha1.ComputeDomainList:
				return fmt.Errorf("lifecycle routability check must not reconstruct global channel ownership")
			}
			return reader.List(ctx, list, opts...)
		},
	})
	if err := reconciler.reconcileUnroutableChannelClaims(context.Background(), domain); err != nil {
		t.Fatal(err)
	}
	if nodeGets != 1 {
		t.Fatalf("Node GETs = %d, want one for two Claims in the same pool", nodeGets)
	}
}

func TestReconcileCliqueDoesNotRefreshBoundClaimStatus(t *testing.T) {
	for _, outdated := range []bool{false, true} {
		t.Run(fmt.Sprintf("outdatedCondition=%t", outdated), func(t *testing.T) {
			domain := testSchedulingDomain("domain-a")
			acceptSchedulingDomain(domain)
			domain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
				DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1",
			}}
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
			slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
			claim := testAllocatedChannelClaim(domain, "claim-a", node.Name, nil)
			claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{{
				Driver: constants.PPUDriverName, Pool: node.Name, Device: constants.ChannelDeviceName,
				ShareID: allocationStatusShareID(claim.Status.Allocation.Devices.Results[0].ShareID),
				Conditions: []metav1.Condition{{
					Type: constants.ChannelBoundCondition, Status: metav1.ConditionTrue,
					ObservedGeneration: claim.Generation, Reason: reasonChannelBound,
					Message: "actual channel \"1\" is bound in clique \"clique-a\"",
				}},
			}}
			if outdated {
				claim.Status.Devices[0].Conditions[0].Reason = "OutdatedReason"
			}
			reconciler := testChannelReconciler(t, domain, claim, &node, &slice)
			base := reconciler.Client.(ctrlclient.WithWatch)
			gets, patches := 0, 0
			reconciler.APIReader = interceptor.NewClient(base, interceptor.Funcs{
				Get: func(ctx context.Context, reader ctrlclient.WithWatch, key ctrlclient.ObjectKey, object ctrlclient.Object, opts ...ctrlclient.GetOption) error {
					if _, ok := object.(*resourceapi.ResourceClaim); ok {
						gets++
					}
					return reader.Get(ctx, key, object, opts...)
				},
			})
			reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, writer ctrlclient.Client, subresource string, object ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
					if _, ok := object.(*resourceapi.ResourceClaim); ok {
						patches++
					}
					return writer.SubResource(subresource).Patch(ctx, object, patch, opts...)
				},
			})
			if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{constants.PPUDriverName, "clique-a"}); err != nil {
				t.Fatal(err)
			}
			if gets != 0 || patches != 0 {
				t.Fatalf("Claim Get/Patch = %d/%d, want 0/0 for terminal Bound allocation", gets, patches)
			}
			var current resourceapi.ResourceClaim
			if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(current.Status.Devices, claim.Status.Devices) {
				t.Fatalf("terminal device status changed: %#v", current.Status.Devices)
			}
		})
	}
}

func TestClaimStatusConflictRefreshesAllocationBeforeRetry(t *testing.T) {
	domain := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(domain)
	domain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1",
	}}
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	claim := testAllocatedChannelClaim(domain, "claim-a", node.Name, nil)
	reconciler := testChannelReconciler(t, domain, claim, &node, &slice)
	base := reconciler.Client.(ctrlclient.WithWatch)
	gets, patches := 0, 0
	changedAllocation := false
	newShareID := types.UID("new-allocation")
	reconciler.APIReader = interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, reader ctrlclient.WithWatch, key ctrlclient.ObjectKey, object ctrlclient.Object, opts ...ctrlclient.GetOption) error {
			if _, ok := object.(*resourceapi.ResourceClaim); ok {
				gets++
			}
			return reader.Get(ctx, key, object, opts...)
		},
		List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			if err := reader.List(ctx, list, opts...); err != nil {
				return err
			}
			if _, ok := list.(*resourceapi.ResourceClaimList); ok && !changedAllocation {
				changedAllocation = true
				var current resourceapi.ResourceClaim
				if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
					return err
				}
				current.Status.Allocation.Devices.Results[0].ShareID = &newShareID
				return base.Status().Update(ctx, &current)
			}
			return nil
		},
	})
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, writer ctrlclient.Client, subresource string, object ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
			if _, ok := object.(*resourceapi.ResourceClaim); ok {
				patches++
			}
			return writer.SubResource(subresource).Patch(ctx, object, patch, opts...)
		},
	})
	if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{constants.PPUDriverName, "clique-a"}); err != nil {
		t.Fatal(err)
	}
	if gets != 1 || patches != 1 {
		t.Fatalf("Claim Get/Patch = %d/%d, want one conflicted Patch then one refresh", gets, patches)
	}
	var current resourceapi.ResourceClaim
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
		t.Fatal(err)
	}
	if len(current.Status.Devices) != 0 || *current.Status.Allocation.Devices.Results[0].ShareID != newShareID {
		t.Fatalf("status retry changed the replacement allocation: %#v", current.Status)
	}
}

type recordedClaimTransition struct {
	state  string
	reason string
}

type recordingObserver struct {
	claimTransitions []recordedClaimTransition
	rejections       []string
	releases         int
}

func (o *recordingObserver) DomainRejected(_ *resourcev1alpha1.ComputeDomain, reason, _ string) {
	o.rejections = append(o.rejections, reason)
}

func (o *recordingObserver) ClaimTransition(
	_ *resourceapi.ResourceClaim,
	_ *resourcev1alpha1.ComputeDomain,
	outcome observability.ClaimOutcome,
) {
	o.claimTransitions = append(o.claimTransitions, recordedClaimTransition{
		state:  outcome.State,
		reason: outcome.Reason,
	})
}

func (o *recordingObserver) BindingReleased(*resourcev1alpha1.ComputeDomain, observability.ChannelRef) {
	o.releases++
}

func TestCliqueAndLifecycleControllersReportPersistedClaimStateOnce(t *testing.T) {
	tests := []struct {
		name       string
		prepare    func(*resourcev1alpha1.ComputeDomain, *resourceapi.ResourceClaim) []ctrlclient.Object
		lifecycle  bool
		wantState  string
		wantReason string
	}{
		{
			name: "bound",
			prepare: func(_ *resourcev1alpha1.ComputeDomain, _ *resourceapi.ResourceClaim) []ctrlclient.Object {
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
				slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
				return []ctrlclient.Object{&node, &slice}
			},
			wantState: observability.StateBound, wantReason: observability.ReasonNone,
		},
		{
			name: "incomplete inventory",
			prepare: func(_ *resourcev1alpha1.ComputeDomain, _ *resourceapi.ResourceClaim) []ctrlclient.Object {
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
				slice := testChannelSlice("worker-a-a", constants.PPUDriverName, "worker-a", 2, 2, testAbstractChannelDevice(1))
				return []ctrlclient.Object{&node, &slice}
			},
			wantState: observability.StateFailed, wantReason: observability.ReasonInvalidAllocation,
		},
		{
			name: "Node exists before ResourceSlices appear",
			prepare: func(_ *resourcev1alpha1.ComputeDomain, _ *resourceapi.ResourceClaim) []ctrlclient.Object {
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
				return []ctrlclient.Object{&node}
			},
			wantState: observability.StateFailed, wantReason: observability.ReasonInvalidAllocation,
		},
		{
			name: "invalid allocation",
			prepare: func(_ *resourcev1alpha1.ComputeDomain, claim *resourceapi.ResourceClaim) []ctrlclient.Object {
				claim.Status.Allocation.Devices.Results[0].ShareID = nil
				return nil
			},
			wantState: observability.StateFailed, wantReason: observability.ReasonInvalidAllocation,
			lifecycle: true,
		},
		{
			name: "capacity exhausted",
			prepare: func(_ *resourcev1alpha1.ComputeDomain, _ *resourceapi.ResourceClaim) []ctrlclient.Object {
				other := testSchedulingDomain("other")
				other.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
					DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1",
				}}
				otherClaim := testAllocatedChannelClaim(other, "other-claim", "worker-a", nil)
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
				slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
				return []ctrlclient.Object{other, otherClaim, &node, &slice}
			},
			wantState: observability.StateFailed, wantReason: observability.ReasonNoAvailableChannel,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			acceptSchedulingDomain(cd)
			claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
			objects := []ctrlclient.Object{cd, claim}
			objects = append(objects, test.prepare(cd, claim)...)
			reconciler := testChannelReconciler(t, objects...)
			observer := &recordingObserver{}
			reconciler.Observer = observer

			for range 2 {
				var err error
				if test.lifecycle {
					err = reconciler.reconcileUnroutableChannelClaims(context.Background(), cd)
				} else {
					_, err = reconciler.reconcileClique(context.Background(), cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if len(observer.claimTransitions) != 1 {
				t.Fatalf("transitions = %#v, want exactly one persisted change", observer.claimTransitions)
			}
			got := observer.claimTransitions[0]
			if got.state != test.wantState || got.reason != test.wantReason {
				t.Fatalf("transition = %#v, want state=%s reason=%s", got, test.wantState, test.wantReason)
			}
		})
	}
}

func TestReconcileCliquePreservesBoundConditionAfterGenerationChange(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice(
		"worker-a",
		constants.PPUDriverName,
		"worker-a",
		1,
		1,
		testAbstractChannelDevice(1),
	)
	reconciler := testChannelReconciler(t, cd, claim, &node, &slice)
	observer := &recordingObserver{}
	reconciler.Observer = observer

	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	var current resourceapi.ResourceClaim
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
		t.Fatal(err)
	}
	boundCondition := *meta.FindStatusCondition(current.Status.Devices[0].Conditions, constants.ChannelBoundCondition)
	current.Generation = 2
	if err := reconciler.Update(context.Background(), &current); err != nil {
		t.Fatal(err)
	}

	if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	if len(observer.claimTransitions) != 1 {
		t.Fatalf("transitions = %#v, want no Event for ObservedGeneration-only change", observer.claimTransitions)
	}
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(current.Status.Devices[0].Conditions, constants.ChannelBoundCondition)
	if condition == nil || !reflect.DeepEqual(*condition, boundCondition) {
		t.Fatalf("bound condition = %#v, want original terminal condition %#v", condition, boundCondition)
	}
}

func TestClaimStatusPreservesTerminalAllocation(t *testing.T) {
	for _, terminalState := range []channelTargetState{channelTargetBound, channelTargetFailed} {
		for _, conflictRetry := range []bool{false, true} {
			t.Run(fmt.Sprintf("terminal=%s/conflictRetry=%t", terminalState, conflictRetry), func(t *testing.T) {
				ctx := context.Background()
				domain := testSchedulingDomain("domain-a")
				claim := testAllocatedChannelClaim(domain, "claim-a", "worker-a", nil)
				target := &channelTarget{
					Claim: claim.DeepCopy(), Allocation: claim.Status.Allocation.Devices.Results[0],
					State: channelTargetBound, Reason: reasonChannelBound, Message: "stale binding result",
					Channel: &channelKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1"},
				}
				if terminalState == channelTargetBound {
					target.setResult(channelTargetFailed, reasonInvalidAllocation, "stale inventory failure")
				}
				reconciler := testChannelReconciler(t, domain, claim)
				base := reconciler.Client.(ctrlclient.WithWatch)
				var want resourceapi.ResourceClaimStatus
				persistTerminal := func() {
					t.Helper()
					var current resourceapi.ResourceClaim
					if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
						t.Fatal(err)
					}
					bound := metav1.ConditionFalse
					if terminalState == channelTargetBound {
						bound = metav1.ConditionTrue
					}
					status := resourceapi.AllocatedDeviceStatus{
						Driver: target.Allocation.Driver, Pool: target.Allocation.Pool, Device: target.Allocation.Device,
						ShareID:    allocationStatusShareID(target.Allocation.ShareID),
						Conditions: []metav1.Condition{{Type: constants.ChannelBoundCondition, Status: bound, Reason: "PersistedResult", Message: "terminal result from the other controller"}},
					}
					if terminalState == channelTargetBound {
						status.Data = &runtime.RawExtension{Raw: []byte(`{"channelID":"2","computeDomainUID":"domain-a-uid"}`)}
					} else {
						status.Conditions = append(status.Conditions, metav1.Condition{Type: constants.ChannelBindingFailedCondition, Status: metav1.ConditionTrue, Reason: reasonInvalidAllocation})
					}
					current.Status.Devices = []resourceapi.AllocatedDeviceStatus{status}
					if err := base.Status().Update(ctx, &current); err != nil {
						t.Fatal(err)
					}
					want = *current.Status.DeepCopy()
				}
				patches := 0
				reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
					SubResourcePatch: func(ctx context.Context, writer ctrlclient.Client, subresource string, object ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
						patches++
						if conflictRetry && patches == 1 {
							persistTerminal()
							return apierrors.NewConflict(resourceapi.SchemeGroupVersion.WithResource("resourceclaims").GroupResource(), claim.Name, fmt.Errorf("another controller persisted a terminal result"))
						}
						return writer.SubResource(subresource).Patch(ctx, object, patch, opts...)
					},
				})
				if !conflictRetry {
					persistTerminal()
				}
				var snapshot *resourceapi.ResourceClaim
				if conflictRetry {
					snapshot = claim.DeepCopy()
				}
				persisted, err := reconciler.patchClaimDeviceStatusWithRetry(ctx, domain, target, snapshot)
				if err != nil {
					t.Fatal(err)
				}
				if persisted != nil {
					t.Fatalf("stale target reported a new transition: %#v", persisted)
				}
				var current resourceapi.ResourceClaim
				if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(current.Status, want) {
					t.Fatalf("stale target changed terminal status: got %#v, want %#v", current.Status, want)
				}
				wantPatches := 0
				if conflictRetry {
					wantPatches = 1
				}
				if patches != wantPatches {
					t.Fatalf("status patches = %d, want %d", patches, wantPatches)
				}
			})
		}
	}
}
