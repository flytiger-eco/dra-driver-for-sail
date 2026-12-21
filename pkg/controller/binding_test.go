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
	"fmt"
	"strconv"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
)

func TestReleaseUnusedBindingForCliqueUsesPerCliqueReferencePresence(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{
		{DriverName: constants.PPUDriverName, CliqueID: "clique-b", ChannelID: "2"},
		{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1"},
	}
	references := bindingReferenceView{referencedCliques: map[cliqueKey]struct{}{
		{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}: {},
	}}

	decision := planBinding(cd, cliqueKey{
		DriverName: constants.PPUDriverName, CliqueID: "clique-b",
	}, nil, references, false)
	if decision.action != releaseBinding || decision.channel.ChannelID != "2" {
		t.Fatalf("release decision = %+v, want only channel 2", decision)
	}
	decision.apply(cd)
	if len(cd.Status.Bindings) != 1 || cd.Status.Bindings[0].CliqueID != "clique-a" {
		t.Fatalf("retained bindings = %#v, want clique-a only", cd.Status.Bindings)
	}
}

func TestBuildBindingReferencesRecordsCliquePresence(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice(
		"worker-a",
		constants.PPUDriverName,
		"worker-a",
		1,
		1,
		testAbstractChannelDevice(2),
	)
	inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel)
	cd := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	references := buildBindingReferences([]resourceapi.ResourceClaim{*claim}, inventory)
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if _, exists := references.referencedCliques[key]; !exists {
		t.Fatalf("referenced cliques = %#v, want %v present", references.referencedCliques, key)
	}
}

func TestBuildBindingReferencesIncludesTerminatingResourceClaim(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice(
		"worker-a",
		constants.PPUDriverName,
		"worker-a",
		1,
		1,
		testAbstractChannelDevice(2),
	)
	inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel)
	cd := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	now := metav1.Now()
	claim.DeletionTimestamp = &now

	references := buildBindingReferences([]resourceapi.ResourceClaim{*claim}, inventory)
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if _, exists := references.referencedCliques[key]; !exists {
		t.Fatalf("referenced cliques = %#v, want terminating claim clique %v present until the object disappears", references.referencedCliques, key)
	}
}

func TestBuildBindingReferencesTreatsUnallocatedClaimAsUncertain(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	claim.Status.Allocation = nil

	references := buildBindingReferences([]resourceapi.ResourceClaim{*claim}, &nodeInventory{})
	if !references.hasUnresolvedClaims {
		t.Fatal("unallocated associated ResourceClaim did not block binding release")
	}
}

func TestBuildBindingReferencesRetainsBindingForInvalidLiveAllocation(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1",
	}}
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	claim.Status.Allocation.Devices.Results[0].Driver = "other.example.com"
	references := buildBindingReferences([]resourceapi.ResourceClaim{*claim}, &nodeInventory{})
	decision := planBinding(cd, cliqueKey{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a",
	}, nil, references, false)
	if decision.action != waitForReferences || len(cd.Status.Bindings) != 1 {
		t.Fatalf("invalid live allocation decision = %+v, bindings=%#v; want fail-closed retention", decision, cd.Status.Bindings)
	}
}

func TestBuildBindingReferencesRetainsBindingForUnresolvedNodeClique(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
	}}
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	slice := testChannelSlice("slice-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	inventory := buildNodeInventory(
		[]resourceapi.ResourceSlice{slice},
		nil,
		constants.DefaultCliqueLabel,
	)

	for _, test := range []struct {
		name      string
		inventory *nodeInventory
	}{
		{name: "missing Node", inventory: inventory},
		{
			name: "Node without clique label",
			inventory: buildNodeInventory(
				[]resourceapi.ResourceSlice{slice},
				[]corev1.Node{{ObjectMeta: metav1.ObjectMeta{Name: "worker-a"}}},
				constants.DefaultCliqueLabel,
			),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			references := buildBindingReferences([]resourceapi.ResourceClaim{*claim}, test.inventory)
			decision := planBinding(cd, key, nil, references, false)
			if decision.action != waitForReferences || len(cd.Status.Bindings) != 1 {
				t.Fatalf("unresolved Node clique decision = %+v, bindings=%#v; want fail-closed retention", decision, cd.Status.Bindings)
			}
			if !references.hasUnresolvedClaims {
				t.Fatalf("references = %#v, want unresolved Node clique to block release", references)
			}
		})
	}
}

func TestBuildBindingReferencesUsesNodeCliqueWhenCapacityIsInvalid(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	firstKey := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	secondKey := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-b"}
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{
		{DriverName: firstKey.DriverName, CliqueID: firstKey.CliqueID, ChannelID: "1"},
		{DriverName: secondKey.DriverName, CliqueID: secondKey.CliqueID, ChannelID: "2"},
	}
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, firstKey.CliqueID)
	invalidSlice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1)
	inventory := buildNodeInventory(
		[]resourceapi.ResourceSlice{invalidSlice},
		[]corev1.Node{node},
		constants.DefaultCliqueLabel,
	)

	references := buildBindingReferences([]resourceapi.ResourceClaim{*claim}, inventory)
	if _, referenced := references.referencedCliques[firstKey]; !referenced {
		t.Fatalf("referenced cliques = %#v, want %v for the labeled Node despite invalid capacity", references.referencedCliques, firstKey)
	}
	decision := planBinding(cd, secondKey, nil, references, false)
	if decision.action != releaseBinding || decision.channel.ChannelID != "2" {
		t.Fatalf("unrelated binding decision = %+v, want channel 2 released", decision)
	}
}

func TestBindingReleaseRetainsUnresolvedClaims(t *testing.T) {
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	domain := testSchedulingDomain("domain-a")
	domain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
	}}
	for _, test := range []struct {
		name       string
		references bindingReferenceView
		want       bool
	}{
		{name: "unreferenced", references: bindingReferenceView{referencedCliques: map[cliqueKey]struct{}{}}},
		{name: "still referenced", references: bindingReferenceView{referencedCliques: map[cliqueKey]struct{}{key: {}}, hasUnresolvedClaims: true}},
		{name: "unresolved claim", references: bindingReferenceView{referencedCliques: map[cliqueKey]struct{}{}, hasUnresolvedClaims: true}, want: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := planBinding(domain, key, nil, test.references, false).action == waitForReferences; got != test.want {
				t.Fatalf("bindingReleaseIsUncertain() = %t, want %t", got, test.want)
			}
		})
	}
}

func TestChannelAssumptionsRemainUntilDurableBindingIsObserved(t *testing.T) {
	domainUID := types.UID("domain-a-uid")
	channel := channelKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
		ChannelID:  "1",
	}
	assumptions := &channelAssumptions{}

	if err := assumptions.record(domainUID, channel, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}
	clique := cliqueKey{DriverName: channel.DriverName, CliqueID: channel.CliqueID}
	assumptions.observe(clique, []resourcev1alpha1.ComputeDomain{{
		ObjectMeta: metav1.ObjectMeta{UID: domainUID},
	}})

	staleView := buildChannelView(&nodeInventory{}, nil, assumptions.snapshot(clique), clique)
	if owner := staleView.owners[channel]; owner != domainUID {
		t.Fatalf("owner before informer confirmation = %q, want %q", owner, domainUID)
	}
	domainClique := assumedBindingKey{
		DomainUID: domainUID,
		Clique:    cliqueKey{DriverName: channel.DriverName, CliqueID: channel.CliqueID},
	}
	assumed, found := staleView.assumedBindings[domainClique]
	if !found || assumed.Channel != channel || assumed.Phase != assumedBindingCommitted {
		t.Fatalf("committed assumption = %#v, %t, want channel retained", assumed, found)
	}

	assumptions.observe(clique, []resourcev1alpha1.ComputeDomain{{
		ObjectMeta: metav1.ObjectMeta{UID: domainUID},
		Status: resourcev1alpha1.ComputeDomainStatus{
			Bindings: []resourcev1alpha1.ComputeDomainBinding{{
				DriverName: channel.DriverName,
				CliqueID:   channel.CliqueID,
				ChannelID:  channel.ChannelID,
			}},
		},
	}})

	observedView := buildChannelView(&nodeInventory{}, nil, assumptions.snapshot(clique), clique)
	if _, found := observedView.owners[channel]; found {
		t.Fatalf("assumed owner remained after informer confirmation: %#v", observedView.owners)
	}
	if _, found := observedView.assumedBindings[domainClique]; found {
		t.Fatal("assumed binding remained after informer confirmation")
	}
}

func TestChannelAssumptionsRejectDifferentOwner(t *testing.T) {
	channel := channelKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
		ChannelID:  "1",
	}
	assumptions := &channelAssumptions{}
	if err := assumptions.record(types.UID("domain-a-uid"), channel, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}
	if err := assumptions.record(types.UID("domain-b-uid"), channel, assumedBindingCommitted); err == nil {
		t.Fatal("second owner assumed an already reserved channel")
	}
	differentChannel := channel
	differentChannel.ChannelID = "2"
	if err := assumptions.record(types.UID("domain-a-uid"), differentChannel, assumedBindingCommitted); err == nil {
		t.Fatal("one domain assumed two channels in the same clique")
	}
}

func TestCommittedAssumptionIsNotDowngradedByAmbiguousRetry(t *testing.T) {
	domainUID := types.UID("domain-a-uid")
	channel := channelKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
		ChannelID:  "1",
	}
	assumptions := &channelAssumptions{}
	if err := assumptions.record(domainUID, channel, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}
	if err := assumptions.record(domainUID, channel, assumedBindingAmbiguous); err != nil {
		t.Fatal(err)
	}
	phase, found := assumptions.phase(domainUID, channel)
	if !found || phase != assumedBindingCommitted {
		t.Fatalf("assumption phase = %v, %t, want Committed", phase, found)
	}
}

func TestChannelAssumptionsSnapshotPreservesSameOwner(t *testing.T) {
	domainUID := types.UID("domain-a-uid")
	channel := channelKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
		ChannelID:  "1",
	}
	assumptions := &channelAssumptions{}
	if err := assumptions.record(domainUID, channel, assumedBindingAmbiguous); err != nil {
		t.Fatal(err)
	}
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	view := buildChannelView(&nodeInventory{}, []resourcev1alpha1.ComputeDomain{{
		ObjectMeta: metav1.ObjectMeta{UID: domainUID},
		Status: resourcev1alpha1.ComputeDomainStatus{Bindings: []resourcev1alpha1.ComputeDomainBinding{{
			DriverName: channel.DriverName,
			CliqueID:   channel.CliqueID,
			ChannelID:  channel.ChannelID,
		}}},
	}}, assumptions.snapshot(clique), clique)

	if owner := view.owners[channel]; owner != domainUID {
		t.Fatalf("channel owner = %q, want %q", owner, domainUID)
	}
}

func TestChannelAssumptionsForgetOnlyFinalizedDomain(t *testing.T) {
	firstUID := types.UID("domain-a-uid")
	secondUID := types.UID("domain-b-uid")
	first := channelKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
		ChannelID:  "1",
	}
	second := channelKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
		ChannelID:  "2",
	}
	assumptions := &channelAssumptions{}
	if err := assumptions.record(firstUID, first, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}
	if err := assumptions.record(secondUID, second, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}

	assumptions.forgetDomain(firstUID)
	clique := cliqueKey{DriverName: first.DriverName, CliqueID: first.CliqueID}
	view := buildChannelView(&nodeInventory{}, nil, assumptions.snapshot(clique), clique)
	if _, found := view.owners[first]; found {
		t.Fatal("finalized domain assumption remained")
	}
	if owner := view.owners[second]; owner != secondUID {
		t.Fatalf("unrelated assumption owner = %q, want %q", owner, secondUID)
	}
}

func TestChannelRetentionAfterNodeRemoval(t *testing.T) {
	// This is a controller-level fixture, not an end-to-end Node deletion
	// acceptance test. It models the converged state after the deleted Node's
	// workloads and their claims have released bindings 25 through 32.
	nodes, resourceSlices := testChannelRack(8, 8)
	nodes = append(nodes[:3], nodes[4:]...)
	resourceSlices = append(resourceSlices[:3], resourceSlices[4:]...)

	var retained *resourcev1alpha1.ComputeDomain
	domains := make([]resourcev1alpha1.ComputeDomain, 0, 56)
	for channelID := 1; channelID <= 64; channelID++ {
		if channelID >= 25 && channelID <= 32 {
			continue
		}
		domain := testSchedulingDomain(fmt.Sprintf("domain-%d", channelID))
		domain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
			DriverName: constants.PPUDriverName,
			CliqueID:   "clique-a",
			ChannelID:  strconv.Itoa(channelID),
		}}
		if channelID == 64 {
			retained = domain
		}
		domains = append(domains, *domain)
	}

	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	inventory := buildNodeInventory(resourceSlices, nodes, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, domains, nil, clique)
	if got := view.inventory.cliqueCapacities[clique]; got != 56 {
		t.Fatalf("capacity after Node removal = %d, want 56", got)
	}
	if got := len(view.owners); got != 56 {
		t.Fatalf("retained binding count after claim cleanup = %d, want 56", got)
	}

	t.Run("retained high channel reuses binding at capacity", func(t *testing.T) {
		decision := planBinding(retained, clique, view, bindingReferenceView{}, true)
		if decision.action != keepBinding {
			t.Fatalf("retained binding decision=%+v, want no new binding", decision)
		}
	})

	t.Run("new binding waits for capacity then uses lowest hole", func(t *testing.T) {
		newDomain := testSchedulingDomain("new-domain")
		decision := planBinding(newDomain, clique, view, bindingReferenceView{}, true)
		if decision.action != keepBinding || len(newDomain.Status.Bindings) != 0 {
			t.Fatalf("new binding at capacity decision=%+v bindings=%#v, want no allocation", decision, newDomain.Status.Bindings)
		}

		// After channel 50 is released, there are 55 retained bindings. The
		// next binding may be created and must select the lowest free ID, 25.
		releasedDomains := make([]resourcev1alpha1.ComputeDomain, 0, len(domains)-1)
		for _, domain := range domains {
			if domain.UID != "domain-50-uid" {
				releasedDomains = append(releasedDomains, domain)
			}
		}
		releasedViewInventory := buildNodeInventory(resourceSlices, nodes, constants.DefaultCliqueLabel)
		releasedView := buildChannelView(releasedViewInventory, releasedDomains, nil, clique)
		if got := len(releasedView.owners); got != 55 {
			t.Fatalf("binding count after releasing channel 50 = %d, want 55", got)
		}
		newDomain = testSchedulingDomain("new-domain-after-release")
		decision = planBinding(newDomain, clique, releasedView, bindingReferenceView{}, true)
		if decision.action != allocateBinding || decision.channel.ChannelID != "25" {
			t.Fatalf("decision = %+v, want channel 25", decision)
		}
		if len(newDomain.Status.Bindings) != 0 || len(releasedView.owners) != 55 {
			t.Fatal("selecting a candidate changed ownership before commit")
		}
	})
}

func TestReconcileCliqueRetainsHighChannelBindingsUntilRemovedNodeClaimsAreGone(t *testing.T) {
	ctx := context.Background()
	sourceClique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}

	// This fake-client test models controller inputs after source worker-3 was
	// removed. Its stale ResourceSlice remains, but the Node no longer exists,
	// so it must not contribute capacity or make the controller treat the pool
	// as usable. It is intentionally not a Kubernetes scheduler or Node-delete
	// end-to-end test.
	sourceNodes, sourceSlices := testChannelRack(8, 8)
	sourceNodes = append(sourceNodes[:3], sourceNodes[4:]...)
	targetNode := testChannelNode("target-worker", constants.DefaultCliqueLabel, "clique-b")
	targetSlice := testChannelSlice(
		"target-worker", constants.PPUDriverName, "target-worker", 1, 1, testAbstractChannelDevice(8),
	)

	domains := make(map[int]*resourcev1alpha1.ComputeDomain, 64)
	oldClaims := make(map[int]*resourceapi.ResourceClaim, 64)
	objects := make([]ctrlclient.Object, 0, 64*2+len(sourceNodes)+len(sourceSlices)+2)
	for channelID := 1; channelID <= 64; channelID++ {
		domain := testSchedulingDomain(fmt.Sprintf("domain-%d", channelID))
		acceptSchedulingDomain(domain)
		domain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
			DriverName: constants.PPUDriverName,
			CliqueID:   sourceClique.CliqueID,
			ChannelID:  strconv.Itoa(channelID),
		}}
		claim := testAllocatedChannelClaim(
			domain,
			fmt.Sprintf("claim-%d", channelID),
			fmt.Sprintf("worker-%d", (channelID-1)/8),
			nil,
		)
		domains[channelID], oldClaims[channelID] = domain, claim
		objects = append(objects, domain, claim)
	}
	for i := range sourceNodes {
		objects = append(objects, &sourceNodes[i])
	}
	// sourceSlices still contains worker-3's stale inventory.
	for i := range sourceSlices {
		objects = append(objects, &sourceSlices[i])
	}
	objects = append(objects, &targetNode, &targetSlice)
	reconciler := testChannelReconciler(t, objects...)
	view, _, err := reconciler.currentChannelView(ctx, sourceClique)
	if err != nil {
		t.Fatal(err)
	}
	if view.inventory.cliqueCapacities[sourceClique] != 56 {
		t.Fatalf("capacity with deleted Node and stale slice = %d, want 56", view.inventory.cliqueCapacities[sourceClique])
	}

	if _, err := reconciler.reconcileClique(ctx, sourceClique); err != nil {
		t.Fatalf("reconcile source clique while old claims remain: %v", err)
	}
	for channelID := 1; channelID <= 64; channelID++ {
		current := persistedRetentionDomain(t, ctx, reconciler, domains[channelID])
		binding := findBinding(current.Status.Bindings, sourceClique)
		if binding == nil || binding.ChannelID != strconv.Itoa(channelID) {
			t.Fatalf("channel %d binding while its original claim remains = %#v, want source binding unchanged", channelID, current.Status.Bindings)
		}
	}
	for channelID := 57; channelID <= 64; channelID++ {
		assertRetentionBound(t, ctx, reconciler, domains[channelID], oldClaims[channelID], strconv.Itoa(channelID))
	}

	// The deleted Node's old claims disappear before their replacement claims
	// are allocated to a complete pool in a different clique. Thus source
	// reconciliation may release only their source bindings.
	for channelID := 25; channelID <= 32; channelID++ {
		if err := reconciler.Delete(ctx, oldClaims[channelID]); err != nil {
			t.Fatalf("delete old claim for channel %d: %v", channelID, err)
		}
		replacement := testAllocatedChannelClaim(
			domains[channelID],
			fmt.Sprintf("replacement-claim-%d", channelID),
			"target-worker",
			nil,
		)
		if err := reconciler.Create(ctx, replacement); err != nil {
			t.Fatalf("create target replacement claim for channel %d: %v", channelID, err)
		}
	}
	if _, err := reconciler.reconcileClique(ctx, sourceClique); err != nil {
		t.Fatalf("reconcile source clique after old claims are deleted: %v", err)
	}

	sourceBindings := 0
	for channelID := 1; channelID <= 64; channelID++ {
		current := persistedRetentionDomain(t, ctx, reconciler, domains[channelID])
		binding := findBinding(current.Status.Bindings, sourceClique)
		for _, item := range current.Status.Bindings {
			if item.DriverName == sourceClique.DriverName && item.CliqueID == sourceClique.CliqueID {
				sourceBindings++
			}
		}
		if channelID >= 25 && channelID <= 32 {
			if binding != nil {
				t.Fatalf("migrated channel %d retained source binding %#v", channelID, binding)
			}
			continue
		}
		if binding == nil || binding.ChannelID != strconv.Itoa(channelID) {
			t.Fatalf("retained channel %d binding = %#v, want source channel %d", channelID, binding, channelID)
		}
	}
	if sourceBindings != 56 {
		t.Fatalf("retained source binding count = %d, want 56", sourceBindings)
	}
	for channelID := 57; channelID <= 64; channelID++ {
		assertRetentionBound(t, ctx, reconciler, domains[channelID], oldClaims[channelID], strconv.Itoa(channelID))
	}
}

func persistedRetentionDomain(
	t *testing.T,
	ctx context.Context,
	reconciler *ComputeDomainReconciler,
	domain *resourcev1alpha1.ComputeDomain,
) *resourcev1alpha1.ComputeDomain {
	t.Helper()
	current := &resourcev1alpha1.ComputeDomain{}
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(domain), current); err != nil {
		t.Fatal(err)
	}
	return current
}

func assertRetentionBound(
	t *testing.T,
	ctx context.Context,
	reconciler *ComputeDomainReconciler,
	domain *resourcev1alpha1.ComputeDomain,
	claim *resourceapi.ResourceClaim,
	wantChannel string,
) {
	t.Helper()
	currentDomain := persistedRetentionDomain(t, ctx, reconciler, domain)
	binding := findBinding(currentDomain.Status.Bindings, cliqueKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
	})
	if binding == nil || binding.ChannelID != wantChannel || currentDomain.UID != domain.UID {
		t.Fatalf("retained domain %s = UID %q bindings %#v, want UID %q channel %s", currentDomain.Name, currentDomain.UID, currentDomain.Status.Bindings, domain.UID, wantChannel)
	}
	currentClaim := &resourceapi.ResourceClaim{}
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), currentClaim); err != nil {
		t.Fatal(err)
	}
	if len(currentClaim.Status.Devices) != 1 {
		t.Fatalf("claim %s statuses = %#v, want one bound status", currentClaim.Name, currentClaim.Status.Devices)
	}
	bound := meta.FindStatusCondition(currentClaim.Status.Devices[0].Conditions, constants.ChannelBoundCondition)
	if bound == nil || bound.Status != metav1.ConditionTrue || bound.Reason != reasonChannelBound {
		t.Fatalf("claim %s channel-bound condition = %#v, want ChannelBound=True", currentClaim.Name, bound)
	}
}

func TestValidateBindingOwnerUniqueness(t *testing.T) {
	binding := func(driver, clique, channel string) resourcev1alpha1.ComputeDomainBinding {
		return resourcev1alpha1.ComputeDomainBinding{
			DriverName: driver,
			CliqueID:   clique,
			ChannelID:  channel,
		}
	}
	domain := func(uid types.UID, bindings ...resourcev1alpha1.ComputeDomainBinding) resourcev1alpha1.ComputeDomain {
		return resourcev1alpha1.ComputeDomain{
			ObjectMeta: metav1.ObjectMeta{UID: uid},
			Status:     resourcev1alpha1.ComputeDomainStatus{Bindings: bindings},
		}
	}

	tests := []struct {
		name    string
		domains []resourcev1alpha1.ComputeDomain
		wantErr bool
	}{
		{
			name: "different domains own the same channel",
			domains: []resourcev1alpha1.ComputeDomain{
				domain("domain-a", binding(constants.PPUDriverName, "clique-a", "1")),
				domain("domain-b", binding(constants.PPUDriverName, "clique-a", "1")),
			},
			wantErr: true,
		},
		{
			name: "same owner may repeat a binding",
			domains: []resourcev1alpha1.ComputeDomain{
				domain(
					"domain-a",
					binding(constants.PPUDriverName, "clique-a", "1"),
					binding(constants.PPUDriverName, "clique-a", "1"),
				),
			},
		},
		{
			name: "different driver clique or channel may coexist",
			domains: []resourcev1alpha1.ComputeDomain{
				domain("domain-a", binding(constants.PPUDriverName, "clique-a", "1")),
				domain("domain-b", binding("other.example.com", "clique-a", "1")),
				domain("domain-c", binding(constants.PPUDriverName, "clique-b", "1")),
				domain("domain-d", binding(constants.PPUDriverName, "clique-a", "2")),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateBindingOwnerUniqueness(tt.domains)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateBindingOwnerUniqueness() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}

// validateBindingOwnerUniqueness verifies the ownership invariant directly
// from persisted bindings. It deliberately does not use channelView because
// the production view retains only the current owner for allocation.
func validateBindingOwnerUniqueness(domains []resourcev1alpha1.ComputeDomain) error {
	owners := make(map[channelKey]types.UID)
	for i := range domains {
		domain := &domains[i]
		for _, binding := range domain.Status.Bindings {
			key := channelKey{
				DriverName: binding.DriverName,
				CliqueID:   binding.CliqueID,
				ChannelID:  binding.ChannelID,
			}
			if owner, found := owners[key]; found && owner != domain.UID {
				return fmt.Errorf("channel %q in driver %q clique %q is owned by both ComputeDomains %q and %q", key.ChannelID, key.DriverName, key.CliqueID, owner, domain.UID)
			}
			owners[key] = domain.UID
		}
	}
	return nil
}
