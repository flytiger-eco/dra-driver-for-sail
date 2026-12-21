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
	"testing"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestDomainsForCliqueClaimNamespace(t *testing.T) {
	for _, test := range []struct {
		name           string
		claimNamespace string
		assumed        bool
		wantCount      int
	}{
		{name: "claim in domain namespace", claimNamespace: "default", wantCount: 1},
		{name: "claim in another namespace", claimNamespace: "other", wantCount: 0},
		{name: "assumed owner with unrelated claim", claimNamespace: "other", assumed: true, wantCount: 1},
		{name: "assumed owner without claims", assumed: true, wantCount: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			domain := testSchedulingDomain("domain-a")
			key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
			slice := testChannelSlice("worker-a", key.DriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
			objects := []ctrlclient.Object{domain, &node, &slice}
			if test.claimNamespace != "" {
				claim := testAllocatedChannelClaim(domain, "claim-a", node.Name, nil)
				claim.Namespace = test.claimNamespace
				objects = append(objects, claim)
			}
			reconciler := testChannelReconciler(t, objects...)
			if test.assumed {
				if err := reconciler.assumedChannels.record(domain.UID, channelKey{
					DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
				}, assumedBindingCommitted); err != nil {
					t.Fatal(err)
				}
			}
			ctx := context.Background()
			view, owners, err := reconciler.currentChannelView(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			domains, err := reconciler.domainsForClique(ctx, key, view, owners)
			if err != nil {
				t.Fatal(err)
			}
			if len(domains) != test.wantCount {
				t.Fatalf("selected domains = %d, want %d: %#v", len(domains), test.wantCount, domains)
			}
			if len(domains) != 0 && domains[0].UID != domain.UID {
				t.Fatalf("selected domain UID = %q, want %q", domains[0].UID, domain.UID)
			}
		})
	}
}

func TestReconcileCliqueSkipsDeletingDomain(t *testing.T) {
	ctx := context.Background()
	cd := testSchedulingDomain("domain-a")
	now := metav1.Now()
	cd.DeletionTimestamp = &now
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
	}}
	reconciler := testChannelReconciler(t, cd)
	base := reconciler.Client.(ctrlclient.WithWatch)
	reconciler.APIReader = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			if _, ok := list.(*resourceapi.ResourceClaimList); ok {
				return apierrors.NewInternalError(apierrors.NewBadRequest("deleting Domain must not read Claims in clique scheduling"))
			}
			return reader.List(ctx, list, opts...)
		},
	})
	if _, err := reconciler.reconcileClique(ctx, key); err != nil {
		t.Fatal(err)
	}
	var retained resourcev1alpha1.ComputeDomain
	if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(cd), &retained); err != nil {
		t.Fatal(err)
	}
	if findBinding(retained.Status.Bindings, key) == nil ||
		!controllerutil.ContainsFinalizer(&retained, constants.ComputeDomainFinalizer) {
		t.Fatalf("clique scheduling changed deleting Domain: %#v", retained)
	}
}

func TestReconcileCliquePreservesDeletingDomainOwnershipFromAuthoritativeRead(t *testing.T) {
	ctx := context.Background()
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	owner := testSchedulingDomain("domain-a")
	owner.CreationTimestamp = metav1.NewTime(time.Unix(1, 0))
	now := metav1.Now()
	owner.DeletionTimestamp = &now
	owner.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
	}}
	candidate := testSchedulingDomain("domain-b")
	candidate.CreationTimestamp = metav1.NewTime(time.Unix(2, 0))
	acceptSchedulingDomain(candidate)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
	slice := testChannelSlice("worker-a", key.DriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
	ownerClaim := testAllocatedChannelClaim(owner, "claim-a", node.Name, nil)
	candidateClaim := testAllocatedChannelClaim(candidate, "claim-b", node.Name, nil)
	reconciler := testChannelReconciler(t, owner, candidate, ownerClaim, candidateClaim, &node, &slice)
	base := reconciler.Client.(ctrlclient.WithWatch)
	// The informer has not observed the owner's binding; APIReader sees it.
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			if err := reader.List(ctx, list, opts...); err != nil {
				return err
			}
			if domains, ok := list.(*resourcev1alpha1.ComputeDomainList); ok {
				for i := range domains.Items {
					if domains.Items[i].UID == owner.UID {
						domains.Items[i].Status.Bindings = nil
					}
				}
			}
			return nil
		},
	})
	if _, err := reconciler.reconcileClique(ctx, key); err != nil {
		t.Fatal(err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(candidate), &current); err != nil {
		t.Fatal(err)
	}
	if len(current.Status.Bindings) != 0 {
		t.Fatalf("allocated channel still owned by deleting Domain: %#v", current.Status.Bindings)
	}
}

func TestReconcileCliqueFailsAllocationForIncompleteGeneration(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	incomplete := testChannelSlice(
		"worker-a-new-0", constants.PPUDriverName, "worker-a", 2, 2, testAbstractChannelDevice(1),
	)
	reconciler := testChannelReconciler(t, cd, claim, &node, &incomplete)

	outcome, err := reconciler.reconcileClique(context.Background(), cliqueKey{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if outcome.NeedsRetry {
		t.Fatal("incomplete highest pool generation requested a controller retry instead of scheduler reallocation")
	}
	var persisted resourceapi.ResourceClaim
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &persisted); err != nil {
		t.Fatal(err)
	}
	if len(persisted.Status.Devices) != 1 {
		t.Fatalf("device statuses = %#v, want one failed status", persisted.Status.Devices)
	}
	failed := meta.FindStatusCondition(persisted.Status.Devices[0].Conditions, constants.ChannelBindingFailedCondition)
	if failed == nil || failed.Status != metav1.ConditionTrue || failed.Reason != reasonInvalidAllocation {
		t.Fatalf("failure condition = %#v, want InvalidAllocation=True", failed)
	}
	var persistedDomain resourcev1alpha1.ComputeDomain
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persistedDomain); err != nil {
		t.Fatal(err)
	}
	if len(persistedDomain.Status.Bindings) != 0 {
		t.Fatalf("bindings = %#v, want none from incomplete inventory", persistedDomain.Status.Bindings)
	}
}

func TestReconcileCliqueBindsClaimRegardlessOfNodeDeployMode(t *testing.T) {
	for _, test := range []struct {
		name      string
		configure func(*corev1.Node)
	}{
		{name: "static", configure: func(node *corev1.Node) { node.Labels[constants.DeployModeLabel] = "static" }},
		{name: "missing mode label", configure: func(node *corev1.Node) { delete(node.Labels, constants.DeployModeLabel) }},
		{name: "unknown mode", configure: func(node *corev1.Node) { node.Labels[constants.DeployModeLabel] = "unknown" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			acceptSchedulingDomain(cd)
			claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
			test.configure(&node)
			slice := testChannelSlice(
				"worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(1),
			)
			reconciler := testChannelReconciler(t, cd, claim, &node, &slice)

			if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{
				DriverName: constants.PPUDriverName, CliqueID: "clique-a",
			}); err != nil {
				t.Fatal(err)
			}
			var persisted resourcev1alpha1.ComputeDomain
			if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persisted); err != nil {
				t.Fatal(err)
			}
			if len(persisted.Status.Bindings) != 1 || persisted.Status.Bindings[0].ChannelID != "1" {
				t.Fatalf("Claim bindings = %#v, want channel 1 regardless of Node deploy mode", persisted.Status.Bindings)
			}
			var persistedClaim resourceapi.ResourceClaim
			if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &persistedClaim); err != nil {
				t.Fatal(err)
			}
			if len(persistedClaim.Status.Devices) != 1 {
				t.Fatalf("Claim device statuses = %#v, want one Bound status", persistedClaim.Status.Devices)
			}
			bound := meta.FindStatusCondition(persistedClaim.Status.Devices[0].Conditions, constants.ChannelBoundCondition)
			if bound == nil || bound.Status != metav1.ConditionTrue {
				t.Fatalf("Claim bound condition = %#v, want True regardless of Node deploy mode", bound)
			}
		})
	}
}

func TestReconcileCliqueKeepsBindingWithoutSliceUntilLastClaimIsGone(t *testing.T) {
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	for _, test := range []struct {
		name         string
		includeClaim bool
		terminating  bool
		wantRetained bool
	}{
		{name: "live Claim", includeClaim: true, wantRetained: true},
		{name: "terminating Claim", includeClaim: true, terminating: true, wantRetained: true},
		{name: "last Claim deleted"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			acceptSchedulingDomain(cd)
			cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
				DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
			}}
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
			objects := []ctrlclient.Object{cd, &node}
			if test.includeClaim {
				claim := testAllocatedChannelClaim(cd, "claim-a", node.Name, nil)
				if test.terminating {
					now := metav1.Now()
					claim.DeletionTimestamp = &now
					claim.Finalizers = []string{"test.finalizer"}
				}
				objects = append(objects, claim)
			}
			reconciler := testChannelReconciler(t, objects...)

			if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
				t.Fatal(err)
			}
			var persisted resourcev1alpha1.ComputeDomain
			if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persisted); err != nil {
				t.Fatal(err)
			}
			binding := findBinding(persisted.Status.Bindings, key)
			if (binding != nil) != test.wantRetained {
				t.Fatalf("binding after %s = %#v, retained=%t, want retained=%t", test.name, binding, binding != nil, test.wantRetained)
			}
		})
	}
}

func TestKnownCliqueWithoutSliceFailsThenRecoversAfterSchedulerReallocation(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	reconciler := testChannelReconciler(t, cd, claim, &node)
	observer := &recordingObserver{}
	reconciler.Observer = observer
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}

	if err := reconciler.reconcileUnroutableChannelClaims(context.Background(), cd); err != nil {
		t.Fatal(err)
	}
	var beforeClique resourceapi.ResourceClaim
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &beforeClique); err != nil {
		t.Fatal(err)
	}
	if len(beforeClique.Status.Devices) != 0 || len(observer.claimTransitions) != 0 {
		t.Fatalf("lifecycle wrote status for a known clique: statuses=%#v transitions=%#v", beforeClique.Status.Devices, observer.claimTransitions)
	}

	outcome, err := reconciler.reconcileClique(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if outcome.NeedsRetry {
		t.Fatal("known clique without a ResourceSlice requested a controller retry instead of scheduler reallocation")
	}
	var failed resourceapi.ResourceClaim
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &failed); err != nil {
		t.Fatal(err)
	}
	failure := meta.FindStatusCondition(failed.Status.Devices[0].Conditions, constants.ChannelBindingFailedCondition)
	if failure == nil || failure.Status != metav1.ConditionTrue || failure.Reason != reasonInvalidAllocation {
		t.Fatalf("missing Slice failure condition = %#v, want InvalidAllocation=True", failure)
	}
	if len(observer.claimTransitions) != 1 {
		t.Fatalf("failure transitions = %#v, want exactly one clique-owned transition", observer.claimTransitions)
	}

	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
	if err := reconciler.Create(context.Background(), &slice); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &failed); err != nil {
		t.Fatal(err)
	}
	if meta.IsStatusConditionTrue(failed.Status.Devices[0].Conditions, constants.ChannelBoundCondition) {
		t.Fatal("resource recovery rebound a failed allocation before scheduler reallocation")
	}
	if len(observer.claimTransitions) != 1 {
		t.Fatalf("resource recovery changed the failed allocation: %#v", observer.claimTransitions)
	}

	newShareID := types.UID("claim-a-reallocated-share")
	reallocated := failed.DeepCopy()
	reallocated.Status.Allocation.Devices.Results[0].ShareID = &newShareID
	reallocated.Status.Devices = nil
	if err := reconciler.Status().Update(context.Background(), reallocated); err != nil {
		t.Fatal(err)
	}

	if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	var recovered resourceapi.ResourceClaim
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &recovered); err != nil {
		t.Fatal(err)
	}
	bound := meta.FindStatusCondition(recovered.Status.Devices[0].Conditions, constants.ChannelBoundCondition)
	if bound == nil || bound.Status != metav1.ConditionTrue {
		t.Fatalf("recovered bound condition = %#v, want True", bound)
	}
	if len(observer.claimTransitions) != 2 {
		t.Fatalf("transitions after slice recovery = %#v, want failure then bound", observer.claimTransitions)
	}
}

func TestReconcileCliqueConvergedStateDoesNotRequestTargetedRetry(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	reconciler := testChannelReconciler(t, cd, claim, &node, &slice)

	outcome, err := reconciler.reconcileClique(context.Background(), cliqueKey{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if outcome.NeedsRetry {
		t.Fatal("converged clique requested a targeted retry")
	}
}

func TestReconcileCliqueRetriesAmbiguousAssumptionWithoutDurableDomain(t *testing.T) {
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	reconciler := testChannelReconciler(t)
	if err := reconciler.assumedChannels.record("missing-domain-uid", channelKey{
		DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
	}, assumedBindingAmbiguous); err != nil {
		t.Fatal(err)
	}

	outcome, err := reconciler.reconcileClique(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if !outcome.NeedsRetry {
		t.Fatal("ambiguous clique assumption without a durable binding was abandoned")
	}
}

func TestReconcileCliqueDoesNotAllocateIneligibleDomain(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*resourcev1alpha1.ComputeDomain)
	}{
		{name: "unaccepted", mutate: func(*resourcev1alpha1.ComputeDomain) {}},
		{name: "deleting", mutate: func(cd *resourcev1alpha1.ComputeDomain) {
			acceptSchedulingDomain(cd)
			now := metav1.Now()
			cd.DeletionTimestamp = &now
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			test.mutate(cd)
			claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
			slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
			reconciler := testChannelReconciler(t, cd, claim, &node, &slice)

			if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{
				DriverName: constants.PPUDriverName, CliqueID: "clique-a",
			}); err != nil {
				t.Fatal(err)
			}
			var persisted resourcev1alpha1.ComputeDomain
			if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persisted); err != nil {
				t.Fatal(err)
			}
			if len(persisted.Status.Bindings) != 0 {
				t.Fatalf("bindings = %#v, want no allocation for ineligible domain", persisted.Status.Bindings)
			}
		})
	}
	t.Run("terminating namespace", func(t *testing.T) {
		cd := testSchedulingDomain("domain-a")
		acceptSchedulingDomain(cd)
		claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
		node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
		slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
		now := metav1.Now()
		namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cd.Namespace, DeletionTimestamp: &now, Finalizers: []string{"kubernetes"}}}
		reconciler := testChannelReconciler(t, cd, claim, &node, &slice, namespace)
		if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{
			DriverName: constants.PPUDriverName, CliqueID: "clique-a",
		}); err != nil {
			t.Fatal(err)
		}
		var persisted resourcev1alpha1.ComputeDomain
		if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persisted); err != nil {
			t.Fatal(err)
		}
		if len(persisted.Status.Bindings) != 0 {
			t.Fatalf("bindings = %#v, want no allocation in terminating namespace", persisted.Status.Bindings)
		}
	})
}

func TestReconcileCliqueSkipsUnacceptedDomain(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	reconciler := testChannelReconciler(t, cd, claim, &node)
	base := reconciler.Client.(ctrlclient.WithWatch)
	reconciler.APIReader = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			if _, ok := list.(*resourceapi.ResourceClaimList); ok {
				return fmt.Errorf("unaccepted Domain must skip allocation and Claim reads")
			}
			return reader.List(ctx, list, opts...)
		},
	})
	if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}); err != nil {
		t.Fatal(err)
	}
}

func TestReconcileCliqueAllocatesAcceptedDomainWithoutTemplate(t *testing.T) {
	ctx := context.Background()
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cd.Namespace}}
	reconciler := testChannelReconciler(t, cd, claim, &node, &slice, namespace)
	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(cd)}); err != nil {
		t.Fatal(err)
	}
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if _, err := reconciler.reconcileClique(ctx, key); err != nil {
		t.Fatal(err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(cd), &current); err != nil {
		t.Fatal(err)
	}
	if !meta.IsStatusConditionTrue(current.Status.Conditions, resourcev1alpha1.ConditionAccepted) || findBinding(current.Status.Bindings, key) == nil {
		t.Fatalf("accepted Domain without template could not allocate: %#v", current.Status)
	}
	var bound resourceapi.ResourceClaim
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &bound); err != nil {
		t.Fatal(err)
	}
	if len(bound.Status.Devices) != 1 || !meta.IsStatusConditionTrue(bound.Status.Devices[0].Conditions, constants.ChannelBoundCondition) {
		t.Fatalf("Claim status = %#v, want Bound", bound.Status.Devices)
	}
	if err := reconciler.Delete(ctx, claim); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.reconcileClique(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(cd), &current); err != nil {
		t.Fatal(err)
	}
	if len(current.Status.Bindings) != 0 {
		t.Fatalf("missing template blocked binding release: %#v", current.Status.Bindings)
	}
}

func TestReconcileCliqueSkipsTerminatingNamespace(t *testing.T) {
	for _, test := range []struct {
		name       string
		hasBinding bool
	}{
		{name: "with binding", hasBinding: true},
		{name: "without binding"},
	} {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			acceptSchedulingDomain(cd)
			key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
			if test.hasBinding {
				cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
					DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
				}}
			}
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
			now := metav1.Now()
			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
				Name: cd.Namespace, DeletionTimestamp: &now, Finalizers: []string{"kubernetes"},
			}}
			objects := []ctrlclient.Object{cd, &node, namespace}
			claim := testAllocatedChannelClaim(cd, "claim-a", node.Name, nil)
			objects = append(objects, claim)
			reconciler := testChannelReconciler(t, objects...)
			base := reconciler.Client.(ctrlclient.WithWatch)
			reconciler.APIReader = interceptor.NewClient(base, interceptor.Funcs{
				List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
					if _, ok := list.(*resourceapi.ResourceClaimList); ok {
						return apierrors.NewInternalError(apierrors.NewBadRequest("terminating namespace must not read Claims"))
					}
					return reader.List(ctx, list, opts...)
				},
			})
			if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
				t.Fatal(err)
			}
			var persisted resourcev1alpha1.ComputeDomain
			if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persisted); err != nil {
				t.Fatal(err)
			}
			if retained := findBinding(persisted.Status.Bindings, key) != nil; retained != test.hasBinding {
				t.Fatalf("retained=%t, want %t; bindings=%#v", retained, test.hasBinding, persisted.Status.Bindings)
			}
			var current resourceapi.ResourceClaim
			if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &current); err != nil {
				t.Fatal(err)
			}
			if len(current.Status.Devices) != 0 {
				t.Fatalf("Claim status was updated in a terminating namespace: %#v", current.Status.Devices)
			}
		})
	}
}

func TestReconcileCliqueRetainsAmbiguousBindingInTerminatingNamespace(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	now := metav1.Now()
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: cd.Namespace, DeletionTimestamp: &now, Finalizers: []string{"kubernetes"},
	}}
	reconciler := testChannelReconciler(t, cd, namespace)
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	channel := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}
	if err := reconciler.assumedChannels.record(cd.UID, channel, assumedBindingAmbiguous); err != nil {
		t.Fatal(err)
	}

	outcome, err := reconciler.reconcileClique(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if phase, found := reconciler.assumedChannels.phase(cd.UID, channel); !found || phase != assumedBindingAmbiguous {
		t.Fatalf("assumption = %v, %t, want ambiguous binding retained until its outcome is confirmed", phase, found)
	}
	if !outcome.NeedsRetry {
		t.Fatal("namespace termination abandoned an unresolved binding write")
	}
}

func TestReconcileCliqueCapacityOneHasAtMostOneOwner(t *testing.T) {
	first := testSchedulingDomain("domain-a")
	second := testSchedulingDomain("domain-b")
	acceptSchedulingDomain(first)
	acceptSchedulingDomain(second)
	firstClaim := testAllocatedChannelClaim(first, "claim-a", "worker-a", nil)
	secondClaim := testAllocatedChannelClaim(second, "claim-b", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	reconciler := testChannelReconciler(t, first, second, firstClaim, secondClaim, &node, &slice)

	if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a",
	}); err != nil {
		t.Fatal(err)
	}
	owners := 0
	persistedDomains := make([]resourcev1alpha1.ComputeDomain, 0, 2)
	for _, cd := range []*resourcev1alpha1.ComputeDomain{first, second} {
		var persisted resourcev1alpha1.ComputeDomain
		if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persisted); err != nil {
			t.Fatal(err)
		}
		owners += len(persisted.Status.Bindings)
		persistedDomains = append(persistedDomains, persisted)
	}
	if owners != 1 {
		t.Fatalf("persisted owners = %d, want exactly one", owners)
	}
	if err := validateBindingOwnerUniqueness(persistedDomains); err != nil {
		t.Fatal(err)
	}
}

func acceptSchedulingDomain(cd *resourcev1alpha1.ComputeDomain) {
	if cd.Generation == 0 {
		cd.Generation = 1
	}
	cd.Status.ObservedGeneration = cd.Generation
	meta.SetStatusCondition(&cd.Status.Conditions, metav1.Condition{
		Type:               resourcev1alpha1.ConditionAccepted,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: cd.Generation,
		Reason:             resourcev1alpha1.ReasonAccepted,
		Message:            "accepted for scheduling test",
	})
}

func testSchedulingDomain(name string) *resourcev1alpha1.ComputeDomain {
	return &resourcev1alpha1.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  "default",
			UID:        types.UID(name + "-uid"),
			Finalizers: []string{constants.ComputeDomainFinalizer},
		},
		Spec: resourcev1alpha1.ComputeDomainSpec{
			DriverName: constants.PPUDriverName,
		},
	}
}

func testAllocatedChannelClaim(
	cd *resourcev1alpha1.ComputeDomain,
	name, pool string,
	shareID *types.UID,
) *resourceapi.ResourceClaim {
	if shareID == nil {
		defaultShareID := types.UID(name + "-share")
		shareID = &defaultShareID
	}
	return &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: cd.Namespace,
			UID:       types.UID(name + "-uid"),
			Labels: map[string]string{
				constants.ComputeDomainUIDLabel: string(cd.UID),
			},
		},
		Status: resourceapi.ResourceClaimStatus{
			Allocation: &resourceapi.AllocationResult{
				Devices: resourceapi.DeviceAllocationResult{
					Results: []resourceapi.DeviceRequestAllocationResult{{
						Request: "channel",
						Driver:  constants.PPUDriverName,
						Pool:    pool,
						Device:  constants.ChannelDeviceName,
						ShareID: shareID,
						BindingConditions: []string{
							constants.ChannelBoundCondition,
						},
						BindingFailureConditions: []string{
							constants.ChannelBindingFailedCondition,
						},
					}},
				},
			},
		},
	}
}

func testChannelReconciler(t *testing.T, objects ...ctrlclient.Object) *ComputeDomainReconciler {
	t.Helper()
	kubeClient := testChannelClient(t, objects...)
	return &ComputeDomainReconciler{Client: kubeClient, APIReader: kubeClient, Scheme: kubeClient.Scheme()}
}

func testClientWithDomainList(
	kubeClient ctrlclient.WithWatch,
	domains ...resourcev1alpha1.ComputeDomain,
) ctrlclient.WithWatch {
	return interceptor.NewClient(kubeClient, interceptor.Funcs{
		List: func(
			ctx context.Context,
			client ctrlclient.WithWatch,
			list ctrlclient.ObjectList,
			opts ...ctrlclient.ListOption,
		) error {
			domainList, isDomainList := list.(*resourcev1alpha1.ComputeDomainList)
			if !isDomainList {
				return client.List(ctx, list, opts...)
			}
			domainList.Items = make([]resourcev1alpha1.ComputeDomain, len(domains))
			for i := range domains {
				domainList.Items[i] = *domains[i].DeepCopy()
			}
			return nil
		},
	})
}

func testChannelClient(t *testing.T, objects ...ctrlclient.Object) ctrlclient.WithWatch {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := resourceapi.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := resourcev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	hasDefaultNamespace := false
	for _, object := range objects {
		if namespace, ok := object.(*corev1.Namespace); ok && namespace.Name == "default" {
			hasDefaultNamespace = true
			break
		}
	}
	if !hasDefaultNamespace {
		objects = append(objects, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}})
	}
	builder := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}, &resourceapi.ResourceClaim{}).
		WithObjects(objects...)
	for _, index := range schedulingIndexes() {
		builder.WithIndex(index.object, index.field, index.extract)
	}
	return builder.Build()
}

func TestReconcileCliqueDoesNotReadUnrelatedDomainsFromAPI(t *testing.T) {
	for _, existingBinding := range []bool{false, true} {
		t.Run(fmt.Sprintf("existingBinding=%t", existingBinding), func(t *testing.T) {
			domain := testSchedulingDomain("target")
			acceptSchedulingDomain(domain)
			key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
			objects := []ctrlclient.Object{domain}
			if existingBinding {
				// Binding release must still find an owner after its Node, Slice,
				// and last Claim have disappeared.
				domain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
					DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
				}}
			} else {
				node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
				slice := testChannelSlice("worker-a", key.DriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
				objects = append(objects, &node, &slice, testAllocatedChannelClaim(domain, "target-claim", node.Name, nil))
			}
			for i := 0; i < 30; i++ {
				unrelated := testSchedulingDomain(fmt.Sprintf("unrelated-%02d", i))
				acceptSchedulingDomain(unrelated)
				unrelated.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
					DriverName: key.DriverName, CliqueID: "clique-b", ChannelID: fmt.Sprint(i + 1),
				}}
				objects = append(objects, unrelated)
			}
			reconciler := testChannelReconciler(t, objects...)
			base := reconciler.Client.(ctrlclient.WithWatch)
			domainReads, claimLists := 0, 0
			reconciler.APIReader = interceptor.NewClient(base, interceptor.Funcs{
				Get: func(ctx context.Context, reader ctrlclient.WithWatch, objectKey ctrlclient.ObjectKey, object ctrlclient.Object, opts ...ctrlclient.GetOption) error {
					if _, ok := object.(*resourcev1alpha1.ComputeDomain); ok {
						domainReads++
						if objectKey != ctrlclient.ObjectKeyFromObject(domain) {
							return fmt.Errorf("unexpected API read of unrelated ComputeDomain %s", objectKey)
						}
					}
					return reader.Get(ctx, objectKey, object, opts...)
				},
				List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
					if _, ok := list.(*resourceapi.ResourceClaimList); ok {
						claimLists++
						options := (&ctrlclient.ListOptions{}).ApplyOptions(opts)
						if options.LabelSelector == nil || options.LabelSelector.String() != constants.ComputeDomainUIDLabel+"="+string(domain.UID) {
							return fmt.Errorf("unexpected API Claim selector %v", options.LabelSelector)
						}
					}
					return reader.List(ctx, list, opts...)
				},
			})
			if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
				t.Fatal(err)
			}
			if domainReads == 0 || claimLists != 1 {
				t.Fatalf("API calls: domain reads=%d, Claim lists=%d; want reads for target and one Claim list", domainReads, claimLists)
			}
			var current resourcev1alpha1.ComputeDomain
			if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(domain), &current); err != nil {
				t.Fatal(err)
			}
			binding := findBinding(current.Status.Bindings, key)
			if existingBinding && binding != nil {
				t.Fatalf("unreferenced binding was retained: %#v", binding)
			}
			if !existingBinding && (binding == nil || binding.ChannelID != "1") {
				t.Fatalf("allocated Claim did not receive channel 1: %#v", binding)
			}
		})
	}
}
