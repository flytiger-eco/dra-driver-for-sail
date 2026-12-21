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
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

func TestReconcileCliqueRecordsAssumptionOnlyAfterWriteOutcome(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	base := testChannelClient(t, cd, claim, &node, &slice)
	patchEntered := make(chan struct{})
	allowPatch := make(chan struct{})
	var once sync.Once
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(
			ctx context.Context,
			kubeClient ctrlclient.Client,
			subResourceName string,
			object ctrlclient.Object,
			patch ctrlclient.Patch,
			opts ...ctrlclient.SubResourcePatchOption,
		) error {
			if _, isDomain := object.(*resourcev1alpha1.ComputeDomain); isDomain {
				once.Do(func() { close(patchEntered) })
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-allowPatch:
				}
			}
			return kubeClient.SubResource(subResourceName).Patch(ctx, object, patch, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: base.Scheme()}
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := reconciler.reconcileClique(ctx, key); done <- err }()

	select {
	case <-patchEntered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for ComputeDomain status patch")
	}
	if got := reconciler.assumedChannels.countForClique(key); got != 0 {
		t.Fatalf("assumptions during in-flight write = %d, want zero", got)
	}

	close(allowPatch)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for clique reconciliation")
	}
	channel := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}
	phase, found := reconciler.assumedChannels.phase(cd.UID, channel)
	if !found || phase != assumedBindingCommitted {
		t.Fatalf("assumption after acknowledged write = %v, %t, want Committed", phase, found)
	}
}

func TestReconcileCliqueDefersLostAllocationResponseUntilNextReconcile(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	later := testSchedulingDomain("domain-b")
	acceptSchedulingDomain(cd)
	acceptSchedulingDomain(later)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	laterClaim := testAllocatedChannelClaim(later, "claim-b", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
	base := testChannelClient(t, cd, later, claim, laterClaim, &node, &slice)
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, kubeClient ctrlclient.Client, subResource string, object ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
			if err := kubeClient.SubResource(subResource).Patch(ctx, object, patch, opts...); err != nil {
				return err
			}
			if _, ok := object.(*resourcev1alpha1.ComputeDomain); ok {
				return apierrors.NewTimeoutError("injected lost binding response", 1)
			}
			return nil
		},
	})
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: base.Scheme()}
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}

	if _, err := reconciler.reconcileClique(context.Background(), key); !apierrors.IsTimeout(err) {
		t.Fatalf("first reconcile error = %v, want timeout deferred to the next reconcile", err)
	}
	var pending resourceapi.ResourceClaim
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &pending); err != nil {
		t.Fatal(err)
	}
	if len(pending.Status.Devices) != 0 {
		t.Fatalf("Claim statuses after lost response = %#v, want no binding acknowledgement", pending.Status.Devices)
	}
	var laterPersisted resourcev1alpha1.ComputeDomain
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(later), &laterPersisted); err != nil {
		t.Fatal(err)
	}
	if len(laterPersisted.Status.Bindings) != 0 {
		t.Fatalf("later Domain bindings = %#v, want no reuse after lost allocation response", laterPersisted.Status.Bindings)
	}
	var persisted resourcev1alpha1.ComputeDomain
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persisted); err != nil {
		t.Fatal(err)
	}
	if err := validateBindingOwnerUniqueness([]resourcev1alpha1.ComputeDomain{persisted, laterPersisted}); err != nil {
		t.Fatal(err)
	}
	channel := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}
	if phase, found := reconciler.assumedChannels.phase(cd.UID, channel); !found || phase != assumedBindingAmbiguous {
		t.Fatalf("assumption after lost response = %v, %t, want Ambiguous", phase, found)
	}

	if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	var recovered resourceapi.ResourceClaim
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &recovered); err != nil {
		t.Fatal(err)
	}
	if len(recovered.Status.Devices) != 1 {
		t.Fatalf("recovered Claim statuses = %#v, want one binding status", recovered.Status.Devices)
	}
	bound := meta.FindStatusCondition(recovered.Status.Devices[0].Conditions, constants.ChannelBoundCondition)
	if bound == nil || bound.Status != metav1.ConditionTrue {
		t.Fatalf("recovered bound condition = %#v, want True", bound)
	}
}

func TestReconcileCliqueDefersLostReleaseResponseUntilNextReconcile(t *testing.T) {
	first := testSchedulingDomain("domain-a")
	second := testSchedulingDomain("domain-b")
	acceptSchedulingDomain(first)
	acceptSchedulingDomain(second)
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	first.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
	}}
	claim := testAllocatedChannelClaim(second, "claim-b", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
	slice := testChannelSlice("worker-a", key.DriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
	base := testChannelClient(t, first, second, claim, &node, &slice)
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, kubeClient ctrlclient.Client, subResource string, object ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
			if err := kubeClient.SubResource(subResource).Patch(ctx, object, patch, opts...); err != nil {
				return err
			}
			if domain, ok := object.(*resourcev1alpha1.ComputeDomain); ok && domain.Name == first.Name {
				return apierrors.NewTimeoutError("injected lost release response", 1)
			}
			return nil
		},
	})
	observer := &recordingObserver{}
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: base.Scheme(), Observer: observer}

	if _, err := reconciler.reconcileClique(context.Background(), key); !apierrors.IsTimeout(err) {
		t.Fatalf("first reconcile error = %v, want timeout deferred to the next reconcile", err)
	}
	var pending resourcev1alpha1.ComputeDomain
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(second), &pending); err != nil {
		t.Fatal(err)
	}
	if len(pending.Status.Bindings) != 0 || observer.releases != 0 {
		t.Fatalf("after lost response: bindings=%#v, release events=%d; want no reuse or confirmed release", pending.Status.Bindings, observer.releases)
	}

	// The failed allocation is terminal. Model the scheduler replacing it
	// before checking that refreshed ownership permits the next allocation.
	var reallocated resourceapi.ResourceClaim
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &reallocated); err != nil {
		t.Fatal(err)
	}
	newShareID := types.UID("claim-b-reallocated-share")
	reallocated.Status.Allocation.Devices.Results[0].ShareID = &newShareID
	reallocated.Status.Devices = nil
	if err := base.Status().Update(context.Background(), &reallocated); err != nil {
		t.Fatal(err)
	}

	if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
		t.Fatal(err)
	}
	var recovered resourcev1alpha1.ComputeDomain
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(second), &recovered); err != nil {
		t.Fatal(err)
	}
	if len(recovered.Status.Bindings) != 1 || recovered.Status.Bindings[0].ChannelID != "1" {
		t.Fatalf("recovered bindings = %#v, want channel 1 reused after refresh", recovered.Status.Bindings)
	}
}

func TestReconcileCliqueMakesRejectedChannelAvailableToNextDomain(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	second := testSchedulingDomain("domain-b")
	acceptSchedulingDomain(second)
	otherClaim := testAllocatedChannelClaim(second, "claim-b", node.Name, nil)
	base := testChannelClient(t, cd, second, claim, otherClaim, &node, &slice)
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(
			ctx context.Context,
			kubeClient ctrlclient.Client,
			subResourceName string,
			object ctrlclient.Object,
			patch ctrlclient.Patch,
			opts ...ctrlclient.SubResourcePatchOption,
		) error {
			if domain, isDomain := object.(*resourcev1alpha1.ComputeDomain); isDomain && domain.Name == cd.Name {
				return apierrors.NewForbidden(
					schema.GroupResource{Group: resourcev1alpha1.GroupVersion.Group, Resource: "computedomains"},
					domain.Name,
					apierrors.NewBadRequest("injected definite rejection"),
				)
			}
			return kubeClient.SubResource(subResourceName).Patch(ctx, object, patch, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: base.Scheme()}
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}

	if _, err := reconciler.reconcileClique(context.Background(), key); !apierrors.IsForbidden(err) {
		t.Fatalf("reconcile error = %v, want Forbidden", err)
	}
	channel := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}
	if _, found := reconciler.assumedChannels.phase(cd.UID, channel); found {
		t.Fatal("rejected write reserved channel 1")
	}
	var stored resourcev1alpha1.ComputeDomain
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(second), &stored); err != nil {
		t.Fatal(err)
	}
	if binding := findBinding(stored.Status.Bindings, key); binding == nil || binding.ChannelID != channel.ChannelID {
		t.Fatalf("second domain bindings = %v, want channel 1", stored.Status.Bindings)
	}
	var bound resourceapi.ResourceClaim
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(otherClaim), &bound); err != nil {
		t.Fatal(err)
	}
	if len(bound.Status.Devices) != 1 || !meta.IsStatusConditionTrue(bound.Status.Devices[0].Conditions, constants.ChannelBoundCondition) {
		t.Fatalf("second Claim did not become Bound in the same reconcile: %v", bound.Status.Devices)
	}
}

func TestReconcileCliqueDoesNotRecordAmbiguousAssumptionAfterConflictRetriesExhausted(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	base := testChannelClient(t, cd, claim, &node, &slice)
	patchAttempts := 0
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(
			ctx context.Context,
			kubeClient ctrlclient.Client,
			subResourceName string,
			object ctrlclient.Object,
			patch ctrlclient.Patch,
			opts ...ctrlclient.SubResourcePatchOption,
		) error {
			if domain, isDomain := object.(*resourcev1alpha1.ComputeDomain); isDomain {
				patchAttempts++
				return apierrors.NewConflict(
					schema.GroupResource{Group: resourcev1alpha1.GroupVersion.Group, Resource: "computedomains"},
					domain.Name,
					apierrors.NewResourceExpired("injected conflict"),
				)
			}
			return kubeClient.SubResource(subResourceName).Patch(ctx, object, patch, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: base.Scheme()}
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}

	_, err := reconciler.reconcileClique(context.Background(), key)
	if !apierrors.IsConflict(err) {
		t.Fatalf("reconcile error = %v, want wrapped Conflict", err)
	}
	if patchAttempts != statusConflictRetryAttempts {
		t.Fatalf("binding patch attempts = %d, want %d", patchAttempts, statusConflictRetryAttempts)
	}
	if got := reconciler.assumedChannels.countForClique(key); got != 0 {
		t.Fatalf("assumptions after exhausted definite conflicts = %d, want zero", got)
	}
}

func TestReconcileCliqueRetainsAmbiguousAssumptionAfterTimeoutThenForbidden(t *testing.T) {
	first := testSchedulingDomain("domain-a")
	second := testSchedulingDomain("domain-b")
	acceptSchedulingDomain(first)
	acceptSchedulingDomain(second)
	firstClaim := testAllocatedChannelClaim(first, "claim-a", "worker-a", nil)
	secondClaim := testAllocatedChannelClaim(second, "claim-b", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	base := testChannelClient(t, first, second, firstClaim, secondClaim, &node, &slice)
	patchAttempts := 0
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(
			ctx context.Context,
			kubeClient ctrlclient.Client,
			subResourceName string,
			object ctrlclient.Object,
			patch ctrlclient.Patch,
			opts ...ctrlclient.SubResourcePatchOption,
		) error {
			if domain, ok := object.(*resourcev1alpha1.ComputeDomain); ok && domain.Name == first.Name {
				patchAttempts++
				if patchAttempts == 1 {
					return apierrors.NewTimeoutError("injected unknown status result", 1)
				}
				if patchAttempts == 2 {
					return apierrors.NewForbidden(
						schema.GroupResource{Group: resourcev1alpha1.GroupVersion.Group, Resource: "computedomains"},
						domain.Name,
						apierrors.NewBadRequest("injected rejection"),
					)
				}
			}
			return kubeClient.SubResource(subResourceName).Patch(ctx, object, patch, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: base.Scheme()}
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}

	if _, err := reconciler.reconcileClique(context.Background(), key); !apierrors.IsTimeout(err) {
		t.Fatalf("first reconcile error = %v, want timeout", err)
	}
	var entries []recordedLogEntry
	ctx := log.IntoContext(t.Context(), newRecordingLogger(&entries))
	if _, err := reconciler.reconcileClique(ctx, key); !apierrors.IsForbidden(err) {
		t.Fatalf("second reconcile error = %v, want forbidden retry", err)
	}
	var loggedPhase any
	for _, entry := range entries {
		if entry.Message == "ComputeDomain clique binding mutation" && entry.Fields["computeDomainUID"] == first.UID {
			loggedPhase = entry.Fields["assumptionPhase"]
		}
	}
	if loggedPhase != "ambiguous" {
		t.Errorf("logged assumption phase = %v, want ambiguous after rejected retry", loggedPhase)
	}
	assumption, found := reconciler.assumedChannels.byDomainAndClique[assumedBindingKey{DomainUID: first.UID, Clique: key}]
	if !found || assumption.Phase != assumedBindingAmbiguous {
		t.Fatalf("assumption = %#v, %t, want retained Ambiguous", assumption, found)
	}
	var secondPersisted resourcev1alpha1.ComputeDomain
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(second), &secondPersisted); err != nil {
		t.Fatal(err)
	}
	if len(secondPersisted.Status.Bindings) != 0 {
		t.Fatalf("second domain bindings = %#v, want none while older write remains ambiguous", secondPersisted.Status.Bindings)
	}
}

func TestReconcileCliqueAllowsDisjointCliquesToProgressConcurrently(t *testing.T) {
	first := testSchedulingDomain("domain-a")
	second := testSchedulingDomain("domain-b")
	acceptSchedulingDomain(first)
	acceptSchedulingDomain(second)
	firstClaim := testAllocatedChannelClaim(first, "claim-a", "worker-a", nil)
	secondClaim := testAllocatedChannelClaim(second, "claim-b", "worker-b", nil)
	firstNode := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	secondNode := testChannelNode("worker-b", constants.DefaultCliqueLabel, "clique-b")
	firstSlice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	secondSlice := testChannelSlice("worker-b", constants.PPUDriverName, "worker-b", 1, 1, testAbstractChannelDevice(1))
	base := testChannelClient(t, first, second, firstClaim, secondClaim, &firstNode, &secondNode, &firstSlice, &secondSlice)
	firstPatchEntered := make(chan struct{})
	allowFirstPatch := make(chan struct{})
	var once sync.Once
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(
			ctx context.Context,
			kubeClient ctrlclient.Client,
			subResourceName string,
			object ctrlclient.Object,
			patch ctrlclient.Patch,
			opts ...ctrlclient.SubResourcePatchOption,
		) error {
			if domain, ok := object.(*resourcev1alpha1.ComputeDomain); ok && domain.Name == first.Name {
				once.Do(func() { close(firstPatchEntered) })
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-allowFirstPatch:
				}
			}
			return kubeClient.SubResource(subResourceName).Patch(ctx, object, patch, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: base.Scheme()}
	firstDone := make(chan error, 1)
	go func() {
		_, err := reconciler.reconcileClique(context.Background(), cliqueKey{
			DriverName: constants.PPUDriverName, CliqueID: "clique-a",
		})
		firstDone <- err
	}()
	<-firstPatchEntered

	secondDone := make(chan error, 1)
	go func() {
		_, err := reconciler.reconcileClique(context.Background(), cliqueKey{
			DriverName: constants.PPUDriverName, CliqueID: "clique-b",
		})
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("disjoint clique reconcile: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("disjoint clique did not complete while first clique write was blocked")
	}
	close(allowFirstPatch)
	if err := <-firstDone; err != nil {
		t.Fatalf("blocked clique reconcile: %v", err)
	}
	persistedDomains := make([]resourcev1alpha1.ComputeDomain, 0, 2)
	for _, domain := range []*resourcev1alpha1.ComputeDomain{first, second} {
		var persisted resourcev1alpha1.ComputeDomain
		if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(domain), &persisted); err != nil {
			t.Fatal(err)
		}
		persistedDomains = append(persistedDomains, persisted)
	}
	if err := validateBindingOwnerUniqueness(persistedDomains); err != nil {
		t.Fatal(err)
	}
}

func TestReconcileCliqueMergesSameDomainAcrossCliques(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	firstClaim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	secondClaim := testAllocatedChannelClaim(cd, "claim-b", "worker-b", nil)
	firstClaim.Status.ReservedFor = []resourceapi.ResourceClaimConsumerReference{{
		Resource: "pods", Name: "consumer", UID: types.UID("consumer-uid"),
	}}
	firstNode := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	secondNode := testChannelNode("worker-b", constants.DefaultCliqueLabel, "clique-b")
	firstSlice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	secondSlice := testChannelSlice("worker-b", constants.PPUDriverName, "worker-b", 1, 1, testAbstractChannelDevice(1))
	reconciler := testChannelReconciler(t, cd, firstClaim, secondClaim, &firstNode, &secondNode, &firstSlice, &secondSlice)

	for _, key := range []cliqueKey{
		{DriverName: constants.PPUDriverName, CliqueID: "clique-a"},
		{DriverName: constants.PPUDriverName, CliqueID: "clique-b"},
	} {
		if _, err := reconciler.reconcileClique(context.Background(), key); err != nil {
			t.Fatal(err)
		}
	}
	var persistedDomain resourcev1alpha1.ComputeDomain
	if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persistedDomain); err != nil {
		t.Fatal(err)
	}
	if len(persistedDomain.Status.Bindings) != 2 {
		t.Fatalf("ComputeDomain bindings = %#v, want both cliques", persistedDomain.Status.Bindings)
	}
	accepted := meta.FindStatusCondition(persistedDomain.Status.Conditions, resourcev1alpha1.ConditionAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionTrue {
		t.Fatalf("Accepted condition = %#v, want preserved", accepted)
	}
	for _, claim := range []*resourceapi.ResourceClaim{firstClaim, secondClaim} {
		var persistedClaim resourceapi.ResourceClaim
		if err := reconciler.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &persistedClaim); err != nil {
			t.Fatal(err)
		}
		if len(persistedClaim.Status.Devices) != 1 || len(persistedClaim.Status.Allocation.Devices.Results) != 1 {
			t.Fatalf("ResourceClaim %q status = %#v, want one current allocation and status", claim.Name, persistedClaim.Status)
		}
	}
}

func TestReconcileCliquePersistsBindingBeforeClaimCondition(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	base := testChannelClient(t, cd, claim, &node, &slice)
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(
			ctx context.Context,
			kubeClient ctrlclient.Client,
			subResourceName string,
			object ctrlclient.Object,
			patch ctrlclient.Patch,
			opts ...ctrlclient.SubResourcePatchOption,
		) error {
			if _, isClaim := object.(*resourceapi.ResourceClaim); isClaim {
				return apierrors.NewConflict(
					schema.GroupResource{Group: resourceapi.GroupName, Resource: "resourceclaims"},
					object.GetName(),
					apierrors.NewResourceExpired("injected claim status conflict"),
				)
			}
			return kubeClient.SubResource(subResourceName).Patch(ctx, object, patch, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: base.Scheme()}
	if _, err := reconciler.reconcileClique(context.Background(), cliqueKey{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a",
	}); !apierrors.IsConflict(err) {
		t.Fatalf("reconcile error = %v, want claim status conflict", err)
	}
	var persistedDomain resourcev1alpha1.ComputeDomain
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &persistedDomain); err != nil {
		t.Fatal(err)
	}
	if len(persistedDomain.Status.Bindings) != 1 {
		t.Fatalf("bindings = %#v, want durable binding before claim condition", persistedDomain.Status.Bindings)
	}
	var persistedClaim resourceapi.ResourceClaim
	if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(claim), &persistedClaim); err != nil {
		t.Fatal(err)
	}
	if len(persistedClaim.Status.Devices) != 0 {
		t.Fatalf("claim device statuses = %#v, want none after failed persistence", persistedClaim.Status.Devices)
	}
}

func TestPatchCliqueBindingRejectsReplacementDomain(t *testing.T) {
	for _, release := range []bool{false, true} {
		t.Run(fmt.Sprintf("release=%t", release), func(t *testing.T) {
			ctx := context.Background()
			key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
			desired := testSchedulingDomain("domain-a")
			if !release {
				desired.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}}
			}
			replacement := testSchedulingDomain(desired.Name)
			replacement.UID = types.UID("replacement-domain")
			replacement.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "2"}}
			reconciler := testChannelReconciler(t, replacement)
			action := allocateBinding
			if release {
				action = releaseBinding
			}
			if unknown, err := reconciler.patchCliqueBinding(ctx, desired, bindingDecision{action, channelKey{key.DriverName, key.CliqueID, "1"}}); unknown || !apierrors.IsNotFound(err) {
				t.Fatalf("patchCliqueBinding error = %v, want definite old-object NotFound", err)
			}
			var current resourcev1alpha1.ComputeDomain
			if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(replacement), &current); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(current.Status, replacement.Status) {
				t.Fatalf("old UID changed replacement binding: %#v", current.Status)
			}
		})
	}
}

func TestReconcileCliqueRetainsAssumptionAcrossConcurrentObservation(t *testing.T) {
	ctx := context.Background()
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	candidate := testSchedulingDomain("older-domain")
	candidate.CreationTimestamp = metav1.NewTime(time.Unix(1, 0))
	acceptSchedulingDomain(candidate)
	owner := testSchedulingDomain("newer-owner")
	owner.CreationTimestamp = metav1.NewTime(time.Unix(2, 0))
	acceptSchedulingDomain(owner)
	owner.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}}
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, key.CliqueID)
	slice := testChannelSlice("worker-a", key.DriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
	candidateClaim := testAllocatedChannelClaim(candidate, "candidate-claim", node.Name, nil)
	ownerClaim := testAllocatedChannelClaim(owner, "owner-claim", node.Name, nil)
	reconciler := testChannelReconciler(t, candidate, owner, candidateClaim, ownerClaim, &node, &slice)
	base := reconciler.Client.(ctrlclient.WithWatch)
	channel := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}
	if err := reconciler.assumedChannels.record(owner.UID, channel, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}
	firstDomainList := true
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			if err := reader.List(ctx, list, opts...); err != nil {
				return err
			}
			if domains, ok := list.(*resourcev1alpha1.ComputeDomainList); ok && firstDomainList {
				firstDomainList = false
				// This worker borrowed the old cache snapshot. Before overlaying
				// assumptions, another worker/diagnostic reader sees the new one.
				fresh := domains.DeepCopy()
				for i := range domains.Items {
					if domains.Items[i].UID == owner.UID {
						domains.Items[i].Status.Bindings = nil
					}
				}
				reconciler.assumedChannels.observe(key, fresh.Items)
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
		t.Fatalf("older view lost the newer owner's reservation: %#v", current.Status.Bindings)
	}
	var persistedOwner resourcev1alpha1.ComputeDomain
	if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(owner), &persistedOwner); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(persistedOwner.Status.Bindings, owner.Status.Bindings) {
		t.Fatalf("durable owner changed: %#v", persistedOwner.Status.Bindings)
	}
	if err := validateBindingOwnerUniqueness([]resourcev1alpha1.ComputeDomain{current, persistedOwner}); err != nil {
		t.Fatal(err)
	}
}

func TestNewClaimAfterReleaseRequiresDurableBinding(t *testing.T) {
	for _, loseResponse := range []bool{false, true} {
		t.Run(fmt.Sprintf("lostReleaseResponse=%t", loseResponse), func(t *testing.T) {
			ctx := context.Background()
			domain := testSchedulingDomain("domain-a")
			acceptSchedulingDomain(domain)
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
			slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(1))
			first := testAllocatedChannelClaim(domain, "claim-a", node.Name, nil)
			base := testChannelClient(t, domain, first, &node, &slice)
			// The informer never observes the initial allocation or its release.
			cache := testClientWithDomainList(base, *domain)
			writer := interceptor.NewClient(cache, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c ctrlclient.Client, sub string, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
					if err := c.SubResource(sub).Patch(ctx, obj, patch, opts...); err != nil {
						return err
					}
					if cd, ok := obj.(*resourcev1alpha1.ComputeDomain); ok && len(cd.Status.Bindings) == 0 && loseResponse {
						return context.DeadlineExceeded
					}
					return nil
				},
			})
			r := &ComputeDomainReconciler{Client: writer, APIReader: base}
			key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
			if _, err := r.reconcileClique(ctx, key); err != nil {
				t.Fatal(err)
			}
			if err := base.Delete(ctx, first); err != nil {
				t.Fatal(err)
			}
			_, err := r.reconcileClique(ctx, key)
			if (loseResponse && !errors.Is(err, context.DeadlineExceeded)) || (!loseResponse && err != nil) {
				t.Fatalf("release returned %v", err)
			}
			var current resourcev1alpha1.ComputeDomain
			if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(domain), &current); err != nil {
				t.Fatal(err)
			}
			if len(current.Status.Bindings) != 0 {
				t.Fatalf("release left bindings %v", current.Status.Bindings)
			}
			channel := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}
			if _, found := r.assumedChannels.phase(domain.UID, channel); found != loseResponse {
				t.Fatalf("reservation retained after release = %t, want %t", found, loseResponse)
			}
			if _, err := r.reconcileClique(ctx, key); err != nil {
				t.Fatal(err)
			}
			if _, found := r.assumedChannels.phase(domain.UID, channel); found {
				t.Fatal("live confirmation of release left an idle channel reserved")
			}
			next := testAllocatedChannelClaim(domain, "claim-b", node.Name, nil)
			if err := base.Create(ctx, next); err != nil {
				t.Fatal(err)
			}
			if _, err := r.reconcileClique(ctx, key); err != nil {
				t.Fatal(err)
			}
			if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(next), next); err != nil {
				t.Fatal(err)
			}
			if len(next.Status.Devices) != 1 || !meta.IsStatusConditionTrue(next.Status.Devices[0].Conditions, constants.ChannelBoundCondition) {
				t.Fatalf("replacement Claim did not reach Bound: %v", next.Status.Devices)
			}
			if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(domain), &current); err != nil {
				t.Fatal(err)
			}
			if binding := findBinding(current.Status.Bindings, key); binding == nil || binding.ChannelID != channel.ChannelID {
				t.Fatalf("replacement Claim is Bound without matching durable binding: %v", current.Status.Bindings)
			}
		})
	}
}

func TestRetryStatusConflictRetriesAndHonorsCancellation(t *testing.T) {
	t.Run("conflict then success", func(t *testing.T) {
		attempts := 0
		err := retryStatusConflict(context.Background(), func() error {
			attempts++
			if attempts == 1 {
				return apierrors.NewConflict(schema.GroupResource{Resource: "tests"}, "test", errors.New("conflict"))
			}
			return nil
		})
		if err != nil || attempts != 2 {
			t.Fatalf("retry result = %v, attempts=%d; want success after two", err, attempts)
		}
	})

	t.Run("conflicts exhausted preserve cause", func(t *testing.T) {
		attempts := 0
		err := retryStatusConflict(context.Background(), func() error {
			attempts++
			return apierrors.NewConflict(schema.GroupResource{Resource: "tests"}, "test", errors.New("conflict"))
		})
		if !apierrors.IsConflict(err) || attempts != statusConflictRetryAttempts {
			t.Fatalf("retry result = %v, attempts=%d; want typed Conflict after %d", err, attempts, statusConflictRetryAttempts)
		}
	})

	t.Run("canceled during backoff", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		attempts := 0
		err := retryStatusConflict(ctx, func() error {
			attempts++
			cancel()
			return apierrors.NewConflict(schema.GroupResource{Resource: "tests"}, "test", errors.New("conflict"))
		})
		if !errors.Is(err, context.Canceled) || attempts != 1 {
			t.Fatalf("retry result = %v, attempts=%d; want immediate cancellation", err, attempts)
		}
	})
}

func TestBindingMutationLogHasOneStableRecordPerMutation(t *testing.T) {
	domain := testSchedulingDomain("domain-a")
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	allocate := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}
	release := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "2"}
	reconciler := testChannelReconciler(t, domain)
	view := &channelView{owners: make(map[channelKey]types.UID)}
	var entries []recordedLogEntry
	ctx := log.IntoContext(context.Background(), newRecordingLogger(&entries))
	if err := reconciler.commitBinding(ctx, domain, bindingDecision{allocateBinding, allocate}, view); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.commitBinding(ctx, domain, bindingDecision{releaseBinding, allocate}, view); err != nil {
		t.Fatal(err)
	}
	missing := testSchedulingDomain("missing-domain")
	if err := reconciler.commitBinding(ctx, missing, bindingDecision{allocateBinding, release}, view); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NotFound, got %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("mutation log records = %d, want three", len(entries))
	}
	for i, entry := range entries {
		if entry.Message != "ComputeDomain clique binding mutation" {
			t.Fatalf("entry %d message = %q", i, entry.Message)
		}
		for _, field := range []string{"ComputeDomain", "computeDomainUID", "driverName", "cliqueID", "channelID", "operation", "assumptionPhase", "writeOutcome"} {
			if _, found := entry.Fields[field]; !found {
				t.Fatalf("entry %d missing %q: %#v", i, field, entry.Fields)
			}
		}
		if _, duplicate := entry.Fields["driver"]; duplicate {
			t.Fatalf("entry %d contains duplicate driver field: %#v", i, entry.Fields)
		}
	}
	if entries[0].Fields["operation"] != "allocate" || entries[1].Fields["operation"] != "release" || entries[2].Fields["writeOutcome"] != "error" {
		t.Fatalf("unexpected mutation fields: %#v", entries)
	}
}

func TestReconcileCliqueLogsOneSuccessfulBindingMutation(t *testing.T) {
	domain := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(domain)
	claim := testAllocatedChannelClaim(domain, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice(
		"worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1),
	)
	reconciler := testChannelReconciler(t, domain, claim, &node, &slice)
	var entries []recordedLogEntry
	ctx := log.IntoContext(context.Background(), newRecordingLogger(&entries))
	if _, err := reconciler.reconcileClique(ctx, cliqueKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
	}); err != nil {
		t.Fatal(err)
	}
	mutations := 0
	for _, entry := range entries {
		if entry.Message == "ComputeDomain clique binding mutation" {
			mutations++
			if entry.Fields["operation"] != "allocate" || entry.Fields["writeOutcome"] != "persisted" {
				t.Fatalf("successful mutation fields = %#v", entry.Fields)
			}
		}
	}
	if mutations != 1 {
		t.Fatalf("successful binding mutation records = %d, want one", mutations)
	}
}

func TestConcurrentCliquesMergeSharedDomainAndClaimStatus(t *testing.T) {
	domain := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(domain)
	firstClaim := testAllocatedChannelClaim(domain, "claim-a", "worker-a", nil)
	secondClaim := testAllocatedChannelClaim(domain, "claim-b", "worker-b", nil)
	firstClaim.Status.ReservedFor = []resourceapi.ResourceClaimConsumerReference{{Resource: "pods", Name: "consumer", UID: "consumer-uid"}}
	secondClaim.Status.ReservedFor = []resourceapi.ResourceClaimConsumerReference{{Resource: "pods", Name: "consumer", UID: "consumer-uid"}}
	nodeA := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	nodeB := testChannelNode("worker-b", constants.DefaultCliqueLabel, "clique-b")
	sliceA := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	sliceB := testChannelSlice("worker-b", constants.PPUDriverName, "worker-b", 1, 1, testAbstractChannelDevice(1))
	nodeA.UID, nodeA.ResourceVersion = "node-a-uid", "node-a-rv-1"
	nodeB.UID, nodeB.ResourceVersion = "node-b-uid", "node-b-rv-1"
	sliceA.UID, sliceA.ResourceVersion = "slice-a-uid", "slice-a-rv-1"
	sliceB.UID, sliceB.ResourceVersion = "slice-b-uid", "slice-b-rv-1"
	r := testChannelReconciler(t, domain, firstClaim, secondClaim, &nodeA, &nodeB, &sliceA, &sliceB)
	base := r.Client.(ctrlclient.WithWatch)
	var patches, conflicts atomic.Int32
	ready := make(chan struct{})
	r.Client = interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, writer ctrlclient.Client, subresource string, object ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
			if _, ok := object.(*resourcev1alpha1.ComputeDomain); ok {
				// Both clique workers write the same ComputeDomain, so this
				// exercises the optimistic merge of its two bindings.
				if patches.Add(1) == 2 {
					close(ready)
				}
				select {
				case <-ready:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			err := writer.SubResource(subresource).Patch(ctx, object, patch, opts...)
			if _, ok := object.(*resourcev1alpha1.ComputeDomain); ok && apierrors.IsConflict(err) {
				conflicts.Add(1)
			}
			return err
		},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	results := make(chan error, 2)
	for _, cliqueID := range []string{"clique-a", "clique-b"} {
		go func() {
			_, err := r.reconcileClique(ctx, cliqueKey{constants.PPUDriverName, cliqueID})
			results <- err
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if conflicts.Load() == 0 {
		t.Fatal("concurrent ComputeDomain writes did not exercise an optimistic conflict")
	}
	var currentDomain resourcev1alpha1.ComputeDomain
	if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(domain), &currentDomain); err != nil {
		t.Fatal(err)
	}
	if len(currentDomain.Status.Bindings) != 2 || !meta.IsStatusConditionTrue(currentDomain.Status.Conditions, resourcev1alpha1.ConditionAccepted) {
		t.Fatalf("concurrent binding writes lost domain state: %#v", currentDomain.Status)
	}
	for _, claim := range []*resourceapi.ResourceClaim{firstClaim, secondClaim} {
		var currentClaim resourceapi.ResourceClaim
		if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(claim), &currentClaim); err != nil {
			t.Fatal(err)
		}
		if len(currentClaim.Status.Devices) != 1 || !reflect.DeepEqual(currentClaim.Status.Allocation, claim.Status.Allocation) || !reflect.DeepEqual(currentClaim.Status.ReservedFor, claim.Status.ReservedFor) {
			t.Fatalf("concurrent status writes lost Claim %q state: %#v", claim.Name, currentClaim.Status)
		}
		if !meta.IsStatusConditionTrue(currentClaim.Status.Devices[0].Conditions, constants.ChannelBoundCondition) {
			t.Fatalf("Claim %q was not bound: %#v", claim.Name, currentClaim.Status.Devices)
		}
	}
}
