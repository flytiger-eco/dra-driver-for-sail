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
	"sync"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/observability"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// ComputeDomainReconciler serves two independent queues that can act on the
// same domain concurrently. The domain queue initializes templates, runs
// finalizers, and handles unroutable claims. The clique queue manages bindings
// and publishes status for claims it can route.
type ComputeDomainReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme

	ProfileNamespace string
	ProfileName      string
	CliqueLabel      string
	Observer         ReconcileObserver
	// ChannelSchedulerWorkers controls concurrency between clique keys. A zero
	// value keeps callers that construct the reconciler directly on the default.
	ChannelSchedulerWorkers int

	assumedChannels channelAssumptions
	nodeInventoryMu sync.Mutex
	nodeInventory   *cachedNodeInventory
}

type ReconcileObserver interface {
	DomainRejected(cd *resourcev1alpha1.ComputeDomain, reason, message string)
	ClaimTransition(claim *resourceapi.ResourceClaim, cd *resourcev1alpha1.ComputeDomain, outcome observability.ClaimOutcome)
	BindingReleased(cd *resourcev1alpha1.ComputeDomain, channel observability.ChannelRef)
}

const (
	computeDomainControllerName   = "compute-domain-controller"
	templateConflictRetryInterval = 30 * time.Second
)

func (r *ComputeDomainReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.APIReader == nil {
		return fmt.Errorf("APIReader is required for authoritative scheduling and lifecycle reads")
	}
	profilePredicate := predicate.NewPredicateFuncs(func(object client.Object) bool {
		return client.ObjectKeyFromObject(object) == r.profileKey()
	})
	if err := ctrl.NewControllerManagedBy(mgr).
		Named(computeDomainControllerName).
		For(&resourcev1alpha1.ComputeDomain{}).
		Owns(&resourceapi.ResourceClaimTemplate{}).
		Watches(
			&resourceapi.ResourceClaim{},
			handler.EnqueueRequestsFromMapFunc(r.computeDomainForClaim),
			builder.WithPredicates(predicate.Funcs{
				UpdateFunc: func(e event.UpdateEvent) bool {
					oldClaim, oldOK := e.ObjectOld.(*resourceapi.ResourceClaim)
					newClaim, newOK := e.ObjectNew.(*resourceapi.ResourceClaim)
					return !oldOK || !newOK || claimSchedulingChanged(oldClaim, newClaim)
				},
			}),
		).
		Watches(
			&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.computeDomainsForNode),
			builder.WithPredicates(nodeClaimRoutingPredicate(r.cliqueLabel())),
		).
		Watches(
			&corev1.ConfigMap{},
			handler.EnqueueRequestsFromMapFunc(r.computeDomainsForProfile),
			builder.WithPredicates(profilePredicate),
		).
		WithLogConstructor(computeDomainLogConstructor(mgr.GetLogger())).
		WithOptions(crcontroller.Options{MaxConcurrentReconciles: 1}).
		Complete(r); err != nil {
		return err
	}
	return r.setupCliqueController(mgr)
}

// computeDomainLogConstructor keeps reconcile logs focused on the resource
// identity. controller-runtime adds controller metadata and separate namespace
// and name fields by default, which duplicate this namespaced name.
func computeDomainLogConstructor(base logr.Logger) func(*reconcile.Request) logr.Logger {
	return func(request *reconcile.Request) logr.Logger {
		if request == nil {
			return base
		}
		return base.WithValues("ComputeDomain", request.NamespacedName.String())
	}
}

func (r *ComputeDomainReconciler) cliqueLabel() string {
	if r.CliqueLabel != "" {
		return r.CliqueLabel
	}
	return constants.DefaultCliqueLabel
}

func (r *ComputeDomainReconciler) Reconcile(ctx context.Context, req ctrl.Request) (result ctrl.Result, reconcileErr error) {
	started := time.Now()
	defer func() {
		logger := log.FromContext(ctx)
		if reconcileErr != nil {
			logger.Error(
				reconcileErr,
				"reconcile failed",
				"duration", time.Since(started),
				"stage", "reconcile",
				"reason", reconcileErrorReason(reconcileErr),
				"retryable", true,
			)
			return
		}
		logger.V(2).Info(
			"reconcile completed",
			"duration", time.Since(started),
			"requeue", result.Requeue,
			"requeueAfter", result.RequeueAfter,
		)
	}()

	var cd resourcev1alpha1.ComputeDomain
	if err := r.Get(ctx, req.NamespacedName, &cd); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues(
		"computeDomainUID", cd.UID,
		"generation", cd.Generation,
	))

	// Run finalizers even when the namespace is terminating.
	if !cd.DeletionTimestamp.IsZero() {
		log.FromContext(ctx).V(2).Info("reconciling deleting ComputeDomain")
		return ctrl.Result{RequeueAfter: 2 * time.Second}, r.finalize(ctx, &cd)
	}

	terminating, err := r.namespaceTerminating(ctx, cd.Namespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	if terminating {
		log.FromContext(ctx).V(2).Info("skipping writes in terminating namespace")
		return ctrl.Result{}, nil
	}

	if !controllerutil.ContainsFinalizer(&cd, constants.ComputeDomainFinalizer) {
		before := cd.DeepCopy()
		controllerutil.AddFinalizer(&cd, constants.ComputeDomainFinalizer)
		if err := r.Patch(ctx, &cd, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{}, fmt.Errorf("add ComputeDomain finalizer: %w", err)
		}
		log.FromContext(ctx).Info("added ComputeDomain finalizer")
		return ctrl.Result{Requeue: true}, nil
	}

	initialized, err := r.ensureResourceClaimTemplate(ctx, &cd)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !initialized {
		accepted := meta.FindStatusCondition(cd.Status.Conditions, resourcev1alpha1.ConditionAccepted)
		if accepted != nil && accepted.Reason == resourcev1alpha1.ReasonResourceClaimTemplateConflict {
			// Deleting another owner's template does not enqueue this domain. Retry the
			// conflict on a timer. Profile changes arrive through the ConfigMap watch.
			return ctrl.Result{RequeueAfter: templateConflictRetryInterval}, nil
		}
		return ctrl.Result{}, nil
	}
	if err := r.reconcileUnroutableChannelClaims(ctx, &cd); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// reconcileUnroutableChannelClaims fails pending allocations whose node or
// clique label is missing. The clique queue handles known cliques, even at zero capacity.
func (r *ComputeDomainReconciler) reconcileUnroutableChannelClaims(ctx context.Context, cd *resourcev1alpha1.ComputeDomain) error {
	claims, err := r.claimsForDomain(ctx, cd)
	if err != nil {
		return err
	}
	routable := make(map[string]bool)
	for i := range claims {
		claim := &claims[i]
		allocation := pendingChannelAllocation(claim)
		if allocation == nil {
			continue
		}
		if _, seen := routable[allocation.Pool]; !seen {
			var node corev1.Node
			err := r.Get(ctx, client.ObjectKey{Name: allocation.Pool}, &node)
			if client.IgnoreNotFound(err) != nil {
				return fmt.Errorf("resolve allocation Node %q: %w", allocation.Pool, err)
			}
			routable[allocation.Pool] = node.Labels[r.cliqueLabel()] != ""
		}
		if routable[allocation.Pool] {
			continue
		}
		target := prepareChannelTarget(cd, claim, *allocation, "", false)
		persisted, err := r.patchClaimDeviceStatus(ctx, cd, target)
		if err != nil {
			return err
		}
		if persisted != nil {
			r.claimTransition(target.Claim, cd, *persisted)
			logPersistedClaimStatus(ctx, client.ObjectKeyFromObject(target.Claim).String(), *persisted)
		}
	}
	return nil
}

func (r *ComputeDomainReconciler) namespaceTerminating(
	ctx context.Context,
	name string,
) (bool, error) {
	var namespace corev1.Namespace
	if err := r.APIReader.Get(ctx, types.NamespacedName{Name: name}, &namespace); err != nil {
		if apierrors.IsNotFound(err) {
			// No namespaced object can be created once the namespace is gone.
			return true, nil
		}
		return false, fmt.Errorf("read namespace %q before reconciliation writes: %w", name, err)
	}
	return !namespace.DeletionTimestamp.IsZero(), nil
}

func (r *ComputeDomainReconciler) finalize(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
) error {
	if !controllerutil.ContainsFinalizer(cd, constants.ComputeDomainFinalizer) {
		r.assumedChannels.forgetDomain(cd.UID)
		return nil
	}
	var current resourcev1alpha1.ComputeDomain
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(cd), &current); err != nil {
		if apierrors.IsNotFound(err) {
			r.assumedChannels.forgetDomain(cd.UID)
			return nil
		}
		return err
	}
	// A stale cache entry cannot authorize finalization of a replacement domain.
	if current.UID != cd.UID {
		r.assumedChannels.forgetDomain(cd.UID)
		return nil
	}
	var claims resourceapi.ResourceClaimList
	if err := r.APIReader.List(ctx, &claims,
		client.InNamespace(cd.Namespace),
		client.MatchingLabels{constants.ComputeDomainUIDLabel: string(cd.UID)},
	); err != nil {
		return fmt.Errorf("authoritatively list ResourceClaims during finalization: %w", err)
	}
	// Wait until the API server lists no claims, including unallocated and deleting
	// claims. The bindings disappear with the domain.
	if len(claims.Items) != 0 {
		log.FromContext(ctx).V(2).Info(
			"retaining ComputeDomain finalizer",
			"claims", len(claims.Items),
			"bindings", len(current.Status.Bindings),
		)
		return nil
	}

	before := current.DeepCopy()
	controllerutil.RemoveFinalizer(&current, constants.ComputeDomainFinalizer)
	if err := r.Patch(ctx, &current, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		// A previous reconciliation may already have removed the finalizer and
		// deleted the ComputeDomain while this reconciliation was still queued
		// against a stale cache entry. The desired state has already been
		// reached in that case, so finalization remains successful.
		if apierrors.IsNotFound(err) {
			r.assumedChannels.forgetDomain(cd.UID)
			return nil
		}
		return fmt.Errorf("remove ComputeDomain finalizer: %w", err)
	}
	r.assumedChannels.forgetDomain(cd.UID)
	log.FromContext(ctx).Info("removed ComputeDomain finalizer")
	return nil
}

func reconcileErrorReason(err error) string {
	switch {
	case apierrors.IsConflict(err):
		return "api_conflict"
	case apierrors.IsTooManyRequests(err):
		return "api_throttled"
	case apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err):
		return "api_timeout"
	default:
		return "other"
	}
}

func (r *ComputeDomainReconciler) reject(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
	reason string,
	message string,
	cause error,
) error {
	statusErr := r.setAccepted(ctx, cd, metav1.ConditionFalse, reason, message)
	switch {
	case cause != nil && statusErr != nil:
		return errors.Join(cause, statusErr)
	case cause != nil:
		return cause
	default:
		return statusErr
	}
}

func (r *ComputeDomainReconciler) setAccepted(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
	status metav1.ConditionStatus,
	reason string,
	message string,
) error {
	desired := metav1.Condition{
		Type:               resourcev1alpha1.ConditionAccepted,
		Status:             status,
		ObservedGeneration: cd.Generation,
		Reason:             reason,
		Message:            message,
	}
	updated := false
	err := retryStatusConflict(ctx, func() error {
		var current resourcev1alpha1.ComputeDomain
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(cd), &current); err != nil {
			return fmt.Errorf("refresh ComputeDomain before Accepted condition update: %w", err)
		}
		if current.UID != cd.UID {
			return apierrors.NewNotFound(resourcev1alpha1.GroupVersion.WithResource("computedomains").GroupResource(), cd.Name)
		}
		// Recheck Accepted on every retry so a stale failure cannot undo initialization.
		if meta.IsStatusConditionTrue(current.Status.Conditions, resourcev1alpha1.ConditionAccepted) {
			cd.Status = current.Status
			return nil
		}
		before := current.DeepCopy()
		changed := meta.SetStatusCondition(&current.Status.Conditions, desired)
		if current.Status.ObservedGeneration != cd.Generation {
			current.Status.ObservedGeneration = cd.Generation
			changed = true
		}
		if !changed {
			cd.Status = current.Status
			return nil
		}
		if err := r.Status().Patch(ctx, &current, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		cd.Status = current.Status
		updated = true
		return nil
	})
	if err != nil {
		return fmt.Errorf("update ComputeDomain Accepted condition: %w", err)
	}
	if !updated {
		return nil
	}
	log.FromContext(ctx).Info(
		"updated ComputeDomain Accepted condition",
		"status", status,
		"reason", reason,
	)
	if status == metav1.ConditionFalse && r.Observer != nil {
		r.Observer.DomainRejected(cd, reason, message)
	}
	return nil
}

const statusConflictRetryAttempts = 5

// retryStatusConflict retries optimistic lock conflicts until canceled or exhausted.
// Each attempt must reread live state and merge only the fields it owns.
func retryStatusConflict(ctx context.Context, attempt func() error) error {
	backoff := wait.Backoff{Duration: 10 * time.Millisecond, Factor: 2, Steps: statusConflictRetryAttempts}
	var lastErr error
	err := wait.ExponentialBackoffWithContext(ctx, backoff, func(context.Context) (bool, error) {
		lastErr = attempt()
		if apierrors.IsConflict(lastErr) {
			return false, nil
		}
		return true, lastErr
	})
	if errors.Is(err, wait.ErrWaitTimeout) && apierrors.IsConflict(lastErr) {
		return lastErr
	}
	return err
}
