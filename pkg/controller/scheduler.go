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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// cliqueKey identifies one scheduling queue item. Workers can process different
// cliques concurrently, but only one worker allocates within a clique at a time.
type cliqueKey struct {
	DriverName string
	CliqueID   string
}

// cliqueReconciler schedules claims with a known clique. The domain queue handles the rest.
type cliqueReconciler struct{ owner *ComputeDomainReconciler }

// DefaultChannelSchedulerWorkers preserves the controller's historical concurrency.
const DefaultChannelSchedulerWorkers = 8

// API errors use workqueue backoff. Ambiguous writes and unresolved references
// get a targeted retry. A periodic scan catches missed events.
const (
	targetedCliqueRetryInterval = 30 * time.Second
	fullCliqueRepairInterval    = 5 * time.Minute
)

func (r *cliqueReconciler) Reconcile(ctx context.Context, request cliqueKey) (reconcile.Result, error) {
	ctx = log.IntoContext(ctx, log.FromContext(ctx).WithValues(
		"driverName", request.DriverName,
		"cliqueID", request.CliqueID,
	))
	started := time.Now()
	outcome, err := r.owner.reconcileClique(ctx, request)
	logger := log.FromContext(ctx)
	if err != nil {
		logger.Error(err, "clique scheduling reconciliation failed", "duration", time.Since(started))
	} else {
		logger.V(2).Info("clique scheduling reconciliation completed", "duration", time.Since(started))
	}
	if err != nil || !outcome.NeedsRetry {
		return reconcile.Result{}, err
	}
	return reconcile.Result{RequeueAfter: targetedCliqueRetryInterval}, nil
}

type cliqueReconcileOutcome struct {
	NeedsRetry          bool
	allocated, released int
}

func (r *ComputeDomainReconciler) reconcileClique(ctx context.Context, key cliqueKey) (cliqueReconcileOutcome, error) {
	var outcome cliqueReconcileOutcome
	view, owners, err := r.currentChannelView(ctx, key)
	if err != nil {
		return outcome, err
	}
	domains, err := r.domainsForClique(ctx, key, view, owners)
	if err != nil {
		return outcome, err
	}
	slices.SortFunc(domains, func(a, b resourcev1alpha1.ComputeDomain) int {
		return cmp.Or(
			cmp.Compare(a.CreationTimestamp.Time.UnixNano(), b.CreationTimestamp.Time.UnixNano()),
			cmp.Compare(a.Namespace, b.Namespace),
			cmp.Compare(a.Name, b.Name),
			cmp.Compare(string(a.UID), string(b.UID)),
		)
	})
	var combined error
	for i := range domains {
		if err := r.reconcileDomainInClique(ctx, &domains[i], key, view, &outcome); err != nil {
			combined = errors.Join(combined, err)
		}
	}
	outcome.NeedsRetry = outcome.NeedsRetry || r.assumedChannels.hasAmbiguousForClique(key)
	result := "success"
	if combined != nil {
		result = "retry"
	}
	log.FromContext(ctx).V(2).Info(
		"reconciled clique channel scheduling state",
		"capacity", view.inventory.cliqueCapacities[key],
		"occupied", len(view.owners),
		"assumptions", r.assumedChannels.countForClique(key),
		"allocated", outcome.allocated,
		"released", outcome.released,
		"result", result,
	)
	return outcome, combined
}

// The cached candidate identifies the Domain. Only live state authorizes a binding
// change or a terminal Claim condition.
func (r *ComputeDomainReconciler) reconcileDomainInClique(
	ctx context.Context,
	candidate *resourcev1alpha1.ComputeDomain,
	key cliqueKey,
	view *channelView,
	outcome *cliqueReconcileOutcome,
) error {
	var domain resourcev1alpha1.ComputeDomain
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(candidate), &domain); err != nil {
		if apierrors.IsNotFound(err) {
			r.assumedChannels.forgetDomain(candidate.UID)
			return nil
		}
		return fmt.Errorf("refresh ComputeDomain %s for clique scheduling: %w", client.ObjectKeyFromObject(candidate), err)
	}
	if domain.UID != candidate.UID {
		r.assumedChannels.forgetDomain(candidate.UID)
		return nil
	}
	binding := findBinding(domain.Status.Bindings, key)
	if binding != nil {
		view.owners[channelKey(*binding)] = domain.UID
	} else {
		// A live GET after an acknowledged allocation can confirm that its release
		// succeeded even when the release response was lost. An ambiguous
		// allocation, on the other hand, may still reach the API server.
		assumption := assumedBindingKey{DomainUID: domain.UID, Clique: key}
		if reserved, ok := view.assumedBindings[assumption]; ok && reserved.Phase == assumedBindingCommitted {
			r.assumedChannels.forgetChannel(domain.UID, reserved.Channel)
			delete(view.assumedBindings, assumption)
			delete(view.owners, reserved.Channel)
		}
	}
	if !domain.DeletionTimestamp.IsZero() || !meta.IsStatusConditionTrue(domain.Status.Conditions, resourcev1alpha1.ConditionAccepted) {
		return nil
	}
	terminating, err := r.namespaceTerminating(ctx, domain.Namespace)
	if err != nil || terminating {
		return err
	}
	claims, err := r.authoritativeClaimsForDomain(ctx, &domain)
	if err != nil {
		return err
	}
	targets := buildCliqueTargets(&domain, claims, view.inventory, key)
	if binding == nil && len(targets) == 0 {
		return nil
	}

	needsBinding := slices.ContainsFunc(targets, func(target *channelTarget) bool {
		return target.State != channelTargetFailed
	})
	references := buildBindingReferences(claims, view.inventory)
	decision := planBinding(&domain, key, view, references, needsBinding)
	switch decision.action {
	case waitForReferences:
		outcome.NeedsRetry = true
	case allocateBinding, releaseBinding:
		if err := r.commitBinding(ctx, &domain, decision, view); err != nil {
			return err
		}
		if decision.action == allocateBinding {
			outcome.allocated++
		} else {
			outcome.released++
		}
		binding = findBinding(domain.Status.Bindings, key)
	}
	return r.publishCliqueTargets(ctx, &domain, key, binding, targets)
}

// domainsForClique selects cached candidates from persisted bindings, local
// assumptions, and Claims allocated to the clique's pools. Binding and assumed
// owners remain candidates after their last Claim or Node disappears, so release
// and retry can progress. The caller refreshes candidates before scheduling.
func (r *ComputeDomainReconciler) domainsForClique(
	ctx context.Context,
	key cliqueKey,
	view *channelView,
	boundDomains []resourcev1alpha1.ComputeDomain,
) ([]resourcev1alpha1.ComputeDomain, error) {
	domainsByUID := make(map[types.UID]resourcev1alpha1.ComputeDomain, len(boundDomains))
	for _, domain := range boundDomains {
		if findBinding(domain.Status.Bindings, key) != nil {
			domainsByUID[domain.UID] = domain
		}
	}

	// Collect both reference sources before resolving each remaining UID once.
	type claimDomainReference struct {
		namespace string
		domainUID types.UID
	}
	claimReferences := make(map[claimDomainReference]struct{})
	domainUIDsToResolve := make(map[types.UID]struct{}, len(view.assumedBindings))
	for assumption := range view.assumedBindings {
		domainUIDsToResolve[assumption.DomainUID] = struct{}{}
	}
	// Topology also routes Claims whose pools currently provide no valid
	// capacity. Their binding failure still belongs to this clique worker.
	for nodeName, cliqueID := range view.inventory.nodeCliques {
		if cliqueID != key.CliqueID {
			continue
		}
		claims, err := r.claimsForPool(ctx, key.DriverName, nodeName)
		if err != nil {
			return nil, err
		}
		for _, claim := range claims {
			uid := types.UID(claim.Labels[constants.ComputeDomainUIDLabel])
			if uid == "" {
				continue
			}
			claimReferences[claimDomainReference{namespace: claim.Namespace, domainUID: uid}] = struct{}{}
			domainUIDsToResolve[uid] = struct{}{}
		}
	}

	// Assumptions identify owners directly. A Claim reference also requires the
	// Claim and Domain to share a namespace.
	for uid := range domainUIDsToResolve {
		if _, alreadySelected := domainsByUID[uid]; alreadySelected {
			continue
		}
		domains, err := r.domainsForUID(ctx, uid)
		if err != nil {
			return nil, err
		}
		_, assumed := view.assumedBindings[assumedBindingKey{DomainUID: uid, Clique: key}]
		for _, domain := range domains {
			_, referenced := claimReferences[claimDomainReference{namespace: domain.Namespace, domainUID: uid}]
			if assumed || referenced {
				domainsByUID[domain.UID] = domain
			}
		}
	}
	domains := make([]resourcev1alpha1.ComputeDomain, 0, len(domainsByUID))
	for _, domain := range domainsByUID {
		domains = append(domains, domain)
	}
	return domains, nil
}

func (r *ComputeDomainReconciler) authoritativeClaimsForDomain(
	ctx context.Context,
	domain *resourcev1alpha1.ComputeDomain,
) ([]resourceapi.ResourceClaim, error) {
	var claims resourceapi.ResourceClaimList
	if err := r.APIReader.List(
		ctx,
		&claims,
		client.InNamespace(domain.Namespace),
		client.MatchingLabels{constants.ComputeDomainUIDLabel: string(domain.UID)},
	); err != nil {
		return nil, fmt.Errorf("authoritatively list ResourceClaims for ComputeDomain %s/%s: %w", domain.Namespace, domain.Name, err)
	}
	return claims.Items, nil
}
