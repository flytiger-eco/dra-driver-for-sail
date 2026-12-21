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
	"slices"
	"strconv"
	"sync"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/observability"

	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type channelKey struct {
	DriverName string
	CliqueID   string
	ChannelID  string
}

type channelView struct {
	inventory       *nodeInventory
	owners          map[channelKey]types.UID
	assumedBindings map[assumedBindingKey]assumedChannelBinding
}

// Snapshot reservations before reading the index: another observer may see a newer
// binding and retire a reservation while this reconcile still holds an older view.
func (r *ComputeDomainReconciler) currentChannelView(ctx context.Context, key cliqueKey) (*channelView, []resourcev1alpha1.ComputeDomain, error) {
	inventory, err := r.currentNodeInventory(ctx)
	if err != nil {
		return nil, nil, err
	}
	assumptions := r.assumedChannels.snapshot(key)
	domains, err := r.domainsWithBindingInClique(ctx, key.CliqueID)
	if err != nil {
		return nil, nil, err
	}
	view := buildChannelView(inventory, domains, assumptions, key)
	r.assumedChannels.observe(key, domains)
	return view, domains, nil
}

// buildChannelView combines inventory with a private snapshot of cached bindings
// and local reservations so concurrent reconciles cannot change this view.
func buildChannelView(
	inventory *nodeInventory,
	domains []resourcev1alpha1.ComputeDomain,
	assumptions map[assumedBindingKey]assumedChannelBinding,
	clique cliqueKey,
) *channelView {
	view := &channelView{
		inventory:       inventory,
		owners:          make(map[channelKey]types.UID),
		assumedBindings: assumptions,
	}
	for i := range domains {
		domain := &domains[i]
		if binding := findBinding(domain.Status.Bindings, clique); binding != nil {
			view.owners[channelKey(*binding)] = domain.UID
		}
	}
	for key, assumption := range assumptions {
		view.owners[assumption.Channel] = key.DomainUID
	}
	return view
}

func (v *channelView) channelAvailable(key channelKey, domainUID types.UID) bool {
	owner, allocated := v.owners[key]
	return !allocated || owner == domainUID
}

func (v *channelView) selectChannel(
	clique cliqueKey,
	domainUID types.UID,
) (string, bool) {
	capacity := v.inventory.cliqueCapacities[clique]
	if clique.DriverName == constants.PPUDriverName {
		capacity = min(capacity, constants.MaxPPUChannelID)
	}
	// After a capacity cut, bindings above the new limit still occupy a slot.
	if int64(len(v.owners)) >= capacity {
		return "", false
	}
	// Channel 0 is reserved. Scan from 1 using an offset to avoid overflowing int64.
	for offset := int64(0); offset < capacity; offset++ {
		channelNumber := offset + 1
		channelID := strconv.FormatInt(channelNumber, 10)
		key := channelKey{
			DriverName: clique.DriverName,
			CliqueID:   clique.CliqueID,
			ChannelID:  channelID,
		}
		if !v.channelAvailable(key, domainUID) {
			continue
		}
		return channelID, true
	}
	return "", false
}

type bindingReferenceView struct {
	referencedCliques   map[cliqueKey]struct{}
	hasUnresolvedClaims bool
}

// buildBindingReferences includes deleting claims. A missing slice or unknown
// clique cannot prove that a binding is unused.
func buildBindingReferences(
	claims []resourceapi.ResourceClaim,
	inventory *nodeInventory,
) bindingReferenceView {
	references := bindingReferenceView{
		referencedCliques: make(map[cliqueKey]struct{}),
	}
	for i := range claims {
		allocation := singleChannelAllocation(&claims[i])
		if allocation == nil {
			references.hasUnresolvedClaims = true
			continue
		}
		cliqueID := inventory.nodeCliques[allocation.Pool]
		if cliqueID == "" {
			references.hasUnresolvedClaims = true
			continue
		}
		key := cliqueKey{DriverName: allocation.Driver, CliqueID: cliqueID}
		references.referencedCliques[key] = struct{}{}
	}
	return references
}

type bindingAction string

const (
	keepBinding       bindingAction = ""
	allocateBinding   bindingAction = "allocate"
	releaseBinding    bindingAction = "release"
	waitForReferences bindingAction = "wait"
)

type bindingDecision struct {
	action  bindingAction
	channel channelKey
}

// Planning is read-only. A prior assumption reserves a candidate, but only a
// persisted binding may authorize publishing Bound on a Claim.
func planBinding(
	cd *resourcev1alpha1.ComputeDomain,
	key cliqueKey,
	view *channelView,
	refs bindingReferenceView,
	needsBinding bool,
) bindingDecision {
	if existing := findBinding(cd.Status.Bindings, key); existing != nil {
		if _, referenced := refs.referencedCliques[key]; referenced || needsBinding {
			return bindingDecision{}
		}
		if refs.hasUnresolvedClaims {
			return bindingDecision{action: waitForReferences}
		}
		return bindingDecision{releaseBinding, channelKey(*existing)}
	}
	if needsBinding {
		if reserved, ok := view.assumedBindings[assumedBindingKey{DomainUID: cd.UID, Clique: key}]; ok {
			return bindingDecision{allocateBinding, reserved.Channel}
		}
		if id, ok := view.selectChannel(key, cd.UID); ok {
			return bindingDecision{allocateBinding, channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: id}}
		}
	}
	return bindingDecision{}
}

// Merge only this clique's entry into the freshly read Domain on each PATCH attempt.
func (d bindingDecision) apply(domain *resourcev1alpha1.ComputeDomain) {
	bindings := slices.DeleteFunc(domain.Status.Bindings, func(b resourcev1alpha1.ComputeDomainBinding) bool {
		return b.DriverName == d.channel.DriverName && b.CliqueID == d.channel.CliqueID
	})
	if d.action == allocateBinding {
		bindings = append(bindings, resourcev1alpha1.ComputeDomainBinding(d.channel))
	}
	domain.Status.Bindings = bindings
}

func findBinding(
	bindings []resourcev1alpha1.ComputeDomainBinding,
	key cliqueKey,
) *resourcev1alpha1.ComputeDomainBinding {
	for i := range bindings {
		binding := &bindings[i]
		if binding.DriverName == key.DriverName && binding.CliqueID == key.CliqueID {
			return binding
		}
	}
	return nil
}

// Apply the API write outcome to both views of ownership before scheduling another Domain.
func (r *ComputeDomainReconciler) commitBinding(
	ctx context.Context,
	domain *resourcev1alpha1.ComputeDomain,
	decision bindingDecision,
	view *channelView,
) error {
	channel := decision.channel
	unknown, patchErr := r.patchCliqueBinding(ctx, domain, decision)
	err := patchErr
	phase := "none"
	if decision.action == allocateBinding && (patchErr == nil || unknown) {
		view.owners[channel] = domain.UID
		state := assumedBindingCommitted
		if err != nil {
			state = assumedBindingAmbiguous
		}
		err = errors.Join(err, r.assumedChannels.record(domain.UID, channel, state))
	}
	if decision.action == releaseBinding && err == nil {
		delete(view.owners, channel)
		r.assumedChannels.forgetChannel(domain.UID, channel)
		r.bindingReleased(domain, channel)
		phase = "committed"
	}
	// A rejected retry can still have a reservation from an earlier timeout.
	if current, ok := r.assumedChannels.phase(domain.UID, channel); ok {
		phase = string(current)
	}
	logger := log.FromContext(ctx)
	if err != nil {
		logger = logger.WithValues("reason", reconcileErrorReason(err))
	}
	outcome := "persisted"
	if patchErr != nil {
		outcome = "error"
	}
	logger.Info("ComputeDomain clique binding mutation", "ComputeDomain", client.ObjectKeyFromObject(domain).String(),
		"computeDomainUID", domain.UID, "driverName", channel.DriverName, "cliqueID", channel.CliqueID, "channelID", channel.ChannelID,
		"operation", string(decision.action), "assumptionPhase", phase, "writeOutcome", outcome)
	return err
}

func bindingWriteDefinite(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsTooManyRequests(err)
}

func (r *ComputeDomainReconciler) patchCliqueBinding(
	ctx context.Context,
	desired *resourcev1alpha1.ComputeDomain,
	decision bindingDecision,
) (bool, error) {
	var unknown bool
	err := retryStatusConflict(ctx, func() error {
		var current resourcev1alpha1.ComputeDomain
		if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(desired), &current); err != nil {
			return err
		}
		// A domain recreated under the same name must never inherit this patch.
		if current.UID != desired.UID {
			return apierrors.NewNotFound(resourcev1alpha1.GroupVersion.WithResource("computedomains").GroupResource(), desired.Name)
		}
		before := current.DeepCopy()
		decision.apply(&current)
		if err := r.Status().Patch(ctx, &current, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			unknown = !bindingWriteDefinite(err)
			return err
		}
		desired.Status.Bindings = current.Status.Bindings
		return nil
	})
	if apierrors.IsConflict(err) {
		return false, fmt.Errorf("persist clique binding for %s/%s: retries exhausted: %w", desired.Namespace, desired.Name, err)
	}
	return unknown, err
}

func (r *ComputeDomainReconciler) bindingReleased(cd *resourcev1alpha1.ComputeDomain, channel channelKey) {
	if r.Observer != nil {
		r.Observer.BindingReleased(cd, observability.ChannelRef(channel))
	}
}

type assumedBindingKey struct {
	DomainUID types.UID
	Clique    cliqueKey
}

type assumedBindingPhase string

const (
	assumedBindingAmbiguous assumedBindingPhase = "ambiguous"
	assumedBindingCommitted assumedBindingPhase = "committed"
)

type assumedChannelBinding struct {
	Channel channelKey
	Phase   assumedBindingPhase
}

// channelAssumptions reserves channels between a status write and informer
// observation. Both acknowledged and ambiguous writes hold their channel.
type channelAssumptions struct {
	mu                sync.RWMutex
	byDomainAndClique map[assumedBindingKey]assumedChannelBinding
	byChannel         map[channelKey]types.UID
}

// record atomically retains channels after a status-write result. A committed
// assumption must never be downgraded by a later ambiguous retry.
func (a *channelAssumptions) record(
	domainUID types.UID,
	channel channelKey,
	phase assumedBindingPhase,
) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.initializeLocked()

	domainClique := assumptionKey(domainUID, channel)
	if existing, found := a.byDomainAndClique[domainClique]; found && existing.Channel != channel {
		return fmt.Errorf(
			"ComputeDomain UID %q already assumes channel %q in clique %q",
			domainUID,
			existing.Channel.ChannelID,
			channel.CliqueID,
		)
	}
	if owner, found := a.byChannel[channel]; found && owner != domainUID {
		return fmt.Errorf(
			"channel %q in clique %q is already assumed by ComputeDomain UID %q",
			channel.ChannelID,
			channel.CliqueID,
			owner,
		)
	}
	if existing, found := a.byDomainAndClique[domainClique]; found &&
		existing.Phase == assumedBindingCommitted && phase == assumedBindingAmbiguous {
		return nil
	}
	a.byDomainAndClique[domainClique] = assumedChannelBinding{
		Channel: channel,
		Phase:   phase,
	}
	a.byChannel[channel] = domainUID
	return nil
}

func (a *channelAssumptions) countForClique(clique cliqueKey) int {
	a.mu.RLock()
	defer a.mu.RUnlock()
	count := 0
	for key := range a.byDomainAndClique {
		if key.Clique == clique {
			count++
		}
	}
	return count
}

func (a *channelAssumptions) hasAmbiguousForClique(clique cliqueKey) bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for key, assumption := range a.byDomainAndClique {
		if key.Clique == clique && assumption.Phase == assumedBindingAmbiguous {
			return true
		}
	}
	return false
}

func (a *channelAssumptions) phase(domainUID types.UID, channel channelKey) (assumedBindingPhase, bool) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	assumption, found := a.byDomainAndClique[assumptionKey(domainUID, channel)]
	return assumption.Phase, found && assumption.Channel == channel
}

// observe removes assumptions only after the cached object stream contains a
// durable binding for the same ComputeDomain and clique. Absence is not
// confirmation: it may merely be the stale-cache window this structure
// exists to cover.
func (a *channelAssumptions) observe(clique cliqueKey, domains []resourcev1alpha1.ComputeDomain) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.byDomainAndClique) == 0 {
		return
	}

	for i := range domains {
		if binding := findBinding(domains[i].Status.Bindings, clique); binding != nil {
			a.forgetChannelLocked(domains[i].UID, channelKey(*binding))
		}
	}
}

func (a *channelAssumptions) forgetChannel(uid types.UID, channel channelKey) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.forgetChannelLocked(uid, channel)
}

func (a *channelAssumptions) forgetChannelLocked(uid types.UID, channel channelKey) {
	key := assumptionKey(uid, channel)
	if existing, ok := a.byDomainAndClique[key]; ok && existing.Channel == channel {
		delete(a.byDomainAndClique, key)
		delete(a.byChannel, channel)
	}
}

func (a *channelAssumptions) snapshot(clique cliqueKey) map[assumedBindingKey]assumedChannelBinding {
	a.mu.RLock()
	defer a.mu.RUnlock()
	out := make(map[assumedBindingKey]assumedChannelBinding)
	for key, entry := range a.byDomainAndClique {
		if key.Clique == clique {
			out[key] = entry
		}
	}
	return out
}

// forgetDomain releases local reservations after finalization, deletion, or UID replacement.
func (a *channelAssumptions) forgetDomain(domainUID types.UID) {
	a.mu.Lock()
	defer a.mu.Unlock()

	for key, assumption := range a.byDomainAndClique {
		if key.DomainUID == domainUID {
			a.forgetChannelLocked(domainUID, assumption.Channel)
		}
	}
}

func assumptionKey(domainUID types.UID, channel channelKey) assumedBindingKey {
	return assumedBindingKey{
		DomainUID: domainUID,
		Clique: cliqueKey{
			DriverName: channel.DriverName,
			CliqueID:   channel.CliqueID,
		},
	}
}

func (a *channelAssumptions) initializeLocked() {
	if a.byDomainAndClique == nil {
		a.byDomainAndClique = make(map[assumedBindingKey]assumedChannelBinding)
	}
	if a.byChannel == nil {
		a.byChannel = make(map[channelKey]types.UID)
	}
}

func (r *ComputeDomainReconciler) addAssumedKeys(set map[cliqueKey]struct{}, uid types.UID) {
	r.assumedChannels.mu.RLock()
	defer r.assumedChannels.mu.RUnlock()
	for key := range r.assumedChannels.byDomainAndClique {
		if key.DomainUID == uid {
			set[key.Clique] = struct{}{}
		}
	}
}

func (r *ComputeDomainReconciler) addAssumedCliqueKeys(set map[cliqueKey]struct{}, cliqueID string) {
	r.assumedChannels.mu.RLock()
	defer r.assumedChannels.mu.RUnlock()
	for key := range r.assumedChannels.byDomainAndClique {
		if key.Clique.CliqueID == cliqueID {
			set[key.Clique] = struct{}{}
		}
	}
}
