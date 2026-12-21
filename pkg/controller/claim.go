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

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/computedomain"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/observability"

	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	reasonChannelBound       = "ChannelBound"
	reasonNoAvailableChannel = "NoAvailableChannel"
	reasonInvalidAllocation  = "InvalidAllocation"
)

type channelTargetState string

const (
	channelTargetBound  channelTargetState = "Bound"
	channelTargetFailed channelTargetState = "Failed"
)

// channelTarget tracks one claim allocation. Valid targets in the same domain
// and clique share a binding. Invalid targets receive their own failure status.
type channelTarget struct {
	Claim      *resourceapi.ResourceClaim
	Allocation resourceapi.DeviceRequestAllocationResult
	State      channelTargetState
	Reason     string
	Message    string
	Channel    *channelKey
}

func (target *channelTarget) setResult(
	state channelTargetState,
	reason, message string,
) {
	target.State = state
	target.Reason = reason
	target.Message = message
	target.Channel = nil
}

// applyBinding records the shared decision on a validated target. Callers keep
// failed targets unchanged and invoke this only after the binding write succeeds.
func (target *channelTarget) applyBinding(binding *resourcev1alpha1.ComputeDomainBinding, key cliqueKey) {
	if binding == nil {
		target.setResult(channelTargetFailed, reasonNoAvailableChannel,
			fmt.Sprintf("no actual-channel slot is available in clique %q within its reported capacity", key.CliqueID))
		return
	}
	target.State = channelTargetBound
	target.Reason = reasonChannelBound
	target.Message = fmt.Sprintf("actual channel %q is bound in clique %q", binding.ChannelID, binding.CliqueID)
	target.Channel = &channelKey{DriverName: binding.DriverName, CliqueID: binding.CliqueID, ChannelID: binding.ChannelID}
}

// singleChannelAllocation returns a result only for an unambiguous allocation.
// An unresolved claim can still keep an existing binding in use.
func singleChannelAllocation(claim *resourceapi.ResourceClaim) *resourceapi.DeviceRequestAllocationResult {
	if claim.Status.Allocation == nil || len(claim.Status.Allocation.Devices.Results) != 1 {
		return nil
	}
	allocation := &claim.Status.Allocation.Devices.Results[0]
	if allocation.Device != constants.ChannelDeviceName {
		return nil
	}
	return allocation
}

// buildCliqueTargets keeps invalid allocations so their claims can report failure.
// The lifecycle controller handles claims whose node or clique label is missing.
func buildCliqueTargets(
	cd *resourcev1alpha1.ComputeDomain,
	claims []resourceapi.ResourceClaim,
	inventory *nodeInventory,
	key cliqueKey,
) []*channelTarget {
	var targets []*channelTarget
	for i := range claims {
		claim := &claims[i]
		allocation := pendingChannelAllocation(claim)
		if allocation == nil || allocation.Driver != key.DriverName || inventory.nodeCliques[allocation.Pool] != key.CliqueID {
			continue
		}
		_, hasCapacity := inventory.nodeCapacities[nodeKey{allocation.Driver, allocation.Pool}]
		targets = append(targets, prepareChannelTarget(cd, claim, *allocation, key.CliqueID, hasCapacity))
	}
	return targets
}

// Terminal conditions apply to exactly one (driver, pool, device, share ID) tuple.
func pendingChannelAllocation(claim *resourceapi.ResourceClaim) *resourceapi.DeviceRequestAllocationResult {
	allocation := singleChannelAllocation(claim)
	if allocation == nil || !claim.DeletionTimestamp.IsZero() {
		return nil
	}
	shareID := allocationStatusShareID(allocation.ShareID)
	for _, status := range claim.Status.Devices {
		if status.Driver == allocation.Driver && status.Pool == allocation.Pool &&
			status.Device == allocation.Device && equalStringPointers(status.ShareID, shareID) {
			if meta.IsStatusConditionTrue(status.Conditions, constants.ChannelBoundCondition) ||
				meta.IsStatusConditionTrue(status.Conditions, constants.ChannelBindingFailedCondition) {
				return nil
			}
			break
		}
	}
	return allocation
}

func prepareChannelTarget(
	cd *resourcev1alpha1.ComputeDomain,
	claim *resourceapi.ResourceClaim,
	allocation resourceapi.DeviceRequestAllocationResult,
	clique string,
	hasCapacity bool,
) *channelTarget {
	target := &channelTarget{Claim: claim, Allocation: allocation}
	err := validateChannelAllocation(cd, &allocation, clique, hasCapacity)
	if err != nil {
		target.setResult(channelTargetFailed, reasonInvalidAllocation, err.Error())
	}
	return target
}

func validateChannelAllocation(
	cd *resourcev1alpha1.ComputeDomain,
	allocation *resourceapi.DeviceRequestAllocationResult,
	clique string, hasCapacity bool,
) error {
	if allocation.Driver != cd.Spec.DriverName {
		return fmt.Errorf(
			"allocated driver %q does not match ComputeDomain %s/%s driver %q",
			allocation.Driver,
			cd.Namespace,
			cd.Name,
			cd.Spec.DriverName,
		)
	}

	// These lists are allocation-contract declarations copied by the scheduler
	// from ResourceSlice. They are not the current condition values. Without
	// them, the scheduler cannot wait for binding success or react to failure.
	if !slices.Contains(allocation.BindingConditions, constants.ChannelBoundCondition) {
		return fmt.Errorf(
			"allocated abstract channel does not declare required binding condition %q",
			constants.ChannelBoundCondition,
		)
	}
	if !slices.Contains(allocation.BindingFailureConditions, constants.ChannelBindingFailedCondition) {
		return fmt.Errorf(
			"allocated abstract channel does not declare required binding failure condition %q",
			constants.ChannelBindingFailedCondition,
		)
	}
	if allocation.ShareID == nil {
		return fmt.Errorf("allocated abstract channel has no consumable-capacity share ID")
	}
	if clique == "" {
		return fmt.Errorf("allocation Node %q is missing or has no clique label", allocation.Pool)
	}
	if !hasCapacity {
		return fmt.Errorf("node (%s, %s) has no validated channel capacity", allocation.Driver, allocation.Pool)
	}
	return nil
}

func (r *ComputeDomainReconciler) publishCliqueTargets(
	ctx context.Context,
	domain *resourcev1alpha1.ComputeDomain,
	key cliqueKey,
	binding *resourcev1alpha1.ComputeDomainBinding,
	targets []*channelTarget,
) error {
	var combined error
	for _, target := range targets {
		if target.State != channelTargetFailed {
			target.applyBinding(binding, key)
		}
		// The first attempt uses the authoritative Claim from this reconcile.
		persisted, err := r.patchClaimDeviceStatusWithRetry(ctx, domain, target, target.Claim)
		if err != nil {
			combined = errors.Join(combined, err)
			continue
		}
		if persisted != nil {
			r.claimTransition(target.Claim, domain, *persisted)
			logPersistedClaimStatus(ctx, client.ObjectKeyFromObject(target.Claim).String(), *persisted)
		}
	}
	return combined
}

// logPersistedClaimStatus records one user-visible device status transition.
// Only the bound form carries the physical channel identity.
func logPersistedClaimStatus(ctx context.Context, claimKey string, status channelTarget) {
	values := []any{
		"ResourceClaim", claimKey,
		"request", status.Allocation.Request,
		"driver", status.Allocation.Driver,
		"pool", status.Allocation.Pool,
		"device", status.Allocation.Device,
		"state", status.State,
		"reason", status.Reason,
	}
	if status.Allocation.ShareID != nil {
		values = append(values, "shareID", string(*status.Allocation.ShareID))
	}
	if status.Channel != nil {
		values = append(values, "cliqueID", status.Channel.CliqueID, "channelID", status.Channel.ChannelID)
	}
	message := "persisted ResourceClaim channel state"
	if status.State == channelTargetBound {
		message = "persisted ResourceClaim channel binding"
	}
	log.FromContext(ctx).Info(message, values...)
}

func (r *ComputeDomainReconciler) patchClaimDeviceStatus(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
	target *channelTarget,
) (*channelTarget, error) {
	return r.patchClaimDeviceStatusWithRetry(ctx, cd, target, nil)
}

// An authoritative List can supply the first attempt's snapshot. Conflicts
// reload the Claim so a retry cannot write a result for an old allocation.
func (r *ComputeDomainReconciler) patchClaimDeviceStatusWithRetry(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
	target *channelTarget,
	snapshot *resourceapi.ResourceClaim,
) (*channelTarget, error) {
	var persisted *channelTarget
	err := retryStatusConflict(ctx, func() error {
		var err error
		persisted, err = r.patchClaimDeviceStatusOnce(ctx, cd, target, snapshot)
		snapshot = nil
		return err
	})
	return persisted, err
}

// patchClaimDeviceStatusOnce publishes the first terminal condition for this
// allocation and preserves device status for other shares.
func (r *ComputeDomainReconciler) patchClaimDeviceStatusOnce(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
	target *channelTarget,
	snapshot *resourceapi.ResourceClaim,
) (*channelTarget, error) {
	var current resourceapi.ResourceClaim
	key := client.ObjectKeyFromObject(target.Claim)
	if snapshot != nil {
		current = *snapshot.DeepCopy()
	} else {
		if err := r.APIReader.Get(ctx, key, &current); err != nil {
			if apierrors.IsNotFound(err) {
				return nil, nil
			}
			return nil, fmt.Errorf("refresh ResourceClaim %s before device status update: %w", key, err)
		}
	}
	if current.UID != target.Claim.UID {
		return nil, fmt.Errorf("ResourceClaim %s UID changed from %q to %q", key, target.Claim.UID, current.UID)
	}
	if current.Labels[constants.ComputeDomainUIDLabel] != string(cd.UID) {
		return nil, fmt.Errorf("ResourceClaim %s no longer belongs to ComputeDomain UID %q", key, cd.UID)
	}
	if !claimStillHasAllocation(&current, &target.Allocation) {
		return nil, nil
	}
	before := current.DeepCopy()
	status := allocatedDeviceStatus(&current, &target.Allocation)
	// The other queue may have written a terminal condition since we built the target.
	if meta.IsStatusConditionTrue(status.Conditions, constants.ChannelBoundCondition) ||
		meta.IsStatusConditionTrue(status.Conditions, constants.ChannelBindingFailedCondition) {
		return nil, nil
	}
	// Publish the preparation data and Bound in one patch: the scheduler may
	// bind the Pod as soon as it observes Bound=True.
	meta.SetStatusCondition(&status.Conditions, channelBoundCondition(target, current.Generation))
	if target.State == channelTargetBound {
		data, err := computedomain.ChannelData{
			ChannelID:        target.Channel.ChannelID,
			ComputeDomainUID: cd.UID,
		}.Encode()
		if err != nil {
			return nil, fmt.Errorf("encode channel data for ResourceClaim %s: %w", key, err)
		}
		status.Data = data
	} else {
		status.Data = nil
		meta.SetStatusCondition(&status.Conditions, channelBindingFailedCondition(target, current.Generation))
	}
	if err := r.Status().Patch(
		ctx,
		&current,
		client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}),
	); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("update channel device status for ResourceClaim %s: %w", key, err)
	}
	persisted := *target
	return &persisted, nil
}

func claimStillHasAllocation(claim *resourceapi.ResourceClaim, target *resourceapi.DeviceRequestAllocationResult) bool {
	current := singleChannelAllocation(claim)
	return current != nil && current.Driver == target.Driver && current.Pool == target.Pool && current.Device == target.Device &&
		equalStringPointers(allocationStatusShareID(current.ShareID), allocationStatusShareID(target.ShareID))
}

func channelBoundCondition(target *channelTarget, generation int64) metav1.Condition {
	status := metav1.ConditionFalse
	if target.State == channelTargetBound {
		status = metav1.ConditionTrue
	}
	return metav1.Condition{
		Type:               constants.ChannelBoundCondition,
		Status:             status,
		ObservedGeneration: generation,
		Reason:             target.Reason,
		Message:            target.Message,
	}
}

func channelBindingFailedCondition(target *channelTarget, generation int64) metav1.Condition {
	return metav1.Condition{
		Type:               constants.ChannelBindingFailedCondition,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: generation,
		Reason:             target.Reason,
		Message:            target.Message,
	}
}

func allocatedDeviceStatus(
	claim *resourceapi.ResourceClaim,
	allocation *resourceapi.DeviceRequestAllocationResult,
) *resourceapi.AllocatedDeviceStatus {
	shareID := allocationStatusShareID(allocation.ShareID)
	for i := range claim.Status.Devices {
		status := &claim.Status.Devices[i]
		if status.Driver == allocation.Driver &&
			status.Pool == allocation.Pool &&
			status.Device == allocation.Device &&
			equalStringPointers(status.ShareID, shareID) {
			return status
		}
	}
	claim.Status.Devices = append(claim.Status.Devices, resourceapi.AllocatedDeviceStatus{
		Driver:  allocation.Driver,
		Pool:    allocation.Pool,
		Device:  allocation.Device,
		ShareID: shareID,
	})
	return &claim.Status.Devices[len(claim.Status.Devices)-1]
}

func allocationStatusShareID(shareID *types.UID) *string {
	if shareID == nil {
		return nil
	}
	value := string(*shareID)
	return &value
}

func equalStringPointers(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func (r *ComputeDomainReconciler) claimTransition(
	claim *resourceapi.ResourceClaim,
	cd *resourcev1alpha1.ComputeDomain,
	status channelTarget,
) {
	if r.Observer != nil {
		r.Observer.ClaimTransition(claim, cd, observability.ClaimOutcome{
			State:   normalizeClaimState(status.State),
			Reason:  normalizeClaimReason(status.Reason),
			Message: status.Message,
		})
	}
}

func normalizeClaimState(state channelTargetState) string {
	if state == channelTargetBound {
		return observability.StateBound
	}
	return observability.StateFailed
}

func normalizeClaimReason(reason string) string {
	switch reason {
	case reasonChannelBound:
		return observability.ReasonNone
	case reasonNoAvailableChannel:
		return observability.ReasonNoAvailableChannel
	case reasonInvalidAllocation:
		return observability.ReasonInvalidAllocation
	default:
		return observability.ReasonOther
	}
}
