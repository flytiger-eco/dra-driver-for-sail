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

package observability

import (
	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/client-go/tools/events"
)

const (
	StateBound  = "bound"
	StateFailed = "failed"

	ReasonNone               = "none"
	ReasonNoAvailableChannel = "no_available_channel"
	ReasonInvalidAllocation  = "invalid_allocation"
	ReasonOther              = "other"
)

// ClaimOutcome is one normalized, user-visible ResourceClaim channel-binding
// result. State and Reason are restricted to the bounded enums above so they
// stay safe to use as event reasons and metric labels.
type ClaimOutcome struct {
	State   string
	Reason  string
	Message string
}

// ChannelRef identifies one physical channel by its stable identity tuple.
type ChannelRef struct {
	DriverName string
	CliqueID   string
	ChannelID  string
}

type EventObserver struct {
	Recorder events.EventRecorder
}

func (o *EventObserver) DomainRejected(cd *resourcev1alpha1.ComputeDomain, reason, message string) {
	if o == nil || o.Recorder == nil {
		return
	}
	o.Recorder.Eventf(cd, nil, corev1.EventTypeWarning, reason, "ValidateComputeDomain", "%s", message)
}

func (o *EventObserver) ClaimTransition(
	claim *resourceapi.ResourceClaim,
	cd *resourcev1alpha1.ComputeDomain,
	outcome ClaimOutcome,
) {
	if o == nil || o.Recorder == nil {
		return
	}
	eventType := corev1.EventTypeWarning
	eventReason := "InvalidAllocation"
	action := "RejectChannelAllocation"
	if outcome.State == StateBound {
		eventType = corev1.EventTypeNormal
		eventReason = "ChannelBound"
		action = "BindChannel"
	} else if outcome.Reason == ReasonNoAvailableChannel {
		eventReason = "NoAvailableChannel"
		action = "SelectChannel"
	}
	o.Recorder.Eventf(claim, cd, eventType, eventReason, action, "%s", outcome.Message)
}

func (o *EventObserver) BindingReleased(cd *resourcev1alpha1.ComputeDomain, channel ChannelRef) {
	if o == nil || o.Recorder == nil {
		return
	}
	o.Recorder.Eventf(
		cd,
		nil,
		corev1.EventTypeNormal,
		"ChannelReleased",
		"ReleaseChannel",
		"Released channel %s for driver %s in clique %s",
		channel.ChannelID,
		channel.DriverName,
		channel.CliqueID,
	)
}
