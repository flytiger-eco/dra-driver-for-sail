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
	"strings"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"

	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/client-go/tools/events"
)

func TestEventObserverEmitsUserVisibleTransitions(t *testing.T) {
	recorder := events.NewFakeRecorder(10)
	observer := &EventObserver{Recorder: recorder}
	cd := &resourcev1alpha1.ComputeDomain{}
	claim := &resourceapi.ResourceClaim{}

	observer.DomainRejected(cd, "InvalidProfile", "profile is invalid")
	observer.ClaimTransition(claim, cd, ClaimOutcome{StateFailed, ReasonInvalidAllocation, "pool is incomplete"})
	observer.ClaimTransition(claim, cd, ClaimOutcome{StateFailed, ReasonNoAvailableChannel, "capacity is exhausted"})
	observer.ClaimTransition(claim, cd, ClaimOutcome{StateFailed, ReasonInvalidAllocation, "allocation is malformed"})
	observer.ClaimTransition(claim, cd, ClaimOutcome{StateBound, ReasonNone, "channel 1 is bound"})
	observer.BindingReleased(cd, ChannelRef{
		DriverName: "driver.example.com",
		CliqueID:   "clique-a",
		ChannelID:  "1",
	})

	wants := []string{
		"Warning InvalidProfile profile is invalid",
		"Warning InvalidAllocation pool is incomplete",
		"Warning NoAvailableChannel capacity is exhausted",
		"Warning InvalidAllocation allocation is malformed",
		"Normal ChannelBound channel 1 is bound",
		"Normal ChannelReleased Released channel 1 for driver driver.example.com in clique clique-a",
	}
	for _, want := range wants {
		select {
		case got := <-recorder.Events:
			if !strings.Contains(got, want) {
				t.Fatalf("event = %q, want %q", got, want)
			}
		default:
			t.Fatalf("missing event %q", want)
		}
	}
}
