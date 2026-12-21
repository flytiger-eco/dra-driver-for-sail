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

package nodeplugin

import (
	"context"
	"os"
	"testing"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

// The typed Kubernetes client can receive protobuf even though the controller
// sends a JSON status patch. The nested data must still decode as JSON.
func TestPrepareFromProtobufClaim(t *testing.T) {
	claim := testClaim(t, "claim-uid")
	delete(claim.Labels, constants.ComputeDomainNameLabel)
	wire, err := claim.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var received resourceapi.ResourceClaim
	if err := received.Unmarshal(wire); err != nil {
		t.Fatal(err)
	}
	provider := testProvider(testNodeInfo())
	prepareOne(t, newTestDriver(t, t.TempDir(), provider), &received)
	if requests := provider.PrepareRequests(); len(requests) != 1 || requests[0] != "3" {
		t.Fatalf("PrepareChannel requests = %v, want [3]", requests)
	}
}

func TestPrepareRejectsInvalidClaimEvenWithExistingCDI(t *testing.T) {
	root, info := t.TempDir(), testNodeInfo()
	provider := testProvider(info)
	driver := newTestDriver(t, root, provider)
	valid := testClaim(t, "claim-uid")
	prepareOne(t, driver, valid)
	path := claimCDISpecPath(root, info.DriverName, valid.UID)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	// A retry of the same RPC cannot repair a bad Claim snapshot. Even a
	// valid local CDI must not let us skip validation of the current share.
	for _, test := range []struct {
		name   string
		change func(*resourceapi.ResourceClaim)
	}{
		{"no allocation", func(c *resourceapi.ResourceClaim) { c.Status.Allocation = nil }},
		{"no result", func(c *resourceapi.ResourceClaim) { c.Status.Allocation.Devices.Results = nil }},
		{"multiple results", func(c *resourceapi.ResourceClaim) {
			d := &c.Status.Allocation.Devices
			d.Results = append(d.Results, d.Results[0])
		}},
		{"wrong node", func(c *resourceapi.ResourceClaim) {
			c.Status.Allocation.Devices.Results[0].Pool = "worker-1"
			c.Status.Devices[0].Pool = "worker-1"
		}},
		{"other driver", func(c *resourceapi.ResourceClaim) {
			c.Status.Allocation.Devices.Results[0].Driver = "other.example.com"
			c.Status.Devices[0].Driver = "other.example.com"
		}},
		{"other device", func(c *resourceapi.ResourceClaim) {
			c.Status.Allocation.Devices.Results[0].Device = "other"
			c.Status.Devices[0].Device = "other"
		}},
		{"no share", func(c *resourceapi.ResourceClaim) { c.Status.Allocation.Devices.Results[0].ShareID = nil }},
		{"no status", func(c *resourceapi.ResourceClaim) { c.Status.Devices = nil }},
		{"duplicate status", func(c *resourceapi.ResourceClaim) {
			c.Status.Devices = append(c.Status.Devices, c.Status.Devices[0])
		}},
		{"wrong status driver", func(c *resourceapi.ResourceClaim) { c.Status.Devices[0].Driver = "other.example.com" }},
		{"wrong status pool", func(c *resourceapi.ResourceClaim) { c.Status.Devices[0].Pool = "worker-1" }},
		{"wrong status device", func(c *resourceapi.ResourceClaim) { c.Status.Devices[0].Device = "other" }},
		{"missing status share", func(c *resourceapi.ResourceClaim) { c.Status.Devices[0].ShareID = nil }},
		{"stale status share", func(c *resourceapi.ResourceClaim) { c.Status.Devices[0].ShareID = ptr.To("old-share") }},
		{"not bound", func(c *resourceapi.ResourceClaim) { c.Status.Devices[0].Conditions[0].Status = metav1.ConditionFalse }},
		{"bound and failed", func(c *resourceapi.ResourceClaim) {
			s := &c.Status.Devices[0]
			s.Conditions = append(s.Conditions, metav1.Condition{Type: constants.ChannelBindingFailedCondition, Status: metav1.ConditionTrue})
		}},
		{"missing domain UID", func(c *resourceapi.ResourceClaim) { delete(c.Labels, constants.ComputeDomainUIDLabel) }},
		{"same name different domain", func(c *resourceapi.ResourceClaim) { c.Labels[constants.ComputeDomainUIDLabel] = "replacement" }},
		{"missing data", func(c *resourceapi.ResourceClaim) {
			c.Status.Devices[0].Data = nil
			c.Status.Devices[0].Conditions[0].Message = `actual channel "3" is bound in clique "clique-a"`
		}},
		{"malformed data", func(c *resourceapi.ResourceClaim) { c.Status.Devices[0].Data.Raw = []byte("{") }},
		{"noncanonical channel", func(c *resourceapi.ResourceClaim) {
			c.Status.Devices[0].Data.Raw = []byte(`{"channelID":"03","computeDomainUID":"domain-uid"}`)
		}},
		{"same share changed channel", func(c *resourceapi.ResourceClaim) {
			c.Status.Devices[0].Data.Raw = []byte(`{"channelID":"4","computeDomainUID":"domain-uid"}`)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			claim := valid.DeepCopy()
			test.change(claim)
			if devices, err := driver.prepareClaim(t.Context(), claim); err == nil || retryable(err) || len(devices) != 0 {
				t.Fatalf("Prepare = %v, %v, want permanent error without devices", devices, err)
			}
			if got := len(provider.PrepareRequests()); got != 1 {
				t.Fatalf("provider calls = %d, want only the initial Prepare", got)
			}
			if after, err := os.ReadFile(path); err != nil || string(after) != string(before) {
				t.Fatalf("invalid Claim changed existing CDI: %v", err)
			}
		})
	}
}

func TestPrepareReplacesCDIForNewShare(t *testing.T) {
	for _, channel := range []string{"3", "4"} {
		t.Run("channel-"+channel, func(t *testing.T) {
			root, info := t.TempDir(), testNodeInfo()
			provider := testProvider(info)
			driver := newTestDriver(t, root, provider)
			claim := testClaim(t, "claim-uid")
			prepareOne(t, driver, claim)

			// The old Bound status still exists. Only the new share is relevant,
			// including when the channel and device edits happen to be identical.
			const nextShare = "22222222-2222-2222-2222-222222222222"
			claim.Status.Allocation.Devices.Results[0].ShareID = ptr.To(types.UID(nextShare))
			next := claim.Status.Devices[0].DeepCopy()
			next.ShareID = ptr.To(nextShare)
			if channel == "4" {
				next.Data.Raw = []byte(`{"channelID":"4","computeDomainUID":"domain-uid"}`)
			}
			claim.Status.Devices = append(claim.Status.Devices, *next)
			provider.PrepareChannelFunc = func(_ context.Context, id string) (cdispec.ContainerEdits, error) {
				if id != channel {
					t.Fatalf("provider received channel %s, want %s", id, channel)
				}
				edits := testContainerEdits()
				if id == "4" {
					edits.DeviceNodes[0].Path = "/dev/alixpu-caps-imex-channels/channel4"
					edits.DeviceNodes[0].Minor = 4
				}
				return edits, nil
			}
			device := prepareOne(t, driver, claim)
			if device.ShareID == nil || *device.ShareID != nextShare {
				t.Fatalf("device = %+v, want new share", device)
			}
			spec, edits, err := readClaimCDISpec(root, info.DriverName, claim.UID)
			if err != nil || spec == nil || spec.ShareID != nextShare || spec.ChannelID != channel {
				t.Fatalf("CDI metadata = %+v, %v, want new share and channel %s", spec, err, channel)
			}
			if edits == nil || len(edits.DeviceNodes) != 1 || edits.DeviceNodes[0].Path != "/dev/alixpu-caps-imex-channels/channel"+channel {
				t.Fatalf("CDI edits = %+v, want channel %s", edits, channel)
			}
		})
	}
}
