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
	"encoding/json"
	"fmt"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/computedomain"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
)

// resolvePreparation accepts only the current node's single allocated channel.
// The controller publishes the physical ID with Bound on the matching share.
func (d *Driver) resolvePreparation(claim *resourceapi.ResourceClaim) (claimCDIMetadata, error) {
	if claim.Status.Allocation == nil || len(claim.Status.Allocation.Devices.Results) != 1 {
		return claimCDIMetadata{}, fmt.Errorf("expected exactly one channel allocation")
	}
	result := claim.Status.Allocation.Devices.Results[0]
	if result.Driver != d.nodeInfo.DriverName || result.Pool != d.config.NodeName || result.Device != constants.ChannelDeviceName {
		return claimCDIMetadata{}, fmt.Errorf("allocation driver %q pool %q device %q does not match driver %q pool %q device %q",
			result.Driver, result.Pool, result.Device, d.nodeInfo.DriverName, d.config.NodeName, constants.ChannelDeviceName)
	}
	if result.ShareID == nil || *result.ShareID == "" {
		return claimCDIMetadata{}, fmt.Errorf("channel allocation has no share ID")
	}

	// Other shares can still have status entries after reallocation.
	var bound *resourceapi.AllocatedDeviceStatus
	for i := range claim.Status.Devices {
		status := &claim.Status.Devices[i]
		if status.Driver != result.Driver || status.Pool != result.Pool || status.Device != result.Device ||
			status.ShareID == nil || *status.ShareID != string(*result.ShareID) {
			continue
		}
		if bound != nil {
			return claimCDIMetadata{}, fmt.Errorf("duplicate device status for share ID %q", *result.ShareID)
		}
		bound = status
	}
	if bound == nil || !meta.IsStatusConditionTrue(bound.Conditions, constants.ChannelBoundCondition) ||
		meta.IsStatusConditionTrue(bound.Conditions, constants.ChannelBindingFailedCondition) {
		return claimCDIMetadata{}, fmt.Errorf("no successful binding for share ID %q", *result.ShareID)
	}
	if bound.Data == nil {
		return claimCDIMetadata{}, fmt.Errorf("missing channel data for share ID %q", *result.ShareID)
	}
	var data computedomain.ChannelData
	if err := json.Unmarshal(bound.Data.Raw, &data); err != nil {
		return claimCDIMetadata{}, fmt.Errorf("decode channel data: %w", err)
	}
	if data.ComputeDomainUID == "" || string(data.ComputeDomainUID) != claim.Labels[constants.ComputeDomainUIDLabel] {
		return claimCDIMetadata{}, fmt.Errorf("ComputeDomain UID %q does not match Claim label %q", data.ComputeDomainUID, constants.ComputeDomainUIDLabel)
	}
	metadata := claimCDIMetadata{
		Claim: kubeletplugin.NamespacedObject{
			NamespacedName: types.NamespacedName{Namespace: claim.Namespace, Name: claim.Name},
			UID:            claim.UID,
		},
		ComputeDomainUID: data.ComputeDomainUID,
		ShareID:          *result.ShareID,
		ChannelID:        data.ChannelID,
	}
	return metadata, validateClaimCDIMetadata(metadata)
}
