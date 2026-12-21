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
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	resourceapi "k8s.io/api/resource/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
)

func resourceDevices(info channelprovider.NodeInfo) []resourceapi.Device {
	capacity := *apiresource.NewQuantity(int64(info.ChannelCapacity), apiresource.DecimalSI)
	one := *apiresource.NewQuantity(1, apiresource.DecimalSI)

	return []resourceapi.Device{{
		Name: constants.ChannelDeviceName,
		Capacity: map[resourceapi.QualifiedName]resourceapi.DeviceCapacity{
			resourceapi.QualifiedName(constants.ChannelCapacityName): {
				Value: capacity,
				RequestPolicy: &resourceapi.CapacityRequestPolicy{
					Default: &one,
					ValidRange: &resourceapi.CapacityRequestPolicyRange{
						Min: &one,
						Max: &one,
					},
				},
			},
		},
		BindsToNode:              ptr.To(true),
		BindingConditions:        []string{constants.ChannelBoundCondition},
		BindingFailureConditions: []string{constants.ChannelBindingFailedCondition},
		AllowMultipleAllocations: ptr.To(true),
	}}
}
