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

package query

import (
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

func podReady(pod *corev1.Pod, container string) bool {
	if pod == nil || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return false
	}
	ready := false
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			ready = true
		}
	}
	if !ready {
		return false
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == container {
			return status.Ready
		}
	}
	return false
}

func podOwnedBy(pod *corev1.Pod, ownerUID types.UID) bool {
	if pod == nil || ownerUID == "" {
		return false
	}
	for _, owner := range pod.OwnerReferences {
		if owner.UID == ownerUID && owner.Controller != nil && *owner.Controller {
			return true
		}
	}
	return false
}

// sliceBelongsToNode treats the driver-owned pool name as the canonical Node
// identity and separately verifies ownership by the current Node UID.
func sliceBelongsToNode(slice *resourcev1.ResourceSlice, node *corev1.Node, driver string) bool {
	if slice == nil || node == nil || node.UID == "" || slice.Spec.Driver != driver || slice.Spec.Pool.Name != node.Name {
		return false
	}
	for _, owner := range slice.OwnerReferences {
		if owner.Kind == "Node" && owner.UID == node.UID {
			return true
		}
	}
	return false
}

// validateNodeSlices requires the newest published generation to be complete.
// An older complete generation cannot prove that the current plugin is ready.
func validateNodeSlices(node *corev1.Node, driver string, published []resourcev1.ResourceSlice) error {
	var current []*resourcev1.ResourceSlice
	var generation int64
	for i := range published {
		slice := &published[i]
		// Select the published generation before checking ownership/readiness.
		// Filtering invalid new Slices first could accept an obsolete generation.
		if slice.Spec.Driver != driver || slice.Spec.Pool.Name != node.Name {
			continue
		}
		if len(current) == 0 || slice.Spec.Pool.Generation > generation {
			generation = slice.Spec.Pool.Generation
			current = []*resourcev1.ResourceSlice{slice}
		} else if slice.Spec.Pool.Generation == generation {
			current = append(current, slice)
		}
	}
	if len(current) == 0 {
		return fmt.Errorf("node %s: no current Node-owned ResourceSlice for %s", node.Name, driver)
	}
	expected := current[0].Spec.Pool.ResourceSliceCount
	if int64(len(current)) != expected {
		return fmt.Errorf("node %s: generation %d has %d/%d ResourceSlices", node.Name, generation, len(current), expected)
	}
	channels := 0
	for _, slice := range current {
		if !sliceBelongsToNode(slice, node, driver) || slice.DeletionTimestamp != nil {
			return fmt.Errorf("node %s: newest ResourceSlice %s has stale ownership or is terminating", node.Name, slice.Name)
		}
		if slice.Spec.Pool.ResourceSliceCount != expected {
			return fmt.Errorf("node %s: generation %d has inconsistent resourceSliceCount", node.Name, generation)
		}
		for _, device := range slice.Spec.Devices {
			if device.Name != constants.ChannelDeviceName {
				continue
			}
			channels++
			if err := validateChannel(device); err != nil {
				return fmt.Errorf("node %s: %w", node.Name, err)
			}
		}
	}
	if channels != 1 {
		return fmt.Errorf("node %s: generation %d has %d abstract channel devices, expected 1", node.Name, generation, channels)
	}
	return nil
}

func validateChannel(device resourcev1.Device) error {
	if device.BindsToNode == nil || !*device.BindsToNode || device.AllowMultipleAllocations == nil || !*device.AllowMultipleAllocations {
		return fmt.Errorf("channel device must bind to Node and allow multiple allocations")
	}
	if !slices.Contains(device.BindingConditions, constants.ChannelBoundCondition) || !slices.Contains(device.BindingFailureConditions, constants.ChannelBindingFailedCondition) {
		return fmt.Errorf("channel device has missing binding conditions")
	}
	capacity, found := device.Capacity[constants.ChannelCapacityName]
	value, exact := capacity.Value.AsInt64()
	if !found || !exact || value <= 0 {
		return fmt.Errorf("channel capacity must be a positive integer")
	}
	return nil
}
