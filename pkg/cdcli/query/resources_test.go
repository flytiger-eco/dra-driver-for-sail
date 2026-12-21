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
	"testing"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

func TestPodReadyRequiresNamedContainerAndLivePod(t *testing.T) {
	if podReady(nil, "plugin") {
		t.Fatal("nil Pod was considered ready")
	}
	pod := &corev1.Pod{Status: corev1.PodStatus{
		Phase:             corev1.PodRunning,
		Conditions:        []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		ContainerStatuses: []corev1.ContainerStatus{{Name: "plugin", Ready: true}},
	}}
	if !podReady(pod, "plugin") || podReady(pod, "other") {
		t.Fatal("readiness must check the named container")
	}
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	if podReady(pod, "plugin") {
		t.Fatal("terminating Pod was considered ready")
	}
}

func TestPodOwnedByRequiresControllerUID(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{OwnerReferences: []metav1.OwnerReference{{UID: "owner", Controller: ptr.To(false)}}}}
	if podOwnedBy(pod, "owner") {
		t.Fatal("non-controller reference accepted")
	}
	pod.OwnerReferences[0].Controller = ptr.To(true)
	if !podOwnedBy(pod, "owner") || podOwnedBy(pod, "old-owner") {
		t.Fatal("controller UID mismatch")
	}
}

func validSlice() (*corev1.Node, resourcev1.ResourceSlice) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid"}}
	slice := resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "slice-a", OwnerReferences: []metav1.OwnerReference{{Kind: "Node", UID: node.UID}}},
		Spec: resourcev1.ResourceSliceSpec{Driver: constants.PPUDriverName, NodeName: ptr.To(node.Name), Pool: resourcev1.ResourcePool{Name: node.Name, Generation: 1, ResourceSliceCount: 1},
			Devices: []resourcev1.Device{{Name: "channel", BindsToNode: ptr.To(true), AllowMultipleAllocations: ptr.To(true),
				Capacity:          map[resourcev1.QualifiedName]resourcev1.DeviceCapacity{"channels": {Value: resource.MustParse("64")}},
				BindingConditions: []string{constants.ChannelBoundCondition}, BindingFailureConditions: []string{constants.ChannelBindingFailedCondition},
			}},
		},
	}
	return node, slice
}

func TestValidateNodeSlices(t *testing.T) {
	tests := []struct {
		name   string
		change func(*corev1.Node, *resourcev1.ResourceSlice)
	}{
		{"old-node-owner", func(_ *corev1.Node, s *resourcev1.ResourceSlice) { s.OwnerReferences[0].UID = "old-node" }},
		{"incomplete", func(_ *corev1.Node, s *resourcev1.ResourceSlice) { s.Spec.Pool.ResourceSliceCount = 2 }},
		{"wrong-pool", func(_ *corev1.Node, s *resourcev1.ResourceSlice) { s.Spec.Pool.Name = "other-node" }},
		{"fractional-capacity", func(_ *corev1.Node, s *resourcev1.ResourceSlice) {
			s.Spec.Devices[0].Capacity["channels"] = resourcev1.DeviceCapacity{Value: resource.MustParse("1.5")}
		}},
		{"missing-binding-condition", func(_ *corev1.Node, s *resourcev1.ResourceSlice) { s.Spec.Devices[0].BindingConditions = nil }},
		{"duplicate-channel", func(_ *corev1.Node, s *resourcev1.ResourceSlice) {
			s.Spec.Devices = append(s.Spec.Devices, s.Spec.Devices[0])
		}},
	}
	node, slice := validSlice()
	if err := validateNodeSlices(node, constants.PPUDriverName, []resourcev1.ResourceSlice{slice}); err != nil {
		t.Fatalf("valid channel without attributes rejected: %v", err)
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			node, slice := validSlice()
			test.change(node, &slice)
			if err := validateNodeSlices(node, constants.PPUDriverName, []resourcev1.ResourceSlice{slice}); err == nil {
				t.Fatal("invalid publication accepted")
			}
		})
	}
}

func TestValidateNodeSlicesUsesPoolAsCanonicalNodeIdentity(t *testing.T) {
	node, slice := validSlice()
	slice.Spec.NodeName = ptr.To("stale-node-field")

	if err := validateNodeSlices(node, constants.PPUDriverName, []resourcev1.ResourceSlice{slice}); err != nil {
		t.Fatalf("pool-owned Slice rejected because spec.nodeName differed: %v", err)
	}
}

func TestNewestIncompleteGenerationNeverFallsBack(t *testing.T) {
	node, old := validSlice()
	newest := old.DeepCopy()
	newest.Name = "new-slice"
	newest.Spec.Pool.Generation = 2
	newest.Spec.Pool.ResourceSliceCount = 2
	if err := validateNodeSlices(node, constants.PPUDriverName, []resourcev1.ResourceSlice{old, *newest}); err == nil {
		t.Fatal("accepted stale complete generation")
	}
}

func TestNewestInvalidIdentityNeverFallsBack(t *testing.T) {
	for _, test := range []struct {
		name       string
		invalidate func(*resourcev1.ResourceSlice)
	}{
		{"old-owner", func(s *resourcev1.ResourceSlice) { s.OwnerReferences[0].UID = "old-node" }},
		{"terminating", func(s *resourcev1.ResourceSlice) { now := metav1.Now(); s.DeletionTimestamp = &now }},
	} {
		t.Run(test.name, func(t *testing.T) {
			node, old := validSlice()
			newest := old.DeepCopy()
			newest.Name = "new-slice"
			newest.Spec.Pool.Generation = 2
			test.invalidate(newest)
			if err := validateNodeSlices(node, constants.PPUDriverName, []resourcev1.ResourceSlice{old, *newest}); err == nil {
				t.Fatal("invalid newest generation fell back to old publication")
			}
		})
	}
}
