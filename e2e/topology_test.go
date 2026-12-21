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

package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestCompletePoolSnapshotsUsesHighestGeneration(t *testing.T) {
	nodeName := "worker-a"
	nodes := map[string]corev1.Node{nodeName: {}}
	slices := []resourceapi.ResourceSlice{
		testResourceSlice("stale-node-field", nodeName, 1, 1, 4),
		testResourceSlice("stale-node-field", nodeName, 2, 1, 8),
	}
	unrelatedDriver := testResourceSlice(nodeName, nodeName, 3, 1, 32)
	unrelatedDriver.Spec.Driver = "other.resource.example.com"
	slices = append(slices, unrelatedDriver)
	slices[1].Spec.Devices = append(slices[1].Spec.Devices, resourceapi.Device{Name: "unrelated-device"})

	snapshots, err := completePoolSnapshots(slices, defaultDriver, nodes)
	if err != nil {
		t.Fatalf("complete pools: %v", err)
	}
	if len(snapshots) != 1 || snapshots[0].Capacity != 8 || snapshots[0].NodeName != nodeName ||
		snapshots[0].Generation != 2 || snapshots[0].ResourceSliceCount != 1 ||
		len(snapshots[0].SliceNames) != 1 || snapshots[0].SliceNames[0] != nodeName+"-2-0" {
		t.Fatalf("unexpected snapshots: %#v", snapshots)
	}
}

func TestCompletePoolSnapshotsRejectsIncompleteHighestGeneration(t *testing.T) {
	nodeName := "worker-a"
	nodes := map[string]corev1.Node{nodeName: {}}
	slices := []resourceapi.ResourceSlice{
		testResourceSlice(nodeName, nodeName, 1, 1, 4),
		testResourceSlice(nodeName, nodeName, 2, 2, 8),
	}

	_, err := completePoolSnapshots(slices, defaultDriver, nodes)
	if err == nil || !strings.Contains(err.Error(), "highest generation 2 is incomplete") {
		t.Fatalf("expected incomplete highest generation error, got %v", err)
	}
}

func TestTopologyPlansClaimPlacementsOnlyOnSelectableFreeSlots(t *testing.T) {
	nodeA := &topologyNode{Name: "a", CliqueID: "rack-a", Available: 2, Selectable: true}
	nodeB := &topologyNode{Name: "b", CliqueID: "rack-a", Available: 8, Selectable: false}
	topology := &topology{
		Cliques: map[string]*topologyClique{
			"rack-a": {ID: "rack-a", Nodes: []*topologyNode{nodeA, nodeB}, Capacity: 10, AvailableChannels: 10},
		},
	}

	placements, err := topology.planClaimPlacements("rack-a", 2)
	if err != nil {
		t.Fatalf("plan Nodes: %v", err)
	}
	if placements[0] != nodeA || placements[1] != nodeA {
		t.Fatalf("unexpected plan: %#v", placements)
	}
	if _, err := topology.planClaimPlacements("rack-a", 3); err == nil {
		t.Fatal("expected insufficient selectable slots")
	}
}

func TestFindTransitionPlanPlacesPreferredNodeAtChannels25Through32(t *testing.T) {
	topology := testTransitionTopology()
	plan, err := topology.findTransitionPlan("source-5")
	if err != nil {
		t.Fatalf("find transition plan: %v", err)
	}
	if plan.Source.ID != "source" || plan.Target.ID != "target" || plan.Offline.Name != "source-5" {
		t.Fatalf("unexpected transition plan: %#v", plan)
	}
	if len(plan.Placements) != transitionChannelCount {
		t.Fatalf("placements = %d, want %d", len(plan.Placements), transitionChannelCount)
	}
	for channel := transitionFirstMovedChannel; channel <= transitionLastMovedChannel; channel++ {
		if got := plan.Placements[channel-1].Name; got != "source-5" {
			t.Fatalf("channel %d placed on %s, want source-5", channel, got)
		}
	}
	for channel := 57; channel <= 64; channel++ {
		if got := plan.Placements[channel-1].Name; got == plan.Offline.Name {
			t.Fatalf("highest channel %d placed on offline Node %s", channel, got)
		}
	}
}

func TestFindTransitionPlanRejectsDirtySourceClique(t *testing.T) {
	topology := testTransitionTopology()
	topology.Cliques["source"].Nodes[0].Used = 1
	topology.Cliques["source"].Nodes[0].Available = 7
	if _, err := topology.findTransitionPlan("source-3"); err == nil {
		t.Fatal("expected a source clique with existing claim usage to be rejected")
	}
}

func TestValidateDomainBindingsTreatsMissingBindingAsPending(t *testing.T) {
	plan := domainPlan{
		Name: "domain-a",
		Pods: []podPlan{
			{Node: &topologyNode{CliqueID: "rack-a"}},
			{Node: &topologyNode{CliqueID: "rack-b"}},
		},
	}
	domain := &resourcev1alpha1.ComputeDomain{}
	domain.Name = plan.Name
	domain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: defaultDriver,
		CliqueID:   "rack-a",
		ChannelID:  "1",
	}}

	err := validateDomainBindings(domain, defaultDriver, plan)
	if err == nil {
		t.Fatal("expected pending binding")
	}
	var terminal *terminalStateError
	if errors.As(err, &terminal) {
		t.Fatalf("missing binding must remain retryable, got %v", err)
	}

	domain.Status.Bindings = append(domain.Status.Bindings, resourcev1alpha1.ComputeDomainBinding{
		DriverName: defaultDriver,
		CliqueID:   "rack-b",
		ChannelID:  "2",
	})
	if err := validateDomainBindings(domain, defaultDriver, plan); err != nil {
		t.Fatalf("complete binding set: %v", err)
	}
}

func testResourceSlice(nodeName, poolName string, generation, count int64, capacity int64) resourceapi.ResourceSlice {
	return resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("%s-%d-0", poolName, generation)},
		Spec: resourceapi.ResourceSliceSpec{
			Driver:   defaultDriver,
			NodeName: ptr.To(nodeName),
			Pool: resourceapi.ResourcePool{
				Name:               poolName,
				Generation:         generation,
				ResourceSliceCount: count,
			},
			Devices: []resourceapi.Device{{
				Name: constants.ChannelDeviceName,
				Capacity: map[resourceapi.QualifiedName]resourceapi.DeviceCapacity{
					resourceapi.QualifiedName(constants.ChannelCapacityName): {Value: *apiresource.NewQuantity(capacity, apiresource.DecimalSI)},
				},
				BindsToNode:              ptr.To(true),
				AllowMultipleAllocations: ptr.To(true),
				BindingConditions:        []string{constants.ChannelBoundCondition},
				BindingFailureConditions: []string{constants.ChannelBindingFailedCondition},
			}},
		},
	}
}

func testTransitionTopology() *topology {
	result := &topology{
		Nodes:    make(map[string]*topologyNode),
		Cliques:  make(map[string]*topologyClique),
		PoolNode: make(map[string]string),
	}
	source := &topologyClique{ID: "source", Capacity: 64, AvailableChannels: 64}
	for i := range transitionNodeCount {
		name := fmt.Sprintf("source-%d", i)
		node := &topologyNode{
			Name:       name,
			Hostname:   name,
			CliqueID:   source.ID,
			Capacity:   transitionChannelsPerNode,
			Available:  transitionChannelsPerNode,
			Selectable: true,
		}
		source.Nodes = append(source.Nodes, node)
		result.Nodes[name] = node
	}
	targetNode := &topologyNode{
		Name:       "target-0",
		Hostname:   "target-0",
		CliqueID:   "target",
		Capacity:   transitionChannelsPerNode,
		Available:  transitionChannelsPerNode,
		Selectable: true,
	}
	target := &topologyClique{
		ID:                "target",
		Nodes:             []*topologyNode{targetNode},
		Capacity:          transitionChannelsPerNode,
		AvailableChannels: transitionChannelsPerNode,
	}
	result.Nodes[targetNode.Name] = targetNode
	result.Cliques[source.ID] = source
	result.Cliques[target.ID] = target
	return result
}
