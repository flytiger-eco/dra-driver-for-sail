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
	"fmt"
	"reflect"
	"strconv"
	"sync"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestPPUPhysicalChannelLimit(t *testing.T) {
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	inventory := &nodeInventory{cliqueCapacities: map[cliqueKey]int64{clique: 2048}}
	view := buildChannelView(inventory, nil, nil, clique)
	for i := 1; i < 2047; i++ {
		view.owners[channelKey{DriverName: clique.DriverName, CliqueID: clique.CliqueID, ChannelID: strconv.Itoa(i)}] = "owner"
	}
	id, ok := view.selectChannel(clique, "last")
	if !ok || id != "2047" {
		t.Fatalf("last physical channel = %q, %t", id, ok)
	}
	view.owners[channelKey{DriverName: clique.DriverName, CliqueID: clique.CliqueID, ChannelID: id}] = "last"
	if id, ok := view.selectChannel(clique, "overflow"); ok {
		t.Fatalf("allocated unsupported channel %s", id)
	}
}

func TestChannelViewUsesHighestCompleteGenerationAndAggregatesCliqueCapacity(t *testing.T) {
	nodes := []corev1.Node{
		testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a"),
		testChannelNode("worker-b", constants.DefaultCliqueLabel, "clique-a"),
	}
	slices := []resourceapi.ResourceSlice{
		testChannelSlice("worker-a-old", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1)),
		testChannelSlice("worker-a-new-a", constants.PPUDriverName, "worker-a", 2, 2, testAbstractChannelDevice(4)),
		testChannelSlice("worker-a-new-b", constants.PPUDriverName, "worker-a", 2, 2),
		testChannelSlice("worker-b", constants.PPUDriverName, "worker-b", 1, 1, testAbstractChannelDevice(4)),
	}

	inventory := buildNodeInventory(slices, nodes, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	capacity, err := view.inventory.capacityForNode(constants.PPUDriverName, "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if capacity.Capacity != 4 {
		t.Fatalf("node capacity = %#v, want capacity 4 from generation 2", capacity)
	}
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if got := view.inventory.cliqueCapacities[clique]; got != 8 {
		t.Fatalf("clique capacity = %d, want 8", got)
	}
	for channelNumber := 1; channelNumber <= 8; channelNumber++ {
		view.owners[channelKey{
			DriverName: constants.PPUDriverName,
			CliqueID:   "clique-a",
			ChannelID:  strconv.Itoa(channelNumber),
		}] = "another-domain"
	}
	delete(view.owners, channelKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "8"})
	selected, ok := view.selectChannel(clique, "new-domain")
	if !ok || selected != "8" {
		t.Fatalf("selected channel = %q, %t, want 8, true", selected, ok)
	}
}

func TestNodeInventoryUsesResourceSlicesRegardlessOfDeployMode(t *testing.T) {
	nodes := []corev1.Node{
		testChannelNode("dynamic", constants.DefaultCliqueLabel, "clique-a"),
		testChannelNode("static", constants.DefaultCliqueLabel, "clique-a"),
		testChannelNode("missing-mode", constants.DefaultCliqueLabel, "clique-a"),
		testChannelNode("unknown-mode", constants.DefaultCliqueLabel, "clique-a"),
	}
	nodes[0].Labels[constants.DeployModeLabel] = constants.DeployModeDynamic
	nodes[1].Labels[constants.DeployModeLabel] = "static"
	delete(nodes[2].Labels, constants.DeployModeLabel)
	nodes[3].Labels[constants.DeployModeLabel] = "unknown"
	slices := make([]resourceapi.ResourceSlice, 0, len(nodes))
	for i := range nodes {
		slices = append(slices, testChannelSlice(
			nodes[i].Name,
			constants.PPUDriverName,
			nodes[i].Name,
			1,
			1,
			testAbstractChannelDevice(1),
		))
	}

	inventory := buildNodeInventory(slices, nodes, constants.DefaultCliqueLabel)
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if got := inventory.cliqueCapacities[clique]; got != int64(len(nodes)) {
		t.Fatalf("clique capacity = %d, want capacity from all %d Nodes with valid Slices", got, len(nodes))
	}
	for _, node := range nodes {
		if got := inventory.nodeCliques[node.Name]; got != clique.CliqueID {
			t.Fatalf("Node %q clique = %q, want topology retained", node.Name, got)
		}
		capacity, err := inventory.capacityForNode(constants.PPUDriverName, node.Name)
		if err != nil || capacity.Capacity != 1 {
			t.Fatalf("Node %q capacity = %#v, %v, want capacity 1 regardless of deploy mode", node.Name, capacity, err)
		}
	}
}

func TestChannelViewAcceptsDeviceWithoutTypeAttributeForCapacityAndScheduling(t *testing.T) {
	optionalValue := "ignored"
	for _, test := range []struct {
		name       string
		attributes map[resourceapi.QualifiedName]resourceapi.DeviceAttribute
	}{
		{name: "no attributes"},
		{
			name: "unrelated optional attribute",
			attributes: map[resourceapi.QualifiedName]resourceapi.DeviceAttribute{
				"example.com/model": {StringValue: &optionalValue},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
			device := testAbstractChannelDevice(2)
			device.Attributes = test.attributes
			slice := testChannelSlice(
				"worker-a",
				constants.PPUDriverName,
				node.Name,
				1,
				1,
				device,
			)

			inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel)
			view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
			capacity, err := view.inventory.capacityForNode(constants.PPUDriverName, node.Name)
			if err != nil {
				t.Fatal(err)
			}
			if capacity.Capacity != 2 {
				t.Fatalf("node capacity = %d, want 2", capacity.Capacity)
			}
			clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
			if selected, ok := view.selectChannel(clique, "domain-new"); !ok || selected != "1" {
				t.Fatalf("selected channel = %q, %t, want 1, true", selected, ok)
			}
		})
	}
}

func TestChannelViewEightFourSlotNodesExposeChannelsOneThrough32(t *testing.T) {
	var nodes []corev1.Node
	var resourceSlices []resourceapi.ResourceSlice
	for nodeNumber := 0; nodeNumber < 8; nodeNumber++ {
		nodeName := fmt.Sprintf("worker-%d", nodeNumber)
		nodes = append(nodes, testChannelNode(nodeName, constants.DefaultCliqueLabel, "clique-a"))
		resourceSlices = append(resourceSlices, testChannelSlice(
			nodeName,
			constants.PPUDriverName,
			nodeName,
			1,
			1,
			testAbstractChannelDevice(4),
		))
	}
	inventory := buildNodeInventory(resourceSlices, nodes, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if got := view.inventory.cliqueCapacities[clique]; got != 32 {
		t.Fatalf("clique capacity = %d, want 32", got)
	}
	for channelNumber := 1; channelNumber < 32; channelNumber++ {
		view.owners[channelKey{
			DriverName: constants.PPUDriverName,
			CliqueID:   "clique-a",
			ChannelID:  strconv.Itoa(channelNumber),
		}] = "another-domain"
	}
	if selected, ok := view.selectChannel(clique, "new-domain"); !ok || selected != "32" {
		t.Fatalf("selected channel = %q, %t, want 32, true", selected, ok)
	}
}

func TestChannelViewKeepsSameNodeNameSeparateAcrossDrivers(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slices := []resourceapi.ResourceSlice{
		testChannelSlice("other", "other.example.com", node.Name, 1, 1, testAbstractChannelDevice(2)),
		testChannelSlice("ppu", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(3)),
	}

	inventory := buildNodeInventory(slices, []corev1.Node{node}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	if got := view.inventory.nodeCapacities[nodeKey{DriverName: "other.example.com", NodeName: node.Name}].Capacity; got != 2 {
		t.Fatalf("other driver node capacity = %d, want 2", got)
	}
	if got := view.inventory.nodeCapacities[nodeKey{DriverName: constants.PPUDriverName, NodeName: node.Name}].Capacity; got != 3 {
		t.Fatalf("PPU node capacity = %d, want 3", got)
	}
}

func TestChannelViewCapacityShrinkCountsRetainedOutOfRangeBinding(t *testing.T) {
	nodes, resourceSlices := testChannelRack(7, 8)
	domains := []resourcev1alpha1.ComputeDomain{
		testBoundDomain("domain-high", "58"),
	}

	inventory := buildNodeInventory(resourceSlices, nodes, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, domains, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if got := view.inventory.cliqueCapacities[clique]; got != 56 {
		t.Fatalf("shrunken clique capacity = %d, want 56", got)
	}
	retained := channelKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
		ChannelID:  "58",
	}
	if !view.channelAvailable(retained, "domain-high") {
		t.Fatal("retained channel 58 must remain available to its existing owner")
	}

	// The retained out-of-range channel plus 55 in-range channels exhaust the
	// current capacity of 56, even though channel 56 itself is still unowned.
	for channelNumber := 1; channelNumber <= 55; channelNumber++ {
		view.owners[channelKey{
			DriverName: constants.PPUDriverName,
			CliqueID:   "clique-a",
			ChannelID:  strconv.Itoa(channelNumber),
		}] = types.UID(fmt.Sprintf("domain-%d", channelNumber))
	}
	if selected, ok := view.selectChannel(clique, "domain-new"); ok {
		t.Fatalf("selected channel %q after retained channel 58 exhausted capacity", selected)
	}

	// Releasing channel 58 frees one slot, but 58 stays outside the shrunken
	// candidate range. The next allocation therefore uses channel 56.
	delete(view.owners, retained)
	if selected, ok := view.selectChannel(clique, "domain-new"); !ok || selected != "56" {
		t.Fatalf("selected channel after releasing 58 = %q, %t, want 56, true", selected, ok)
	}

	// Restoring the eighth node rebuilds capacity and makes the full original
	// range [1,64] eligible again.
	recoveredNodes, recoveredSlices := testChannelRack(8, 8)
	recoveredInventory := buildNodeInventory(recoveredSlices, recoveredNodes, constants.DefaultCliqueLabel)
	recovered := buildChannelView(recoveredInventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	if got := recovered.inventory.cliqueCapacities[clique]; got != 64 {
		t.Fatalf("recovered clique capacity = %d, want 64", got)
	}
	for channelNumber := 1; channelNumber <= 63; channelNumber++ {
		recovered.owners[channelKey{
			DriverName: constants.PPUDriverName,
			CliqueID:   "clique-a",
			ChannelID:  strconv.Itoa(channelNumber),
		}] = types.UID(fmt.Sprintf("recovered-domain-%d", channelNumber))
	}
	if selected, ok := recovered.selectChannel(clique, "domain-new"); !ok || selected != "64" {
		t.Fatalf("selected channel after capacity recovery = %q, %t, want 64, true", selected, ok)
	}
}

func TestChannelViewDoesNotFallBackFromIncompleteHighestGeneration(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slices := []resourceapi.ResourceSlice{
		testChannelSlice("old", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice()),
		testChannelSlice("new-a", constants.PPUDriverName, "worker-a", 2, 2, testAbstractChannelDevice()),
	}

	inventory := buildNodeInventory(slices, []corev1.Node{node}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	_, err := view.inventory.capacityForNode(constants.PPUDriverName, "worker-a")
	if err == nil {
		t.Fatal("incomplete highest generation contributed node capacity")
	}
	if _, selected := view.selectChannel(
		cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"},
		"domain-a",
	); selected {
		t.Fatal("selected a channel by falling back to an older generation")
	}
}

func TestChannelViewUsesPoolNameAsNodeIdentity(t *testing.T) {
	nodes := []corev1.Node{
		testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a"),
		testChannelNode("worker-b", constants.DefaultCliqueLabel, "clique-b"),
	}
	for _, test := range []struct {
		name     string
		selector *string
	}{
		{name: "without node selector"},
		{name: "with unused node selector", selector: ptr.To("worker-b")},
	} {
		t.Run(test.name, func(t *testing.T) {
			slices := []resourceapi.ResourceSlice{
				testChannelSlice("old", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(4)),
				testChannelSlice("new", constants.PPUDriverName, "worker-a", 2, 1, testAbstractChannelDevice(8)),
			}
			slices[1].Spec.NodeName = test.selector

			inventory := buildNodeInventory(slices, nodes, constants.DefaultCliqueLabel)
			capacity, err := inventory.capacityForNode(constants.PPUDriverName, "worker-a")
			if err != nil || capacity.Capacity != 8 || capacity.CliqueID != "clique-a" {
				t.Fatalf("node capacity = %#v, %v, want worker-a capacity 8 in clique-a", capacity, err)
			}
			if len(inventory.nodeCapacities) != 1 {
				t.Fatalf("inventory = %#v, want only the pool-named Node", inventory)
			}
			if got := inventory.cliqueCapacities[cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}]; got != 8 {
				t.Fatalf("clique capacity = %d, want 8", got)
			}
		})
	}
}

func TestChannelViewDoesNotFallBackFromHighestGenerationWithoutChannelDevice(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slices := []resourceapi.ResourceSlice{
		testChannelSlice("old", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(4)),
		testChannelSlice("new", constants.PPUDriverName, node.Name, 2, 1, resourceapi.Device{Name: "other"}),
	}

	inventory := buildNodeInventory(slices, []corev1.Node{node}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	_, err := view.inventory.capacityForNode(constants.PPUDriverName, node.Name)
	if err == nil {
		t.Fatal("invalid highest generation contributed node capacity")
	}
	if got := view.inventory.cliqueCapacities[cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}]; got != 0 {
		t.Fatalf("clique capacity = %d, want no fallback from invalid generation 2", got)
	}
}

func TestChannelViewUsesConfiguredCliqueLabel(t *testing.T) {
	const customCliqueLabel = "example.com/stable-domain"
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "default-domain")
	node.Labels[customCliqueLabel] = "custom-domain"
	slice := testChannelSlice(
		"worker-a",
		constants.PPUDriverName,
		"worker-a",
		1,
		1,
		testAbstractChannelDevice(),
	)

	inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, customCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	capacity, err := view.inventory.capacityForNode(constants.PPUDriverName, "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if capacity.CliqueID != "custom-domain" {
		t.Fatalf("node clique ID = %q, want custom-domain", capacity.CliqueID)
	}
}

func TestChannelViewFiltersUnrelatedNodesAndResourceSlices(t *testing.T) {
	eligibleNode := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	unlabeledNode := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-b"}}
	blankCliqueNode := testChannelNode("worker-c", constants.DefaultCliqueLabel, "")
	clusterWide := testChannelSlice(
		"cluster-wide",
		constants.PPUDriverName,
		"cluster-wide",
		1,
		1,
		testAbstractChannelDevice(32),
	)
	clusterWide.Spec.NodeName = nil

	resourceSlices := []resourceapi.ResourceSlice{
		testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(4)),
		testChannelSlice("worker-b", constants.PPUDriverName, "worker-b", 1, 1),
		testChannelSlice("worker-c", constants.PPUDriverName, "worker-c", 1, 1, testAbstractChannelDevice(16)),
		testChannelSlice("unknown", constants.PPUDriverName, "unknown", 1, 1, testAbstractChannelDevice(64)),
		clusterWide,
	}

	inventory := buildNodeInventory(resourceSlices, []corev1.Node{eligibleNode, unlabeledNode, blankCliqueNode}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	if len(view.inventory.nodeCapacities) != 1 {
		t.Fatalf("nodes = %#v, want only worker-a", view.inventory.nodeCapacities)
	}
	capacity, err := view.inventory.capacityForNode(constants.PPUDriverName, "worker-a")
	if err != nil {
		t.Fatal(err)
	}
	if capacity.CliqueID != "clique-a" || capacity.Capacity != 4 {
		t.Fatalf("node capacity = %#v, want worker-a in clique-a with capacity 4", capacity)
	}
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if got := view.inventory.cliqueCapacities[clique]; got != 4 {
		t.Fatalf("clique capacity = %d, want 4", got)
	}
}

func TestChannelViewAllocatesOneThroughCapacityAndExcludesOwners(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice(
		"worker-a",
		constants.PPUDriverName,
		"worker-a",
		1,
		1,
		testAbstractChannelDevice(2),
	)
	domains := []resourcev1alpha1.ComputeDomain{
		testBoundDomain("domain-a", "1"),
	}

	inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, domains, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if selected, ok := view.selectChannel(clique, "domain-new"); !ok || selected != "2" {
		t.Fatalf("new domain selected channel = %q, %t, want 2, true", selected, ok)
	}
	view.owners[channelKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "2"}] = "domain-b"
	if selected, ok := view.selectChannel(clique, "domain-new"); ok {
		t.Fatalf("selected exhausted channel %q", selected)
	}
}

func TestChannelViewImmediatelyReusesLowestAvailableChannel(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice(
		"worker-a",
		constants.PPUDriverName,
		"worker-a",
		1,
		1,
		testAbstractChannelDevice(3),
	)
	inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	view.owners[channelKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "2"}] = "domain-c"
	view.owners[channelKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "3"}] = "domain-d"
	if selected, ok := view.selectChannel(clique, "domain-new"); !ok || selected != "1" {
		t.Fatalf("selected channel = %q, %t, want immediately reusable channel 1", selected, ok)
	}
}

func TestChannelViewRejectsFractionalCapacity(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	device := testAbstractChannelDevice()
	capacity := apiresource.MustParse("1.5")
	device.Capacity[constants.ChannelCapacityName] = resourceapi.DeviceCapacity{Value: capacity}
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, device)

	inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	_, err := view.inventory.capacityForNode(constants.PPUDriverName, "worker-a")
	if err == nil {
		t.Fatal("fractional capacity contributed node capacity")
	}
}

func TestChannelViewRejectsDriverQualifiedCapacity(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	device := testAbstractChannelDevice()
	value := device.Capacity[constants.ChannelCapacityName]
	delete(device.Capacity, constants.ChannelCapacityName)
	device.Capacity[resourceapi.QualifiedName(constants.PPUDriverName+"/"+constants.ChannelCapacityName)] = value
	slice := testChannelSlice("worker-a", constants.PPUDriverName, "worker-a", 1, 1, device)

	inventory := buildNodeInventory([]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel)
	view := buildChannelView(inventory, nil, nil, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	_, err := view.inventory.capacityForNode(constants.PPUDriverName, "worker-a")
	if err == nil {
		t.Fatal("driver-qualified capacity contributed node capacity")
	}
}

func testChannelNode(name, label, cliqueID string) corev1.Node {
	return corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   name,
		Labels: map[string]string{label: cliqueID},
	}}
}

func testChannelRack(nodeCount int, channelsPerNode int64) ([]corev1.Node, []resourceapi.ResourceSlice) {
	nodes := make([]corev1.Node, 0, nodeCount)
	resourceSlices := make([]resourceapi.ResourceSlice, 0, nodeCount)
	for nodeNumber := 0; nodeNumber < nodeCount; nodeNumber++ {
		nodeName := fmt.Sprintf("worker-%d", nodeNumber)
		nodes = append(nodes, testChannelNode(nodeName, constants.DefaultCliqueLabel, "clique-a"))
		resourceSlices = append(resourceSlices, testChannelSlice(
			nodeName,
			constants.PPUDriverName,
			nodeName,
			1,
			1,
			testAbstractChannelDevice(channelsPerNode),
		))
	}
	return nodes, resourceSlices
}

func testChannelSlice(
	name, driverName, nodeName string,
	generation, count int64,
	devices ...resourceapi.Device,
) resourceapi.ResourceSlice {
	return resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: resourceapi.ResourceSliceSpec{
			Driver: driverName,
			Pool: resourceapi.ResourcePool{
				Name:               nodeName,
				Generation:         generation,
				ResourceSliceCount: count,
			},
			NodeName: ptr.To(nodeName),
			Devices:  devices,
		},
	}
}

func testAbstractChannelDevice(capacities ...int64) resourceapi.Device {
	capacityValue := int64(4)
	if len(capacities) != 0 {
		capacityValue = capacities[0]
	}
	capacity := *apiresource.NewQuantity(capacityValue, apiresource.DecimalSI)
	return resourceapi.Device{
		Name: constants.ChannelDeviceName,
		Capacity: map[resourceapi.QualifiedName]resourceapi.DeviceCapacity{
			resourceapi.QualifiedName(constants.ChannelCapacityName): {Value: capacity},
		},
		BindsToNode:              ptr.To(true),
		BindingConditions:        []string{constants.ChannelBoundCondition},
		BindingFailureConditions: []string{constants.ChannelBindingFailedCondition},
		AllowMultipleAllocations: ptr.To(true),
	}
}

func testBoundDomain(uid, channelID string) resourcev1alpha1.ComputeDomain {
	return resourcev1alpha1.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID(uid)},
		Status: resourcev1alpha1.ComputeDomainStatus{
			Bindings: []resourcev1alpha1.ComputeDomainBinding{{
				DriverName: constants.PPUDriverName,
				CliqueID:   "clique-a",
				ChannelID:  channelID,
			}},
		},
	}
}

func (inventory *nodeInventory) capacityForNode(driverName, nodeName string) (nodeCapacity, error) {
	key := nodeKey{DriverName: driverName, NodeName: nodeName}
	if capacity, exists := inventory.nodeCapacities[key]; exists {
		return capacity, nil
	}
	return nodeCapacity{}, fmt.Errorf("node (%s, %s) has no validated channel capacity", driverName, nodeName)
}

func TestNodeInventoryReusesUnchangedSnapshot(t *testing.T) {
	domain := testSchedulingDomain("domain-a")
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	node.UID = "node-uid-1"
	slice.UID = "slice-uid-1"
	node.ResourceVersion = "node-rv-1"
	slice.ResourceVersion = "slice-rv-1"
	reconciler := testChannelReconciler(t, domain, &node, &slice)

	first, err := reconciler.currentNodeInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	second, err := reconciler.currentNodeInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("unchanged versioned Node and ResourceSlice snapshot was rebuilt")
	}
}

func TestNodeInventoryRebuildsForNodeIdentityChange(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	node.UID = "node-uid-1"
	slice.UID = "slice-uid-1"
	node.ResourceVersion = "node-rv-1"
	slice.ResourceVersion = "slice-rv-1"
	reconciler := testChannelReconciler(t, &node, &slice)

	first, err := reconciler.currentNodeInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	base := reconciler.Client.(client.WithWatch)
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, reader client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := reader.List(ctx, list, opts...); err != nil {
				return err
			}
			if nodes, ok := list.(*corev1.NodeList); ok {
				for i := range nodes.Items {
					nodes.Items[i].ResourceVersion = "node-heartbeat-rv-2"
					nodes.Items[i].Status.Phase = corev1.NodeTerminated
				}
			}
			return nil
		},
	})
	heartbeatOnly, err := reconciler.currentNodeInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first != heartbeatOnly {
		t.Fatal("Node status-only resourceVersion update rebuilt pool inventory")
	}

	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, reader client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if err := reader.List(ctx, list, opts...); err != nil {
				return err
			}
			if nodes, ok := list.(*corev1.NodeList); ok {
				for i := range nodes.Items {
					nodes.Items[i].UID = "replacement-node-uid"
					nodes.Items[i].ResourceVersion = "node-rv-2"
					nodes.Items[i].Labels[constants.DefaultCliqueLabel] = "clique-b"
				}
			}
			return nil
		},
	})
	second, err := reconciler.currentNodeInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("same-name Node replacement reused stale pool inventory")
	}
	if got := second.cliqueCapacities[cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-b"}]; got != 8 {
		t.Fatalf("replacement Node clique capacity = %d, want 8", got)
	}
}

func TestNodeInventoryReusesSnapshotWhenDeployModeChanges(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	node.UID = "node-uid-1"
	node.ResourceVersion = "node-rv-1"
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	slice.UID = "slice-uid-1"
	slice.ResourceVersion = "slice-rv-1"
	mode := constants.DeployModeDynamic

	reconciler := testChannelReconciler(t)
	base := reconciler.Client.(client.WithWatch)
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			switch objects := list.(type) {
			case *corev1.NodeList:
				current := node.DeepCopy()
				if mode == "" {
					delete(current.Labels, constants.DeployModeLabel)
				} else {
					current.Labels[constants.DeployModeLabel] = mode
				}
				objects.Items = []corev1.Node{*current}
			case *resourceapi.ResourceSliceList:
				objects.Items = []resourceapi.ResourceSlice{slice}
			default:
				return fmt.Errorf("unexpected inventory List %T", list)
			}
			return nil
		},
	})
	key := nodeKey{DriverName: constants.PPUDriverName, NodeName: node.Name}

	dynamic, err := reconciler.currentNodeInventory(context.Background())
	if err != nil || dynamic.nodeCapacities[key].Capacity != 8 {
		t.Fatalf("dynamic inventory = %#v, %v, want capacity 8", dynamic, err)
	}
	for _, nextMode := range []string{"static", "", "unknown", constants.DeployModeDynamic} {
		mode = nextMode
		current, err := reconciler.currentNodeInventory(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if current != dynamic || current.nodeCapacities[key].Capacity != 8 {
			t.Fatalf("deploy mode %q inventory = %#v, want unchanged cached capacity 8", mode, current)
		}
	}
}

func TestNodeInventoryTokenTracksTopologyOnly(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	node.UID = "node-uid-1"
	node.ResourceVersion = "node-rv-1"
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	slice.UID = "slice-uid-1"
	slice.ResourceVersion = "slice-rv-1"
	base := newNodeInventoryToken(
		[]resourceapi.ResourceSlice{slice}, []corev1.Node{node}, constants.DefaultCliqueLabel,
	)
	statusOnly := node.DeepCopy()
	statusOnly.ResourceVersion = "node-heartbeat-rv-2"
	statusOnly.Status.Phase = corev1.NodeTerminated
	statusToken := newNodeInventoryToken(
		[]resourceapi.ResourceSlice{slice}, []corev1.Node{*statusOnly}, constants.DefaultCliqueLabel,
	)
	if !base.equal(statusToken) {
		t.Fatal("Node status-only update changed the pool inventory token")
	}

	for _, test := range []struct {
		name   string
		mutate func(*corev1.Node)
	}{
		{name: "replacement UID", mutate: func(node *corev1.Node) { node.UID = "replacement-uid" }},
		{name: "clique label", mutate: func(node *corev1.Node) { node.Labels[constants.DefaultCliqueLabel] = "clique-b" }},
		{name: "deletion", mutate: func(node *corev1.Node) { now := metav1.Now(); node.DeletionTimestamp = &now }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := node.DeepCopy()
			test.mutate(changed)
			token := newNodeInventoryToken(
				[]resourceapi.ResourceSlice{slice}, []corev1.Node{*changed}, constants.DefaultCliqueLabel,
			)
			if base.equal(token) {
				t.Fatalf("topology change %q reused the previous inventory token", test.name)
			}
		})
	}
}

func TestCurrentNodeInventoryPublishesOneImmutableSnapshotConcurrently(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	node.UID = "node-uid-1"
	node.ResourceVersion = "node-rv-1"
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	slice.UID = "slice-uid-1"
	slice.ResourceVersion = "slice-rv-1"
	reconciler := testChannelReconciler(t, &node, &slice)

	const workers = 16
	results := make(chan *nodeInventory, workers)
	errors := make(chan error, workers)
	var started sync.WaitGroup
	started.Add(workers)
	release := make(chan struct{})
	for range workers {
		go func() {
			started.Done()
			<-release
			inventory, err := reconciler.currentNodeInventory(context.Background())
			results <- inventory
			errors <- err
		}()
	}
	started.Wait()
	close(release)

	var published *nodeInventory
	for range workers {
		if err := <-errors; err != nil {
			t.Fatal(err)
		}
		inventory := <-results
		if published == nil {
			published = inventory
		} else if inventory != published {
			t.Fatal("concurrent readers returned different inventory snapshots for identical versions")
		}
	}
}

func TestCurrentNodeInventoryDoesNotOverwriteNewerConcurrentPublication(t *testing.T) {
	type snapshotKey struct{}
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	node.UID = "node-uid-1"
	node.ResourceVersion = "node-rv-1"
	makeSlice := func(generation, capacity int64, resourceVersion string) resourceapi.ResourceSlice {
		slice := testChannelSlice(
			fmt.Sprintf("worker-a-%d", generation), constants.PPUDriverName, node.Name,
			generation, 1, testAbstractChannelDevice(capacity),
		)
		slice.UID = types.UID(fmt.Sprintf("slice-uid-%d", generation))
		slice.ResourceVersion = resourceVersion
		return slice
	}
	snapshots := map[string]resourceapi.ResourceSlice{
		"initial": makeSlice(1, 1, "slice-rv-1"),
		"old":     makeSlice(2, 2, "slice-rv-2"),
		"new":     makeSlice(3, 3, "slice-rv-3"),
	}
	aNodeListed := make(chan struct{})
	releaseA := make(chan struct{})
	reconciler := testChannelReconciler(t)
	base := reconciler.Client.(client.WithWatch)
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			name, _ := ctx.Value(snapshotKey{}).(string)
			switch objects := list.(type) {
			case *resourceapi.ResourceSliceList:
				objects.Items = []resourceapi.ResourceSlice{snapshots[name]}
			case *corev1.NodeList:
				objects.Items = []corev1.Node{node}
				if name == "old" {
					close(aNodeListed)
					<-releaseA
				}
			default:
				return fmt.Errorf("unexpected inventory List %T", list)
			}
			return nil
		},
	})

	ctx := func(name string) context.Context {
		return context.WithValue(context.Background(), snapshotKey{}, name)
	}
	if _, err := reconciler.currentNodeInventory(ctx("initial")); err != nil {
		t.Fatal(err)
	}
	oldResult := make(chan *nodeInventory, 1)
	oldError := make(chan error, 1)
	go func() {
		inventory, err := reconciler.currentNodeInventory(ctx("old"))
		oldResult <- inventory
		oldError <- err
	}()
	waitForTestSignal(t, aNodeListed, "old snapshot Node List")
	newInventory, err := reconciler.currentNodeInventory(ctx("new"))
	if err != nil {
		t.Fatal(err)
	}
	close(releaseA)
	if err := waitForTestSignal(t, oldError, "old snapshot completion"); err != nil {
		t.Fatal(err)
	}
	oldInventory := waitForTestSignal(t, oldResult, "old snapshot result")
	if oldInventory.cliqueCapacities[cliqueKey{constants.PPUDriverName, "clique-a"}] != 2 {
		t.Fatal("old caller did not receive a view of its own List inputs")
	}
	warmNew, err := reconciler.currentNodeInventory(ctx("new"))
	if err != nil {
		t.Fatal(err)
	}
	if warmNew != newInventory || warmNew.cliqueCapacities[cliqueKey{constants.PPUDriverName, "clique-a"}] != 3 {
		t.Fatal("older concurrent build overwrote the newer published inventory")
	}
}

func TestNodeInventoryInvalidatesForIncompleteHigherGenerationAndRecovers(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	node.UID = "node-uid-1"
	node.ResourceVersion = "node-rv-1"
	complete := testChannelSlice("worker-a-old", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	complete.UID, complete.ResourceVersion = "old-slice-uid", "slice-rv-1"
	incomplete := testChannelSlice("worker-a-new-0", constants.PPUDriverName, node.Name, 2, 2, testAbstractChannelDevice(4))
	incomplete.UID, incomplete.ResourceVersion = "new-slice-0-uid", "slice-rv-2"
	finalSlice := testChannelSlice("worker-a-new-1", constants.PPUDriverName, node.Name, 2, 2)
	finalSlice.UID, finalSlice.ResourceVersion = "new-slice-1-uid", "slice-rv-1"
	currentSlices := []resourceapi.ResourceSlice{complete}

	reconciler := testChannelReconciler(t)
	base := reconciler.Client.(client.WithWatch)
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			switch objects := list.(type) {
			case *resourceapi.ResourceSliceList:
				objects.Items = append([]resourceapi.ResourceSlice(nil), currentSlices...)
			case *corev1.NodeList:
				objects.Items = []corev1.Node{node}
			default:
				return fmt.Errorf("unexpected inventory List %T", list)
			}
			return nil
		},
	})

	warm, err := reconciler.currentNodeInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	nodeIdentity := nodeKey{DriverName: constants.PPUDriverName, NodeName: node.Name}
	clique := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if warm.nodeCapacities[nodeIdentity].Capacity != 8 || warm.cliqueCapacities[clique] != 8 {
		t.Fatal("initial complete generation was not ready")
	}

	currentSlices = []resourceapi.ResourceSlice{complete, incomplete}
	pending, err := reconciler.currentNodeInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pending == warm || pending.nodeCapacities[nodeIdentity].Capacity != 0 || pending.cliqueCapacities[clique] != 0 {
		t.Fatal("incomplete higher generation reused stale complete capacity")
	}
	if pending.nodeCliques[node.Name] != clique.CliqueID {
		t.Fatalf("node clique = %q, want %q retained while capacity is incomplete", pending.nodeCliques[node.Name], clique.CliqueID)
	}
	cd := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(cd, "claim-a", node.Name, nil)
	targets := buildCliqueTargets(cd, []resourceapi.ResourceClaim{*claim}, pending, clique)
	if len(targets) != 1 || targets[0].State != channelTargetFailed ||
		targets[0].Reason != reasonInvalidAllocation {
		t.Fatal("incomplete higher generation did not fail the allocated Claim")
	}

	currentSlices = append(currentSlices, finalSlice)
	recovered, err := reconciler.currentNodeInventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if recovered == pending || recovered.nodeCapacities[nodeIdentity].Capacity != 4 || recovered.cliqueCapacities[clique] != 4 {
		t.Fatal("completed higher generation did not restore current capacity")
	}
}

func TestChannelViewsDoNotMutateSharedCacheObjects(t *testing.T) {
	domain := testSchedulingDomain("domain-a")
	domain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1",
	}}
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	slice := testChannelSlice("worker-a", constants.PPUDriverName, node.Name, 1, 1, testAbstractChannelDevice(8))
	wantDomain, wantNode, wantSlice := domain.DeepCopy(), node.DeepCopy(), slice.DeepCopy()
	reconciler := testChannelReconciler(t)
	base := reconciler.Client.(client.WithWatch)
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		// Return objects sharing their backing maps, pointers and slices, as a
		// cache read with UnsafeDisableDeepCopy does.
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			options := (&client.ListOptions{}).ApplyOptions(opts)
			if options.UnsafeDisableDeepCopy == nil || !*options.UnsafeDisableDeepCopy {
				t.Errorf("view copied %T instead of borrowing the read-only snapshot", list)
			}
			switch objects := list.(type) {
			case *corev1.NodeList:
				objects.Items = []corev1.Node{node}
			case *resourceapi.ResourceSliceList:
				objects.Items = []resourceapi.ResourceSlice{slice}
			case *resourcev1alpha1.ComputeDomainList:
				objects.Items = []resourcev1alpha1.ComputeDomain{*domain}
			default:
				return fmt.Errorf("unexpected List of %T", list)
			}
			return nil
		},
	})
	first, _, err := reconciler.currentChannelView(context.Background(), cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	if err != nil {
		t.Fatal(err)
	}
	physical := channelKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1"}
	delete(first.owners, physical)
	second, _, err := reconciler.currentChannelView(context.Background(), cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"})
	if err != nil {
		t.Fatal(err)
	}
	if second.owners[physical] != domain.UID || second.inventory.cliqueCapacities[cliqueKey{physical.DriverName, physical.CliqueID}] != 8 {
		t.Fatal("mutating one view changed another view's ownership")
	}
	if !reflect.DeepEqual(domain, wantDomain) || !reflect.DeepEqual(&node, wantNode) || !reflect.DeepEqual(&slice, wantSlice) {
		t.Fatal("channel view changed the shared cache objects")
	}
}
