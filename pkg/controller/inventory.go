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
	"maps"
	"slices"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type nodeKey struct {
	DriverName string
	NodeName   string
}

type nodeCapacity struct {
	CliqueID string
	Capacity int64
}

type resourceSliceGenerations map[int64][]*resourceapi.ResourceSlice

// nodeInventory is an immutable snapshot of topology and capacity. A node can
// still identify a claim's clique after its slice stops contributing capacity.
type nodeInventory struct {
	nodeCliques      map[string]string
	nodeCapacities   map[nodeKey]nodeCapacity
	cliqueCapacities map[cliqueKey]int64
}

// buildNodeInventory maps nodes to cliques by label and derives capacity from
// valid slices. Each published pool is named after its node.
func buildNodeInventory(
	resourceSlices []resourceapi.ResourceSlice,
	nodes []corev1.Node,
	cliqueLabel string,
) *nodeInventory {
	inventory := &nodeInventory{
		nodeCliques:      make(map[string]string, len(nodes)),
		nodeCapacities:   make(map[nodeKey]nodeCapacity),
		cliqueCapacities: make(map[cliqueKey]int64),
	}
	for i := range nodes {
		node := &nodes[i]
		cliqueID := node.Labels[cliqueLabel]
		if cliqueID == "" {
			continue
		}
		inventory.nodeCliques[node.Name] = cliqueID
	}

	groupedSlices := make(map[nodeKey]resourceSliceGenerations)
	for i := range resourceSlices {
		slice := &resourceSlices[i]
		if inventory.nodeCliques[slice.Spec.Pool.Name] == "" {
			continue
		}
		key := nodeKey{DriverName: slice.Spec.Driver, NodeName: slice.Spec.Pool.Name}
		if groupedSlices[key] == nil {
			groupedSlices[key] = make(resourceSliceGenerations)
		}
		groupedSlices[key][slice.Spec.Pool.Generation] = append(groupedSlices[key][slice.Spec.Pool.Generation], slice)
	}

	for key, generations := range groupedSlices {
		// Only the latest generation counts, even when it is incomplete.
		generation := highestGeneration(generations)
		if err := validateCompleteGeneration(generation, generations[generation]); err != nil {
			continue
		}
		capacity, err := nodeChannelCapacity(generation, generations[generation])
		if err != nil {
			continue
		}
		cliqueID := inventory.nodeCliques[key.NodeName]
		inventory.nodeCapacities[key] = nodeCapacity{CliqueID: cliqueID, Capacity: capacity}
		inventory.cliqueCapacities[cliqueKey{DriverName: key.DriverName, CliqueID: cliqueID}] += capacity
	}
	return inventory
}

func highestGeneration(generations resourceSliceGenerations) int64 {
	var (
		highest int64
		set     bool
	)
	for generation := range generations {
		if !set || generation > highest {
			highest = generation
			set = true
		}
	}
	return highest
}

// Each driver publishes one abstract channel device per node pool.
func nodeChannelCapacity(
	generation int64,
	slicesAtGeneration []*resourceapi.ResourceSlice,
) (int64, error) {
	for _, slice := range slicesAtGeneration {
		for i := range slice.Spec.Devices {
			device := &slice.Spec.Devices[i]
			if device.Name == constants.ChannelDeviceName {
				return validateAbstractChannelDevice(device)
			}
		}
	}
	return 0, fmt.Errorf("generation %d has no abstract channel device", generation)
}

// validateCompleteGeneration keeps the cross-object checks that the API
// server cannot enforce for all ResourceSlices in one pool generation. Pool
// grouping guarantees that this function receives at least one slice.
func validateCompleteGeneration(generation int64, slices []*resourceapi.ResourceSlice) error {
	expected := slices[0].Spec.Pool.ResourceSliceCount
	for _, slice := range slices[1:] {
		if slice.Spec.Pool.ResourceSliceCount != expected {
			return fmt.Errorf("generation %d has inconsistent resourceSliceCount", generation)
		}
	}
	if int64(len(slices)) != expected {
		return fmt.Errorf(
			"generation %d is incomplete: found %d of %d ResourceSlices",
			generation, len(slices), expected,
		)
	}
	return nil
}

func validateAbstractChannelDevice(device *resourceapi.Device) (int64, error) {
	if device.BindsToNode == nil || !*device.BindsToNode {
		return 0, fmt.Errorf("abstract channel device does not bind allocations to a Node")
	}
	if device.AllowMultipleAllocations == nil || !*device.AllowMultipleAllocations {
		return 0, fmt.Errorf("abstract channel device does not allow consumable-capacity shares")
	}
	if !slices.Contains(device.BindingConditions, constants.ChannelBoundCondition) {
		return 0, fmt.Errorf("abstract channel device does not declare binding condition %q", constants.ChannelBoundCondition)
	}
	if !slices.Contains(device.BindingFailureConditions, constants.ChannelBindingFailedCondition) {
		return 0, fmt.Errorf("abstract channel device does not declare binding failure condition %q", constants.ChannelBindingFailedCondition)
	}
	capacity, ok := device.Capacity[resourceapi.QualifiedName(constants.ChannelCapacityName)]
	if !ok || capacity.Value.Sign() <= 0 {
		return 0, fmt.Errorf("abstract channel device has no positive %q capacity", constants.ChannelCapacityName)
	}
	value, exact := capacity.Value.AsInt64()
	if !exact {
		return 0, fmt.Errorf("abstract channel device %q capacity must be an integer", constants.ChannelCapacityName)
	}
	return value, nil
}

// currentNodeInventory reuses the snapshot when cached node topology and slice
// UIDs and resource versions match. Channel ownership is rebuilt separately.
func (r *ComputeDomainReconciler) currentNodeInventory(ctx context.Context) (*nodeInventory, error) {
	r.nodeInventoryMu.Lock()
	observed := r.nodeInventory
	r.nodeInventoryMu.Unlock()

	var resourceSlices resourceapi.ResourceSliceList
	if err := r.List(ctx, &resourceSlices, client.UnsafeDisableDeepCopy); err != nil {
		return nil, fmt.Errorf("list ResourceSlices for channel view: %w", err)
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes, client.UnsafeDisableDeepCopy); err != nil {
		return nil, fmt.Errorf("list Nodes for channel view: %w", err)
	}
	if observed != nil && observed.token.matches(resourceSlices.Items, nodes.Items, r.cliqueLabel()) {
		return observed.inventory, nil
	}

	inventory := buildNodeInventory(resourceSlices.Items, nodes.Items, r.cliqueLabel())
	token := newNodeInventoryToken(resourceSlices.Items, nodes.Items, r.cliqueLabel())

	r.nodeInventoryMu.Lock()
	defer r.nodeInventoryMu.Unlock()
	// Another reconcile may have published a newer snapshot while we built this one.
	if r.nodeInventory == observed {
		r.nodeInventory = &cachedNodeInventory{token: token, inventory: inventory}
		return inventory, nil
	}
	if r.nodeInventory != nil && r.nodeInventory.token.equal(token) {
		return r.nodeInventory.inventory, nil
	}
	return inventory, nil
}

type cachedNodeInventory struct {
	token     nodeInventoryToken
	inventory *nodeInventory
}

type nodeInventoryToken struct {
	nodes  map[string]nodeTopologyToken
	slices map[string]sliceInventoryToken
}

type nodeTopologyToken struct {
	UID      types.UID
	CliqueID string
	Deleting bool
}

type sliceInventoryToken struct {
	UID             types.UID
	ResourceVersion string
}

// newNodeInventoryToken snapshots cache objects, whose names, UIDs and resource
// versions are assigned and validated by the API server.
func newNodeInventoryToken(
	resourceSlices []resourceapi.ResourceSlice,
	nodes []corev1.Node,
	cliqueLabel string,
) nodeInventoryToken {
	token := nodeInventoryToken{
		nodes:  make(map[string]nodeTopologyToken, len(nodes)),
		slices: make(map[string]sliceInventoryToken, len(resourceSlices)),
	}
	for i := range nodes {
		node := &nodes[i]
		token.nodes[node.Name] = nodeTopologyToken{
			UID: node.UID, CliqueID: node.Labels[cliqueLabel],
			Deleting: !node.DeletionTimestamp.IsZero(),
		}
	}
	for i := range resourceSlices {
		slice := &resourceSlices[i]
		token.slices[slice.Name] = sliceInventoryToken{
			UID: slice.UID, ResourceVersion: slice.ResourceVersion,
		}
	}
	return token
}

func (t nodeInventoryToken) equal(other nodeInventoryToken) bool {
	return maps.Equal(t.nodes, other.nodes) && maps.Equal(t.slices, other.slices)
}

func (t nodeInventoryToken) matches(
	resourceSlices []resourceapi.ResourceSlice,
	nodes []corev1.Node,
	cliqueLabel string,
) bool {
	if len(t.nodes) != len(nodes) || len(t.slices) != len(resourceSlices) {
		return false
	}
	for i := range nodes {
		node := &nodes[i]
		want, found := t.nodes[node.Name]
		if !found || want != (nodeTopologyToken{
			UID: node.UID, CliqueID: node.Labels[cliqueLabel],
			Deleting: !node.DeletionTimestamp.IsZero(),
		}) {
			return false
		}
	}
	for i := range resourceSlices {
		slice := &resourceSlices[i]
		want, found := t.slices[slice.Name]
		if !found || want != (sliceInventoryToken{
			UID: slice.UID, ResourceVersion: slice.ResourceVersion,
		}) {
			return false
		}
	}
	return true
}
