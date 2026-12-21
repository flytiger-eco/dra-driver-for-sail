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
	"context"
	"fmt"
	"sort"
	"strconv"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type topology struct {
	Nodes    map[string]*topologyNode
	Cliques  map[string]*topologyClique
	PoolNode map[string]string
}

type topologyNode struct {
	Name       string
	Hostname   string
	CliqueID   string
	Capacity   int
	Used       int
	Available  int
	Selectable bool
	Pools      map[string]int
}

type topologyClique struct {
	ID                string
	Nodes             []*topologyNode
	Capacity          int
	UsedChannels      int
	AvailableChannels int
}

type poolSnapshot struct {
	Name               string
	NodeName           string
	Generation         int64
	ResourceSliceCount int64
	SliceNames         []string
	Capacity           int
}

// transitionPlan fixes the initial channel-to-node layout while leaving every
// Deployment eligible for both cliques after its Pod is recreated. The source
// clique contract is intentionally strict because the case asserts exact
// channel IDs and a fully consumed set of Ready-node claim slots.
type transitionPlan struct {
	Source      *topologyClique
	Target      *topologyClique
	SourceNodes []*topologyNode
	TargetNodes []*topologyNode
	Placements  []*topologyNode
	Offline     *topologyNode
}

func (r *runner) discoverTopology(ctx context.Context) (*topology, error) {
	var nodes corev1.NodeList
	if err := r.client.List(ctx, &nodes); err != nil {
		return nil, fmt.Errorf("list Nodes: %w", err)
	}
	var slices resourceapi.ResourceSliceList
	if err := r.client.List(ctx, &slices, client.MatchingFields{resourceapi.ResourceSliceSelectorDriver: r.cfg.Driver}); err != nil {
		// Some API servers do not expose the driver field selector. Falling back
		// to a full list keeps discovery compatible without changing semantics.
		if err := r.client.List(ctx, &slices); err != nil {
			return nil, fmt.Errorf("list ResourceSlices: %w", err)
		}
	}

	eligibleNodes := make(map[string]corev1.Node)
	for i := range nodes.Items {
		node := &nodes.Items[i]
		if !nodeReady(node) || node.Spec.Unschedulable {
			continue
		}
		if node.Labels[r.cfg.CliqueLabel] == "" {
			continue
		}
		if node.Labels[corev1.LabelHostname] == "" {
			continue
		}
		eligibleNodes[node.Name] = *node.DeepCopy()
	}

	pools, err := completePoolSnapshots(slices.Items, r.cfg.Driver, eligibleNodes)
	if err != nil {
		return nil, err
	}
	result := &topology{
		Nodes:    make(map[string]*topologyNode),
		Cliques:  make(map[string]*topologyClique),
		PoolNode: make(map[string]string),
	}
	selected := make(map[string]struct{}, len(r.cfg.NodeNames))
	for _, name := range r.cfg.NodeNames {
		selected[name] = struct{}{}
	}

	for _, pool := range pools {
		nodeObject := eligibleNodes[pool.NodeName]
		node := result.Nodes[pool.NodeName]
		if node == nil {
			_, explicitlySelected := selected[pool.NodeName]
			node = &topologyNode{
				Name:       pool.NodeName,
				Hostname:   nodeObject.Labels[corev1.LabelHostname],
				CliqueID:   nodeObject.Labels[r.cfg.CliqueLabel],
				Selectable: len(selected) == 0 || explicitlySelected,
				Pools:      make(map[string]int),
			}
			result.Nodes[node.Name] = node
		}
		node.Capacity += pool.Capacity
		node.Pools[pool.Name] = pool.Capacity
		result.PoolNode[pool.Name] = node.Name
	}

	if len(selected) != 0 {
		for name := range selected {
			node := result.Nodes[name]
			if node == nil {
				return nil, fmt.Errorf("selected Node %q is not Ready with a complete %q ResourceSlice pool and non-empty %q label", name, r.cfg.Driver, r.cfg.CliqueLabel)
			}
		}
	}
	if len(result.Nodes) == 0 {
		return nil, fmt.Errorf("no Ready Nodes have complete ResourceSlice pools for driver %q and clique label %q", r.cfg.Driver, r.cfg.CliqueLabel)
	}

	if err := r.applyAllocatedClaimUsage(ctx, result); err != nil {
		return nil, err
	}
	if err := r.buildCliques(ctx, result); err != nil {
		return nil, err
	}
	return result, nil
}

// completePoolSnapshots builds coherent inventory only for pools whose
// canonical name resolves to a current candidate Node. ResourceSlice
// spec.nodeName is publication metadata and is not a second Node identity.
func completePoolSnapshots(slices []resourceapi.ResourceSlice, driver string, nodes map[string]corev1.Node) ([]poolSnapshot, error) {
	type poolGenerations map[int64][]*resourceapi.ResourceSlice
	byPool := make(map[string]poolGenerations)
	for i := range slices {
		slice := &slices[i]
		if slice.Spec.Driver != driver {
			continue
		}
		poolName := slice.Spec.Pool.Name
		if _, exists := nodes[poolName]; !exists {
			continue
		}
		generations := byPool[poolName]
		if generations == nil {
			generations = make(poolGenerations)
			byPool[poolName] = generations
		}
		generation := slice.Spec.Pool.Generation
		generations[generation] = append(generations[generation], slice)
	}

	var snapshots []poolSnapshot
	for poolName, generations := range byPool {
		var highest int64
		first := true
		for generation := range generations {
			if first || generation > highest {
				highest = generation
				first = false
			}
		}
		latest := generations[highest]
		expected := latest[0].Spec.Pool.ResourceSliceCount
		if expected <= 0 {
			return nil, fmt.Errorf("pool %q generation %d has invalid resourceSliceCount %d", poolName, highest, expected)
		}
		for _, slice := range latest {
			if slice.Spec.Pool.ResourceSliceCount != expected {
				return nil, fmt.Errorf("pool %q generation %d has inconsistent resourceSliceCount", poolName, highest)
			}
		}
		if int64(len(latest)) != expected {
			return nil, fmt.Errorf("pool %q highest generation %d is incomplete: found %d of %d ResourceSlices", poolName, highest, len(latest), expected)
		}

		capacity := 0
		foundChannel := false
		for _, slice := range latest {
			for i := range slice.Spec.Devices {
				device := &slice.Spec.Devices[i]
				if device.Name != constants.ChannelDeviceName {
					continue
				}
				if foundChannel {
					return nil, fmt.Errorf("pool %q generation %d contains more than one abstract channel", poolName, highest)
				}
				value, err := validateChannelDevice(device)
				if err != nil {
					return nil, fmt.Errorf("pool %q generation %d: %w", poolName, highest, err)
				}
				capacity = value
				foundChannel = true
			}
		}
		if !foundChannel {
			return nil, fmt.Errorf("pool %q generation %d has no abstract channel device", poolName, highest)
		}
		sliceNames := make([]string, 0, len(latest))
		for _, slice := range latest {
			sliceNames = append(sliceNames, slice.Name)
		}
		sort.Strings(sliceNames)
		snapshots = append(snapshots, poolSnapshot{
			Name:               poolName,
			NodeName:           poolName,
			Generation:         highest,
			ResourceSliceCount: expected,
			SliceNames:         sliceNames,
			Capacity:           capacity,
		})
	}
	sort.Slice(snapshots, func(i, j int) bool { return snapshots[i].Name < snapshots[j].Name })
	return snapshots, nil
}

func validateChannelDevice(device *resourceapi.Device) (int, error) {
	if device.BindsToNode == nil || !*device.BindsToNode {
		return 0, fmt.Errorf("abstract channel does not bind to a Node")
	}
	if device.AllowMultipleAllocations == nil || !*device.AllowMultipleAllocations {
		return 0, fmt.Errorf("abstract channel does not allow multiple allocations")
	}
	if !contains(device.BindingConditions, constants.ChannelBoundCondition) {
		return 0, fmt.Errorf("abstract channel is missing binding condition %q", constants.ChannelBoundCondition)
	}
	if !contains(device.BindingFailureConditions, constants.ChannelBindingFailedCondition) {
		return 0, fmt.Errorf("abstract channel is missing binding failure condition %q", constants.ChannelBindingFailedCondition)
	}
	channelCapacity, exists := device.Capacity[resourceapi.QualifiedName(constants.ChannelCapacityName)]
	if !exists {
		return 0, fmt.Errorf("abstract channel has no %q capacity", constants.ChannelCapacityName)
	}
	value, exact := channelCapacity.Value.AsInt64()
	if !exact || value <= 0 {
		return 0, fmt.Errorf("abstract channel capacity must be a positive integer, got %q", channelCapacity.Value.String())
	}
	return int(value), nil
}

func (r *runner) applyAllocatedClaimUsage(ctx context.Context, topology *topology) error {
	var claims resourceapi.ResourceClaimList
	if err := r.client.List(ctx, &claims); err != nil {
		return fmt.Errorf("list ResourceClaims for capacity preflight: %w", err)
	}
	for i := range claims.Items {
		claim := &claims.Items[i]
		if claim.Status.Allocation == nil {
			continue
		}
		for _, allocation := range claim.Status.Allocation.Devices.Results {
			if allocation.Driver != r.cfg.Driver {
				continue
			}
			nodeName := topology.PoolNode[allocation.Pool]
			if nodeName == "" {
				continue
			}
			topology.Nodes[nodeName].Used++
		}
	}
	for _, node := range topology.Nodes {
		node.Available = node.Capacity - node.Used
		if node.Available < 0 {
			node.Available = 0
		}
	}
	return nil
}

func (r *runner) buildCliques(ctx context.Context, topology *topology) error {
	for _, node := range topology.Nodes {
		clique := topology.Cliques[node.CliqueID]
		if clique == nil {
			clique = &topologyClique{ID: node.CliqueID}
			topology.Cliques[node.CliqueID] = clique
		}
		clique.Nodes = append(clique.Nodes, node)
		clique.Capacity += node.Capacity
	}
	for _, clique := range topology.Cliques {
		if r.cfg.Driver == constants.PPUDriverName {
			clique.Capacity = min(clique.Capacity, constants.MaxPPUChannelID)
		}
		sort.Slice(clique.Nodes, func(i, j int) bool { return clique.Nodes[i].Name < clique.Nodes[j].Name })
	}

	var domains resourcev1alpha1.ComputeDomainList
	if err := r.client.List(ctx, &domains); err != nil {
		return fmt.Errorf("list ComputeDomains for channel preflight: %w", err)
	}
	owners := make(map[string]string)
	for i := range domains.Items {
		domain := &domains.Items[i]
		for _, binding := range domain.Status.Bindings {
			if binding.DriverName != r.cfg.Driver {
				continue
			}
			channel, err := strconv.Atoi(binding.ChannelID)
			if err != nil || channel <= 0 || strconv.Itoa(channel) != binding.ChannelID {
				return fmt.Errorf("ComputeDomain %s/%s has invalid channel binding %q", domain.Namespace, domain.Name, binding.ChannelID)
			}
			key := binding.DriverName + "\x00" + binding.CliqueID + "\x00" + binding.ChannelID
			owner := string(domain.UID)
			if previous, exists := owners[key]; exists && previous != owner {
				return fmt.Errorf("existing ComputeDomains conflict on channel key (%s,%s,%s)", binding.DriverName, binding.CliqueID, binding.ChannelID)
			}
			if _, exists := owners[key]; !exists {
				owners[key] = owner
				if clique := topology.Cliques[binding.CliqueID]; clique != nil {
					clique.UsedChannels++
				}
			}
		}
	}
	for _, clique := range topology.Cliques {
		clique.AvailableChannels = clique.Capacity - clique.UsedChannels
		if clique.AvailableChannels < 0 {
			clique.AvailableChannels = 0
		}
	}
	return nil
}

func nodeReady(node *corev1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (t *topology) cliqueIDs() []string {
	ids := make([]string, 0, len(t.Cliques))
	for id := range t.Cliques {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (t *topology) availableSlots(cliqueID string) int {
	clique := t.Cliques[cliqueID]
	if clique == nil {
		return 0
	}
	total := 0
	for _, node := range clique.Nodes {
		if node.Selectable {
			total += node.Available
		}
	}
	return total
}

func (t *topology) findClique(physicalChannels, claimSlots int) (*topologyClique, error) {
	for _, id := range t.cliqueIDs() {
		clique := t.Cliques[id]
		if clique.AvailableChannels >= physicalChannels && t.availableSlots(id) >= claimSlots {
			return clique, nil
		}
	}
	return nil, fmt.Errorf("no clique has at least %d free actual channels and %d selectable claim slots", physicalChannels, claimSlots)
}

func (t *topology) planClaimPlacements(cliqueID string, claimCount int) ([]*topologyNode, error) {
	clique := t.Cliques[cliqueID]
	if clique == nil {
		return nil, fmt.Errorf("clique %q is not present", cliqueID)
	}
	var placements []*topologyNode
	for _, node := range clique.Nodes {
		if !node.Selectable {
			continue
		}
		for i := 0; i < node.Available && len(placements) < claimCount; i++ {
			placements = append(placements, node)
		}
	}
	if len(placements) != claimCount {
		return nil, fmt.Errorf("clique %q has %d selectable claim slots, need %d", cliqueID, len(placements), claimCount)
	}
	return placements, nil
}

func (t *topology) findTransitionPlan(preferredOfflineNode string) (*transitionPlan, error) {
	for _, sourceID := range t.cliqueIDs() {
		source := t.Cliques[sourceID]
		sourceNodes, ok := transitionSourceNodes(source, preferredOfflineNode)
		if !ok {
			continue
		}

		for _, targetID := range t.cliqueIDs() {
			if targetID == sourceID {
				continue
			}
			target := t.Cliques[targetID]
			targetNodes := transitionTargetNodes(target)
			if len(targetNodes) == 0 {
				continue
			}

			offline := sourceNodes[transitionOfflineNodeIndex]
			placements := make([]*topologyNode, 0, transitionChannelCount)
			for _, node := range sourceNodes {
				for range transitionChannelsPerNode {
					placements = append(placements, node)
				}
			}
			return &transitionPlan{
				Source:      source,
				Target:      target,
				SourceNodes: sourceNodes,
				TargetNodes: targetNodes,
				Placements:  placements,
				Offline:     offline,
			}, nil
		}
	}
	if preferredOfflineNode != "" {
		return nil, fmt.Errorf(
			"node-transition Node %q must belong to a clean selectable clique with exactly eight 8-slot Nodes and 64 free channels; a second clique must provide at least eight free channels and selectable claim slots",
			preferredOfflineNode,
		)
	}
	return nil, fmt.Errorf("node-transition needs a clean selectable clique with exactly eight 8-slot Nodes and 64 free channels, plus a second clique with eight free channels and selectable claim slots")
}

func transitionSourceNodes(clique *topologyClique, preferredOfflineNode string) ([]*topologyNode, bool) {
	if clique == nil || clique.Capacity != transitionChannelCount ||
		clique.AvailableChannels != transitionChannelCount ||
		len(clique.Nodes) != transitionNodeCount {
		return nil, false
	}
	nodes := append([]*topologyNode(nil), clique.Nodes...)
	for _, node := range nodes {
		if !node.Selectable || node.Capacity != transitionChannelsPerNode ||
			node.Used != 0 || node.Available != transitionChannelsPerNode {
			return nil, false
		}
	}
	if preferredOfflineNode == "" {
		return nodes, true
	}
	preferredIndex := -1
	for i, node := range nodes {
		if node.Name == preferredOfflineNode {
			preferredIndex = i
			break
		}
	}
	if preferredIndex < 0 {
		return nil, false
	}
	preferred := nodes[preferredIndex]
	nodes = append(nodes[:preferredIndex], nodes[preferredIndex+1:]...)
	nodes = append(nodes, nil)
	copy(nodes[transitionOfflineNodeIndex+1:], nodes[transitionOfflineNodeIndex:])
	nodes[transitionOfflineNodeIndex] = preferred
	return nodes, true
}

func transitionTargetNodes(clique *topologyClique) []*topologyNode {
	if clique == nil || clique.AvailableChannels < transitionChannelsPerNode {
		return nil
	}
	var nodes []*topologyNode
	available := 0
	for _, node := range clique.Nodes {
		if !node.Selectable || node.Available <= 0 {
			continue
		}
		nodes = append(nodes, node)
		available += node.Available
		if available >= transitionChannelsPerNode {
			return nodes
		}
	}
	return nil
}

func conditionTrue(conditions []metav1.Condition, conditionType string) bool {
	for _, condition := range conditions {
		if condition.Type == conditionType {
			return condition.Status == metav1.ConditionTrue
		}
	}
	return false
}
