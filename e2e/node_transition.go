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
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	transitionChannelCount       = 64
	transitionNodeCount          = 8
	transitionChannelsPerNode    = 8
	transitionOfflineNodeIndex   = 3
	transitionFirstMovedChannel  = 25
	transitionLastMovedChannel   = 32
	transitionEvictionSeconds    = int64(10)
	transitionWorkloadLabel      = "e2e.t-head.cn/ppu-workload"
	transitionWorkloadIndexLabel = "e2e.t-head.cn/ppu-workload-index"
	transitionProviderLabel      = "t-head.cn/ppu-provider"
	transitionAppNameLabel       = "app.kubernetes.io/name"
	transitionAppComponentLabel  = "app.kubernetes.io/component"
	transitionPluginAppName      = "compute-domain-kubelet-plugin"
	transitionPluginComponent    = "kubelet-plugin"
)

type transitionWorkload struct {
	Index          int
	ChannelID      string
	DomainName     string
	DeploymentName string
	InitialNode    *topologyNode
}

type transitionSnapshot struct {
	Workload   transitionWorkload
	PodName    string
	PodUID     types.UID
	ClaimName  string
	ClaimUID   types.UID
	NodeName   string
	CliqueID   string
	ChannelID  string
	DomainUID  types.UID
	Allocation *resourceapi.AllocationResult
}

type transitionPoolInventory struct {
	Generation         int64
	ResourceSliceCount int64
	Capacity           int
	SliceNames         string
}

type transitionSourceState struct {
	NodeNames      []string                `json:"nodeNames"`
	NodeCapacities map[string]int          `json:"nodeCapacities"`
	Capacity       int                     `json:"capacity"`
	Owners         map[string]channelOwner `json:"channelOwners"`
}

// runNodeTransition checks that removing a Node reduces capacity without
// invalidating surviving high channel IDs. The operator removes the Node and
// later rejoins it; the runner only changes schedulability during initial
// placement and restores it before requesting the failure.
func (r *runner) runNodeTransition(ctx context.Context) (returnErr error) {
	// Recovery has to identify the PPU kubelet plugin. Validate the driver
	// before creating resources or asking an operator to inject a failure so an
	// unknown driver can never skip the recovery gate.
	if _, err := transitionProviderForDriver(r.cfg.Driver); err != nil {
		return err
	}

	topology, err := r.discoverTopology(ctx)
	if err != nil {
		return err
	}
	plan, err := topology.findTransitionPlan(r.cfg.TransitionNode)
	if err != nil {
		return err
	}
	r.cfg.TransitionNode = plan.Offline.Name
	r.transitionSourceClique = plan.Source.ID
	r.transitionTargetClique = plan.Target.ID
	r.transitionSourceNodeNames = transitionNodeNames(plan.SourceNodes)
	r.transitionTargetNodeNames = transitionNodeNames(plan.TargetNodes)
	r.log(
		"node-transition: sourceClique=%s targetClique=%s offlineNode=%s sourceNodes=%s targetNodes=%s",
		plan.Source.ID,
		plan.Target.ID,
		plan.Offline.Name,
		r.transitionSourceNodeNames,
		r.transitionTargetNodeNames,
	)

	workloads := r.transitionWorkloads(plan)
	domainPlans := make([]domainPlan, 0, len(workloads))
	for _, workload := range workloads {
		if err := r.createComputeDomain(ctx, "node-transition", workload.DomainName); err != nil {
			return err
		}
		domainPlans = append(domainPlans, domainPlan{Name: workload.DomainName})
	}
	if err := r.waitForDomainsAccepted(ctx, domainPlans); err != nil {
		return err
	}

	placementNodes := append([]*topologyNode(nil), plan.SourceNodes...)
	placementNodes = append(placementNodes, plan.TargetNodes...)
	guard, err := r.newNodeSchedulabilityGuard(ctx, placementNodes)
	if err != nil {
		return err
	}
	defer func() {
		if guard.restored {
			return
		}
		restoreCtx, cancel := context.WithTimeout(context.Background(), r.cfg.CaseTimeout)
		defer cancel()
		if restoreErr := guard.restore(restoreCtx); restoreErr != nil {
			returnErr = errors.Join(returnErr, fmt.Errorf("restore transition Node schedulability: %w", restoreErr))
		}
	}()

	allowedNodes := transitionNodeNames(placementNodes)
	allowedCliques := []string{plan.Source.ID, plan.Target.ID}
	snapshots := make([]transitionSnapshot, len(workloads))
	for i, workload := range workloads {
		if i == 0 || workloads[i-1].InitialNode.Name != workload.InitialNode.Name {
			if err := guard.makeOnlyNodeSchedulable(ctx, workload.InitialNode.Name); err != nil {
				return err
			}
			r.log("node-transition: initial placement now targets Node %s", workload.InitialNode.Name)
		}
		if err := r.createTransitionDeployment(ctx, workload, allowedNodes, allowedCliques); err != nil {
			return err
		}
		snapshot, err := r.waitForInitialTransitionWorkload(ctx, topology, workload)
		if err != nil {
			return err
		}
		snapshots[i] = snapshot
	}

	// Restore all temporary cordons before asking for the actual failure. This
	// leaves the Node labels and normal scheduler topology untouched.
	if err := guard.restore(ctx); err != nil {
		return err
	}

	var offlineBefore corev1.Node
	if err := r.client.Get(ctx, types.NamespacedName{Name: plan.Offline.Name}, &offlineBefore); err != nil {
		return fmt.Errorf("read transition Node before deletion: %w", err)
	}
	offlineInventory, err := r.transitionNodeInventory(ctx, &offlineBefore)
	if err != nil {
		return err
	}
	r.log("node-transition: ACTION REQUIRED: power off or stop kubelet on Node %s to prevent re-registration, then delete its Node object; keep it absent until the recovery prompt", plan.Offline.Name)
	if err := r.waitForTransitionNodeDeleted(ctx, &offlineBefore); err != nil {
		return err
	}

	migrated := make(map[int]transitionSnapshot)
	for channel := transitionFirstMovedChannel; channel <= transitionLastMovedChannel; channel++ {
		index := channel - 1
		snapshot, err := r.waitForMigratedTransitionWorkload(
			ctx,
			topology,
			snapshots[index],
			plan.Source.ID,
			plan.Target.ID,
		)
		if err != nil {
			return err
		}
		migrated[index] = snapshot
	}
	if err := r.waitForStableTransitionWorkloads(ctx, topology, snapshots, func(index int) bool {
		return index < transitionFirstMovedChannel-1 || index > transitionLastMovedChannel-1
	}); err != nil {
		return err
	}
	if err := r.waitForTransitionSourceState(ctx, plan, snapshots, false); err != nil {
		return err
	}
	if err := r.validateClusterChannelOwners(ctx, "node-transition"); err != nil {
		return err
	}

	r.log(
		"node-transition: ACTION REQUIRED: restore Node %s now and let it rejoin with the same name and critical labels; the runner will wait for a new Node UID, Ready condition, complete eight-slot ResourceSlice inventory, and provider kubelet-plugin Pod",
		plan.Offline.Name,
	)
	if err := r.waitForTransitionNodeRecovered(ctx, &offlineBefore, offlineInventory); err != nil {
		return err
	}
	if err := r.waitForTransitionSourceState(ctx, plan, snapshots, true); err != nil {
		return err
	}
	// Recovery must not renumber high source IDs or move converged workloads
	// back from the target clique when the original capacity becomes available.
	if err := r.waitForStableTransitionWorkloads(ctx, topology, snapshots, func(index int) bool {
		return index < transitionFirstMovedChannel-1 || index > transitionLastMovedChannel-1
	}); err != nil {
		return err
	}
	if err := r.waitForStableMigratedTransitionWorkloads(ctx, topology, migrated, plan.Source.ID, plan.Target.ID); err != nil {
		return err
	}
	if err := r.validateClusterChannelOwners(ctx, "node-transition"); err != nil {
		return err
	}
	if err := r.finishSuccessfulCase(ctx, "node-transition"); err != nil {
		return err
	}
	return nil
}

func transitionProviderForDriver(driver string) (string, error) {
	if driver == constants.PPUDriverName {
		return "ppu", nil
	}
	return "", fmt.Errorf(
		"node-transition has no kubelet-plugin provider mapping for driver %q; supported driver is %q",
		driver,
		constants.PPUDriverName,
	)
}

func (r *runner) transitionWorkloads(plan *transitionPlan) []transitionWorkload {
	workloads := make([]transitionWorkload, transitionChannelCount)
	for i := range workloads {
		workloads[i] = transitionWorkload{
			Index:          i,
			ChannelID:      strconv.Itoa(i + 1),
			DomainName:     r.objectName("transition", "domain", i),
			DeploymentName: r.objectName("transition", "deployment", i),
			InitialNode:    plan.Placements[i],
		}
	}
	return workloads
}

func transitionNodeNames(nodes []*topologyNode) []string {
	names := make([]string, 0, len(nodes))
	for _, node := range nodes {
		names = append(names, node.Name)
	}
	return names
}

func (r *runner) createTransitionDeployment(
	ctx context.Context,
	workload transitionWorkload,
	nodeNames, cliqueIDs []string,
) error {
	deployment := r.transitionDeployment(workload, nodeNames, cliqueIDs)
	if err := r.client.Create(ctx, deployment); err != nil {
		return fmt.Errorf("create transition Deployment %s/%s: %w", r.cfg.Namespace, deployment.Name, err)
	}
	return nil
}

func (r *runner) transitionDeployment(
	workload transitionWorkload,
	nodeNames, cliqueIDs []string,
) *appsv1.Deployment {
	labels := r.testLabels("node-transition")
	labels[transitionWorkloadLabel] = workload.DeploymentName
	labels[transitionWorkloadIndexLabel] = strconv.Itoa(workload.Index)
	selectorLabels := map[string]string{transitionWorkloadLabel: workload.DeploymentName}
	zero := int64(0)
	allowPrivilegeEscalation := false
	return &appsv1.Deployment{
		TypeMeta: metav1.TypeMeta{APIVersion: appsv1.SchemeGroupVersion.String(), Kind: "Deployment"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      workload.DeploymentName,
			Namespace: r.cfg.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas:             ptr.To[int32](1),
			RevisionHistoryLimit: ptr.To[int32](0),
			Selector:             &metav1.LabelSelector{MatchLabels: selectorLabels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: maps.Clone(labels)},
				Spec: corev1.PodSpec{
					RestartPolicy:                 corev1.RestartPolicyAlways,
					TerminationGracePeriodSeconds: &zero,
					Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
							MatchExpressions: []corev1.NodeSelectorRequirement{{
								Key:      r.cfg.CliqueLabel,
								Operator: corev1.NodeSelectorOpIn,
								Values:   append([]string(nil), cliqueIDs...),
							}},
							MatchFields: []corev1.NodeSelectorRequirement{{
								Key:      "metadata.name",
								Operator: corev1.NodeSelectorOpIn,
								Values:   append([]string(nil), nodeNames...),
							}},
						}}},
					}},
					Tolerations: []corev1.Toleration{
						{Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
						{Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectPreferNoSchedule},
						{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: ptr.To(transitionEvictionSeconds)},
						{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute, TolerationSeconds: ptr.To(transitionEvictionSeconds)},
					},
					Containers: []corev1.Container{{
						Name:            "workload",
						Image:           r.cfg.Image,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Command:         []string{"/bin/sh", "-c", "trap 'exit 0' TERM INT; while :; do sleep 3600; done"},
						Resources:       corev1.ResourceRequirements{Claims: []corev1.ResourceClaim{{Name: "channel"}}},
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: &allowPrivilegeEscalation,
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
						},
					}},
					ResourceClaims: []corev1.PodResourceClaim{{
						Name:                      "channel",
						ResourceClaimTemplateName: ptr.To(workload.DomainName),
					}},
				},
			},
		},
	}
}

func (r *runner) waitForInitialTransitionWorkload(
	ctx context.Context,
	topology *topology,
	workload transitionWorkload,
) (transitionSnapshot, error) {
	var snapshot transitionSnapshot
	err := r.waitForState(ctx, fmt.Sprintf("transition channel %s ready on Node %s", workload.ChannelID, workload.InitialNode.Name), func(ctx context.Context) (bool, string, error) {
		current, ready, progress, err := r.readyTransitionSnapshot(ctx, topology, workload)
		if err != nil || !ready {
			return false, progress, err
		}
		if current.NodeName != workload.InitialNode.Name {
			return false, "", terminalf("transition channel %s scheduled to Node %s, expected %s", workload.ChannelID, current.NodeName, workload.InitialNode.Name)
		}
		if current.CliqueID != workload.InitialNode.CliqueID || current.ChannelID != workload.ChannelID {
			return false, "", terminalf(
				"transition workload %d observed clique/channel (%s,%s), expected (%s,%s)",
				workload.Index,
				current.CliqueID,
				current.ChannelID,
				workload.InitialNode.CliqueID,
				workload.ChannelID,
			)
		}
		snapshot = current
		return true, fmt.Sprintf("pod=%s claim=%s channel=%s", current.PodName, current.ClaimName, current.ChannelID), nil
	})
	return snapshot, err
}

func (r *runner) readyTransitionSnapshot(
	ctx context.Context,
	topology *topology,
	workload transitionWorkload,
) (transitionSnapshot, bool, string, error) {
	snapshot := transitionSnapshot{Workload: workload}
	var deployment appsv1.Deployment
	key := types.NamespacedName{Namespace: r.cfg.Namespace, Name: workload.DeploymentName}
	if err := r.client.Get(ctx, key, &deployment); err != nil {
		return snapshot, false, "deployment pending", err
	}
	var pods corev1.PodList
	if err := r.client.List(ctx, &pods, client.InNamespace(r.cfg.Namespace), client.MatchingLabels{transitionWorkloadLabel: workload.DeploymentName}); err != nil {
		return snapshot, false, "list Pods", err
	}
	var readyPod *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp.IsZero() && podReadyCondition(pod) {
			if readyPod != nil {
				return snapshot, false, "", terminalf("Deployment %s has more than one Ready Pod", workload.DeploymentName)
			}
			readyPod = pod
		}
	}
	if readyPod == nil || deployment.Status.AvailableReplicas != 1 {
		return snapshot, false, fmt.Sprintf("pods=%d available=%d", len(pods.Items), deployment.Status.AvailableReplicas), nil
	}
	node := topology.Nodes[readyPod.Spec.NodeName]
	if node == nil {
		return snapshot, false, "", terminalf("transition Pod %s scheduled outside selected topology on Node %s", readyPod.Name, readyPod.Spec.NodeName)
	}
	claimName := generatedClaimName(readyPod, "channel")
	if claimName == "" {
		return snapshot, false, "generated claim pending", nil
	}
	var claim resourceapi.ResourceClaim
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: claimName}, &claim); err != nil {
		if apierrors.IsNotFound(err) {
			return snapshot, false, "generated claim pending", nil
		}
		return snapshot, false, "get generated claim", err
	}
	data, err := r.claimChannelData(&claim, node, topology)
	if err != nil {
		var terminal *terminalStateError
		if errors.As(err, &terminal) {
			return snapshot, false, "", err
		}
		return snapshot, false, err.Error(), nil
	}
	var domain resourcev1alpha1.ComputeDomain
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: workload.DomainName}, &domain); err != nil {
		return snapshot, false, "get ComputeDomain", err
	}
	binding, count := domainBinding(&domain, r.cfg.Driver, node.CliqueID)
	if binding == nil {
		return snapshot, false, "binding pending", nil
	}
	if count != 1 {
		return snapshot, false, "", terminalf("ComputeDomain %s has %d bindings in clique %s", domain.Name, count, node.CliqueID)
	}
	if data.ComputeDomainUID != domain.UID || data.ChannelID != binding.ChannelID {
		return snapshot, false, "", terminalf("ResourceClaim %s channel data %+v disagrees with ComputeDomain %s binding", claim.Name, data, domain.Name)
	}
	snapshot.PodName = readyPod.Name
	snapshot.PodUID = readyPod.UID
	snapshot.ClaimName = claim.Name
	snapshot.ClaimUID = claim.UID
	snapshot.NodeName = node.Name
	snapshot.CliqueID = node.CliqueID
	snapshot.ChannelID = binding.ChannelID
	snapshot.DomainUID = domain.UID
	snapshot.Allocation = claim.Status.Allocation.DeepCopy()
	return snapshot, true, "ready", nil
}

func transitionDriverBindingCount(domain *resourcev1alpha1.ComputeDomain, driver string) int {
	count := 0
	for _, binding := range domain.Status.Bindings {
		if binding.DriverName == driver {
			count++
		}
	}
	return count
}

// A NotReady Node still contributes its published capacity. Require actual
// absence, and reject replacement before absence has been observed.
func (r *runner) waitForTransitionNodeDeleted(ctx context.Context, before *corev1.Node) error {
	return r.waitForState(ctx, "transition Node object is deleted", func(ctx context.Context) (bool, string, error) {
		var current corev1.Node
		if err := r.client.Get(ctx, types.NamespacedName{Name: before.Name}, &current); err != nil {
			if apierrors.IsNotFound(err) {
				return true, "Node is absent", nil
			}
			return false, "read Node", err
		}
		if current.UID != before.UID {
			return false, "", terminalf("transition Node %s rejoined before its deletion was observed", before.Name)
		}
		return false, fmt.Sprintf("Node still exists, ready=%t", nodeReady(&current)), nil
	})
}

// Rebuild capacity from current Node membership and complete pool generations,
// including NotReady Nodes just as the controller does. A missing Node's stale
// slices contribute nothing. Existing channel IDs are checked by owner, without
// imposing the current capacity as an ID upper bound.
func transitionSourceStateFromObjects(
	nodes []corev1.Node,
	resourceSlices []resourceapi.ResourceSlice,
	domains []resourcev1alpha1.ComputeDomain,
	driver, cliqueLabel, cliqueID string,
) (transitionSourceState, error) {
	state := transitionSourceState{
		Owners: make(map[string]channelOwner), NodeCapacities: make(map[string]int),
	}
	members := make(map[string]corev1.Node)
	for _, node := range nodes {
		if node.Name != "" && node.Labels[cliqueLabel] == cliqueID {
			members[node.Name] = node
			state.NodeNames = append(state.NodeNames, node.Name)
		}
	}
	slices.Sort(state.NodeNames)
	pools, err := completePoolSnapshots(resourceSlices, driver, members)
	if err != nil {
		return state, err
	}
	for _, pool := range pools {
		state.Capacity += pool.Capacity
		state.NodeCapacities[pool.NodeName] += pool.Capacity
	}
	if err := validateChannelOwners(domains, driver); err != nil {
		return state, terminalf("transition channel ownership is invalid: %v", err)
	}
	for _, domain := range domains {
		for _, binding := range domain.Status.Bindings {
			if binding.DriverName == driver && binding.CliqueID == cliqueID {
				state.Owners[binding.ChannelID] = channelOwner{
					UID: domain.UID, Namespace: domain.Namespace, Name: domain.Name,
				}
			}
		}
	}
	return state, nil
}

// Require the converged source set, not a transient 64-binding state while
// claims from the deleted Node are still being collected. The recovery phase
// restores capacity to 64 but must keep these same 56 channel owners.
func (r *runner) waitForTransitionSourceState(
	ctx context.Context,
	plan *transitionPlan,
	snapshots []transitionSnapshot,
	recovered bool,
) error {
	expectedNodes := make([]string, 0, transitionNodeCount)
	for _, node := range plan.SourceNodes {
		if recovered || node.Name != plan.Offline.Name {
			expectedNodes = append(expectedNodes, node.Name)
		}
	}
	slices.Sort(expectedNodes)
	expectedOwners := make(map[string]channelOwner)
	for index, before := range snapshots {
		if index < transitionFirstMovedChannel-1 || index > transitionLastMovedChannel-1 {
			expectedOwners[before.ChannelID] = channelOwner{
				UID: before.DomainUID, Namespace: r.cfg.Namespace, Name: before.Workload.DomainName,
			}
		}
	}
	expectedCapacity := len(expectedNodes) * transitionChannelsPerNode
	phase := "after-deletion"
	if recovered {
		phase = "after-rejoin"
	}
	stable := 0
	return r.waitForState(ctx, "source clique capacity and retained bindings "+phase, func(ctx context.Context) (bool, string, error) {
		var nodes corev1.NodeList
		if err := r.client.List(ctx, &nodes); err != nil {
			return false, "list Nodes", err
		}
		for _, node := range nodes.Items {
			if !recovered && node.Name == plan.Offline.Name {
				return false, "", terminalf("transition Node %s rejoined before the recovery prompt", node.Name)
			}
			if slices.Contains(expectedNodes, node.Name) && (!nodeReady(&node) || !node.DeletionTimestamp.IsZero()) {
				stable = 0
				return false, fmt.Sprintf("source Node %s is not Ready", node.Name), nil
			}
		}
		var resourceSlices resourceapi.ResourceSliceList
		if err := r.client.List(ctx, &resourceSlices); err != nil {
			return false, "list ResourceSlices", err
		}
		var domains resourcev1alpha1.ComputeDomainList
		if err := r.client.List(ctx, &domains); err != nil {
			return false, "list ComputeDomains", err
		}
		state, err := transitionSourceStateFromObjects(nodes.Items, resourceSlices.Items, domains.Items, r.cfg.Driver, r.cfg.CliqueLabel, plan.Source.ID)
		if err != nil {
			stable = 0
			var terminal *terminalStateError
			if errors.As(err, &terminal) {
				return false, "", err
			}
			return false, "source inventory incomplete: " + err.Error(), nil
		}
		progress := fmt.Sprintf("nodes=%d capacity=%d bindings=%d; want nodes=%d capacity=%d bindings=%d", len(state.NodeNames), state.Capacity, len(state.Owners), len(expectedNodes), expectedCapacity, len(expectedOwners))
		if !slices.Equal(state.NodeNames, expectedNodes) || state.Capacity != expectedCapacity || !maps.Equal(state.Owners, expectedOwners) {
			stable = 0
			return false, progress, nil
		}
		for _, nodeName := range expectedNodes {
			if state.NodeCapacities[nodeName] != transitionChannelsPerNode {
				stable = 0
				return false, fmt.Sprintf("Node %s capacity=%d, want=%d", nodeName, state.NodeCapacities[nodeName], transitionChannelsPerNode), nil
			}
		}
		stable++
		if stable < 3 {
			return false, progress, nil
		}
		// Persist the removed-Node observation before rejoining restores the
		// capacity and makes a final success snapshot insufficient evidence.
		if err := writeJSON(r.cfg.ArtifactsDir, "node-transition-"+phase+".json", state); err != nil {
			return false, "write source state evidence", err
		}
		return true, progress + " retainedChannels=1-24,33-64", nil
	})
}

func (r *runner) transitionNodeInventory(ctx context.Context, node *corev1.Node) (map[string]transitionPoolInventory, error) {
	var slices resourceapi.ResourceSliceList
	if err := r.client.List(ctx, &slices); err != nil {
		return nil, fmt.Errorf("list ResourceSlices for transition Node %s: %w", node.Name, err)
	}
	return transitionNodeInventoryFromSlices(slices.Items, r.cfg.Driver, node)
}

func transitionInventoryCapacity(inventory map[string]transitionPoolInventory) int {
	capacity := 0
	for _, pool := range inventory {
		capacity += pool.Capacity
	}
	return capacity
}

func transitionNodeInventoryFromSlices(
	slices []resourceapi.ResourceSlice,
	driver string,
	node *corev1.Node,
) (map[string]transitionPoolInventory, error) {
	snapshots, err := completePoolSnapshots(
		slices,
		driver,
		map[string]corev1.Node{node.Name: *node},
	)
	if err != nil {
		return nil, fmt.Errorf("validate transition Node %s ResourceSlice inventory: %w", node.Name, err)
	}
	if len(snapshots) == 0 {
		return nil, fmt.Errorf("validate transition Node %s ResourceSlice inventory: no complete pools for driver %q", node.Name, driver)
	}
	inventory := make(map[string]transitionPoolInventory, len(snapshots))
	for _, snapshot := range snapshots {
		inventory[snapshot.Name] = transitionPoolInventory{
			Generation:         snapshot.Generation,
			ResourceSliceCount: snapshot.ResourceSliceCount,
			Capacity:           snapshot.Capacity,
			SliceNames:         strings.Join(snapshot.SliceNames, "\x00"),
		}
	}
	for _, slice := range slices {
		pool, included := inventory[slice.Spec.Pool.Name]
		if !included || slice.Spec.Driver != driver || slice.Spec.Pool.Generation != pool.Generation {
			continue
		}
		// Check freshness after selecting the highest generation. Filtering old
		// slices first could incorrectly fall back to a lower generation.
		if slice.CreationTimestamp.Before(&node.CreationTimestamp) || !slice.DeletionTimestamp.IsZero() {
			return nil, fmt.Errorf("ResourceSlice %s predates Node %s or is terminating", slice.Name, node.Name)
		}
	}
	return inventory, nil
}

// waitForTransitionNodeRecovered keeps recovery inside the same bounded case
// deadline as the failure oracle. A successful observation proves that this is
// a replacement Node object with the original topology identity, that its
// republished complete ResourceSlice inventory has the original capacity, and
// that a new driver-specific kubelet plugin is Ready on that Node.
func (r *runner) waitForTransitionNodeRecovered(
	ctx context.Context,
	before *corev1.Node,
	expectedInventory map[string]transitionPoolInventory,
) error {
	provider, err := transitionProviderForDriver(r.cfg.Driver)
	if err != nil {
		return err
	}
	stable := 0
	return r.waitForState(ctx, "transition Node and provider kubelet-plugin recover", func(ctx context.Context) (bool, string, error) {
		var current corev1.Node
		if err := r.client.Get(ctx, types.NamespacedName{Name: before.Name}, &current); err != nil {
			stable = 0
			if apierrors.IsNotFound(err) {
				return false, "Node has not rejoined", nil
			}
			return false, "read Node", err
		}

		var slices resourceapi.ResourceSliceList
		if err := r.client.List(ctx, &slices); err != nil {
			stable = 0
			return false, "list ResourceSlices", err
		}
		actualInventory, inventoryErr := transitionNodeInventoryFromSlices(slices.Items, r.cfg.Driver, &current)
		if inventoryErr != nil {
			// A publisher can expose an incomplete highest generation while it
			// refreshes its slices. That is recovery progress, not a completed
			// inventory and not an API observation failure.
			stable = 0
			return false, "ResourceSlice inventory incomplete: " + inventoryErr.Error(), nil
		}

		var providerPods corev1.PodList
		if err := r.client.List(
			ctx,
			&providerPods,
			client.InNamespace(r.cfg.SystemNamespace),
			client.MatchingLabels{transitionProviderLabel: provider},
		); err != nil {
			stable = 0
			return false, "list provider kubelet-plugin Pods", err
		}

		done, progress, err := transitionNodeRecoverySatisfied(
			before,
			&current,
			r.cfg.CliqueLabel,
			expectedInventory,
			actualInventory,
			provider,
			providerPods.Items,
		)
		if err != nil || !done {
			stable = 0
			return false, progress, err
		}
		stable++
		return stable >= 3, fmt.Sprintf("%s stableObservations=%d", progress, stable), nil
	})
}

func transitionNodeRecoverySatisfied(
	before, current *corev1.Node,
	cliqueLabel string,
	expectedInventory, actualInventory map[string]transitionPoolInventory,
	provider string,
	providerPods []corev1.Pod,
) (bool, string, error) {
	if current.Name != before.Name || current.UID == "" || current.UID == before.UID {
		return false, "", terminalf("transition Node %s must rejoin with the same name and a new UID", before.Name)
	}
	for _, key := range []string{corev1.LabelHostname, cliqueLabel} {
		if current.Labels[key] == "" {
			return false, fmt.Sprintf("Node label %q has not been restored", key), nil
		}
		if current.Labels[key] != before.Labels[key] {
			return false, "", terminalf(
				"transition Node %s critical label %q changed from %q to %q during recovery",
				before.Name,
				key,
				before.Labels[key],
				current.Labels[key],
			)
		}
	}
	if !current.DeletionTimestamp.IsZero() || !nodeReady(current) || current.Spec.Unschedulable {
		return false, "Node is terminating, not Ready, or unschedulable", nil
	}
	if expected := transitionInventoryCapacity(expectedInventory); expected == 0 || transitionInventoryCapacity(actualInventory) != expected {
		return false, fmt.Sprintf("ResourceSlice capacity=%d, want=%d", transitionInventoryCapacity(actualInventory), expected), nil
	}

	activeOnNode := 0
	readyOnNode := 0
	for i := range providerPods {
		pod := &providerPods[i]
		if pod.Spec.NodeName != before.Name || !pod.DeletionTimestamp.IsZero() ||
			pod.Labels[transitionProviderLabel] != provider || !transitionKubeletPluginPod(pod) ||
			pod.CreationTimestamp.Before(&current.CreationTimestamp) {
			continue
		}
		activeOnNode++
		if podReadyCondition(pod) {
			readyOnNode++
		}
	}
	if readyOnNode == 0 {
		return false, fmt.Sprintf("provider=%s activePodsOnNode=%d readyPodsOnNode=0", provider, activeOnNode), nil
	}
	return true, fmt.Sprintf(
		"node=%s uid=%s ready=true pools=%d provider=%s readyPodsOnNode=%d",
		before.Name,
		current.UID,
		len(actualInventory),
		provider,
		readyOnNode,
	), nil
}

func transitionKubeletPluginPod(pod *corev1.Pod) bool {
	return pod.Labels[transitionAppComponentLabel] == transitionPluginComponent ||
		pod.Labels[transitionAppNameLabel] == transitionPluginAppName
}

func (r *runner) waitForMigratedTransitionWorkload(
	ctx context.Context,
	topology *topology,
	before transitionSnapshot,
	sourceClique, targetClique string,
) (transitionSnapshot, error) {
	var after transitionSnapshot
	err := r.waitForState(ctx, fmt.Sprintf("Deployment for channel %s migrated to clique %s", before.ChannelID, targetClique), func(ctx context.Context) (bool, string, error) {
		current, ready, progress, err := r.readyTransitionSnapshot(ctx, topology, before.Workload)
		if err != nil || !ready {
			return false, progress, err
		}
		if current.PodUID == before.PodUID || current.ClaimUID == before.ClaimUID {
			return false, "replacement Pod or claim not observed", nil
		}
		if current.DomainUID != before.DomainUID {
			return false, "", terminalf("migrated workload %s ComputeDomain UID changed", before.Workload.DeploymentName)
		}
		if current.CliqueID != targetClique {
			return false, "", terminalf("replacement Deployment %s became Ready in clique %s, expected %s", before.Workload.DeploymentName, current.CliqueID, targetClique)
		}
		var oldPod corev1.Pod
		if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: before.PodName}, &oldPod); !apierrors.IsNotFound(err) {
			return false, "old Pod still present", err
		}
		var oldClaim resourceapi.ResourceClaim
		if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: before.ClaimName}, &oldClaim); !apierrors.IsNotFound(err) {
			return false, "old ResourceClaim still present", err
		}
		var domain resourcev1alpha1.ComputeDomain
		if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: before.Workload.DomainName}, &domain); err != nil {
			return false, "get migrated ComputeDomain", err
		}
		if binding, _ := domainBinding(&domain, r.cfg.Driver, sourceClique); binding != nil {
			return false, "source binding still present", nil
		}
		if binding, _ := domainBinding(&domain, r.cfg.Driver, targetClique); binding == nil {
			return false, "target binding pending", nil
		}
		if transitionDriverBindingCount(&domain, r.cfg.Driver) != 1 {
			return false, "waiting for one final driver binding", nil
		}
		after = current
		return true, fmt.Sprintf("pod=%s node=%s targetChannel=%s", current.PodName, current.NodeName, current.ChannelID), nil
	})
	return after, err
}

func (r *runner) waitForStableTransitionWorkloads(
	ctx context.Context,
	topology *topology,
	snapshots []transitionSnapshot,
	include func(int) bool,
) error {
	return r.waitForState(ctx, "unaffected transition workloads remain unchanged", func(ctx context.Context) (bool, string, error) {
		checked := 0
		for index, before := range snapshots {
			if !include(index) {
				continue
			}
			var pod corev1.Pod
			if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: before.PodName}, &pod); err != nil {
				return false, fmt.Sprintf("checked=%d", checked), err
			}
			if pod.UID != before.PodUID || pod.Spec.NodeName != before.NodeName {
				return false, "", terminalf("unaffected channel %s Pod identity or Node changed", before.ChannelID)
			}
			if !podReadyCondition(&pod) {
				return false, fmt.Sprintf("channel=%s Pod not Ready", before.ChannelID), nil
			}
			var claim resourceapi.ResourceClaim
			if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: before.ClaimName}, &claim); err != nil {
				return false, fmt.Sprintf("checked=%d", checked), err
			}
			if claim.UID != before.ClaimUID {
				return false, "", terminalf("unaffected channel %s ResourceClaim UID changed", before.ChannelID)
			}
			if !equality.Semantic.DeepEqual(claim.Status.Allocation, before.Allocation) {
				return false, "", terminalf("unaffected channel %s ResourceClaim allocation changed", before.ChannelID)
			}
			data, err := r.claimChannelData(&claim, topology.Nodes[before.NodeName], topology)
			if err != nil {
				var terminal *terminalStateError
				if errors.As(err, &terminal) {
					return false, "", err
				}
				return false, fmt.Sprintf("channel=%s %v", before.ChannelID, err), nil
			}
			var domain resourcev1alpha1.ComputeDomain
			if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: before.Workload.DomainName}, &domain); err != nil {
				return false, fmt.Sprintf("checked=%d", checked), err
			}
			binding, count := domainBinding(&domain, r.cfg.Driver, before.CliqueID)
			if data.ComputeDomainUID != before.DomainUID || data.ChannelID != before.ChannelID {
				return false, "", terminalf("unaffected channel %s ResourceClaim data changed: %+v", before.ChannelID, data)
			}
			if domain.UID != before.DomainUID || binding == nil || count != 1 || binding.ChannelID != before.ChannelID || transitionDriverBindingCount(&domain, r.cfg.Driver) != 1 {
				return false, "", terminalf("unaffected channel %s binding changed: %#v", before.ChannelID, domain.Status.Bindings)
			}
			checked++
		}
		return true, fmt.Sprintf("checked=%d", checked), nil
	})
}

func (r *runner) waitForStableMigratedTransitionWorkloads(
	ctx context.Context,
	topology *topology,
	snapshots map[int]transitionSnapshot,
	sourceClique, targetClique string,
) error {
	return r.waitForState(ctx, "migrated transition workloads remain Ready in the target clique", func(ctx context.Context) (bool, string, error) {
		indices := make([]int, 0, len(snapshots))
		for index := range snapshots {
			indices = append(indices, index)
		}
		sort.Ints(indices)
		checked := 0
		for _, index := range indices {
			before := snapshots[index]
			current, ready, progress, err := r.readyTransitionSnapshot(ctx, topology, before.Workload)
			if err != nil || !ready {
				return false, fmt.Sprintf("checked=%d/%d %s", checked, len(indices), progress), err
			}
			if current.PodUID != before.PodUID || current.ClaimUID != before.ClaimUID || current.NodeName != before.NodeName {
				return false, "", terminalf("migrated channel %d Pod, claim, or Node changed after convergence", index+1)
			}
			if current.DomainUID != before.DomainUID || !equality.Semantic.DeepEqual(current.Allocation, before.Allocation) {
				return false, "", terminalf("migrated channel %d ComputeDomain identity or allocation changed after convergence", index+1)
			}
			if current.CliqueID != targetClique || current.ChannelID != before.ChannelID {
				return false, "", terminalf("migrated channel %d target binding changed", index+1)
			}
			var domain resourcev1alpha1.ComputeDomain
			if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: before.Workload.DomainName}, &domain); err != nil {
				return false, fmt.Sprintf("checked=%d/%d", checked, len(indices)), err
			}
			if binding, _ := domainBinding(&domain, r.cfg.Driver, sourceClique); binding != nil {
				return false, "", terminalf("migrated channel %d regained a source binding", index+1)
			}
			if binding, count := domainBinding(&domain, r.cfg.Driver, targetClique); binding == nil || count != 1 || binding.ChannelID != before.ChannelID || transitionDriverBindingCount(&domain, r.cfg.Driver) != 1 {
				return false, "", terminalf("migrated channel %d target binding changed: %#v", index+1, domain.Status.Bindings)
			}
			checked++
		}
		return true, fmt.Sprintf("checked=%d/%d", checked, len(indices)), nil
	})
}

type nodeSchedulabilityGuard struct {
	runner   *runner
	original map[string]bool
	restored bool
}

func (r *runner) newNodeSchedulabilityGuard(
	ctx context.Context,
	nodes []*topologyNode,
) (*nodeSchedulabilityGuard, error) {
	guard := &nodeSchedulabilityGuard{runner: r, original: make(map[string]bool, len(nodes))}
	for _, node := range nodes {
		if _, exists := guard.original[node.Name]; exists {
			continue
		}
		var current corev1.Node
		if err := r.client.Get(ctx, types.NamespacedName{Name: node.Name}, &current); err != nil {
			return nil, fmt.Errorf("capture Node %s schedulability: %w", node.Name, err)
		}
		guard.original[node.Name] = current.Spec.Unschedulable
	}
	return guard, nil
}

func (g *nodeSchedulabilityGuard) makeOnlyNodeSchedulable(ctx context.Context, nodeName string) error {
	desired := make(map[string]bool, len(g.original))
	for name := range g.original {
		desired[name] = name != nodeName
	}
	return g.set(ctx, desired, "only Node "+nodeName+" schedulable")
}

func (g *nodeSchedulabilityGuard) restore(ctx context.Context) error {
	if g.restored {
		return nil
	}
	if err := g.set(ctx, g.original, "original schedulability restored"); err != nil {
		return err
	}
	g.restored = true
	return nil
}

func (g *nodeSchedulabilityGuard) set(ctx context.Context, desired map[string]bool, description string) error {
	names := make([]string, 0, len(desired))
	for name := range desired {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		want := desired[name]
		if err := g.runner.patchNode(ctx, name, func(current *corev1.Node) {
			current.Spec.Unschedulable = want
		}); err != nil {
			return fmt.Errorf("set Node %s unschedulable=%t: %w", name, want, err)
		}
	}
	stable := 0
	return g.runner.waitForState(ctx, "transition Nodes "+description, func(ctx context.Context) (bool, string, error) {
		matched := 0
		for _, name := range names {
			var node corev1.Node
			if err := g.runner.client.Get(ctx, types.NamespacedName{Name: name}, &node); err != nil {
				return false, fmt.Sprintf("matched=%d/%d", matched, len(names)), err
			}
			if node.Spec.Unschedulable != desired[name] {
				stable = 0
				return false, fmt.Sprintf("matched=%d/%d", matched, len(names)), nil
			}
			matched++
		}
		stable++
		return stable >= 3, fmt.Sprintf("matched=%d/%d stableObservations=%d", matched, len(names), stable), nil
	})
}
