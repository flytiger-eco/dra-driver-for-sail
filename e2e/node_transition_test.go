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
	"strconv"
	"strings"
	"testing"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestTransitionSourceStateDistinguishesNotReadyFromDeleted(t *testing.T) {
	nodes, resourceSlices, domains, _, _ := transitionSourceFixture()
	// Fixture has seven surviving Nodes, but deliberately retains the deleted
	// Node's ResourceSlice: Node membership must determine whether it counts.
	state, err := transitionSourceStateFromObjects(nodes, resourceSlices, domains, defaultDriver, defaultCliqueLabel, "source")
	if err != nil {
		t.Fatal(err)
	}
	if state.Capacity != 56 || len(state.NodeNames) != 7 || len(state.Owners) != 56 {
		t.Fatalf("deleted-Node state = %#v, want 7 Nodes, capacity 56, 56 owners", state)
	}
	for channel := 57; channel <= 64; channel++ {
		if state.Owners[strconv.Itoa(channel)].UID != types.UID(fmt.Sprintf("domain-%d", channel)) {
			t.Fatalf("high channel %d lost its original owner", channel)
		}
	}
	for channel := 25; channel <= 32; channel++ {
		if _, found := state.Owners[strconv.Itoa(channel)]; found {
			t.Fatalf("migrated channel %d still owned in source", channel)
		}
	}
	notReady := transitionRecoveryNode(false)
	notReady.Name = "source-3"
	notReady.Labels[defaultCliqueLabel] = "source"
	nodes = append(nodes, *notReady)
	state, err = transitionSourceStateFromObjects(nodes, resourceSlices, domains, defaultDriver, defaultCliqueLabel, "source")
	if err != nil || state.Capacity != 64 {
		t.Fatalf("NotReady must retain capacity 64, got %d, %v", state.Capacity, err)
	}
}

func TestTransitionSourceStateRequiresCompleteSurvivingPools(t *testing.T) {
	nodes, resourceSlices, domains, _, _ := transitionSourceFixture()
	resourceSlices[3].Spec.Pool.ResourceSliceCount = 2
	if _, err := transitionSourceStateFromObjects(nodes, resourceSlices, domains, defaultDriver, defaultCliqueLabel, "source"); err != nil {
		t.Fatalf("stale slices of a deleted Node must be ignored: %v", err)
	}
	resourceSlices[0].Spec.Pool.ResourceSliceCount = 2
	if _, err := transitionSourceStateFromObjects(nodes, resourceSlices, domains, defaultDriver, defaultCliqueLabel, "source"); err == nil {
		t.Fatal("incomplete pool of a surviving Node must block acceptance")
	}
}

func TestWaitForTransitionSourceStateChecksExactRetainedOwners(t *testing.T) {
	for _, scenario := range []string{"converged", "renumbered64", "unreleased25", "rejoinedEarly"} {
		t.Run(scenario, func(t *testing.T) {
			nodes, resourceSlices, domains, plan, snapshots := transitionSourceFixture()
			switch scenario {
			case "renumbered64":
				domains[63].Status.Bindings[0].ChannelID = "25"
			case "unreleased25":
				domains[24].Status.Bindings[0].CliqueID = "source"
			case "rejoinedEarly":
				node := transitionRecoveryNode(true)
				node.Labels[defaultCliqueLabel] = "source"
				nodes = append(nodes, *node)
			}
			objects := make([]client.Object, 0)
			for i := range nodes {
				objects = append(objects, &nodes[i])
			}
			for i := range resourceSlices {
				objects = append(objects, &resourceSlices[i])
			}
			for i := range domains {
				objects = append(objects, &domains[i])
			}
			r := &runner{
				cfg: config{Namespace: "test", Driver: defaultDriver, CliqueLabel: defaultCliqueLabel,
					CaseTimeout: time.Second, PollInterval: time.Millisecond, ArtifactsDir: t.TempDir()},
				client: ctrlclientfake.NewClientBuilder().WithScheme(oracleTestScheme(t)).WithObjects(objects...).Build(),
			}
			ctx := context.Background()
			if scenario != "converged" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 30*time.Millisecond)
				defer cancel()
			}
			err := r.waitForTransitionSourceState(ctx, plan, snapshots, false)
			if scenario != "converged" {
				if err == nil {
					t.Fatal("incorrect retained set or early rejoin must not pass")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestWaitForTransitionNodeDeletedRequiresAbsence(t *testing.T) {
	before := transitionRecoveryNode(true)
	for _, scenario := range []string{"deleted", "notReady", "replaced"} {
		t.Run(scenario, func(t *testing.T) {
			var objects []client.Object
			if scenario != "deleted" {
				current := transitionRecoveryNode(false)
				if scenario == "replaced" {
					current.UID = "new-uid"
				}
				objects = append(objects, current)
			}
			r := &runner{
				cfg:    config{CaseTimeout: time.Second, PollInterval: time.Millisecond},
				client: ctrlclientfake.NewClientBuilder().WithScheme(oracleTestScheme(t)).WithObjects(objects...).Build(),
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer cancel()
			err := r.waitForTransitionNodeDeleted(ctx, before)
			if (err == nil) != (scenario == "deleted") {
				t.Fatalf("scenario=%s error=%v", scenario, err)
			}
		})
	}
}

// The eight migrated workloads retain a target-clique binding. Their original
// source bindings have been released after Pod/claim cleanup converged.
func transitionSourceFixture() ([]corev1.Node, []resourceapi.ResourceSlice, []resourcev1alpha1.ComputeDomain, *transitionPlan, []transitionSnapshot) {
	var nodes []corev1.Node
	var resourceSlices []resourceapi.ResourceSlice
	plan := &transitionPlan{Source: &topologyClique{ID: "source"}}
	for index := 0; index < 8; index++ {
		name := fmt.Sprintf("source-%d", index)
		node := transitionRecoveryNode(true)
		node.Name = name
		node.Labels[defaultCliqueLabel] = "source"
		planned := &topologyNode{Name: name, CliqueID: "source"}
		plan.SourceNodes = append(plan.SourceNodes, planned)
		if index == 3 {
			plan.Offline = planned
		} else {
			nodes = append(nodes, *node)
		}
		resourceSlices = append(resourceSlices, testResourceSlice(name, name, 1, 1, 8))
	}
	var domains []resourcev1alpha1.ComputeDomain
	var snapshots []transitionSnapshot
	for channel := 1; channel <= 64; channel++ {
		clique := "source"
		if channel >= 25 && channel <= 32 {
			clique = "target"
		}
		name := fmt.Sprintf("domain-%d", channel)
		domain := resourcev1alpha1.ComputeDomain{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "test", UID: types.UID(name)},
			Status: resourcev1alpha1.ComputeDomainStatus{Bindings: []resourcev1alpha1.ComputeDomainBinding{{
				DriverName: defaultDriver, CliqueID: clique, ChannelID: strconv.Itoa(channel),
			}}},
		}
		domains = append(domains, domain)
		snapshots = append(snapshots, transitionSnapshot{
			Workload: transitionWorkload{DomainName: name}, DomainUID: domain.UID,
			ChannelID: strconv.Itoa(channel), CliqueID: "source",
		})
	}
	return nodes, resourceSlices, domains, plan, snapshots
}

func TestWaitForTransitionNodeRecoveredRejectsUnknownDriverBeforeObservation(t *testing.T) {
	r := &runner{cfg: config{Driver: "unknown.resource.example.com"}}
	err := r.waitForTransitionNodeRecovered(context.Background(), &corev1.Node{}, nil)
	if err == nil || !strings.Contains(err.Error(), "no kubelet-plugin provider mapping") {
		t.Fatalf("unknown driver must not bypass recovery through an empty observation, got %v", err)
	}
}

func TestTransitionNodeInventoryFromSlicesRejectsEmptyOrIncompleteInventory(t *testing.T) {
	if _, err := transitionNodeInventoryFromSlices(nil, constants.PPUDriverName, transitionRecoveryNode(true)); err == nil ||
		!strings.Contains(err.Error(), "no complete pools") {
		t.Fatalf("empty inventory must not be accepted as complete, got %v", err)
	}

	incomplete := testResourceSlice("stale-node-field", "source-3", 2, 2, transitionChannelsPerNode)
	if _, err := transitionNodeInventoryFromSlices([]resourceapi.ResourceSlice{incomplete}, constants.PPUDriverName, transitionRecoveryNode(true)); err == nil ||
		!strings.Contains(err.Error(), "highest generation 2 is incomplete") {
		t.Fatalf("incomplete highest generation must not be accepted, got %v", err)
	}
}

func TestTransitionNodeInventoryRejectsSlicesFromPreviousNode(t *testing.T) {
	node := transitionRecoveryNode(true)
	node.UID = "replacement-uid"
	node.CreationTimestamp = metav1.NewTime(time.Unix(200, 0))
	old := testResourceSlice("stale-node-field", node.Name, 2, 1, 8)
	old.CreationTimestamp = metav1.NewTime(time.Unix(100, 0))
	// A lower, fresh generation must not hide a stale highest generation.
	fresh := testResourceSlice("stale-node-field", node.Name, 1, 1, 8)
	fresh.CreationTimestamp = metav1.NewTime(time.Unix(201, 0))
	if _, err := transitionNodeInventoryFromSlices([]resourceapi.ResourceSlice{old, fresh}, defaultDriver, node); err == nil || !strings.Contains(err.Error(), "predates") {
		t.Fatalf("old highest generation must block recovery, got %v", err)
	}
	if _, err := transitionNodeInventoryFromSlices([]resourceapi.ResourceSlice{fresh}, defaultDriver, node); err != nil {
		t.Fatalf("new complete inventory must allow recovery: %v", err)
	}
}

func TestTransitionNodeRecoverySatisfiedRequiresCompleteRecovery(t *testing.T) {
	expectedInventory := map[string]transitionPoolInventory{
		"source-3": {
			Generation:         2,
			ResourceSliceCount: 1,
			Capacity:           transitionChannelsPerNode,
			SliceNames:         "source-3-2-0",
		},
	}
	before := transitionRecoveryNode(true)

	tests := []struct {
		name         string
		mutate       func(*corev1.Node, map[string]transitionPoolInventory, *[]corev1.Pod)
		wantDone     bool
		wantTerminal string
	}{
		{
			name:     "complete",
			wantDone: true,
		},
		{
			name: "Kustomize kubelet-plugin identity",
			mutate: func(_ *corev1.Node, _ map[string]transitionPoolInventory, pods *[]corev1.Pod) {
				delete((*pods)[0].Labels, transitionAppComponentLabel)
				(*pods)[0].Labels[transitionAppNameLabel] = transitionPluginAppName
			},
			wantDone: true,
		},
		{
			name: "original Node UID cannot prove deletion",
			mutate: func(node *corev1.Node, _ map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				node.UID = "original-uid"
			},
			wantTerminal: "new UID",
		},
		{
			name: "different hostname",
			mutate: func(node *corev1.Node, _ map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				node.Labels[corev1.LabelHostname] = "replacement-node"
			},
			wantTerminal: "critical label",
		},
		{
			name: "clique label awaiting restoration",
			mutate: func(node *corev1.Node, _ map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				delete(node.Labels, defaultCliqueLabel)
			},
		},
		{
			name: "different clique",
			mutate: func(node *corev1.Node, _ map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				node.Labels[defaultCliqueLabel] = "replacement-clique"
			},
			wantTerminal: "critical label",
		},
		{
			name: "Node still NotReady",
			mutate: func(node *corev1.Node, _ map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				node.Status.Conditions[0].Status = corev1.ConditionFalse
			},
		},
		{
			name: "ResourceSlice inventory missing",
			mutate: func(_ *corev1.Node, inventory map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				delete(inventory, "source-3")
			},
		},
		{
			name: "ResourceSlice inventory generation changed",
			mutate: func(_ *corev1.Node, inventory map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				changed := inventory["source-3"]
				changed.Generation++
				inventory["source-3"] = changed
			},
			wantDone: true,
		},
		{
			name: "ResourceSlice capacity changed",
			mutate: func(_ *corev1.Node, inventory map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				changed := inventory["source-3"]
				changed.Capacity--
				inventory["source-3"] = changed
			},
		},
		{
			name: "ResourceSlice pools republished",
			mutate: func(_ *corev1.Node, inventory map[string]transitionPoolInventory, _ *[]corev1.Pod) {
				delete(inventory, "source-3")
				inventory["replacement-node"] = transitionPoolInventory{Generation: 1, ResourceSliceCount: 2, Capacity: 8, SliceNames: "new-a\x00new-b"}
			},
			wantDone: true,
		},
		{
			name: "provider Pod predates replacement Node",
			mutate: func(node *corev1.Node, _ map[string]transitionPoolInventory, pods *[]corev1.Pod) {
				node.CreationTimestamp = metav1.NewTime(time.Unix(200, 0))
				(*pods)[0].CreationTimestamp = metav1.NewTime(time.Unix(100, 0))
			},
		},
		{
			name: "provider Pod missing",
			mutate: func(_ *corev1.Node, _ map[string]transitionPoolInventory, pods *[]corev1.Pod) {
				*pods = nil
			},
		},
		{
			name: "provider Pod belongs to another Node",
			mutate: func(_ *corev1.Node, _ map[string]transitionPoolInventory, pods *[]corev1.Pod) {
				(*pods)[0].Spec.NodeName = "other-node"
			},
		},
		{
			name: "wrong provider Pod",
			mutate: func(_ *corev1.Node, _ map[string]transitionPoolInventory, pods *[]corev1.Pod) {
				(*pods)[0].Labels[transitionProviderLabel] = "other"
			},
		},
		{
			name: "provider-labeled Pod is not a kubelet plugin",
			mutate: func(_ *corev1.Node, _ map[string]transitionPoolInventory, pods *[]corev1.Pod) {
				delete((*pods)[0].Labels, transitionAppComponentLabel)
			},
		},
		{
			name: "provider Pod not Ready",
			mutate: func(_ *corev1.Node, _ map[string]transitionPoolInventory, pods *[]corev1.Pod) {
				(*pods)[0].Status.Conditions[0].Status = corev1.ConditionFalse
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			current := before.DeepCopy()
			current.UID = "replacement-uid"
			actualInventory := make(map[string]transitionPoolInventory, len(expectedInventory))
			for name, inventory := range expectedInventory {
				actualInventory[name] = inventory
			}
			providerPods := []corev1.Pod{transitionRecoveryProviderPod("ppu", before.Name, true)}
			if test.mutate != nil {
				test.mutate(current, actualInventory, &providerPods)
			}

			done, _, err := transitionNodeRecoverySatisfied(
				before,
				current,
				defaultCliqueLabel,
				expectedInventory,
				actualInventory,
				"ppu",
				providerPods,
			)
			if test.wantTerminal != "" {
				var terminal *terminalStateError
				if !errors.As(err, &terminal) || !strings.Contains(err.Error(), test.wantTerminal) {
					t.Fatalf("expected terminal error containing %q, got done=%t err=%v", test.wantTerminal, done, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("recovery observation: %v", err)
			}
			if done != test.wantDone {
				t.Fatalf("done = %t, want %t", done, test.wantDone)
			}
		})
	}
}

func transitionRecoveryNode(ready bool) *corev1.Node {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "source-3",
			UID:  types.UID("original-uid"),
			Labels: map[string]string{
				corev1.LabelHostname: "source-3",
				defaultCliqueLabel:   "source-clique",
			},
		},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{
			Type:   corev1.NodeReady,
			Status: status,
		}}},
	}
}

func transitionRecoveryProviderPod(provider, nodeName string, ready bool) corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: provider + "-kubelet-plugin",
			Labels: map[string]string{
				transitionProviderLabel:     provider,
				transitionAppComponentLabel: transitionPluginComponent,
			},
		},
		Spec: corev1.PodSpec{NodeName: nodeName},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: status,
			}},
		},
	}
}
