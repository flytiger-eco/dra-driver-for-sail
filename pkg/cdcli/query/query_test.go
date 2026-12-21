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
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

func TestGetComputeDomainAssociatesDirectAndTemplateClaimsByUID(t *testing.T) {
	domain := testDomain("train", "training-a", "domain-uid", "hn-a", "12")
	direct := testClaim("train", "direct", domain.UID, "node-a")
	templated := testClaim("train", "generated", domain.UID, "node-a")
	templated.OwnerReferences = []metav1.OwnerReference{{Kind: "Pod", Name: "template-pod", UID: "template-pod-uid", Controller: ptr.To(true)}}
	oldTemplateClaim := templated.DeepCopy()
	oldTemplateClaim.Name = "old-generated"
	oldTemplateClaim.OwnerReferences[0].UID = "old-pod-uid"

	directPod := testPod("train", "direct-pod", "direct-pod-uid", "node-a", corev1.PodResourceClaim{Name: "channel", ResourceClaimName: ptr.To("direct")})
	direct.Status.ReservedFor = []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: directPod.Name, UID: directPod.UID}}
	templatePod := testPod("train", "template-pod", "template-pod-uid", "node-a", corev1.PodResourceClaim{Name: "channel", ResourceClaimTemplateName: ptr.To("template")})
	templatePod.Status.ResourceClaimStatuses = []corev1.PodResourceClaimStatus{{Name: "channel", ResourceClaimName: ptr.To("generated")}}
	stalePod := testPod("train", "stale", "new-pod-uid", "node-a", corev1.PodResourceClaim{Name: "channel", ResourceClaimTemplateName: ptr.To("template")})
	stalePod.Status.ResourceClaimStatuses = []corev1.PodResourceClaimStatus{{Name: "channel", ResourceClaimName: ptr.To("old-generated")}}

	kube := kubefake.NewClientset(direct, templated, oldTemplateClaim, directPod, templatePod, stalePod, testNode("node-a", "hn-a"), testSlice("node-a", "node-a-uid"))
	dynamicClient := testDynamicClient(t, domain)
	var output bytes.Buffer
	if err := Run(t.Context(), kube, dynamicClient, Options{Resource: "computedomain", Name: domain.Name, Namespace: domain.Namespace, Output: "json"}, &output); err != nil {
		t.Fatal(err)
	}

	var got DomainDetail
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Channels) != 1 || len(got.Channels[0].Pods) != 2 {
		t.Fatalf("channels = %#v, want direct-pod and template-pod only", got.Channels)
	}
	if got.Channels[0].Pods[0].Name != "direct-pod" || got.Channels[0].Pods[1].Name != "template-pod" {
		t.Fatalf("pods = %#v, want stable namespace/name sorting", got.Channels[0].Pods)
	}
	if len(got.UnresolvedPods) != 1 || got.UnresolvedPods[0].Name != "stale" || !strings.Contains(got.UnresolvedPods[0].Issue, "owner") {
		t.Fatalf("unresolvedPods = %#v, want stale template owner reported without a Channel association", got.UnresolvedPods)
	}
}

func TestDirectClaimWithoutReservationStillShowsPendingPod(t *testing.T) {
	domain := testDomain("train", "training-a", "domain-uid", "hn-a", "12")
	claim := testClaim("train", "direct", domain.UID, "node-a")
	pod := testPod("train", "pending", "pod-uid", "", corev1.PodResourceClaim{Name: "channel", ResourceClaimName: ptr.To("direct")})
	kube := kubefake.NewClientset(claim, pod, testNode("node-a", "hn-a"))
	var output bytes.Buffer
	if err := Run(t.Context(), kube, testDynamicClient(t, domain), Options{Resource: "computedomain", Name: domain.Name, Namespace: domain.Namespace, Output: "json"}, &output); err != nil {
		t.Fatal(err)
	}
	var got DomainDetail
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.PendingPods) != 1 || got.PendingPods[0].Name != "pending" {
		t.Fatalf("pendingPods = %#v", got.PendingPods)
	}
}

func TestScheduledPodWithInvalidAllocationIsExplicitlyUnresolved(t *testing.T) {
	domain := testDomain("train", "training-a", "domain-uid", "hn-a", "12")
	claim := testClaim("train", "direct", domain.UID, "different-node")
	pod := testPod("train", "worker", "pod-uid", "node-a", corev1.PodResourceClaim{Name: "channel", ResourceClaimName: ptr.To("direct")})
	claim.Status.ReservedFor = []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: pod.Name, UID: pod.UID}}
	kube := kubefake.NewClientset(claim, pod, testNode("node-a", "hn-a"))
	var output bytes.Buffer
	if err := Run(t.Context(), kube, testDynamicClient(t, domain), Options{Resource: "computedomain", Name: domain.Name, Namespace: domain.Namespace, Output: "json"}, &output); err != nil {
		t.Fatal(err)
	}
	var got DomainDetail
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.PendingPods) != 0 || len(got.UnresolvedPods) != 1 || !strings.Contains(got.UnresolvedPods[0].Issue, "driver/pool") {
		t.Fatalf("detail = %#v, want one explicit allocation identity error", got)
	}
}

func TestScheduledDirectClaimRequiresCurrentPodReservation(t *testing.T) {
	domain := testDomain("train", "training-a", "domain-uid", "hn-a", "12")
	for _, reservedUID := range []types.UID{"", "old-pod-uid"} {
		t.Run(string(reservedUID), func(t *testing.T) {
			claim := testClaim("train", "direct", domain.UID, "node-a")
			pod := testPod("train", "worker", "current-pod-uid", "node-a", corev1.PodResourceClaim{Name: "channel", ResourceClaimName: ptr.To("direct")})
			if reservedUID != "" {
				claim.Status.ReservedFor = []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: pod.Name, UID: reservedUID}}
			}
			var output bytes.Buffer
			err := Run(t.Context(), kubefake.NewClientset(claim, pod, testNode("node-a", "hn-a"), testSlice("node-a", "node-a-uid")), testDynamicClient(t, domain), Options{Resource: "computedomain", Name: domain.Name, Namespace: domain.Namespace, Output: "json"}, &output)
			if err != nil {
				t.Fatal(err)
			}
			var got DomainDetail
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if len(got.UnresolvedPods) != 1 || len(got.Channels) != 1 || got.Channels[0].State != associationPending {
				t.Fatalf("detail = %#v, want unresolved current Pod and confirmed orphan binding", got)
			}
		})
	}
}

func TestPoolIndexRejectsInvalidCurrentSliceIdentity(t *testing.T) {
	node := testNode("node-a", "hn-a")
	for _, mutate := range []func(*resourcev1.ResourceSlice){
		func(slice *resourcev1.ResourceSlice) { slice.OwnerReferences[0].UID = "old-node-uid" },
		func(slice *resourcev1.ResourceSlice) { slice.Spec.Devices[0].Name = "not-channel" },
		func(slice *resourcev1.ResourceSlice) { slice.Spec.Pool.ResourceSliceCount = 2 },
	} {
		slice := testSlice(node.Name, node.UID)
		mutate(slice)
		if pools := indexCurrentPools(map[string]*corev1.Node{node.Name: node}, []resourcev1.ResourceSlice{*slice}); len(pools) != 0 {
			t.Fatalf("invalid Slice produced pool index: %#v", pools)
		}
	}
}

func TestPoolIndexUsesPoolAsCanonicalNodeIdentity(t *testing.T) {
	node := testNode("node-a", "hn-a")
	slice := testSlice(node.Name, node.UID)
	slice.Spec.NodeName = ptr.To("stale-node-field")

	pools := indexCurrentPools(map[string]*corev1.Node{node.Name: node}, []resourcev1.ResourceSlice{*slice})
	if got := pools[poolKey{driver: constants.PPUDriverName, pool: node.Name}]; got != node {
		t.Fatalf("canonical pool did not resolve to Node: %#v", pools)
	}
}

func TestPoolIndexNeverFallsBackFromStaleOwnerInNewestGeneration(t *testing.T) {
	node := testNode("node-a", "hn-a")
	old := testSlice(node.Name, node.UID)
	newest := testSlice(node.Name, "old-node-uid")
	newest.Name = "newest-slice"
	newest.Spec.Pool.Generation = 2
	if pools := indexCurrentPools(map[string]*corev1.Node{node.Name: node}, []resourcev1.ResourceSlice{*old, *newest}); len(pools) != 0 {
		t.Fatalf("stale-owner newest generation fell back to the old generation: %#v", pools)
	}
}

func TestChannelsUseConfiguredNodeLabels(t *testing.T) {
	domain := testDomain("train", "domain", "domain-uid", "hn-a", "12")
	claim := testClaim("train", "direct", domain.UID, "node-a")
	pod := testPod("train", "worker", "pod-uid", "node-a", corev1.PodResourceClaim{Name: "channel", ResourceClaimName: ptr.To("direct")})
	claim.Status.ReservedFor = []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: pod.Name, UID: pod.UID}}
	node := testNode("node-a", "wrong-group")
	node.Labels[constants.DeployModeLabel] = "static"
	node.Labels["example.org/group"] = "hn-a"
	node.Labels["example.org/mode"] = "dynamic"
	kube := kubefake.NewClientset(claim, pod, node, testSlice("node-a", "node-a-uid"))
	opts := Options{Resource: "channels", AllHypernodes: true, Output: "json",
		CliqueLabel: "example.org/group", DeployModeLabel: "example.org/mode"}
	var output bytes.Buffer
	if err := Run(t.Context(), kube, testDynamicClient(t, domain), opts, &output); err != nil {
		t.Fatal(err)
	}
	var got ChannelsList
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 1 || got.Items[0].Hypernode != "hn-a" || got.Items[0].Dynamic != 1 {
		t.Fatalf("unexpected node grouping: %s", output.String())
	}
	channels := got.Items[0].Channels
	if len(channels) != 1 || channels[0].State != associationConfirmed || len(channels[0].Pods) != 1 {
		t.Fatalf("expected one associated Pod: %s", output.String())
	}
}

func TestGetChannelsNamespaceFilterKeepsGlobalOccupancy(t *testing.T) {
	domain := testDomain("train", "training-a", "domain-uid", "hn-a", "12")
	claim := testClaim("other", "direct", domain.UID, "node-a")
	pod := testPod("other", "worker", "pod-uid", "node-a", corev1.PodResourceClaim{Name: "channel", ResourceClaimName: ptr.To("direct")})
	claim.Status.ReservedFor = []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: pod.Name, UID: pod.UID}}
	kube := kubefake.NewClientset(claim, pod, testNode("node-a", "hn-a"), testSlice("node-a", "node-a-uid"))
	var output bytes.Buffer
	if err := Run(t.Context(), kube, testDynamicClient(t, domain), Options{Resource: "channels", Hypernode: "hn-a", Namespace: "train", Output: "json"}, &output); err != nil {
		t.Fatal(err)
	}
	var got ChannelsView
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Scope != "namespace/train" || len(got.Channels) != 1 || got.Channels[0].State != associationFiltered || len(got.Channels[0].Pods) != 0 {
		t.Fatalf("view = %#v, want occupied channel with filtered details", got)
	}
	resourceSliceLists := 0
	for _, action := range kube.Actions() {
		if action.GetVerb() == "list" && action.GetResource().Resource == "resourceslices" {
			resourceSliceLists++
		}
	}
	if resourceSliceLists != 1 {
		t.Fatalf("ResourceSlice LIST calls = %d, want one shared snapshot", resourceSliceLists)
	}
}

func TestFiltersAndStableChannelSorting(t *testing.T) {
	domainA := testDomain("train", "z-domain", "uid-z", "hn-a", "20")
	domainB := testDomain("train", "a-domain", "uid-a", "hn-a", "3")
	kube := kubefake.NewClientset(testNode("node-a", "hn-a"))
	var output bytes.Buffer
	if err := Run(t.Context(), kube, testDynamicClient(t, domainA, domainB), Options{Resource: "channels", Hypernode: "hn-a", Channel: "3", Domain: "train/a-domain", Output: "json"}, &output); err != nil {
		t.Fatal(err)
	}
	var got ChannelsView
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Channels) != 1 || got.Channels[0].Channel != "3" {
		t.Fatalf("channels = %#v", got.Channels)
	}

	output.Reset()
	if err := Run(t.Context(), kube, testDynamicClient(t, domainA, domainB), Options{Resource: "channels", Hypernode: "hn-a", Output: "json"}, &output); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Channels[0].Channel != "3" || got.Channels[1].Channel != "20" {
		t.Fatalf("channel order = %q, %q; want numeric order", got.Channels[0].Channel, got.Channels[1].Channel)
	}
}

func TestJSONYAMLAndTableHaveReadableShape(t *testing.T) {
	domain := testDomain("train", "training-a", "domain-uid", "hn-a", "12")
	for _, format := range []string{"json", "yaml", "table"} {
		t.Run(format, func(t *testing.T) {
			var output bytes.Buffer
			err := Run(t.Context(), kubefake.NewClientset(), testDynamicClient(t, domain), Options{Resource: "computedomain", Namespace: "train", Output: format}, &output)
			if err != nil {
				t.Fatal(err)
			}
			text := output.String()
			switch format {
			case "json":
				if !json.Valid(output.Bytes()) || !strings.Contains(text, `"items"`) {
					t.Fatalf("invalid JSON: %s", text)
				}
			case "yaml":
				if !strings.Contains(text, "items:") || !strings.Contains(text, "namespace: train") {
					t.Fatalf("invalid YAML: %s", text)
				}
			case "table":
				if !strings.Contains(text, "NAMESPACE") || !strings.Contains(text, "train") {
					t.Fatalf("invalid table: %s", text)
				}
			}
		})
	}
}

func TestSingleActivePluginPodReadyRequiresExactlyOneActivePod(t *testing.T) {
	readyPod := func(name string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Status: corev1.PodStatus{
			Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "kubelet-plugin", Ready: true}},
		}}
	}
	if !singleActivePluginPodReady([]*corev1.Pod{readyPod("one")}) {
		t.Fatal("one ready Pod was not accepted")
	}
	if singleActivePluginPodReady([]*corev1.Pod{readyPod("one"), readyPod("two")}) {
		t.Fatal("two current Pods were accepted")
	}
}

func TestCountDRAReadyNodesGroupsSlicesByCanonicalPool(t *testing.T) {
	node := testNode("node-a", "hn-a")
	ds := &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "compute-domain-system",
			Name:      "ppu-plugin",
			UID:       "daemonset-uid",
			Labels: map[string]string{
				"app.kubernetes.io/component": "kubelet-plugin",
				"t-head.cn/ppu-provider":      "ppu",
			},
		},
		Spec: appsv1.DaemonSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "ppu-plugin"}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "ppu-plugin"}}}},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ds.Namespace, Name: "plugin-node-a", Labels: map[string]string{"app": "ppu-plugin"}, OwnerReferences: []metav1.OwnerReference{{UID: ds.UID, Controller: ptr.To(true)}}},
		Spec:       corev1.PodSpec{NodeName: node.Name},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "kubelet-plugin", Ready: true}}},
	}
	slice := testSlice(node.Name, node.UID)
	slice.Spec.NodeName = ptr.To("stale-node-field")

	draReadyNodes, err := readDRAReadyNodes(t.Context(), kubefake.NewClientset(ds, pod), []*corev1.Node{node}, []resourcev1.ResourceSlice{*slice}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(draReadyNodes) != 1 || !draReadyNodes[node.Name] {
		t.Fatalf("ready Nodes = %v, want 1 from canonical pool identity", draReadyNodes)
	}
}

func testDynamicClient(t *testing.T, domains ...*resourcev1alpha1.ComputeDomain) *fake.FakeDynamicClient {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := resourcev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	objects := make([]runtime.Object, 0, len(domains))
	for _, domain := range domains {
		objects = append(objects, domain)
	}
	return fake.NewSimpleDynamicClient(scheme, objects...)
}

func testDomain(namespace, name string, uid types.UID, clique, channel string) *resourcev1alpha1.ComputeDomain {
	return &resourcev1alpha1.ComputeDomain{
		TypeMeta:   metav1.TypeMeta{APIVersion: resourcev1alpha1.GroupVersion.String(), Kind: "ComputeDomain"},
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: uid},
		Spec:       resourcev1alpha1.ComputeDomainSpec{DriverName: constants.PPUDriverName},
		Status:     resourcev1alpha1.ComputeDomainStatus{Bindings: []resourcev1alpha1.ComputeDomainBinding{{DriverName: constants.PPUDriverName, CliqueID: clique, ChannelID: channel}}},
	}
}

func testClaim(namespace, name string, domainUID types.UID, pool string) *resourcev1.ResourceClaim {
	return &resourcev1.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: types.UID(name + "-uid"), Labels: map[string]string{constants.ComputeDomainUIDLabel: string(domainUID)}},
		Status:     resourcev1.ResourceClaimStatus{Allocation: &resourcev1.AllocationResult{Devices: resourcev1.DeviceAllocationResult{Results: []resourcev1.DeviceRequestAllocationResult{{Driver: constants.PPUDriverName, Pool: pool, Device: constants.ChannelDeviceName}}}}},
	}
}

func testPod(namespace, name string, uid types.UID, node string, claim corev1.PodResourceClaim) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: uid}, Spec: corev1.PodSpec{NodeName: node, ResourceClaims: []corev1.PodResourceClaim{claim}}, Status: corev1.PodStatus{Phase: corev1.PodRunning}}
}

func testNode(name, hypernode string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid"), Labels: map[string]string{"t-head.cn/ppu-clique-id": hypernode, "t-head.cn/hypernode-link.deploy_mode": "dynamic"}}}
}

func testSlice(nodeName string, nodeUID types.UID) *resourcev1.ResourceSlice {
	return &resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName + "-slice", OwnerReferences: []metav1.OwnerReference{{Kind: "Node", UID: nodeUID}}},
		Spec: resourcev1.ResourceSliceSpec{Driver: constants.PPUDriverName, NodeName: ptr.To(nodeName), Pool: resourcev1.ResourcePool{Name: nodeName, Generation: 1, ResourceSliceCount: 1},
			Devices: []resourcev1.Device{{Name: constants.ChannelDeviceName, BindsToNode: ptr.To(true), AllowMultipleAllocations: ptr.To(true),
				Capacity:          map[resourcev1.QualifiedName]resourcev1.DeviceCapacity{"channels": {Value: resource.MustParse("64")}},
				BindingConditions: []string{constants.ChannelBoundCondition}, BindingFailureConditions: []string{constants.ChannelBindingFailedCondition},
			}},
		},
	}
}

func TestAllHypernodesExpandAllocations(t *testing.T) {
	domains := []*resourcev1alpha1.ComputeDomain{
		testDomain("train", "b", "uid-b", "hn-b", "12"),
		testDomain("other", "a", "uid-a", "hn-a", "3"),
	}
	objects := []runtime.Object{testNode("empty", "hn-empty")}
	for _, d := range domains {
		node := "node-" + d.Name
		claim := testClaim(d.Namespace, "claim-"+d.Name, d.UID, node)
		pod := testPod(d.Namespace, "worker", types.UID("pod-"+d.Name), node, corev1.PodResourceClaim{Name: "channel", ResourceClaimName: ptr.To(claim.Name)})
		claim.Status.ReservedFor = []resourcev1.ResourceClaimConsumerReference{{Resource: "pods", Name: pod.Name, UID: pod.UID}}
		objects = append(objects, claim, pod, testNode(node, d.Status.Bindings[0].CliqueID), testSlice(node, types.UID(node+"-uid")))
	}
	for _, format := range []string{"json", "yaml", "table"} {
		var output bytes.Buffer
		// A blank hypernode with AllHypernodes requests the complete allocation view.
		err := Run(t.Context(), kubefake.NewClientset(objects...), testDynamicClient(t, domains...), Options{Resource: "channels", AllHypernodes: true, Output: format}, &output)
		if err != nil {
			t.Fatal(err)
		}
		if format == "json" {
			var got struct {
				Items []ChannelsView `json:"items"`
			}
			if err := json.Unmarshal(output.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if len(got.Items) != 3 || got.Items[0].Hypernode != "hn-a" || got.Items[1].Hypernode != "hn-b" || len(got.Items[2].Channels) != 0 {
				t.Fatalf("views=%#v", got.Items)
			}
			for _, v := range got.Items[:2] {
				if len(v.Channels) != 1 || len(v.Channels[0].Pods) != 1 {
					t.Fatalf("allocation=%#v", v)
				}
			}
		} else if !strings.Contains(output.String(), "worker") || !strings.Contains(output.String(), "hn-empty") {
			t.Fatalf("missing allocation details: %s", output.String())
		}
	}
}

func TestAllHypernodesApplyFilters(t *testing.T) {
	a := testDomain("train", "a", "uid-a", "hn-a", "3")
	b := testDomain("other", "b", "uid-b", "hn-b", "12")
	for _, opts := range []Options{
		{Channel: "3"}, {Domain: "train/a"},
	} {
		opts.Resource = "channels"
		opts.AllHypernodes = true
		opts.Output = "json"
		var out bytes.Buffer
		if err := Run(t.Context(), kubefake.NewClientset(testNode("a", "hn-a"), testNode("b", "hn-b")), testDynamicClient(t, a, b), opts, &out); err != nil {
			t.Fatal(err)
		}
		var got ChannelsList
		if err := json.Unmarshal(out.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if len(got.Items) != 2 || len(got.Items[0].Channels) != 1 || len(got.Items[1].Channels) != 0 {
			t.Fatalf("filters lost: %#v", got)
		}
	}
}

func TestAllHypernodesKeepBindingsWithoutNodes(t *testing.T) {
	domain := testDomain("train", "orphan", "uid-orphan", "hn-gone", "9")
	var output bytes.Buffer
	if err := Run(t.Context(), kubefake.NewClientset(), testDynamicClient(t, domain), Options{Resource: "channels", AllHypernodes: true, Output: "json"}, &output); err != nil {
		t.Fatal(err)
	}
	var got ChannelsList
	if err := json.Unmarshal(output.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 1 || got.Items[0].Status != "not-found" || len(got.Items[0].Channels) != 1 || got.Items[0].Channels[0].State != associationPending {
		t.Fatalf("lost unresolved occupancy: %#v", got)
	}
}

func TestAllHypernodesEmptyOutput(t *testing.T) {
	for _, format := range []string{"json", "yaml", "table"} {
		var out bytes.Buffer
		if err := Run(t.Context(), kubefake.NewClientset(), testDynamicClient(t), Options{Resource: "channels", AllHypernodes: true, Output: format}, &out); err != nil {
			t.Fatal(err)
		}
		if out.Len() == 0 {
			t.Fatal("empty response")
		}
	}
}

func TestAllHypernodesReadDRAOnce(t *testing.T) {
	ds := &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "dra", Namespace: "compute-domain-system", UID: "dra-uid", Labels: map[string]string{"app.kubernetes.io/component": "kubelet-plugin", "t-head.cn/ppu-provider": "ppu"}}, Spec: appsv1.DaemonSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "dra"}}}}
	kube := kubefake.NewClientset(ds, testNode("a", "hn-a"), testNode("b", "hn-b"))
	var out bytes.Buffer
	if err := Run(t.Context(), kube, testDynamicClient(t), Options{Resource: "channels", AllHypernodes: true}, &out); err != nil {
		t.Fatal(err)
	}
	for _, resource := range []string{"daemonsets", "pods"} {
		count := 0
		for _, action := range kube.Actions() {
			if action.GetVerb() == "list" && action.GetResource().Resource == resource && action.GetNamespace() == "compute-domain-system" {
				count++
			}
		}
		if count != 1 {
			t.Errorf("%s LISTs=%d, want 1", resource, count)
		}
	}
}
