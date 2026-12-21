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
	"context"
	"fmt"
	"io"
	"math/big"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

func runDomainList(domains []resourcev1alpha1.ComputeDomain, associations domainAssociations, format string, out io.Writer) error {
	view := DomainList{APIVersion: "computedomain.cli.t-head.cn/v1alpha1", Kind: "ComputeDomainList", Items: []DomainSummary{}}
	for i := range domains {
		domain := &domains[i]
		view.Items = append(view.Items, DomainSummary{
			Namespace: domain.Namespace, Name: domain.Name, UID: string(domain.UID), Driver: domain.Spec.DriverName,
			Bindings: len(domain.Status.Bindings), Pods: len(associations.podUIDs[domain.UID]),
		})
	}
	return render(format, out, view)
}

func runDomainDetail(ctx context.Context, client dynamic.Interface, domain resourcev1alpha1.ComputeDomain, associations domainAssociations, format string, out io.Writer) error {
	view := DomainDetail{
		APIVersion: "computedomain.cli.t-head.cn/v1alpha1", Kind: "ComputeDomainDetail",
		Namespace: domain.Namespace, Name: domain.Name, UID: string(domain.UID), Driver: domain.Spec.DriverName,
		Channels: []DomainChannel{}, PendingPods: nonNilPods(associations.pending[domain.UID]), UnresolvedPods: nonNilPods(associations.unresolved[domain.UID]),
	}
	for _, binding := range domain.Status.Bindings {
		key := bindingKey{domainUID: domain.UID, driver: binding.DriverName, clique: binding.CliqueID, channel: binding.ChannelID}
		pods := associations.byBinding[key]
		state := associationConfirmed
		if len(pods) == 0 {
			confirmed, err := bindingStillExists(ctx, client, domain.Namespace, domain.Name, domain.UID, binding)
			if err != nil {
				return err
			}
			if confirmed {
				state = associationPending
			} else {
				continue
			}
		}
		view.Channels = append(view.Channels, DomainChannel{
			Hypernode: binding.CliqueID, Driver: binding.DriverName, Channel: binding.ChannelID,
			State: state, Pods: nonNilPods(pods),
		})
	}
	sort.Slice(view.Channels, func(i, j int) bool {
		return channelLess(view.Channels[i].Channel, view.Channels[j].Channel, view.Channels[i].Hypernode, view.Channels[j].Hypernode)
	})
	return render(format, out, view)
}

func runChannels(ctx context.Context, kube kubernetes.Interface, dynamicClient dynamic.Interface, domains []resourcev1alpha1.ComputeDomain, associations domainAssociations, snapshot associationSnapshot, opts Options, out io.Writer) error {
	nodes := make([]*corev1.Node, 0)
	for _, node := range snapshot.nodesByName {
		id := node.Labels[opts.CliqueLabel]
		if (opts.AllHypernodes && id != "") || (!opts.AllHypernodes && id == opts.Hypernode) {
			nodes = append(nodes, node)
		}
	}
	readyByNode, err := readDRAReadyNodes(ctx, kube, nodes, snapshot.slices, opts)
	if err != nil {
		return err
	}
	if !opts.AllHypernodes {
		view, err := buildChannelsView(ctx, dynamicClient, domains, associations, snapshot, opts, readyByNode)
		if err != nil {
			return err
		}
		return render(opts.Output, out, view)
	}
	// Include groups without bindings and bindings whose Nodes are currently absent.
	groups := map[string]bool{}
	for _, node := range snapshot.nodesByName {
		if id := node.Labels[opts.CliqueLabel]; id != "" {
			groups[id] = true
		}
	}
	for _, domain := range domains {
		for _, binding := range domain.Status.Bindings {
			if binding.CliqueID != "" {
				groups[binding.CliqueID] = true
			}
		}
	}
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	list := ChannelsList{APIVersion: "computedomain.cli.t-head.cn/v1alpha1", Kind: "HypernodeChannelList", Items: []ChannelsView{}}
	for _, id := range ids {
		groupOpts := opts
		groupOpts.Hypernode = id
		view, err := buildChannelsView(ctx, dynamicClient, domains, associations, snapshot, groupOpts, readyByNode)
		if err != nil {
			return err
		}
		list.Items = append(list.Items, view)
	}
	return render(opts.Output, out, list)
}

func buildChannelsView(
	ctx context.Context,
	dynamicClient dynamic.Interface,
	domains []resourcev1alpha1.ComputeDomain,
	associations domainAssociations,
	snapshot associationSnapshot,
	opts Options,
	readyByNode map[string]bool,
) (ChannelsView, error) {
	nodes := nodesForHypernode(snapshot.nodesByName, opts.Hypernode, opts.CliqueLabel)
	draReadyNodes := 0
	for _, node := range nodes {
		if readyByNode[node.Name] {
			draReadyNodes++
		}
	}
	view := ChannelsView{
		APIVersion: "computedomain.cli.t-head.cn/v1alpha1", Kind: "ChannelList",
		Hypernode: opts.Hypernode, Scope: "all-namespaces", Nodes: len(nodes), Ready: draReadyNodes,
		Channels: []ChannelAllocation{},
	}
	for _, node := range nodes {
		if node.Labels[opts.DeployModeLabel] == constants.DeployModeDynamic {
			view.Dynamic++
		}
	}
	switch {
	case len(nodes) == 0:
		view.Status = "not-found"
	case view.Dynamic != len(nodes):
		view.Status = "transition-incomplete"
	case view.Ready != len(nodes):
		view.Status = "not-ready"
	default:
		view.Status = "ready"
	}
	if opts.Namespace != "" {
		view.Scope = "namespace/" + opts.Namespace
	}

	for i := range domains {
		domain := &domains[i]
		if opts.Domain != "" && namespacedName(domain.Namespace, domain.Name) != opts.Domain {
			continue
		}
		for _, binding := range domain.Status.Bindings {
			if binding.CliqueID != opts.Hypernode || (opts.Channel != "" && binding.ChannelID != opts.Channel) {
				continue
			}
			key := bindingKey{domainUID: domain.UID, driver: binding.DriverName, clique: binding.CliqueID, channel: binding.ChannelID}
			allPods := associations.byBinding[key]
			state := associationConfirmed
			if len(allPods) == 0 {
				confirmed, err := bindingStillExists(ctx, dynamicClient, domain.Namespace, domain.Name, domain.UID, binding)
				if err != nil {
					return ChannelsView{}, err
				}
				if !confirmed {
					continue
				}
				state = associationPending
			}
			visiblePods := allPods
			if opts.Namespace != "" {
				visiblePods = filterPodsByNamespace(allPods, opts.Namespace)
				if len(visiblePods) != len(allPods) {
					state = associationFiltered
				}
			}
			view.Channels = append(view.Channels, ChannelAllocation{
				Hypernode: binding.CliqueID, Driver: binding.DriverName, Channel: binding.ChannelID,
				ComputeDomain: namespacedName(domain.Namespace, domain.Name), State: state, Pods: nonNilPods(visiblePods),
			})
		}
	}
	sort.Slice(view.Channels, func(i, j int) bool {
		left, right := view.Channels[i], view.Channels[j]
		if left.Channel != right.Channel {
			return channelLess(left.Channel, right.Channel, "", "")
		}
		if left.Driver != right.Driver {
			return left.Driver < right.Driver
		}
		return left.ComputeDomain < right.ComputeDomain
	})
	return view, nil
}

func bindingStillExists(ctx context.Context, client dynamic.Interface, namespace, name string, uid types.UID, wanted resourcev1alpha1.ComputeDomainBinding) (bool, error) {
	object, err := client.Resource(computeDomainGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("confirm binding for ComputeDomain %s/%s: %w", namespace, name, err)
	}
	domain, err := decodeDomain(object)
	if err != nil {
		return false, err
	}
	if domain.UID != uid {
		return false, nil
	}
	for _, binding := range domain.Status.Bindings {
		if binding == wanted {
			return true, nil
		}
	}
	return false, nil
}

func nodesForHypernode(nodesByName map[string]*corev1.Node, hypernode, cliqueLabel string) []*corev1.Node {
	result := make([]*corev1.Node, 0)
	for _, node := range nodesByName {
		if node.Labels[cliqueLabel] == hypernode {
			result = append(result, node)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result
}

func readDRAReadyNodes(ctx context.Context, kube kubernetes.Interface, nodes []*corev1.Node, slices []resourcev1.ResourceSlice, opts Options) (map[string]bool, error) {
	if len(nodes) == 0 {
		return nil, nil
	}
	namespace := opts.DRANamespace
	if namespace == "" {
		namespace = "compute-domain-system"
	}
	selector := labels.Set{
		"app.kubernetes.io/component": "kubelet-plugin",
		"t-head.cn/ppu-provider":      "ppu",
	}
	if opts.Release != "" {
		selector["app.kubernetes.io/instance"] = opts.Release
	}
	dsList, err := kube.AppsV1().DaemonSets(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return nil, fmt.Errorf("list DRA DaemonSets in namespace %s: %w", namespace, err)
	}
	if len(dsList.Items) == 0 {
		return nil, nil
	}
	if len(dsList.Items) != 1 {
		names := make([]string, 0, len(dsList.Items))
		for _, ds := range dsList.Items {
			names = append(names, ds.Name)
		}
		sort.Strings(names)
		return nil, fmt.Errorf("DRA DaemonSet selector matched %d candidates in namespace %s: %s", len(names), namespace, strings.Join(names, ", "))
	}
	ds := &dsList.Items[0]
	podSelector, err := metav1.LabelSelectorAsSelector(ds.Spec.Selector)
	if err != nil {
		return nil, fmt.Errorf("read selector of DRA DaemonSet %s/%s: %w", namespace, ds.Name, err)
	}
	pods, err := kube.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: podSelector.String()})
	if err != nil {
		return nil, fmt.Errorf("list DRA Pods in namespace %s: %w", namespace, err)
	}
	podsByNode := make(map[string][]*corev1.Pod)
	for i := range pods.Items {
		pod := &pods.Items[i]
		if podOwnedBy(pod, ds.UID) {
			podsByNode[pod.Spec.NodeName] = append(podsByNode[pod.Spec.NodeName], pod)
		}
	}
	slicesByNode := make(map[string][]resourcev1.ResourceSlice)
	for i := range slices {
		slice := slices[i]
		slicesByNode[slice.Spec.Pool.Name] = append(slicesByNode[slice.Spec.Pool.Name], slice)
	}
	readyByNode := make(map[string]bool)
	for _, node := range nodes {
		if !singleActivePluginPodReady(podsByNode[node.Name]) {
			continue
		}
		if err := validateNodeSlices(node, constants.PPUDriverName, slicesByNode[node.Name]); err != nil {
			continue
		}
		readyByNode[node.Name] = true
	}
	return readyByNode, nil
}

// singleActivePluginPodReady reports whether exactly one non-terminating Pod is Ready.
// The Pods are already filtered to the current DaemonSet owner.
func singleActivePluginPodReady(pods []*corev1.Pod) bool {
	activePods := 0
	activePodReady := false
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		activePods++
		activePodReady = podReady(pod, "kubelet-plugin")
	}
	return activePods == 1 && activePodReady
}

func filterPodsByNamespace(pods []PodReference, namespace string) []PodReference {
	result := make([]PodReference, 0, len(pods))
	for _, pod := range pods {
		if pod.Namespace == namespace {
			result = append(result, pod)
		}
	}
	return result
}

func nonNilPods(pods []PodReference) []PodReference {
	if pods == nil {
		return []PodReference{}
	}
	return pods
}

func channelLess(left, right, leftTie, rightTie string) bool {
	leftNumber, leftOK := new(big.Int).SetString(left, 10)
	rightNumber, rightOK := new(big.Int).SetString(right, 10)
	if leftOK && rightOK {
		if cmp := leftNumber.Cmp(rightNumber); cmp != 0 {
			return cmp < 0
		}
	} else if left != right {
		return left < right
	}
	return leftTie < rightTie
}
