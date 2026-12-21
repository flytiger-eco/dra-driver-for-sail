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
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	resourceclaim "k8s.io/dynamic-resource-allocation/resourceclaim"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

var computeDomainGVR = schema.GroupVersionResource{
	Group: resourcev1alpha1.GroupName, Version: resourcev1alpha1.Version, Resource: "computedomains",
}

// Run reads a consistent-enough snapshot using bulk LIST calls and renders it.
// Kubernetes does not provide a transaction across these resource types. A
// binding without a Pod association is therefore confirmed with one fresh GET.
func Run(ctx context.Context, kube kubernetes.Interface, dynamicClient dynamic.Interface, opts Options, out io.Writer) error {
	if err := validateOptions(opts); err != nil {
		return err
	}
	if opts.Output == "" {
		opts.Output = "table"
	}
	if opts.CliqueLabel == "" {
		opts.CliqueLabel = constants.DefaultCliqueLabel
	}
	if opts.DeployModeLabel == "" {
		opts.DeployModeLabel = constants.DeployModeLabel
	}

	domains, err := readDomains(ctx, dynamicClient, opts)
	if err != nil {
		return err
	}
	associationNamespace := opts.Namespace
	if opts.Resource == "channels" || opts.AllNamespaces {
		associationNamespace = metav1.NamespaceAll
	}
	snapshot, err := readAssociationSnapshot(ctx, kube, domains, associationNamespace)
	if err != nil {
		return err
	}
	associations := buildAssociations(domains, snapshot, opts.CliqueLabel)
	if opts.Resource == "computedomain" && opts.Name == "" {
		return runDomainList(domains, associations, opts.Output, out)
	}

	if opts.Resource == "computedomain" {
		return runDomainDetail(ctx, dynamicClient, domains[0], associations, opts.Output, out)
	}
	return runChannels(ctx, kube, dynamicClient, domains, associations, snapshot, opts, out)
}

func validateOptions(opts Options) error {
	switch opts.Resource {
	case "computedomain":
		if !opts.AllNamespaces && opts.Namespace == "" {
			return fmt.Errorf("namespace is required unless -A is used")
		}
		if opts.AllHypernodes || opts.Hypernode != "" || opts.Channel != "" || opts.Domain != "" {
			return fmt.Errorf("channel filters are only valid with get channels")
		}
		if opts.Name != "" && opts.AllNamespaces {
			return fmt.Errorf("-A cannot be used when getting one ComputeDomain")
		}
	case "channels":
		if opts.Hypernode == "" && !opts.AllHypernodes {
			return fmt.Errorf("choose --all or --hypernode for get channels")
		}
		if opts.Hypernode != "" && opts.AllHypernodes {
			return fmt.Errorf("choose either --all or --hypernode")
		}
		if opts.Name != "" {
			return fmt.Errorf("get channels does not accept a name")
		}
		if opts.Domain != "" {
			parts := strings.Split(opts.Domain, "/")
			if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
				return fmt.Errorf("--domain must be namespace/name")
			}
		}
	default:
		return fmt.Errorf("unsupported resource %q", opts.Resource)
	}
	switch opts.Output {
	case "", "table", "json", "yaml":
		return nil
	default:
		return fmt.Errorf("unsupported output %q: use table, json, or yaml", opts.Output)
	}
}

func readDomains(ctx context.Context, client dynamic.Interface, opts Options) ([]resourcev1alpha1.ComputeDomain, error) {
	resource := client.Resource(computeDomainGVR)
	if opts.Name != "" {
		object, err := resource.Namespace(opts.Namespace).Get(ctx, opts.Name, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("get ComputeDomain %s/%s: %w", opts.Namespace, opts.Name, err)
		}
		domain, err := decodeDomain(object)
		if err != nil {
			return nil, err
		}
		return []resourcev1alpha1.ComputeDomain{domain}, nil
	}

	namespace := opts.Namespace
	if opts.AllNamespaces || opts.Resource == "channels" {
		namespace = metav1.NamespaceAll
	}
	list, err := resource.Namespace(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list ComputeDomains in namespace %q: %w", displayNamespace(namespace), err)
	}
	domains := make([]resourcev1alpha1.ComputeDomain, 0, len(list.Items))
	for i := range list.Items {
		domain, err := decodeDomain(&list.Items[i])
		if err != nil {
			return nil, err
		}
		domains = append(domains, domain)
	}
	sort.Slice(domains, func(i, j int) bool {
		return namespacedName(domains[i].Namespace, domains[i].Name) < namespacedName(domains[j].Namespace, domains[j].Name)
	})
	return domains, nil
}

func decodeDomain(object *unstructured.Unstructured) (resourcev1alpha1.ComputeDomain, error) {
	var domain resourcev1alpha1.ComputeDomain
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, &domain); err != nil {
		return domain, fmt.Errorf("decode ComputeDomain %s/%s: %w", object.GetNamespace(), object.GetName(), err)
	}
	return domain, nil
}

type associationSnapshot struct {
	claimsByName map[string]*resourcev1.ResourceClaim
	pods         []corev1.Pod
	nodesByName  map[string]*corev1.Node
	poolNodes    map[poolKey]*corev1.Node
	slices       []resourcev1.ResourceSlice
}

type poolKey struct{ driver, pool string }

func readAssociationSnapshot(ctx context.Context, kube kubernetes.Interface, domains []resourcev1alpha1.ComputeDomain, namespace string) (associationSnapshot, error) {
	claims, err := kube.ResourceV1().ResourceClaims(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return associationSnapshot{}, fmt.Errorf("list ResourceClaims in %s: %w", displayNamespace(namespace), err)
	}
	pods, err := kube.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return associationSnapshot{}, fmt.Errorf("list Pods in %s: %w", displayNamespace(namespace), err)
	}
	nodes, err := kube.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return associationSnapshot{}, fmt.Errorf("list Nodes: %w", err)
	}

	slices, err := kube.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
	if err != nil {
		return associationSnapshot{}, fmt.Errorf("list ResourceSlices: %w", err)
	}
	domainUIDs := make(map[types.UID]struct{}, len(domains))
	for i := range domains {
		domainUIDs[domains[i].UID] = struct{}{}
	}
	snapshot := associationSnapshot{
		claimsByName: make(map[string]*resourcev1.ResourceClaim),
		pods:         pods.Items,
		nodesByName:  make(map[string]*corev1.Node, len(nodes.Items)),
		slices:       slices.Items,
	}
	for i := range claims.Items {
		claim := &claims.Items[i]
		uid := types.UID(claim.Labels[constants.ComputeDomainUIDLabel])
		if _, wanted := domainUIDs[uid]; wanted {
			snapshot.claimsByName[namespacedName(claim.Namespace, claim.Name)] = claim
		}
	}
	for i := range nodes.Items {
		node := &nodes.Items[i]
		snapshot.nodesByName[node.Name] = node
	}
	snapshot.poolNodes = indexCurrentPools(snapshot.nodesByName, slices.Items)
	return snapshot, nil
}

type domainAssociations struct {
	byBinding  map[bindingKey][]PodReference
	pending    map[types.UID][]PodReference
	unresolved map[types.UID][]PodReference
	podUIDs    map[types.UID]map[types.UID]struct{}
}

type bindingKey struct {
	domainUID types.UID
	driver    string
	clique    string
	channel   string
}

// buildAssociations consumes the snapshot filtered for these same domains;
// every retained Claim's Domain UID therefore has an entry in domainsByUID.
func buildAssociations(domains []resourcev1alpha1.ComputeDomain, snapshot associationSnapshot, cliqueLabel string) domainAssociations {
	domainsByUID := make(map[types.UID]*resourcev1alpha1.ComputeDomain, len(domains))
	for i := range domains {
		domainsByUID[domains[i].UID] = &domains[i]
	}
	result := domainAssociations{
		byBinding:  make(map[bindingKey][]PodReference),
		pending:    make(map[types.UID][]PodReference),
		unresolved: make(map[types.UID][]PodReference),
		podUIDs:    make(map[types.UID]map[types.UID]struct{}),
	}
	seenBindings := make(map[bindingKey]map[types.UID]struct{})
	seenPending := make(map[types.UID]map[types.UID]struct{})
	seenUnresolved := make(map[types.UID]map[types.UID]struct{})

	for i := range snapshot.pods {
		pod := &snapshot.pods[i]
		for j := range pod.Spec.ResourceClaims {
			claimName, mustCheckOwner, err := resourceclaim.Name(pod, &pod.Spec.ResourceClaims[j])
			if err != nil || claimName == nil {
				continue
			}
			claim := snapshot.claimsByName[namespacedName(pod.Namespace, *claimName)]
			if claim == nil {
				continue
			}
			domainUID := types.UID(claim.Labels[constants.ComputeDomainUIDLabel])
			domain := domainsByUID[domainUID]
			podRef := newPodReference(pod)
			referenceIssue := claimReferenceIssue(claim, pod, mustCheckOwner)
			if result.podUIDs[domainUID] == nil {
				result.podUIDs[domainUID] = make(map[types.UID]struct{})
			}
			result.podUIDs[domainUID][pod.UID] = struct{}{}
			if referenceIssue != "" {
				podRef.Issue = referenceIssue
				appendUniquePod(result.unresolved, seenUnresolved, domainUID, podRef)
				continue
			}
			keys, issue := bindingKeysForPod(domain, claim, pod, snapshot.poolNodes, cliqueLabel)
			if len(keys) == 0 {
				podRef.Issue = issue
				if pod.Spec.NodeName == "" {
					appendUniquePod(result.pending, seenPending, domainUID, podRef)
				} else {
					appendUniquePod(result.unresolved, seenUnresolved, domainUID, podRef)
				}
				continue
			}
			for _, key := range keys {
				if seenBindings[key] == nil {
					seenBindings[key] = make(map[types.UID]struct{})
				}
				if _, exists := seenBindings[key][pod.UID]; exists {
					continue
				}
				result.byBinding[key] = append(result.byBinding[key], podRef)
				seenBindings[key][pod.UID] = struct{}{}
			}
		}
	}
	for key := range result.byBinding {
		sortPodReferences(result.byBinding[key])
	}
	for uid := range result.pending {
		sortPodReferences(result.pending[uid])
	}
	for uid := range result.unresolved {
		sortPodReferences(result.unresolved[uid])
	}
	return result
}

func appendUniquePod(target map[types.UID][]PodReference, seen map[types.UID]map[types.UID]struct{}, domainUID types.UID, pod PodReference) {
	if seen[domainUID] == nil {
		seen[domainUID] = make(map[types.UID]struct{})
	}
	uid := types.UID(pod.UID)
	if _, exists := seen[domainUID][uid]; exists {
		return
	}
	target[domainUID] = append(target[domainUID], pod)
	seen[domainUID][uid] = struct{}{}
}

func claimReferenceIssue(claim *resourcev1.ResourceClaim, pod *corev1.Pod, mustCheckOwner bool) string {
	if mustCheckOwner {
		if err := resourceclaim.IsForPod(pod, claim, false); err != nil {
			return "generated ResourceClaim owner does not match the current Pod UID"
		}
		return ""
	}
	if len(claim.Status.ReservedFor) == 0 {
		if pod.Spec.NodeName == "" {
			return ""
		}
		return "direct ResourceClaim is not reserved for the scheduled Pod UID"
	}
	for _, consumer := range claim.Status.ReservedFor {
		if consumer.APIGroup == "" && consumer.Resource == "pods" && consumer.Name == pod.Name && consumer.UID == pod.UID {
			return ""
		}
	}
	return "direct ResourceClaim reservation does not match the current Pod UID"
}

func bindingKeysForPod(domain *resourcev1alpha1.ComputeDomain, claim *resourcev1.ResourceClaim, pod *corev1.Pod, poolNodes map[poolKey]*corev1.Node, cliqueLabel string) ([]bindingKey, string) {
	if pod.Spec.NodeName == "" {
		return nil, "pod is not scheduled"
	}
	if claim.Status.Allocation == nil {
		return nil, "ResourceClaim is not allocated"
	}
	cliques := make(map[string]struct{})
	for _, allocation := range claim.Status.Allocation.Devices.Results {
		if allocation.Driver != domain.Spec.DriverName || allocation.Device != constants.ChannelDeviceName {
			continue
		}
		node := poolNodes[poolKey{driver: allocation.Driver, pool: allocation.Pool}]
		if node == nil || node.Name != pod.Spec.NodeName {
			continue
		}
		if clique := node.Labels[cliqueLabel]; clique != "" {
			cliques[clique] = struct{}{}
		}
	}
	if len(cliques) == 0 {
		return nil, "allocation channel driver/pool does not resolve through a current Node-owned ResourceSlice to the scheduled Node"
	}
	keys := make([]bindingKey, 0, 1)
	for _, binding := range domain.Status.Bindings {
		_, matchesClique := cliques[binding.CliqueID]
		if binding.DriverName == domain.Spec.DriverName && matchesClique {
			keys = append(keys, bindingKey{domainUID: domain.UID, driver: binding.DriverName, clique: binding.CliqueID, channel: binding.ChannelID})
		}
	}
	if len(keys) == 0 {
		return nil, "ComputeDomain has no binding for the allocated hypernode"
	}
	return keys, ""
}

// indexCurrentPools resolves each current driver/pool through the Node whose
// name equals the canonical pool name, then applies the shared publication
// completeness, device, and current-owner checks.
func indexCurrentPools(nodesByName map[string]*corev1.Node, slices []resourcev1.ResourceSlice) map[poolKey]*corev1.Node {
	groups := make(map[poolKey][]resourcev1.ResourceSlice)
	for i := range slices {
		key := poolKey{driver: slices[i].Spec.Driver, pool: slices[i].Spec.Pool.Name}
		groups[key] = append(groups[key], slices[i])
	}
	result := make(map[poolKey]*corev1.Node)
	for key, group := range groups {
		node := nodesByName[key.pool]
		if node == nil {
			continue
		}
		if err := validateNodeSlices(node, key.driver, group); err == nil {
			result[key] = node
		}
	}
	return result
}

func newPodReference(pod *corev1.Pod) PodReference {
	return PodReference{Namespace: pod.Namespace, Name: pod.Name, UID: string(pod.UID), Node: pod.Spec.NodeName, Phase: string(pod.Status.Phase)}
}

func sortPodReferences(pods []PodReference) {
	sort.Slice(pods, func(i, j int) bool {
		left, right := namespacedName(pods[i].Namespace, pods[i].Name), namespacedName(pods[j].Namespace, pods[j].Name)
		if left != right {
			return left < right
		}
		return pods[i].UID < pods[j].UID
	})
}

func namespacedName(namespace, name string) string { return namespace + "/" + name }
func displayNamespace(namespace string) string {
	if namespace == "" {
		return "all namespaces"
	}
	return namespace
}
