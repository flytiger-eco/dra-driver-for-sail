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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/computedomain"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	appsv1 "k8s.io/api/apps/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

const (
	runLabel  = "e2e.t-head.cn/ppu-run-id"
	caseLabel = "e2e.t-head.cn/ppu-case"
)

type runner struct {
	cfg        config
	client     client.Client
	clientset  kubernetes.Interface
	readPodLog func(context.Context, string, string, *corev1.PodLogOptions) ([]byte, error)
	restConfig *rest.Config
	context    string
	server     string
	results    []caseResult

	transitionSourceClique    string
	transitionTargetClique    string
	transitionSourceNodeNames []string
	transitionTargetNodeNames []string
}

type caseResult struct {
	Name       string        `json:"name"`
	Status     string        `json:"status"`
	StartedAt  time.Time     `json:"startedAt"`
	FinishedAt time.Time     `json:"finishedAt"`
	Duration   time.Duration `json:"duration"`
	Message    string        `json:"message,omitempty"`
}

type domainPlan struct {
	Name string
	Pods []podPlan
}

type podPlan struct {
	Name string
	Node *topologyNode
}

type terminalStateError struct {
	message string
}

const e2eUserAgent = "dra-driver-for-sail-e2e"

func (e *terminalStateError) Error() string { return e.message }

func terminalf(format string, args ...any) error {
	return &terminalStateError{message: fmt.Sprintf(format, args...)}
}

// Runner lifecycle and shared preflight.

func newRunner(cfg config) (*runner, error) {
	serverOverride, err := normalizeServerOverride(cfg.Server)
	if err != nil {
		return nil, err
	}
	cfg.Server = serverOverride
	loadingRules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: cfg.Kubeconfig}
	overrides := &clientcmd.ConfigOverrides{}
	if cfg.Context != "" {
		overrides.CurrentContext = cfg.Context
	}
	if cfg.Server != "" {
		overrides.ClusterInfo.Server = cfg.Server
	}
	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
	restConfig, err := loader.ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	restConfig.UserAgent = e2eUserAgent
	restConfig.Timeout = 30 * time.Second

	raw, err := loader.RawConfig()
	if err != nil {
		return nil, fmt.Errorf("read kubeconfig target: %w", err)
	}
	contextName := raw.CurrentContext
	contextConfig := raw.Contexts[contextName]
	if contextConfig == nil {
		return nil, fmt.Errorf("kubeconfig context %q does not exist", contextName)
	}
	cluster := raw.Clusters[contextConfig.Cluster]
	if cluster == nil {
		return nil, fmt.Errorf("cluster %q referenced by context %q does not exist", contextConfig.Cluster, contextName)
	}
	server := cluster.Server
	if cfg.Server != "" {
		restConfig.Host = cfg.Server
		server = cfg.Server
	}

	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := resourceapi.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := authorizationv1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := resourcev1alpha1.AddToScheme(scheme); err != nil {
		return nil, err
	}
	kubeClient, err := client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes client: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes clientset: %w", err)
	}
	return &runner{
		cfg:        cfg,
		client:     kubeClient,
		clientset:  clientset,
		restConfig: restConfig,
		context:    contextName,
		server:     server,
	}, nil
}

func (r *runner) Run(ctx context.Context) (runErr error) {
	started := time.Now()
	r.log("operation envelope: mode=test context=%s server=%s namespace=%s driver=%s nodes=%s mutations=isolated-test-resources%s deadline=%s",
		r.context,
		r.server,
		r.cfg.Namespace,
		r.cfg.Driver,
		valueOr(r.cfg.NodeNames, "auto-discovery"),
		map[bool]string{true: "+temporary-node-cordon", false: ""}[r.cfg.AllowNodeMutation],
		started.Add(r.cfg.OverallTimeout).Format(time.RFC3339),
	)
	if err := os.MkdirAll(r.cfg.ArtifactsDir, 0o750); err != nil {
		return fmt.Errorf("create artifacts directory: %w", err)
	}

	initialTopology, err := r.preflight(ctx)
	if err != nil {
		r.results = append(r.results, caseResult{Name: "preflight", Status: "BLOCKED", StartedAt: started, FinishedAt: time.Now(), Duration: time.Since(started), Message: err.Error()})
		_ = r.writeReport(started, err)
		return fmt.Errorf("preflight: %w", err)
	}
	if err := r.createNamespace(ctx); err != nil {
		return err
	}
	namespaceCreated := true

	defer func() {
		if runErr != nil {
			captureCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			if captureErr := r.captureEvidence(captureCtx, runErr.Error()); captureErr != nil {
				r.log("capture evidence failed: %v", captureErr)
			}
			cancel()
		}
		shouldDelete := runErr == nil && r.cfg.Cleanup != cleanupNever || runErr != nil && r.cfg.Cleanup == cleanupAlways
		if namespaceCreated && shouldDelete {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), r.cfg.CaseTimeout)
			if err := r.deleteNamespace(cleanupCtx); err != nil {
				r.log("namespace cleanup failed: %v", err)
				if runErr == nil {
					runErr = fmt.Errorf("namespace cleanup: %w", err)
					captureCtx, captureCancel := context.WithTimeout(context.Background(), 2*time.Minute)
					if captureErr := r.captureEvidence(captureCtx, runErr.Error()); captureErr != nil {
						r.log("capture cleanup failure evidence failed: %v", captureErr)
					}
					captureCancel()
				} else {
					runErr = fmt.Errorf("%v; namespace cleanup: %w", runErr, err)
				}
			}
			cancel()
		} else if namespaceCreated {
			r.log("retained namespace %s for inspection", r.cfg.Namespace)
		}
		if err := r.writeReport(started, runErr); err != nil {
			r.log("write report failed: %v", err)
		}
	}()

	r.logTopology(initialTopology)
	caseFunctions := map[string]func(context.Context) error{
		"single-clique":    r.runSingleClique,
		"multi-clique":     r.runMultiClique,
		"multiple-domains": r.runMultipleDomains,
		"node-transition":  r.runNodeTransition,
		"stress":           r.runStress,
	}
	for _, caseName := range r.cfg.Cases {
		caseStarted := time.Now()
		r.log("CASE %s: START", caseName)
		err := caseFunctions[caseName](ctx)
		result := caseResult{Name: caseName, StartedAt: caseStarted, FinishedAt: time.Now(), Duration: time.Since(caseStarted)}
		if err != nil {
			result.Status = "FAIL"
			result.Message = err.Error()
			r.results = append(r.results, result)
			r.log("CASE %s: FAIL: %v", caseName, err)
			return fmt.Errorf("case %s: %w", caseName, err)
		}
		result.Status = "PASS"
		r.results = append(r.results, result)
		r.log("CASE %s: PASS (%s)", caseName, result.Duration.Round(time.Second))
	}
	return nil
}

func (r *runner) preflight(ctx context.Context) (*topology, error) {
	r.log("preflight: verify API readiness and access")
	ready, err := r.clientset.Discovery().RESTClient().Get().AbsPath("/readyz").DoRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("API /readyz: %w", err)
	}
	if strings.TrimSpace(string(ready)) != "ok" {
		return nil, fmt.Errorf("API /readyz returned %q", strings.TrimSpace(string(ready)))
	}
	version, err := r.clientset.Discovery().ServerVersion()
	if err != nil {
		return nil, fmt.Errorf("get Kubernetes version: %w", err)
	}
	r.log("preflight: Kubernetes %s", version.GitVersion)
	minor, err := kubernetesMinor(version.Minor)
	if err != nil || version.Major != "1" || minor < 36 {
		return nil, fmt.Errorf("Kubernetes 1.36 or newer is required, got %s", version.GitVersion)
	}
	if err := r.checkAccess(ctx); err != nil {
		return nil, err
	}
	if err := r.ensureNamespaceAbsent(ctx); err != nil {
		return nil, err
	}
	if err := r.checkProfile(ctx); err != nil {
		return nil, err
	}
	topology, err := r.discoverTopology(ctx)
	if err != nil {
		return nil, err
	}
	if err := r.validateCasePrerequisites(topology); err != nil {
		return nil, err
	}
	return topology, nil
}

func (r *runner) checkAccess(ctx context.Context) error {
	type accessCheck struct {
		verb, group, resource, namespace string
	}
	checks := []accessCheck{
		{verb: "create", resource: "namespaces"},
		{verb: "get", resource: "namespaces"},
		{verb: "list", resource: "nodes"},
		{verb: "get", resource: "nodes"},
		{verb: "list", group: resourceapi.GroupName, resource: "resourceslices"},
		{verb: "get", group: resourceapi.GroupName, resource: "deviceclasses"},
		{verb: "list", group: resourceapi.GroupName, resource: "resourceclaims"},
		{verb: "get", group: resourceapi.GroupName, resource: "resourceclaims", namespace: r.cfg.Namespace},
		{verb: "list", group: resourceapi.GroupName, resource: "resourceclaims", namespace: r.cfg.Namespace},
		{verb: "get", group: resourceapi.GroupName, resource: "resourceclaimtemplates", namespace: r.cfg.Namespace},
		{verb: "list", group: resourceapi.GroupName, resource: "resourceclaimtemplates", namespace: r.cfg.Namespace},
		{verb: "create", group: resourcev1alpha1.GroupVersion.Group, resource: "computedomains", namespace: r.cfg.Namespace},
		{verb: "get", group: resourcev1alpha1.GroupVersion.Group, resource: "computedomains", namespace: r.cfg.Namespace},
		{verb: "list", group: resourcev1alpha1.GroupVersion.Group, resource: "computedomains", namespace: r.cfg.Namespace},
		{verb: "delete", group: resourcev1alpha1.GroupVersion.Group, resource: "computedomains", namespace: r.cfg.Namespace},
		{verb: "list", group: resourcev1alpha1.GroupVersion.Group, resource: "computedomains"},
		{verb: "create", resource: "pods", namespace: r.cfg.Namespace},
		{verb: "get", resource: "pods", namespace: r.cfg.Namespace},
		{verb: "list", resource: "pods", namespace: r.cfg.Namespace},
		{verb: "delete", resource: "pods", namespace: r.cfg.Namespace},
		{verb: "list", resource: "pods", namespace: r.cfg.SystemNamespace},
		{verb: "get", resource: "pods/log", namespace: r.cfg.SystemNamespace},
		{verb: "create", group: appsv1.GroupName, resource: "deployments", namespace: r.cfg.Namespace},
		{verb: "get", group: appsv1.GroupName, resource: "deployments", namespace: r.cfg.Namespace},
		{verb: "list", group: appsv1.GroupName, resource: "deployments", namespace: r.cfg.Namespace},
		{verb: "delete", group: appsv1.GroupName, resource: "deployments", namespace: r.cfg.Namespace},
		{verb: "list", group: appsv1.GroupName, resource: "replicasets", namespace: r.cfg.Namespace},
		{verb: "get", resource: "configmaps", namespace: r.cfg.SystemNamespace},
	}
	if r.cfg.Cleanup != cleanupNever {
		checks = append(checks, accessCheck{verb: "delete", resource: "namespaces"})
	}
	if r.cfg.AllowNodeMutation {
		checks = append(checks, accessCheck{verb: "patch", resource: "nodes"})
	}
	var denied []string
	for _, check := range checks {
		review, err := r.clientset.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, &authorizationv1.SelfSubjectAccessReview{
			Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: check.namespace,
				Verb:      check.verb,
				Group:     check.group,
				Resource:  check.resource,
			}},
		}, metav1.CreateOptions{})
		if err != nil {
			return fmt.Errorf("check access %s %s/%s: %w", check.verb, check.group, check.resource, err)
		}
		if !review.Status.Allowed {
			denied = append(denied, fmt.Sprintf("%s %s/%s namespace=%q (%s)", check.verb, check.group, check.resource, check.namespace, review.Status.Reason))
		}
	}
	if len(denied) != 0 {
		return fmt.Errorf("kubeconfig lacks required access: %s", strings.Join(denied, "; "))
	}
	return nil
}

func (r *runner) ensureNamespaceAbsent(ctx context.Context) error {
	var namespace corev1.Namespace
	err := r.client.Get(ctx, types.NamespacedName{Name: r.cfg.Namespace}, &namespace)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("check namespace %q: %w", r.cfg.Namespace, err)
	}
	return fmt.Errorf("namespace %q already exists; choose a new --namespace so the tool cannot touch unrelated resources", r.cfg.Namespace)
}

func (r *runner) checkProfile(ctx context.Context) error {
	var profile corev1.ConfigMap
	key := types.NamespacedName{Namespace: r.cfg.SystemNamespace, Name: r.cfg.ProfileName}
	if err := r.client.Get(ctx, key, &profile); err != nil {
		return fmt.Errorf("get ComputeDomain profile %s: %w", key, err)
	}
	raw, exists := profile.Data[constants.ProfileDataKey]
	if !exists {
		return fmt.Errorf("profile %s is missing data key %q", key, constants.ProfileDataKey)
	}
	var entries []struct {
		Name    string `json:"name"`
		Devices struct {
			Requests []resourceapi.DeviceRequest `json:"requests"`
		} `json:"devices"`
	}
	if err := yaml.UnmarshalStrict([]byte(raw), &entries); err != nil {
		return fmt.Errorf("parse profile %s: %w", key, err)
	}
	var selected *resourceapi.DeviceRequest
	for i := range entries {
		entry := &entries[i]
		if entry.Name == r.cfg.Driver {
			if len(entry.Devices.Requests) != 1 {
				return fmt.Errorf("driver %q profile must contain exactly one channel request for this E2E runner, got %d", r.cfg.Driver, len(entry.Devices.Requests))
			}
			request := &entry.Devices.Requests[0]
			if request.Exactly == nil || request.FirstAvailable != nil {
				return fmt.Errorf("driver %q profile request must use exactly", r.cfg.Driver)
			}
			if request.Exactly.AllocationMode != "" && request.Exactly.AllocationMode != resourceapi.DeviceAllocationModeExactCount {
				return fmt.Errorf("driver %q profile request must use ExactCount", r.cfg.Driver)
			}
			if request.Exactly.Count != 0 && request.Exactly.Count != 1 {
				return fmt.Errorf("driver %q profile request must allocate one abstract channel, got count %d", r.cfg.Driver, request.Exactly.Count)
			}
			selected = request
			break
		}
	}
	if selected == nil {
		return fmt.Errorf("driver %q is not registered in profile %s", r.cfg.Driver, key)
	}
	var deviceClass resourceapi.DeviceClass
	if err := r.client.Get(ctx, types.NamespacedName{Name: selected.Exactly.DeviceClassName}, &deviceClass); err != nil {
		return fmt.Errorf("get DeviceClass %q referenced by driver %q: %w", selected.Exactly.DeviceClassName, r.cfg.Driver, err)
	}
	return nil
}

func (r *runner) validateCasePrerequisites(topology *topology) error {
	for _, caseName := range r.cfg.Cases {
		switch caseName {
		case "single-clique":
			if _, err := topology.findClique(1, 2); err != nil {
				return fmt.Errorf("single-clique prerequisite: %w", err)
			}
		case "multi-clique":
			if len(topology.usableCliques(1, 1)) < 2 {
				return errors.New("multi-clique prerequisite: need two cliques with one free actual channel and claim slot each")
			}
		case "multiple-domains":
			if _, err := topology.findClique(r.cfg.MultiDomainCount, r.cfg.MultiDomainCount); err != nil {
				return fmt.Errorf("multiple-domains prerequisite: %w", err)
			}
		case "node-transition":
			if _, err := topology.findTransitionPlan(r.cfg.TransitionNode); err != nil {
				return err
			}
		case "stress":
			if _, err := topology.findClique(r.cfg.StressCount, r.cfg.StressCount); err != nil {
				return fmt.Errorf("stress prerequisite: %w", err)
			}
		}
	}
	return nil
}

func (t *topology) usableCliques(physicalChannels, claimSlots int) []*topologyClique {
	var cliques []*topologyClique
	for _, id := range t.cliqueIDs() {
		clique := t.Cliques[id]
		if clique.AvailableChannels >= physicalChannels && t.availableSlots(id) >= claimSlots {
			cliques = append(cliques, clique)
		}
	}
	return cliques
}

func (r *runner) createNamespace(ctx context.Context) error {
	namespace := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: r.cfg.Namespace,
			Labels: map[string]string{
				runLabel: r.cfg.RunID,
			},
		},
	}
	if err := r.client.Create(ctx, namespace); err != nil {
		// A transport timeout can hide a successful API write. Read the exact
		// object back and proceed only when its run identity proves ownership.
		var current corev1.Namespace
		getErr := r.client.Get(ctx, types.NamespacedName{Name: r.cfg.Namespace}, &current)
		if getErr != nil || current.Labels[runLabel] != r.cfg.RunID {
			return fmt.Errorf("create test namespace %q: %w", r.cfg.Namespace, err)
		}
		r.log("namespace create response was uncertain but read-back proves run ownership: %s", r.cfg.Namespace)
	}
	r.log("created isolated namespace %s", r.cfg.Namespace)
	return nil
}

// Test cases. The single-clique probe runs first when the full suite is used.

func (r *runner) runSingleClique(ctx context.Context) error {
	topology, err := r.discoverTopology(ctx)
	if err != nil {
		return err
	}
	clique, err := topology.findClique(1, 2)
	if err != nil {
		return err
	}
	placements, err := topology.planClaimPlacements(clique.ID, 2)
	if err != nil {
		return err
	}
	domain := domainPlan{
		Name: r.objectName("single", "domain", 0),
		Pods: []podPlan{
			{Name: r.objectName("single", "pod", 0), Node: placements[0]},
			{Name: r.objectName("single", "pod", 1), Node: placements[1]},
		},
	}
	if err := r.executeScenario(ctx, "single-clique", topology, []domainPlan{domain}); err != nil {
		return err
	}
	return r.finishSuccessfulCase(ctx, "single-clique")
}

func (r *runner) runMultiClique(ctx context.Context) error {
	topology, err := r.discoverTopology(ctx)
	if err != nil {
		return err
	}
	cliques := topology.usableCliques(1, 1)
	if len(cliques) < 2 {
		return errors.New("need two usable cliques")
	}
	placementsA, err := topology.planClaimPlacements(cliques[0].ID, 1)
	if err != nil {
		return err
	}
	placementsB, err := topology.planClaimPlacements(cliques[1].ID, 1)
	if err != nil {
		return err
	}
	domain := domainPlan{
		Name: r.objectName("multi", "domain", 0),
		Pods: []podPlan{
			{Name: r.objectName("multi", "pod", 0), Node: placementsA[0]},
			{Name: r.objectName("multi", "pod", 1), Node: placementsB[0]},
		},
	}
	if err := r.executeScenario(ctx, "multi-clique", topology, []domainPlan{domain}); err != nil {
		return err
	}
	return r.finishSuccessfulCase(ctx, "multi-clique")
}

func (r *runner) runMultipleDomains(ctx context.Context) error {
	return r.runDomainBatch(ctx, "multiple-domains", "many", r.cfg.MultiDomainCount)
}

func (r *runner) runStress(ctx context.Context) error {
	return r.runDomainBatch(ctx, "stress", "stress", r.cfg.StressCount)
}

func (r *runner) runDomainBatch(ctx context.Context, caseName, namePrefix string, count int) error {
	topology, err := r.discoverTopology(ctx)
	if err != nil {
		return err
	}
	clique, err := topology.findClique(count, count)
	if err != nil {
		return err
	}
	placements, err := topology.planClaimPlacements(clique.ID, count)
	if err != nil {
		return err
	}
	domains := make([]domainPlan, 0, count)
	for i := 0; i < count; i++ {
		domains = append(domains, domainPlan{
			Name: r.objectName(namePrefix, "domain", i),
			Pods: []podPlan{{Name: r.objectName(namePrefix, "pod", i), Node: placements[i]}},
		})
	}
	if err := r.executeScenario(ctx, caseName, topology, domains); err != nil {
		return err
	}
	return r.finishSuccessfulCase(ctx, caseName)
}

func (r *runner) executeScenario(ctx context.Context, caseName string, topology *topology, domains []domainPlan) error {
	for _, plan := range domains {
		if err := r.createComputeDomain(ctx, caseName, plan.Name); err != nil {
			return err
		}
	}
	if err := r.waitForDomainsAccepted(ctx, domains); err != nil {
		return err
	}
	for _, domain := range domains {
		for _, pod := range domain.Pods {
			if err := r.createPod(ctx, caseName, domain.Name, pod); err != nil {
				return err
			}
		}
	}
	if err := r.waitForWorkloads(ctx, topology, domains); err != nil {
		return err
	}
	return r.validateClusterChannelOwners(ctx, caseName)
}

// Kubernetes object construction and end-to-end oracles.

func (r *runner) createComputeDomain(ctx context.Context, caseName, name string) error {
	domain := &resourcev1alpha1.ComputeDomain{
		TypeMeta: metav1.TypeMeta{APIVersion: resourcev1alpha1.GroupVersion.String(), Kind: "ComputeDomain"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: r.cfg.Namespace,
			Labels:    r.testLabels(caseName),
		},
		Spec: resourcev1alpha1.ComputeDomainSpec{
			DriverName:                r.cfg.Driver,
			ResourceClaimTemplateName: name,
		},
	}
	if err := r.client.Create(ctx, domain); err != nil {
		return fmt.Errorf("create ComputeDomain %s/%s: %w", r.cfg.Namespace, name, err)
	}
	return nil
}

func (r *runner) createPod(ctx context.Context, caseName, domainName string, plan podPlan) error {
	zero := int64(0)
	allowPrivilegeEscalation := false
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      plan.Name,
			Namespace: r.cfg.Namespace,
			Labels:    r.testLabels(caseName),
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			TerminationGracePeriodSeconds: &zero,
			NodeSelector: map[string]string{
				corev1.LabelHostname: plan.Node.Hostname,
			},
			Tolerations: []corev1.Toleration{{Operator: corev1.TolerationOpExists}},
			Containers: []corev1.Container{{
				Name:            "workload",
				Image:           r.cfg.Image,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command:         []string{"/bin/sh", "-c", "trap 'exit 0' TERM INT; while :; do sleep 3600; done"},
				Resources: corev1.ResourceRequirements{
					Claims: []corev1.ResourceClaim{{Name: "channel"}},
				},
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: &allowPrivilegeEscalation,
					Capabilities: &corev1.Capabilities{
						Drop: []corev1.Capability{"ALL"},
					},
				},
			}},
			ResourceClaims: []corev1.PodResourceClaim{{
				Name:                      "channel",
				ResourceClaimTemplateName: ptr.To(domainName),
			}},
		},
	}
	if err := r.client.Create(ctx, pod); err != nil {
		return fmt.Errorf("create Pod %s/%s for Node %s: %w", r.cfg.Namespace, plan.Name, plan.Node.Name, err)
	}
	return nil
}

func (r *runner) waitForDomainsAccepted(ctx context.Context, domains []domainPlan) error {
	return r.waitForState(ctx, "ComputeDomains accepted and RCTs created", func(ctx context.Context) (bool, string, error) {
		accepted := 0
		for _, plan := range domains {
			var domain resourcev1alpha1.ComputeDomain
			key := types.NamespacedName{Namespace: r.cfg.Namespace, Name: plan.Name}
			if err := r.client.Get(ctx, key, &domain); err != nil {
				return false, fmt.Sprintf("accepted=%d/%d", accepted, len(domains)), err
			}
			condition := findCondition(domain.Status.Conditions, resourcev1alpha1.ConditionAccepted)
			if condition != nil && condition.Status == metav1.ConditionFalse {
				return false, "", terminalf("ComputeDomain %s rejected: reason=%s message=%s", plan.Name, condition.Reason, condition.Message)
			}
			if condition == nil || condition.Status != metav1.ConditionTrue ||
				condition.Reason != resourcev1alpha1.ReasonAccepted ||
				condition.ObservedGeneration != domain.Generation ||
				domain.Status.ObservedGeneration != domain.Generation {
				continue
			}
			var template resourceapi.ResourceClaimTemplate
			if err := r.client.Get(ctx, key, &template); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return false, fmt.Sprintf("accepted=%d/%d", accepted, len(domains)), err
			}
			if !metav1.IsControlledBy(&template, &domain) {
				return false, "", terminalf("ResourceClaimTemplate %s is not controlled by ComputeDomain UID %s", plan.Name, domain.UID)
			}
			if template.Labels[constants.ComputeDomainUIDLabel] != string(domain.UID) || template.Spec.Labels[constants.ComputeDomainUIDLabel] != string(domain.UID) {
				return false, "", terminalf("ResourceClaimTemplate %s is missing the ComputeDomain UID association", plan.Name)
			}
			accepted++
		}
		return accepted == len(domains), fmt.Sprintf("accepted=%d/%d", accepted, len(domains)), nil
	})
}

func (r *runner) waitForWorkloads(ctx context.Context, topology *topology, domains []domainPlan) error {
	totalPods := 0
	for _, domain := range domains {
		totalPods += len(domain.Pods)
	}
	return r.waitForState(ctx, "Pods running with bound channel claims", func(ctx context.Context) (bool, string, error) {
		readyPods := 0
		boundClaims := 0
		readyDomains := 0
		for _, domainPlan := range domains {
			var domain resourcev1alpha1.ComputeDomain
			if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: domainPlan.Name}, &domain); err != nil {
				return false, fmt.Sprintf("readyPods=%d/%d boundClaims=%d/%d", readyPods, totalPods, boundClaims, totalPods), err
			}
			for _, podPlan := range domainPlan.Pods {
				var pod corev1.Pod
				if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: podPlan.Name}, &pod); err != nil {
					return false, fmt.Sprintf("readyPods=%d/%d boundClaims=%d/%d", readyPods, totalPods, boundClaims, totalPods), err
				}
				if pod.Status.Phase == corev1.PodFailed {
					return false, "", terminalf("Pod %s failed: %s", pod.Name, pod.Status.Message)
				}
				if reason := terminalContainerReason(&pod); reason != "" {
					return false, "", terminalf("Pod %s cannot start: %s", pod.Name, reason)
				}
				if pod.Spec.NodeName != "" && pod.Spec.NodeName != podPlan.Node.Name {
					return false, "", terminalf("Pod %s scheduled to Node %s, expected %s", pod.Name, pod.Spec.NodeName, podPlan.Node.Name)
				}
				claimName := generatedClaimName(&pod, "channel")
				if claimName == "" {
					continue
				}
				var claim resourceapi.ResourceClaim
				if err := r.client.Get(ctx, types.NamespacedName{Namespace: r.cfg.Namespace, Name: claimName}, &claim); err != nil {
					if apierrors.IsNotFound(err) {
						continue
					}
					return false, fmt.Sprintf("readyPods=%d/%d boundClaims=%d/%d", readyPods, totalPods, boundClaims, totalPods), err
				}
				data, err := r.claimChannelData(&claim, podPlan.Node, topology)
				if err != nil {
					var terminal *terminalStateError
					if errors.As(err, &terminal) {
						return false, "", err
					}
					continue
				}
				binding, count := domainBinding(&domain, r.cfg.Driver, podPlan.Node.CliqueID)
				if binding == nil {
					continue
				}
				if count != 1 || data.ComputeDomainUID != domain.UID || data.ChannelID != binding.ChannelID {
					return false, "", terminalf("ResourceClaim %s channel data %+v disagrees with ComputeDomain %s binding", claim.Name, data, domain.Name)
				}
				boundClaims++
				if podReadyCondition(&pod) {
					readyPods++
				}
			}
			if err := validateDomainBindings(&domain, r.cfg.Driver, domainPlan); err != nil {
				var terminal *terminalStateError
				if errors.As(err, &terminal) {
					return false, "", err
				}
				continue
			}
			readyDomains++
		}
		done := readyPods == totalPods && boundClaims == totalPods && readyDomains == len(domains)
		return done, fmt.Sprintf("readyPods=%d/%d boundClaims=%d/%d readyDomains=%d/%d", readyPods, totalPods, boundClaims, totalPods, readyDomains, len(domains)), nil
	})
}

func validateDomainBindings(domain *resourcev1alpha1.ComputeDomain, driver string, plan domainPlan) error {
	expectedCliques := make(map[string]struct{})
	for _, pod := range plan.Pods {
		expectedCliques[pod.Node.CliqueID] = struct{}{}
	}
	actualCliques := make(map[string]struct{})
	for _, binding := range domain.Status.Bindings {
		if binding.DriverName == driver {
			actualCliques[binding.CliqueID] = struct{}{}
		}
	}
	if len(actualCliques) > len(expectedCliques) {
		return terminalf("ComputeDomain %s has %d bindings for driver %s, expected %d", domain.Name, len(actualCliques), driver, len(expectedCliques))
	}
	if len(actualCliques) < len(expectedCliques) {
		return errors.New("expected ComputeDomain bindings are pending")
	}
	for cliqueID := range expectedCliques {
		if _, exists := actualCliques[cliqueID]; !exists {
			return errors.New("expected ComputeDomain binding is pending")
		}
	}
	return nil
}

func (r *runner) claimChannelData(claim *resourceapi.ResourceClaim, expectedNode *topologyNode, topology *topology) (*computedomain.ChannelData, error) {
	if claim.Status.Allocation == nil {
		return nil, errors.New("claim allocation pending")
	}
	results := claim.Status.Allocation.Devices.Results
	if len(results) != 1 {
		return nil, terminalf("ResourceClaim %s has %d allocations, expected one", claim.Name, len(results))
	}
	a := results[0]
	if a.Driver != r.cfg.Driver || a.Device != constants.ChannelDeviceName || a.ShareID == nil || *a.ShareID == "" {
		return nil, terminalf("ResourceClaim %s has an invalid channel allocation for driver %s", claim.Name, r.cfg.Driver)
	}
	if nodeName := topology.PoolNode[a.Pool]; nodeName != expectedNode.Name {
		return nil, terminalf("ResourceClaim %s allocation pool %s belongs to Node %q, expected %q", claim.Name, a.Pool, nodeName, expectedNode.Name)
	}
	var status *resourceapi.AllocatedDeviceStatus
	for i := range claim.Status.Devices {
		d := &claim.Status.Devices[i]
		if d.Driver != a.Driver || d.Pool != a.Pool || d.Device != a.Device || d.ShareID == nil || *d.ShareID != string(*a.ShareID) {
			continue
		}
		if status != nil {
			return nil, terminalf("ResourceClaim %s has duplicate status for share %s", claim.Name, *a.ShareID)
		}
		status = d
	}
	if status == nil {
		return nil, errors.New("allocated device status pending")
	}
	if conditionTrue(status.Conditions, constants.ChannelBindingFailedCondition) {
		condition := findCondition(status.Conditions, constants.ChannelBindingFailedCondition)
		return nil, terminalf("ResourceClaim %s channel binding failed: reason=%s message=%s", claim.Name, condition.Reason, condition.Message)
	}
	if !conditionTrue(status.Conditions, constants.ChannelBoundCondition) {
		return nil, errors.New("channel-bound condition pending")
	}
	if status.Data == nil {
		return nil, terminalf("ResourceClaim %s lacks data for bound share %s", claim.Name, *a.ShareID)
	}
	var data computedomain.ChannelData
	if err := json.Unmarshal(status.Data.Raw, &data); err != nil {
		return nil, terminalf("ResourceClaim %s has malformed channel data: %v", claim.Name, err)
	}
	if data.ChannelID == "" || data.ComputeDomainUID == "" || string(data.ComputeDomainUID) != claim.Labels[constants.ComputeDomainUIDLabel] {
		return nil, terminalf("ResourceClaim %s has invalid channel data for bound share %s", claim.Name, *a.ShareID)
	}
	return &data, nil
}

func (r *runner) validateClusterChannelOwners(ctx context.Context, caseName string) error {
	var domains resourcev1alpha1.ComputeDomainList
	if err := r.client.List(ctx, &domains); err != nil {
		return fmt.Errorf("list cluster ComputeDomains after case %s: %w", caseName, err)
	}
	return validateChannelOwners(domains.Items, r.cfg.Driver)
}

type channelOwner struct {
	UID       types.UID
	Namespace string
	Name      string
}

func validateChannelOwners(domains []resourcev1alpha1.ComputeDomain, driver string) error {
	owners := make(map[string]channelOwner)
	for i := range domains {
		domain := &domains[i]
		for _, binding := range domain.Status.Bindings {
			// Different drivers have independent channel spaces. They must not
			// make this driver's acceptance fail merely because their clique and
			// channel identifiers happen to match.
			if binding.DriverName != driver {
				continue
			}
			channel, err := strconv.Atoi(binding.ChannelID)
			if err != nil || channel <= 0 || strconv.Itoa(channel) != binding.ChannelID {
				return fmt.Errorf("ComputeDomain %s has non-canonical channel ID %q", domain.Name, binding.ChannelID)
			}
			key := binding.DriverName + "\x00" + binding.CliqueID + "\x00" + binding.ChannelID
			owner := channelOwner{UID: domain.UID, Namespace: domain.Namespace, Name: domain.Name}
			if previous, exists := owners[key]; exists && !sameChannelOwner(previous, owner) {
				return fmt.Errorf("ComputeDomains %s/%s and %s/%s conflict on channel (%s,%s,%s)",
					previous.Namespace, previous.Name, owner.Namespace, owner.Name,
					binding.DriverName, binding.CliqueID, binding.ChannelID)
			}
			owners[key] = owner
		}
	}
	return nil
}

func sameChannelOwner(left, right channelOwner) bool {
	if left.UID != "" || right.UID != "" {
		return left.UID != "" && left.UID == right.UID
	}
	return left.Namespace == right.Namespace && left.Name == right.Name
}

func (r *runner) patchNode(ctx context.Context, nodeName string, mutate func(*corev1.Node)) error {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		var current corev1.Node
		if err := r.client.Get(ctx, types.NamespacedName{Name: nodeName}, &current); err != nil {
			return err
		}
		base := current.DeepCopy()
		mutate(&current)
		if err := r.client.Patch(ctx, &current, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
			lastErr = err
			if !apierrors.IsConflict(err) {
				return err
			}
			continue
		}
		return nil
	}
	return fmt.Errorf("conflict after five attempts: %w", lastErr)
}

// Bounded waiting and resource cleanup.

func (r *runner) waitForState(ctx context.Context, description string, check func(context.Context) (bool, string, error)) error {
	waitCtx, cancel := context.WithTimeout(ctx, r.cfg.CaseTimeout)
	defer cancel()
	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	progressTicker := time.NewTicker(15 * time.Second)
	defer progressTicker.Stop()

	consecutiveErrors := 0
	lastProgress := "not observed"
	for {
		done, progress, err := check(waitCtx)
		if progress != "" {
			lastProgress = progress
		}
		if err == nil {
			consecutiveErrors = 0
			if done {
				r.log("wait complete: %s (%s)", description, lastProgress)
				return nil
			}
		} else {
			var terminal *terminalStateError
			if errors.As(err, &terminal) {
				return err
			}
			consecutiveErrors++
			if consecutiveErrors > 2 {
				return fmt.Errorf("%s: API observation failed after two retries: %w", description, err)
			}
		}

		select {
		case <-waitCtx.Done():
			return fmt.Errorf("%s timed out after %s; final progress: %s", description, r.cfg.CaseTimeout, lastProgress)
		case <-progressTicker.C:
			r.log("waiting: %s (%s)", description, lastProgress)
		case <-ticker.C:
		}
	}
}

func (r *runner) finishSuccessfulCase(ctx context.Context, caseName string) error {
	// Snapshot authoritative live state before cleanup removes Pods, claims,
	// ComputeDomains, and generated ResourceClaimTemplates.
	if err := r.captureSuccessfulCase(ctx, caseName); err != nil {
		return fmt.Errorf("capture successful case %s evidence: %w", caseName, err)
	}
	if r.cfg.Cleanup == cleanupNever {
		r.log("case %s resources retained by --cleanup=never", caseName)
		return nil
	}
	return r.cleanupCase(ctx, caseName)
}

func (r *runner) cleanupCase(ctx context.Context, caseName string) error {
	selector := client.MatchingLabels(r.testLabels(caseName))
	var deployments appsv1.DeploymentList
	if err := r.client.List(ctx, &deployments, client.InNamespace(r.cfg.Namespace), selector); err != nil {
		return fmt.Errorf("list Deployments for cleanup: %w", err)
	}
	foreground := metav1.DeletePropagationForeground
	for i := range deployments.Items {
		if err := r.client.Delete(ctx, &deployments.Items[i], &client.DeleteOptions{PropagationPolicy: &foreground}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete Deployment %s: %w", deployments.Items[i].Name, err)
		}
	}
	var pods corev1.PodList
	if err := r.client.List(ctx, &pods, client.InNamespace(r.cfg.Namespace), selector); err != nil {
		return fmt.Errorf("list Pods for cleanup: %w", err)
	}
	zero := int64(0)
	for i := range pods.Items {
		if err := r.client.Delete(ctx, &pods.Items[i], &client.DeleteOptions{GracePeriodSeconds: &zero}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete Pod %s: %w", pods.Items[i].Name, err)
		}
	}
	if err := r.waitForState(ctx, "case Deployments, Pods, and generated ResourceClaims deleted", func(ctx context.Context) (bool, string, error) {
		var remainingDeployments appsv1.DeploymentList
		if err := r.client.List(ctx, &remainingDeployments, client.InNamespace(r.cfg.Namespace), selector); err != nil {
			return false, "", err
		}
		var remainingPods corev1.PodList
		if err := r.client.List(ctx, &remainingPods, client.InNamespace(r.cfg.Namespace), selector); err != nil {
			return false, "", err
		}
		var claims resourceapi.ResourceClaimList
		if err := r.client.List(ctx, &claims, client.InNamespace(r.cfg.Namespace)); err != nil {
			return false, "", err
		}
		return len(remainingDeployments.Items) == 0 && len(remainingPods.Items) == 0 && len(claims.Items) == 0,
			fmt.Sprintf("deployments=%d pods=%d claims=%d", len(remainingDeployments.Items), len(remainingPods.Items), len(claims.Items)), nil
	}); err != nil {
		return err
	}

	var domains resourcev1alpha1.ComputeDomainList
	if err := r.client.List(ctx, &domains, client.InNamespace(r.cfg.Namespace), selector); err != nil {
		return fmt.Errorf("list ComputeDomains for cleanup: %w", err)
	}
	for i := range domains.Items {
		if err := r.client.Delete(ctx, &domains.Items[i]); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete ComputeDomain %s: %w", domains.Items[i].Name, err)
		}
	}
	if err := r.waitForState(ctx, "case ComputeDomains and ResourceClaimTemplates deleted", func(ctx context.Context) (bool, string, error) {
		var remainingDomains resourcev1alpha1.ComputeDomainList
		if err := r.client.List(ctx, &remainingDomains, client.InNamespace(r.cfg.Namespace), selector); err != nil {
			return false, "", err
		}
		var templates resourceapi.ResourceClaimTemplateList
		if err := r.client.List(ctx, &templates, client.InNamespace(r.cfg.Namespace)); err != nil {
			return false, "", err
		}
		return len(remainingDomains.Items) == 0 && len(templates.Items) == 0, fmt.Sprintf("domains=%d templates=%d", len(remainingDomains.Items), len(templates.Items)), nil
	}); err != nil {
		return err
	}
	return nil
}

func (r *runner) deleteNamespace(ctx context.Context) error {
	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: r.cfg.Namespace}}
	if err := r.client.Delete(ctx, namespace); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete namespace %s: %w", r.cfg.Namespace, err)
	}
	return r.waitForState(ctx, "test namespace deleted", func(ctx context.Context) (bool, string, error) {
		var current corev1.Namespace
		err := r.client.Get(ctx, types.NamespacedName{Name: r.cfg.Namespace}, &current)
		if apierrors.IsNotFound(err) {
			return true, "deleted", nil
		}
		return false, "terminating", err
	})
}

func (r *runner) testLabels(caseName string) map[string]string {
	return map[string]string{runLabel: r.cfg.RunID, caseLabel: caseName}
}

func (r *runner) objectName(prefix, kind string, index int) string {
	name := fmt.Sprintf("e2e-%s-%s-%s-%02d", r.cfg.RunID, prefix, kind, index)
	if len(name) <= validation.DNS1123SubdomainMaxLength {
		return name
	}
	return name[:validation.DNS1123SubdomainMaxLength]
}

func (r *runner) log(format string, args ...any) {
	fmt.Printf("%s %s\n", time.Now().Format(time.RFC3339), fmt.Sprintf(format, args...))
}

func (r *runner) logTopology(topology *topology) {
	for _, id := range topology.cliqueIDs() {
		clique := topology.Cliques[id]
		r.log("topology: clique=%s capacity=%d occupiedChannels=%d freeChannels=%d selectableClaimSlots=%d nodes=%d",
			id, clique.Capacity, clique.UsedChannels, clique.AvailableChannels, topology.availableSlots(id), len(clique.Nodes))
	}
}

func generatedClaimName(pod *corev1.Pod, claimName string) string {
	for _, status := range pod.Status.ResourceClaimStatuses {
		if status.Name == claimName && status.ResourceClaimName != nil {
			return *status.ResourceClaimName
		}
	}
	return ""
}

func podReadyCondition(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func terminalContainerReason(pod *corev1.Pod) string {
	terminalReasons := map[string]struct{}{
		"CreateContainerConfigError": {},
		"CreateContainerError":       {},
		"ErrImagePull":               {},
		"ImagePullBackOff":           {},
		"InvalidImageName":           {},
		"RunContainerError":          {},
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Waiting == nil {
			continue
		}
		if _, terminal := terminalReasons[status.State.Waiting.Reason]; terminal {
			return status.State.Waiting.Reason + ": " + status.State.Waiting.Message
		}
	}
	return ""
}

func domainBinding(
	domain *resourcev1alpha1.ComputeDomain,
	driver, cliqueID string,
) (*resourcev1alpha1.ComputeDomainBinding, int) {
	var found *resourcev1alpha1.ComputeDomainBinding
	count := 0
	for i := range domain.Status.Bindings {
		binding := &domain.Status.Bindings[i]
		if binding.DriverName != driver || binding.CliqueID != cliqueID {
			continue
		}
		count++
		found = binding
	}
	return found, count
}

func findCondition(conditions []metav1.Condition, conditionType string) *metav1.Condition {
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return &conditions[i]
		}
	}
	return nil
}

func kubernetesMinor(value string) (int, error) {
	digits := strings.TrimLeftFunc(value, func(r rune) bool { return r < '0' || r > '9' })
	end := 0
	for end < len(digits) && digits[end] >= '0' && digits[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0, fmt.Errorf("minor version %q has no number", value)
	}
	return strconv.Atoi(digits[:end])
}

func valueOr(values []string, fallback string) string {
	if len(values) == 0 {
		return fallback
	}
	copyValues := append([]string(nil), values...)
	sort.Strings(copyValues)
	return strings.Join(copyValues, ",")
}
