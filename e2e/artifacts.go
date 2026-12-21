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
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

type runReport struct {
	RunID                  string        `json:"runID"`
	Context                string        `json:"context"`
	Server                 string        `json:"server"`
	Kubeconfig             string        `json:"kubeconfig"`
	Namespace              string        `json:"namespace"`
	SystemNamespace        string        `json:"systemNamespace"`
	Driver                 string        `json:"driver"`
	CliqueLabel            string        `json:"cliqueLabel"`
	SelectedNodes          []string      `json:"selectedNodes,omitempty"`
	Cases                  []string      `json:"cases"`
	Cleanup                cleanupPolicy `json:"cleanup"`
	AllowNodeMutation      bool          `json:"allowNodeMutation"`
	TransitionNode         string        `json:"transitionNode,omitempty"`
	TransitionSourceClique string        `json:"transitionSourceClique,omitempty"`
	TransitionTargetClique string        `json:"transitionTargetClique,omitempty"`
	TransitionSourceNodes  []string      `json:"transitionSourceNodes,omitempty"`
	TransitionTargetNodes  []string      `json:"transitionTargetNodes,omitempty"`
	SourceRevision         string        `json:"sourceRevision,omitempty"`
	StartedAt              time.Time     `json:"startedAt"`
	FinishedAt             time.Time     `json:"finishedAt"`
	Result                 string        `json:"result"`
	Error                  string        `json:"error,omitempty"`
	CaseResults            []caseResult  `json:"caseResults"`
}

type evidenceSnapshot struct {
	Result     string    `json:"result"`
	Case       string    `json:"case,omitempty"`
	Reason     string    `json:"reason"`
	StartedAt  time.Time `json:"startedAt"`
	FinishedAt time.Time `json:"finishedAt"`
	Complete   bool      `json:"complete"`
	Errors     []string  `json:"errors,omitempty"`
}

func (r *runner) captureEvidence(ctx context.Context, reason string) error {
	r.log("capturing failure evidence in %s", r.cfg.ArtifactsDir)
	return r.captureSnapshot(ctx, r.cfg.ArtifactsDir, "FAIL", "", reason)
}

func (r *runner) captureSuccessfulCase(ctx context.Context, caseName string) error {
	dir := filepath.Join(r.cfg.ArtifactsDir, "successful-cases", safeFilename(caseName))
	r.log("capturing successful case %s evidence in %s", caseName, dir)
	return r.captureSnapshot(ctx, dir, "PASS", caseName, "all case oracles passed before cleanup")
}

func (r *runner) captureSnapshot(ctx context.Context, artifactDir, result, caseName, reason string) error {
	started := time.Now()
	if err := os.MkdirAll(artifactDir, 0o750); err != nil {
		return err
	}

	var captureErrors []string
	if result == "FAIL" {
		if err := os.WriteFile(filepath.Join(artifactDir, "failure.txt"), []byte(reason+"\n"), 0o640); err != nil {
			captureErrors = append(captureErrors, fmt.Sprintf("failure.txt: %v", err))
		}
	}
	capture := func(name string, object any, list func() error) {
		if err := list(); err != nil {
			captureErrors = append(captureErrors, fmt.Sprintf("%s: %v", name, err))
			return
		}
		if err := writeYAML(artifactDir, name, object); err != nil {
			captureErrors = append(captureErrors, fmt.Sprintf("%s: %v", name, err))
		}
	}

	var namespace corev1.Namespace
	capture("namespace.yaml", &namespace, func() error {
		return r.client.Get(ctx, client.ObjectKey{Name: r.cfg.Namespace}, &namespace)
	})
	var domains resourcev1alpha1.ComputeDomainList
	capture("compute-domains.yaml", &domains, func() error {
		return r.client.List(ctx, &domains, client.InNamespace(r.cfg.Namespace))
	})
	var templates resourceapi.ResourceClaimTemplateList
	capture("resource-claim-templates.yaml", &templates, func() error {
		return r.client.List(ctx, &templates, client.InNamespace(r.cfg.Namespace))
	})
	var claims resourceapi.ResourceClaimList
	capture("resource-claims.yaml", &claims, func() error {
		return r.client.List(ctx, &claims, client.InNamespace(r.cfg.Namespace))
	})
	var pods corev1.PodList
	capture("pods.yaml", &pods, func() error {
		return r.client.List(ctx, &pods, client.InNamespace(r.cfg.Namespace))
	})
	var deployments appsv1.DeploymentList
	capture("deployments.yaml", &deployments, func() error {
		return r.client.List(ctx, &deployments, client.InNamespace(r.cfg.Namespace))
	})
	var replicaSets appsv1.ReplicaSetList
	capture("replica-sets.yaml", &replicaSets, func() error {
		return r.client.List(ctx, &replicaSets, client.InNamespace(r.cfg.Namespace))
	})
	var events corev1.EventList
	capture("events.yaml", &events, func() error {
		return r.client.List(ctx, &events, client.InNamespace(r.cfg.Namespace))
	})

	var slices resourceapi.ResourceSliceList
	capture("resource-slices.yaml", &slices, func() error {
		if err := r.client.List(ctx, &slices, client.MatchingFields{resourceapi.ResourceSliceSelectorDriver: r.cfg.Driver}); err == nil {
			return nil
		}
		if err := r.client.List(ctx, &slices); err != nil {
			return err
		}
		filtered := slices.Items[:0]
		for i := range slices.Items {
			if slices.Items[i].Spec.Driver == r.cfg.Driver {
				filtered = append(filtered, slices.Items[i])
			}
		}
		slices.Items = filtered
		return nil
	})
	nodeNames := make(map[string]struct{})
	for _, name := range r.cfg.NodeNames {
		nodeNames[name] = struct{}{}
	}
	for i := range slices.Items {
		nodeNames[slices.Items[i].Spec.Pool.Name] = struct{}{}
	}
	var nodes corev1.NodeList
	for name := range nodeNames {
		var node corev1.Node
		if err := r.client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			captureErrors = append(captureErrors, fmt.Sprintf("Node %s: %v", name, err))
			continue
		}
		nodes.Items = append(nodes.Items, node)
	}
	sort.Slice(nodes.Items, func(i, j int) bool { return nodes.Items[i].Name < nodes.Items[j].Name })
	if err := writeYAML(artifactDir, "nodes.yaml", &nodes); err != nil {
		captureErrors = append(captureErrors, fmt.Sprintf("nodes.yaml: %v", err))
	}

	var systemPods corev1.PodList
	for _, component := range []string{"controller", "kubelet-plugin"} {
		var componentPods corev1.PodList
		if err := r.client.List(ctx, &componentPods, client.InNamespace(r.cfg.SystemNamespace), client.MatchingLabels{"app.kubernetes.io/component": component}); err != nil {
			captureErrors = append(captureErrors, fmt.Sprintf("list %s Pods: %v", component, err))
			continue
		}
		if len(componentPods.Items) == 0 {
			captureErrors = append(captureErrors, fmt.Sprintf("no %s Pods found in namespace %s", component, r.cfg.SystemNamespace))
			continue
		}
		systemPods.Items = append(systemPods.Items, componentPods.Items...)
	}
	sort.Slice(systemPods.Items, func(i, j int) bool {
		if systemPods.Items[i].Namespace != systemPods.Items[j].Namespace {
			return systemPods.Items[i].Namespace < systemPods.Items[j].Namespace
		}
		return systemPods.Items[i].Name < systemPods.Items[j].Name
	})
	if err := writeYAML(artifactDir, "system-pods.yaml", &systemPods); err != nil {
		captureErrors = append(captureErrors, fmt.Sprintf("system-pods.yaml: %v", err))
	}
	if err := r.captureLogs(ctx, artifactDir, systemPods.Items); err != nil {
		captureErrors = append(captureErrors, err.Error())
	}

	snapshot := evidenceSnapshot{
		Result:     result,
		Case:       caseName,
		Reason:     reason,
		StartedAt:  started,
		FinishedAt: time.Now(),
		Complete:   len(captureErrors) == 0,
		Errors:     append([]string(nil), captureErrors...),
	}
	if err := writeJSON(artifactDir, "snapshot.json", &snapshot); err != nil {
		captureErrors = append(captureErrors, fmt.Sprintf("snapshot.json: %v", err))
	}
	if len(captureErrors) != 0 {
		contents := strings.Join(captureErrors, "\n") + "\n"
		_ = os.WriteFile(filepath.Join(artifactDir, "capture-errors.txt"), []byte(contents), 0o640)
		return fmt.Errorf("some evidence could not be captured: %s", strings.Join(captureErrors, "; "))
	}
	return nil
}

func (r *runner) captureLogs(ctx context.Context, artifactDir string, pods []corev1.Pod) error {
	sinceSeconds := int64(600)
	tailLines := int64(500)
	var failures []string
	for _, pod := range pods {
		for _, container := range pod.Spec.Containers {
			raw, err := r.getPodLogs(ctx, pod.Namespace, pod.Name, &corev1.PodLogOptions{
				Container:    container.Name,
				SinceSeconds: &sinceSeconds,
				TailLines:    &tailLines,
			})
			if err != nil {
				failures = append(failures, fmt.Sprintf("logs %s/%s[%s]: %v", pod.Namespace, pod.Name, container.Name, err))
				continue
			}
			name := fmt.Sprintf("log-%s-%s-%s.txt", safeFilename(pod.Namespace), safeFilename(pod.Name), safeFilename(container.Name))
			if err := os.WriteFile(filepath.Join(artifactDir, name), raw, 0o640); err != nil {
				failures = append(failures, fmt.Sprintf("write %s: %v", name, err))
			}
		}
	}
	if len(failures) != 0 {
		return fmt.Errorf("capture logs: %s", strings.Join(failures, "; "))
	}
	return nil
}

func (r *runner) getPodLogs(ctx context.Context, namespace, name string, options *corev1.PodLogOptions) ([]byte, error) {
	if r.readPodLog != nil {
		return r.readPodLog(ctx, namespace, name, options)
	}
	return r.clientset.CoreV1().Pods(namespace).GetLogs(name, options).DoRaw(ctx)
}

func writeYAML(artifactDir, name string, object any) error {
	raw, err := yaml.Marshal(object)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(artifactDir, name), raw, 0o640)
}

func writeJSON(artifactDir, name string, object any) error {
	raw, err := json.MarshalIndent(object, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(artifactDir, name), append(raw, '\n'), 0o640)
}

func (r *runner) writeReport(started time.Time, runErr error) error {
	report := runReport{
		RunID:                  r.cfg.RunID,
		Context:                r.context,
		Server:                 r.server,
		Kubeconfig:             r.cfg.Kubeconfig,
		Namespace:              r.cfg.Namespace,
		SystemNamespace:        r.cfg.SystemNamespace,
		Driver:                 r.cfg.Driver,
		CliqueLabel:            r.cfg.CliqueLabel,
		SelectedNodes:          append([]string(nil), r.cfg.NodeNames...),
		Cases:                  append([]string(nil), r.cfg.Cases...),
		Cleanup:                r.cfg.Cleanup,
		AllowNodeMutation:      r.cfg.AllowNodeMutation,
		TransitionNode:         r.cfg.TransitionNode,
		TransitionSourceClique: r.transitionSourceClique,
		TransitionTargetClique: r.transitionTargetClique,
		TransitionSourceNodes:  append([]string(nil), r.transitionSourceNodeNames...),
		TransitionTargetNodes:  append([]string(nil), r.transitionTargetNodeNames...),
		SourceRevision:         sourceRevision(),
		StartedAt:              started,
		FinishedAt:             time.Now(),
		Result:                 "PASS",
		CaseResults:            append([]caseResult(nil), r.results...),
	}
	if runErr != nil {
		report.Result = "FAIL"
		report.Error = runErr.Error()
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(r.cfg.ArtifactsDir, "report.json"), append(raw, '\n'), 0o640); err != nil {
		return err
	}

	var markdown strings.Builder
	fmt.Fprintf(&markdown, "# ComputeDomain E2E report\n\n")
	fmt.Fprintf(&markdown, "- Result: `%s`\n", report.Result)
	fmt.Fprintf(&markdown, "- Target: context `%s`, server `%s`\n", report.Context, report.Server)
	fmt.Fprintf(&markdown, "- Namespace: `%s`\n", report.Namespace)
	fmt.Fprintf(&markdown, "- Driver: `%s`\n", report.Driver)
	if report.TransitionNode != "" {
		fmt.Fprintf(&markdown, "- Node transition: source clique `%s` on `%s`; target clique `%s` on `%s`; removed/rejoined Node `%s`\n",
			report.TransitionSourceClique,
			strings.Join(report.TransitionSourceNodes, ","),
			report.TransitionTargetClique,
			strings.Join(report.TransitionTargetNodes, ","),
			report.TransitionNode,
		)
	}
	fmt.Fprintf(&markdown, "- Source revision: `%s`\n", valueOrString(report.SourceRevision, "unknown"))
	fmt.Fprintf(&markdown, "- Started: `%s`\n", report.StartedAt.Format(time.RFC3339))
	fmt.Fprintf(&markdown, "- Finished: `%s`\n\n", report.FinishedAt.Format(time.RFC3339))
	fmt.Fprintf(&markdown, "| Case | Result | Duration | Message |\n")
	fmt.Fprintf(&markdown, "| --- | --- | ---: | --- |\n")
	for _, result := range report.CaseResults {
		message := strings.ReplaceAll(result.Message, "|", "\\|")
		fmt.Fprintf(&markdown, "| %s | %s | %s | %s |\n", result.Name, result.Status, result.Duration.Round(time.Second), message)
	}
	if report.Error != "" {
		fmt.Fprintf(&markdown, "\nFailure: `%s`\n", strings.ReplaceAll(report.Error, "`", "'"))
	}
	return os.WriteFile(filepath.Join(r.cfg.ArtifactsDir, "report.md"), []byte(markdown.String()), 0o640)
}

func sourceRevision() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return ""
	}
	var revision string
	modified := false
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			revision = setting.Value
		case "vcs.modified":
			modified = setting.Value == "true"
		}
	}
	if modified && revision != "" {
		return revision + "-dirty"
	}
	return revision
}

func safeFilename(value string) string {
	value = strings.ReplaceAll(value, "/", "_")
	value = strings.ReplaceAll(value, "..", "_")
	return value
}

func valueOrString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
