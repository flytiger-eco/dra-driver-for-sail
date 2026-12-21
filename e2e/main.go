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
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

const (
	defaultDriver      = constants.PPUDriverName
	defaultCliqueLabel = constants.DefaultCliqueLabel
	defaultImage       = "docker.io/library/ubuntu:24.04"
)

var allCases = []string{
	"single-clique",
	"multi-clique",
	"multiple-domains",
	"stress",
	"node-transition",
}

type cleanupPolicy string

const (
	cleanupOnSuccess cleanupPolicy = "success"
	cleanupAlways    cleanupPolicy = "always"
	cleanupNever     cleanupPolicy = "never"
)

type config struct {
	Kubeconfig        string
	Context           string
	Server            string
	Namespace         string
	SystemNamespace   string
	ProfileName       string
	Driver            string
	CliqueLabel       string
	NodeNames         []string
	Cases             []string
	MultiDomainCount  int
	StressCount       int
	Image             string
	CaseTimeout       time.Duration
	OverallTimeout    time.Duration
	PollInterval      time.Duration
	ArtifactsDir      string
	Cleanup           cleanupPolicy
	AllowNodeMutation bool
	TransitionNode    string
	RunID             string
}

func main() {
	cfg, err := parseFlags()
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration error: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, cfg.OverallTimeout)
	defer cancel()

	runner, err := newRunner(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "initialize e2e runner: %v\n", err)
		os.Exit(1)
	}
	if err := runner.Run(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "e2e failed: %v\n", err)
		os.Exit(1)
	}
}

func parseFlags() (config, error) {
	var (
		cfg      config
		nodesCSV string
		casesCSV string
		cleanup  string
	)
	flag.StringVar(&cfg.Kubeconfig, "kubeconfig", "", "Path to the kubeconfig for the test cluster (required).")
	flag.StringVar(&cfg.Context, "context", "", "Optional kubeconfig context override.")
	flag.StringVar(&cfg.Server, "server", "", "Optional HTTPS Kubernetes API server override.")
	flag.StringVar(&cfg.Namespace, "namespace", "", "New namespace to create for this run. Defaults to compute-domain-e2e-<run-id>.")
	flag.StringVar(&cfg.SystemNamespace, "system-namespace", "compute-domain-system", "Namespace containing the controller profile and driver Pods.")
	flag.StringVar(&cfg.ProfileName, "profile-name", "compute-domain-profile", "ComputeDomain profile ConfigMap name.")
	flag.StringVar(&cfg.Driver, "driver", defaultDriver, "DRA driver to test.")
	flag.StringVar(&cfg.CliqueLabel, "clique-label", defaultCliqueLabel, "Node label used as the stable clique identity.")
	flag.StringVar(&nodesCSV, "nodes", "", "Optional comma-separated allowlist of test Node names.")
	flag.StringVar(&casesCSV, "cases", strings.Join(allCases, ","), "Comma-separated cases to run.")
	flag.IntVar(&cfg.MultiDomainCount, "multi-domain-count", 4, "Number of ComputeDomains in the multiple-domains case.")
	flag.IntVar(&cfg.StressCount, "stress-count", 20, "Number of ComputeDomains in the stress case.")
	flag.StringVar(&cfg.Image, "image", defaultImage, "Long-running workload image used by test Pods.")
	flag.DurationVar(&cfg.CaseTimeout, "case-timeout", 10*time.Minute, "Deadline for each test case or cleanup stage.")
	flag.DurationVar(&cfg.OverallTimeout, "overall-timeout", 60*time.Minute, "Deadline for the complete run.")
	flag.DurationVar(&cfg.PollInterval, "poll-interval", 2*time.Second, "Interval for state-transition checks.")
	flag.StringVar(&cfg.ArtifactsDir, "artifacts-dir", "e2e-artifacts", "Directory for reports and failure evidence.")
	flag.StringVar(&cleanup, "cleanup", string(cleanupOnSuccess), "Cleanup policy: success, always, or never.")
	flag.BoolVar(&cfg.AllowNodeMutation, "allow-node-mutation", false, "Allow node-transition to temporarily cordon its selected test Nodes during deterministic initial placement.")
	flag.StringVar(&cfg.TransitionNode, "node-transition-node", "", "Node hosting workloads for channels 25-32 to remove externally and later rejoin; empty selects the fourth Node of a qualifying clique.")
	flag.Parse()

	cfg.Kubeconfig = strings.TrimSpace(cfg.Kubeconfig)
	cfg.TransitionNode = strings.TrimSpace(cfg.TransitionNode)
	if cfg.Kubeconfig == "" {
		return config{}, errors.New("--kubeconfig is required")
	}
	absKubeconfig, err := filepath.Abs(cfg.Kubeconfig)
	if err != nil {
		return config{}, fmt.Errorf("resolve kubeconfig path: %w", err)
	}
	if info, err := os.Stat(absKubeconfig); err != nil {
		return config{}, fmt.Errorf("read kubeconfig %q: %w", absKubeconfig, err)
	} else if info.IsDir() {
		return config{}, fmt.Errorf("kubeconfig %q is a directory", absKubeconfig)
	}
	cfg.Kubeconfig = absKubeconfig
	cfg.Server, err = normalizeServerOverride(cfg.Server)
	if err != nil {
		return config{}, err
	}

	cfg.NodeNames = splitCSV(nodesCSV)
	cfg.Cases = splitCSV(casesCSV)
	if len(cfg.Cases) == 0 {
		return config{}, errors.New("--cases must select at least one case")
	}
	validCases := make(map[string]struct{}, len(allCases))
	for _, name := range allCases {
		validCases[name] = struct{}{}
	}
	for _, name := range cfg.Cases {
		if _, exists := validCases[name]; !exists {
			return config{}, fmt.Errorf("unknown case %q; valid cases: %s", name, strings.Join(allCases, ","))
		}
	}
	requestedCases := make(map[string]struct{}, len(cfg.Cases))
	for _, name := range cfg.Cases {
		requestedCases[name] = struct{}{}
	}
	cfg.Cases = cfg.Cases[:0]
	for _, name := range allCases {
		if _, selected := requestedCases[name]; selected {
			cfg.Cases = append(cfg.Cases, name)
		}
	}
	if contains(cfg.Cases, "node-transition") && !cfg.AllowNodeMutation {
		return config{}, errors.New("node-transition mutates a shared Node; pass --allow-node-mutation or exclude that case")
	}
	if cfg.MultiDomainCount < 2 {
		return config{}, errors.New("--multi-domain-count must be at least 2")
	}
	if cfg.StressCount < 1 {
		return config{}, errors.New("--stress-count must be positive")
	}
	if cfg.CaseTimeout <= 0 || cfg.OverallTimeout <= 0 || cfg.PollInterval <= 0 {
		return config{}, errors.New("timeouts and poll interval must be positive")
	}
	if cfg.Driver == "" || cfg.CliqueLabel == "" || cfg.Image == "" {
		return config{}, errors.New("--driver, --clique-label, and --image must not be empty")
	}
	if problems := validation.IsDNS1123Label(cfg.SystemNamespace); len(problems) != 0 {
		return config{}, fmt.Errorf("invalid --system-namespace %q: %s", cfg.SystemNamespace, problems[0])
	}
	if problems := validation.IsDNS1123Subdomain(cfg.ProfileName); len(problems) != 0 {
		return config{}, fmt.Errorf("invalid --profile-name %q: %s", cfg.ProfileName, problems[0])
	}
	if problems := validation.IsDNS1123Subdomain(cfg.Driver); len(problems) != 0 {
		return config{}, fmt.Errorf("invalid --driver %q: %s", cfg.Driver, problems[0])
	}
	if problems := validation.IsQualifiedName(cfg.CliqueLabel); len(problems) != 0 {
		return config{}, fmt.Errorf("invalid --clique-label %q: %s", cfg.CliqueLabel, problems[0])
	}
	for _, nodeName := range cfg.NodeNames {
		if problems := validation.IsDNS1123Subdomain(nodeName); len(problems) != 0 {
			return config{}, fmt.Errorf("invalid Node name %q: %s", nodeName, problems[0])
		}
	}
	if cfg.TransitionNode != "" {
		if problems := validation.IsDNS1123Subdomain(cfg.TransitionNode); len(problems) != 0 {
			return config{}, fmt.Errorf("invalid --node-transition-node %q: %s", cfg.TransitionNode, problems[0])
		}
	}

	cfg.Cleanup = cleanupPolicy(cleanup)
	switch cfg.Cleanup {
	case cleanupOnSuccess, cleanupAlways, cleanupNever:
	default:
		return config{}, fmt.Errorf("invalid --cleanup value %q", cleanup)
	}
	if cfg.Cleanup == cleanupNever && len(cfg.Cases) != 1 {
		return config{}, errors.New("--cleanup=never is only supported when exactly one case is selected")
	}

	cfg.RunID = fmt.Sprintf("%x", time.Now().UnixNano())
	if len(cfg.RunID) > 10 {
		cfg.RunID = cfg.RunID[len(cfg.RunID)-10:]
	}
	if cfg.Namespace == "" {
		cfg.Namespace = "compute-domain-e2e-" + cfg.RunID
	}
	if problems := validation.IsDNS1123Label(cfg.Namespace); len(problems) != 0 {
		return config{}, fmt.Errorf("invalid --namespace %q: %s", cfg.Namespace, problems[0])
	}
	cfg.ArtifactsDir = filepath.Join(cfg.ArtifactsDir, cfg.RunID)
	return cfg, nil
}

func normalizeServerOverride(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	parsed, err := url.Parse(value)
	if err != nil || parsed.Scheme != "https" || parsed.Hostname() == "" || parsed.Opaque != "" {
		return "", errors.New("invalid --server: must be an absolute HTTPS URL")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return "", errors.New("invalid --server: credentials, query parameters, and fragments are not allowed")
	}
	// Operation-scoped proxy endpoints may encode a short-lived confirmation
	// token in a .kcc.<operation>.<token> path segment. The server URL is
	// included in acceptance reports, so accepting such an endpoint would
	// persist the token and would still not work for a run that mixes create,
	// patch, and delete.
	if strings.Contains(strings.ToLower(parsed.Path), ".kcc.") {
		return "", errors.New("invalid --server: operation-scoped confirmation endpoints are not supported")
	}
	return value, nil
}

func splitCSV(value string) []string {
	seen := map[string]struct{}{}
	var values []string
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		if _, exists := seen[item]; exists {
			continue
		}
		seen[item] = struct{}{}
		values = append(values, item)
	}
	sort.Strings(values)
	return values
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
