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

package cdcli

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/util/validation"
)

type options struct {
	cliqueLabel, deployModeLabel                string
	command, resource, name                     string
	kubeconfig, context, namespace              string
	hypernode, channel, domain                  string
	draNamespace, release, output               string
	allHypernodes, allNamespaces, help, version bool
	timeout, requestTimeout                     time.Duration
}

func parseOptions(args []string) (options, error) {
	var opts options
	flags := pflag.NewFlagSet("kubectl cd", pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.StringVar(&opts.kubeconfig, "kubeconfig", "", "Kubeconfig path")
	flags.StringVar(&opts.context, "context", "", "Kubeconfig context")
	flags.StringVarP(&opts.namespace, "namespace", "n", "", "ComputeDomain namespace or workload detail filter")
	flags.BoolVar(&opts.allHypernodes, "all", false, "Select every hypernode for get channels")
	flags.BoolVarP(&opts.allNamespaces, "all-namespaces", "A", false, "List all namespaces")
	flags.StringVar(&opts.hypernode, "hypernode", "", "Value of the clique label")
	flags.StringVar(&opts.cliqueLabel, "clique-label", "", "Node label key identifying the clique")
	flags.StringVar(&opts.deployModeLabel, "deploy-mode-label", "", "Node label key identifying dynamic mode")
	flags.StringVar(&opts.channel, "channel", "", "Channel ID filter")
	flags.StringVar(&opts.domain, "domain", "", "ComputeDomain filter: namespace/name")
	flags.StringVar(&opts.draNamespace, "dra-namespace", "compute-domain-system", "DRA plugin namespace")
	flags.StringVar(&opts.release, "release", "", "DRA Helm release selector")
	flags.StringVarP(&opts.output, "output", "o", "table", "table, json, or yaml")
	flags.DurationVar(&opts.timeout, "timeout", 30*time.Minute, "Total command timeout")
	flags.DurationVar(&opts.requestTimeout, "request-timeout", 30*time.Second, "Per-request timeout")
	flags.BoolVarP(&opts.help, "help", "h", false, "Show help")
	flags.BoolVar(&opts.version, "version", false, "Show version")
	if err := flags.Parse(args); err != nil {
		return opts, err
	}
	if opts.help || opts.version {
		return opts, nil
	}
	positional := flags.Args()
	if len(positional) == 0 {
		opts.help = true
		return opts, nil
	}
	opts.command = positional[0]
	switch opts.command {
	case "get":
		for _, key := range []string{opts.cliqueLabel, opts.deployModeLabel} {
			if key != "" && len(validation.IsQualifiedName(key)) != 0 {
				return opts, fmt.Errorf("invalid Node label key %q", key)
			}
		}
		opts.resource = "computedomain"
		if len(positional) > 1 {
			opts.resource = positional[1]
		}
		switch opts.resource {
		case "computedomain":
			if len(positional) > 3 {
				return opts, fmt.Errorf("usage: get computedomain [name]")
			}
			if len(positional) == 3 {
				opts.name = positional[2]
			}
			if opts.name != "" && opts.allNamespaces {
				return opts, fmt.Errorf("-A cannot be used with a ComputeDomain name")
			}
			if opts.hypernode != "" || opts.channel != "" || opts.domain != "" {
				return opts, fmt.Errorf("--hypernode, --channel and --domain belong to get channels")
			}
		case "channels":
			if len(positional) != 2 {
				return opts, fmt.Errorf("usage: get channels --hypernode ID")
			}
		default:
			return opts, fmt.Errorf("unknown resource %q; use computedomain or channels", opts.resource)
		}
	default:
		return opts, fmt.Errorf("unknown command %q; use get", opts.command)
	}
	if flags.Changed("all") && opts.resource != "channels" {
		return opts, fmt.Errorf("--all is only supported by get channels")
	}
	if opts.allHypernodes && opts.hypernode != "" {
		return opts, fmt.Errorf("choose either --all or --hypernode")
	}
	if !opts.allHypernodes && opts.resource == "channels" {
		if opts.hypernode == "" {
			return opts, fmt.Errorf("--hypernode is required (get channels also accepts --all)")
		}
		if issues := validation.IsValidLabelValue(opts.hypernode); len(issues) != 0 {
			return opts, fmt.Errorf("invalid --hypernode: %s", strings.Join(issues, "; "))
		}
	}
	if opts.namespace != "" && opts.allNamespaces {
		return opts, fmt.Errorf("choose either -n or -A")
	}
	if opts.output != "table" && opts.output != "json" && opts.output != "yaml" {
		return opts, fmt.Errorf("unsupported output %q; use table, json or yaml", opts.output)
	}
	if opts.timeout <= 0 || opts.requestTimeout <= 0 {
		return opts, fmt.Errorf("timeouts must be positive durations")
	}
	if opts.domain != "" {
		parts := strings.Split(opts.domain, "/")
		if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
			return opts, fmt.Errorf("--domain must be namespace/name")
		}
	}
	return opts, nil
}

const helpText = `Inspect ComputeDomains and Channel allocations.

Read-only queries:
  kubectl cd get [-n NAMESPACE | -A] [-o json|yaml]
  kubectl cd get computedomain NAME [-n NAMESPACE] [-o json|yaml]
  kubectl cd get channels --all                      All hypernodes, with every associated Pod
  kubectl cd get channels --hypernode ID             One hypernode, with every associated Pod
    Filters: --channel ID, --domain NAMESPACE/NAME, -n NAMESPACE

Connection: --kubeconfig PATH, --context NAME
Query Node labels: --clique-label KEY, --deploy-mode-label KEY
DRA readiness selection: --dra-namespace compute-domain-system, --release NAME
Timeouts: --timeout 30m, --request-timeout 30s
Channels: all namespaces by default; -n filters workload details only.
Use --version to print the plugin version. kubectl-computedomain and kubectl-cd are equivalent.
`
