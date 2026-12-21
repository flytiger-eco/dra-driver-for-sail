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

// Package cdcli provides the kubectl ComputeDomain plugin entrypoint.
package cdcli

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/cdcli/query"
)

// Version is populated by the CLI build target. Both executable names use it.
var Version = "dev"

// Run returns the process exit code. It keeps output separate from progress and
// errors so that JSON/YAML output can be safely consumed by another command.
func Run(parent context.Context, args []string, stdout, stderr io.Writer) int {
	opts, err := parseOptions(args)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 2
	}
	if opts.version {
		fmt.Fprintf(stdout, "kubectl-computedomain %s\n", Version)
		return 0
	}
	if opts.help {
		fmt.Fprint(stdout, helpText)
		return 0
	}
	ctx, cancel := context.WithTimeout(parent, opts.timeout)
	defer cancel()
	clients, defaultNamespace, err := loadClients(opts, Version)
	if err == nil {
		namespace := opts.namespace
		if namespace == "" && !opts.allNamespaces && opts.resource == "computedomain" {
			namespace = defaultNamespace
		}
		err = query.Run(ctx, clients.kube, clients.dynamic, query.Options{
			AllHypernodes: opts.allHypernodes, Resource: opts.resource, Name: opts.name, Namespace: namespace, AllNamespaces: opts.allNamespaces,
			Hypernode: opts.hypernode, Channel: opts.channel, Domain: opts.domain,
			CliqueLabel: opts.cliqueLabel, DeployModeLabel: opts.deployModeLabel,
			DRANamespace: opts.draNamespace, Release: opts.release, Output: opts.output,
		}, stdout)
	}
	if err == nil {
		return 0
	}
	fmt.Fprintf(stderr, "error: %v\n", err)
	if errors.Is(parent.Err(), context.Canceled) {
		return 130
	}
	return 1
}
