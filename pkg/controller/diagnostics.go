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

package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// diagnosticSnapshot includes all reservations in the diagnostic view.
func (a *channelAssumptions) diagnosticSnapshot() map[assumedBindingKey]assumedChannelBinding {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return maps.Clone(a.byDomainAndClique)
}

// diagnosticChannelView includes all drivers and cliques for the diagnostic socket.
func (r *ComputeDomainReconciler) diagnosticChannelView(ctx context.Context) (*channelView, error) {
	inventory, err := r.currentNodeInventory(ctx)
	if err != nil {
		return nil, err
	}
	// Copy reservations before reading the domain cache. A concurrent reconcile
	// can retire a reservation after observing a binding missing from an older cache snapshot.
	assumptions := r.assumedChannels.diagnosticSnapshot()
	var domains resourcev1alpha1.ComputeDomainList
	if err := r.List(ctx, &domains, client.UnsafeDisableDeepCopy); err != nil {
		return nil, fmt.Errorf("list ComputeDomains for channel ownership: %w", err)
	}
	view := buildDiagnosticChannelView(inventory, domains.Items, assumptions)
	logger := log.FromContext(ctx)
	if logger.V(4).Enabled() {
		logger.V(4).Info(
			"built channel resource view",
			"computeDomains", len(domains.Items),
			"readyNodes", len(view.inventory.nodeCapacities),
			"cliques", len(view.inventory.cliqueCapacities),
			"owners", len(view.owners),
		)
		for key := range view.inventory.cliqueCapacities {
			logger.V(4).Info(
				"observed channel clique load",
				"driver", key.DriverName,
				"cliqueID", key.CliqueID,
				"capacity", diagnosticChannelLimit(view.inventory, key),
				"occupied", view.occupiedChannelCount(key),
			)
		}
	}
	return view, nil
}

// buildDiagnosticChannelView combines persisted bindings with a private
// snapshot of pending reservations so later reconciles cannot change the view.
func buildDiagnosticChannelView(
	inventory *nodeInventory,
	domains []resourcev1alpha1.ComputeDomain,
	assumptions map[assumedBindingKey]assumedChannelBinding,
) *channelView {
	view := &channelView{
		inventory:       inventory,
		owners:          make(map[channelKey]types.UID),
		assumedBindings: assumptions,
	}
	for i := range domains {
		domain := &domains[i]
		for _, binding := range domain.Status.Bindings {
			key := channelKey{DriverName: binding.DriverName, CliqueID: binding.CliqueID, ChannelID: binding.ChannelID}
			view.owners[key] = domain.UID
		}
	}
	for key, assumption := range assumptions {
		view.owners[assumption.Channel] = key.DomainUID
	}
	return view
}

func (v *channelView) occupiedChannelCount(clique cliqueKey) int64 {
	var count int64
	for channel := range v.owners {
		if channel.DriverName == clique.DriverName && channel.CliqueID == clique.CliqueID {
			count++
		}
	}
	return count
}

func diagnosticChannelLimit(inventory *nodeInventory, clique cliqueKey) int64 {
	capacity := inventory.cliqueCapacities[clique]
	if clique.DriverName == constants.PPUDriverName {
		return min(capacity, constants.MaxPPUChannelID)
	}
	return capacity
}

type channelViewSnapshot struct {
	GeneratedAt      time.Time                        `json:"generatedAt"`
	Counts           channelViewSnapshotCounts        `json:"summary"`
	NodeCapacities   []channelViewNodeCapacityEntry   `json:"nodes"`
	CliqueCapacities []channelViewCliqueCapacityEntry `json:"cliques"`
	Owners           []channelViewOwnerEntry          `json:"owners"`
}

type channelViewSnapshotCounts struct {
	NodeCapacities   int `json:"nodes"`
	CliqueCapacities int `json:"cliques"`
	Owners           int `json:"owners"`
}

type channelViewNodeCapacityEntry struct {
	Driver   string `json:"driver"`
	Pool     string `json:"pool"`
	Node     string `json:"node"`
	Clique   string `json:"cliqueID"`
	Capacity int64  `json:"capacity"`
}

type channelViewCliqueCapacityEntry struct {
	Driver   string `json:"driver"`
	Clique   string `json:"cliqueID"`
	Capacity int64  `json:"capacity"`
}

type channelViewOwnerEntry struct {
	Driver  string `json:"driver"`
	Clique  string `json:"cliqueID"`
	Channel string `json:"channelID"`
	Owner   string `json:"computeDomainUID"`
}

// WriteChannelView builds the same cache-backed view used by scheduling and
// streams a stable JSON representation to the diagnostic socket.
func (r *ComputeDomainReconciler) WriteChannelView(ctx context.Context, output io.Writer) error {
	view, err := r.diagnosticChannelView(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(output).Encode(snapshotChannelView(view, time.Now().UTC()))
}

func snapshotChannelView(view *channelView, generatedAt time.Time) channelViewSnapshot {
	snapshot := channelViewSnapshot{
		GeneratedAt:      generatedAt,
		NodeCapacities:   make([]channelViewNodeCapacityEntry, 0, len(view.inventory.nodeCapacities)),
		CliqueCapacities: make([]channelViewCliqueCapacityEntry, 0, len(view.inventory.cliqueCapacities)),
		Owners:           make([]channelViewOwnerEntry, 0, len(view.owners)),
	}
	for key, capacity := range view.inventory.nodeCapacities {
		snapshot.NodeCapacities = append(snapshot.NodeCapacities, channelViewNodeCapacityEntry{
			Driver: key.DriverName, Pool: key.NodeName,
			Node: key.NodeName, Clique: capacity.CliqueID, Capacity: capacity.Capacity,
		})
	}
	for key := range view.inventory.cliqueCapacities {
		snapshot.CliqueCapacities = append(snapshot.CliqueCapacities, channelViewCliqueCapacityEntry{
			Driver: key.DriverName, Clique: key.CliqueID, Capacity: diagnosticChannelLimit(view.inventory, key),
		})
	}
	for key, owner := range view.owners {
		snapshot.Owners = append(snapshot.Owners, channelViewOwnerEntry{
			Driver: key.DriverName, Clique: key.CliqueID,
			Channel: key.ChannelID, Owner: string(owner),
		})
	}
	// Every section is built from a map, so it must be ordered explicitly to
	// keep the exported snapshot diffable between two invocations.
	slices.SortFunc(snapshot.NodeCapacities, func(a, b channelViewNodeCapacityEntry) int {
		return cmp.Or(cmp.Compare(a.Driver, b.Driver), cmp.Compare(a.Pool, b.Pool))
	})
	slices.SortFunc(snapshot.CliqueCapacities, func(a, b channelViewCliqueCapacityEntry) int {
		return cmp.Or(cmp.Compare(a.Driver, b.Driver), cmp.Compare(a.Clique, b.Clique))
	})
	slices.SortFunc(snapshot.Owners, func(a, b channelViewOwnerEntry) int {
		return cmp.Or(
			cmp.Compare(a.Driver, b.Driver),
			cmp.Compare(a.Clique, b.Clique),
			cmp.Compare(a.Channel, b.Channel),
		)
	})
	snapshot.Counts = channelViewSnapshotCounts{
		NodeCapacities:   len(snapshot.NodeCapacities),
		CliqueCapacities: len(snapshot.CliqueCapacities), Owners: len(snapshot.Owners),
	}
	return snapshot
}
