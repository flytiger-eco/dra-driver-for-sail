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
	"encoding/json"
	"testing"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	"k8s.io/apimachinery/pkg/types"
)

func TestSnapshotChannelViewIsCompleteAndStable(t *testing.T) {
	inventory := buildNodeInventory(nil, nil, constants.DefaultCliqueLabel)
	view := buildDiagnosticChannelView(inventory, nil, nil)
	view.inventory.nodeCapacities[nodeKey{DriverName: "driver-z", NodeName: "node-b"}] = nodeCapacity{
		CliqueID: "clique-b", Capacity: 2,
	}
	view.inventory.nodeCapacities[nodeKey{DriverName: "driver-a", NodeName: "node-a"}] = nodeCapacity{
		CliqueID: "clique-a", Capacity: 1,
	}
	view.inventory.cliqueCapacities[cliqueKey{DriverName: "driver-z", CliqueID: "clique-b"}] = 2
	view.inventory.cliqueCapacities[cliqueKey{DriverName: "driver-a", CliqueID: "clique-a"}] = 1
	view.owners[channelKey{DriverName: "driver-z", CliqueID: "clique-b", ChannelID: "2"}] = types.UID("owner-z")
	ownerKey := channelKey{DriverName: "driver-a", CliqueID: "clique-a", ChannelID: "1"}
	view.owners[ownerKey] = types.UID("owner-b")

	generatedAt := time.Date(2026, 8, 18, 10, 11, 12, 0, time.UTC)
	snapshot := snapshotChannelView(view, generatedAt)
	raw, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"generatedAt":"2026-08-18T10:11:12Z","summary":{"nodes":2,"cliques":2,"owners":2},"nodes":[{"driver":"driver-a","pool":"node-a","node":"node-a","cliqueID":"clique-a","capacity":1},{"driver":"driver-z","pool":"node-b","node":"node-b","cliqueID":"clique-b","capacity":2}],"cliques":[{"driver":"driver-a","cliqueID":"clique-a","capacity":1},{"driver":"driver-z","cliqueID":"clique-b","capacity":2}],"owners":[{"driver":"driver-a","cliqueID":"clique-a","channelID":"1","computeDomainUID":"owner-b"},{"driver":"driver-z","cliqueID":"clique-b","channelID":"2","computeDomainUID":"owner-z"}]}`
	if string(raw) != want {
		t.Fatalf("snapshot JSON = %s, want %s", raw, want)
	}
}

func TestSchedulingScopePreservesFullDiagnosticView(t *testing.T) {
	ppu := testSchedulingDomain("first")
	ppu.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{
		{DriverName: constants.PPUDriverName, CliqueID: "a", ChannelID: "1"},
		{DriverName: constants.PPUDriverName, CliqueID: "b", ChannelID: "2"},
	}
	other := testSchedulingDomain("second")
	other.Spec.DriverName = "other.example.com"
	other.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{
		{DriverName: "other.example.com", CliqueID: "a", ChannelID: "1"},
	}
	r := testChannelReconciler(t, ppu, other)
	key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "a"}
	view, _, err := r.currentChannelView(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.owners) != 1 || view.owners[channelKey(ppu.Status.Bindings[0])] != ppu.UID {
		t.Fatalf("scheduling view includes unrelated owners: %v", view.owners)
	}
	all, err := r.diagnosticChannelView(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(all.owners) != 3 || all.owners[channelKey(other.Status.Bindings[0])] != other.UID {
		t.Fatalf("incomplete diagnostic view: %v", all.owners)
	}
}
