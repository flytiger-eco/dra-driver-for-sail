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
	"fmt"
	"slices"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	benchmarkHypernodes        = 1000
	benchmarkNodesPerHypernode = 8
	benchmarkPPUsPerNode       = 8
	benchmarkComputeDomains    = 100
	benchmarkClaimsPerDomain   = 600
)

type channelSchedulingBenchmarkFixture struct {
	nodes          []corev1.Node
	resourceSlices []resourceapi.ResourceSlice
	domains        []resourcev1alpha1.ComputeDomain
	claims         [][]resourceapi.ResourceClaim
}

// BenchmarkChannelSchedulingCore measures the controller's in-memory
// scheduling path at the target scale. It deliberately excludes API-server
// List/Patch latency, workqueue latency, logging and kube-scheduler work.
func BenchmarkChannelSchedulingCore(b *testing.B) {
	fixture := newChannelSchedulingBenchmarkFixture()
	wantClaims := benchmarkComputeDomains * benchmarkClaimsPerDomain

	if len(fixture.nodes) != benchmarkHypernodes*benchmarkNodesPerHypernode {
		b.Fatalf("nodes = %d, want %d", len(fixture.nodes), benchmarkHypernodes*benchmarkNodesPerHypernode)
	}
	if len(fixture.resourceSlices) != len(fixture.nodes) {
		b.Fatalf("ResourceSlices = %d, want %d", len(fixture.resourceSlices), len(fixture.nodes))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		domains := copyBenchmarkDomains(fixture.domains)
		b.StartTimer()

		boundClaims := scheduleBenchmarkDomains(fixture, domains)

		b.StopTimer()
		if boundClaims != wantClaims {
			b.Fatalf("bound claims = %d, want %d", boundClaims, wantClaims)
		}
		if err := validateBindingOwnerUniqueness(domains); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
	}
	b.StopTimer()

	b.ReportMetric(float64(wantClaims), "claims/op")
	if elapsed := b.Elapsed().Seconds(); elapsed > 0 {
		b.ReportMetric(float64(wantClaims*b.N)/elapsed, "claims/s")
	}
}

func newChannelSchedulingBenchmarkFixture() channelSchedulingBenchmarkFixture {
	nodeCount := benchmarkHypernodes * benchmarkNodesPerHypernode
	fixture := channelSchedulingBenchmarkFixture{
		nodes:          make([]corev1.Node, 0, nodeCount),
		resourceSlices: make([]resourceapi.ResourceSlice, 0, nodeCount),
		domains:        make([]resourcev1alpha1.ComputeDomain, benchmarkComputeDomains),
		claims:         make([][]resourceapi.ResourceClaim, benchmarkComputeDomains),
	}
	nodeNames := make([]string, 0, nodeCount)
	for hypernode := 0; hypernode < benchmarkHypernodes; hypernode++ {
		cliqueID := fmt.Sprintf("hypernode-%04d", hypernode)
		for node := 0; node < benchmarkNodesPerHypernode; node++ {
			nodeName := fmt.Sprintf("%s-node-%d", cliqueID, node)
			nodeNames = append(nodeNames, nodeName)
			fixture.nodes = append(
				fixture.nodes,
				testChannelNode(nodeName, constants.DefaultCliqueLabel, cliqueID),
			)
			fixture.resourceSlices = append(fixture.resourceSlices, testChannelSlice(
				"channel-"+nodeName,
				constants.PPUDriverName,
				nodeName,
				1,
				1,
				testAbstractChannelDevice(benchmarkPPUsPerNode),
			))
		}
	}

	for domainIndex := 0; domainIndex < benchmarkComputeDomains; domainIndex++ {
		domainName := fmt.Sprintf("domain-%03d", domainIndex)
		domain := resourcev1alpha1.ComputeDomain{
			ObjectMeta: metav1.ObjectMeta{
				Name:      domainName,
				Namespace: "benchmark",
				UID:       types.UID(domainName + "-uid"),
			},
			Spec: resourcev1alpha1.ComputeDomainSpec{
				DriverName: constants.PPUDriverName,
			},
		}
		fixture.domains[domainIndex] = domain
		fixture.claims[domainIndex] = make([]resourceapi.ResourceClaim, benchmarkClaimsPerDomain)

		// Fill eight PPU slots per Node before moving to the next Node. This
		// models the scheduler packing 60,000 one-PPU replicas into 7,500 of
		// the 8,000 Nodes while retaining the full topology in every view.
		for claimIndex := 0; claimIndex < benchmarkClaimsPerDomain; claimIndex++ {
			globalClaimIndex := domainIndex*benchmarkClaimsPerDomain + claimIndex
			nodeName := nodeNames[globalClaimIndex/benchmarkPPUsPerNode]
			claimName := fmt.Sprintf("%s-claim-%03d", domainName, claimIndex)
			shareID := types.UID(claimName + "-share")
			claim := testAllocatedChannelClaim(&domain, claimName, nodeName, &shareID)
			claim.Status.Allocation.Devices.Results[0].Driver = constants.PPUDriverName
			fixture.claims[domainIndex][claimIndex] = *claim
		}
	}
	return fixture
}

func copyBenchmarkDomains(domains []resourcev1alpha1.ComputeDomain) []resourcev1alpha1.ComputeDomain {
	copied := make([]resourcev1alpha1.ComputeDomain, len(domains))
	for i := range domains {
		copied[i] = *domains[i].DeepCopy()
	}
	return copied
}

func scheduleBenchmarkDomains(
	fixture channelSchedulingBenchmarkFixture,
	domains []resourcev1alpha1.ComputeDomain,
) int {
	boundClaims := 0
	for domainIndex := range domains {
		domain := &domains[domainIndex]
		inventory := buildNodeInventory(fixture.resourceSlices, fixture.nodes, constants.DefaultCliqueLabel)
		for _, key := range benchmarkCliqueKeys(fixture.claims[domainIndex], inventory) {
			view := buildChannelView(inventory, domains, nil, key)
			targets := buildCliqueTargets(domain, fixture.claims[domainIndex], view.inventory, key)
			if decision := planBinding(domain, key, view, bindingReferenceView{}, true); decision.action == allocateBinding {
				decision.apply(domain)
			}
			binding := findBinding(domain.Status.Bindings, key)
			for _, target := range targets {
				if target.State != channelTargetFailed {
					target.applyBinding(binding, key)
				}
				if target.State == channelTargetBound {
					boundClaims++
				}
			}
		}
		references := buildBindingReferences(fixture.claims[domainIndex], inventory)
		for _, binding := range append([]resourcev1alpha1.ComputeDomainBinding(nil), domain.Status.Bindings...) {
			if decision := planBinding(domain, cliqueKey{binding.DriverName, binding.CliqueID}, nil, references, false); decision.action == releaseBinding {
				decision.apply(domain)
			}
		}
	}
	return boundClaims
}

func benchmarkCliqueKeys(claims []resourceapi.ResourceClaim, inventory *nodeInventory) []cliqueKey {
	set := make(map[cliqueKey]struct{})
	for i := range claims {
		allocation := claims[i].Status.Allocation
		if allocation == nil {
			continue
		}
		for _, result := range allocation.Devices.Results {
			if result.Device != constants.ChannelDeviceName {
				continue
			}
			if cliqueID := inventory.nodeCliques[result.Pool]; cliqueID != "" {
				set[cliqueKey{DriverName: result.Driver, CliqueID: cliqueID}] = struct{}{}
			}
		}
	}
	keys := make([]cliqueKey, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b cliqueKey) int {
		return cmp.Or(cmp.Compare(a.DriverName, b.DriverName), cmp.Compare(a.CliqueID, b.CliqueID))
	})
	return keys
}
