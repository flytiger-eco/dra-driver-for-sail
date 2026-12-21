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
	"context"
	"fmt"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	kcache "k8s.io/client-go/tools/cache"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	schedulingCacheCliqueCount     = 500
	schedulingCacheNodesPerClique  = 8
	schedulingCacheDomainCount     = 500
	schedulingCacheClaimsPerDomain = 20
	schedulingCacheBoundClaims     = 9740

	schedulingCacheResourceSliceNodeNameIndex  = "scheduler.resourceSlice.nodeName"
	schedulingCacheResourceClaimDomainUIDIndex = "scheduler.resourceClaim.computeDomainUID"
	schedulingCacheResourceClaimPoolsIndex     = "scheduler.resourceClaim.channelPools"
	schedulingCacheComputeDomainUIDIndex       = "scheduler.computeDomain.uid"
	schedulingCacheComputeDomainCliquesIndex   = "scheduler.computeDomain.bindingCliques"
)

// BenchmarkSchedulingCacheIndexes measures the client-go cache.Indexer data
// structure used by the scheduler's five indexes. It intentionally models the
// cache layer rather than controller-runtime's fake client: fake List first
// copies its whole tracker and is not evidence for indexed cache lookup cost.
//
// The fixture matches the local scheduler scale harness: 4,000 Nodes, 500
// cliques, 500 ComputeDomains, 10,000 Claims, and 9,740 synthetic bindings.
// Setup is outside the timed region. The borrowed and copied cases distinguish
// UnsafeDisableDeepCopy-style read-only snapshots from explicit deep copies.
func BenchmarkSchedulingCacheIndexes(b *testing.B) {
	fixture := newSchedulingCacheBenchmarkFixture(b)

	benchmarks := []struct {
		name string
		run  func(*testing.B)
	}{
		{
			name: "resource_slice_by_node_name",
			run: func(b *testing.B) {
				for range b.N {
					items, err := fixture.resourceSlices.ByIndex(schedulingCacheResourceSliceNodeNameIndex, fixture.nodeName)
					if err != nil || len(items) != 1 {
						b.Fatalf("node index: %d items, err=%v", len(items), err)
					}
				}
			},
		},
		{
			name: "resource_claims_by_compute_domain",
			run: func(b *testing.B) {
				for range b.N {
					items, err := fixture.claims.ByIndex(schedulingCacheResourceClaimDomainUIDIndex, fixture.domainUID)
					if err != nil || len(items) != schedulingCacheClaimsPerDomain {
						b.Fatalf("domain Claim index: %d items, err=%v", len(items), err)
					}
				}
			},
		},
		{
			name: "resource_claims_by_channel_pool",
			run: func(b *testing.B) {
				for range b.N {
					items, err := fixture.claims.ByIndex(schedulingCacheResourceClaimPoolsIndex, fixture.poolIndexValue)
					if err != nil || len(items) == 0 {
						b.Fatalf("pool Claim index: %d items, err=%v", len(items), err)
					}
				}
			},
		},
		{
			name: "compute_domain_by_uid",
			run: func(b *testing.B) {
				for range b.N {
					item, found, err := fixture.computeDomains.GetByKey("default/" + fixture.domainName)
					if err != nil || !found || item.(*resourcev1alpha1.ComputeDomain).UID != types.UID(fixture.domainUID) {
						b.Fatalf("domain GetByKey: found=%t item=%T err=%v", found, item, err)
					}
				}
			},
		},
		{
			name: "compute_domains_by_binding_clique",
			run: func(b *testing.B) {
				for range b.N {
					items, err := fixture.computeDomains.ByIndex(schedulingCacheComputeDomainCliquesIndex, fixture.cliqueID)
					if err != nil || len(items) == 0 {
						b.Fatalf("clique domain index: %d items, err=%v", len(items), err)
					}
				}
			},
		},
		{
			name: "snapshot_borrowed",
			run: func(b *testing.B) {
				for range b.N {
					claims, err := fixture.claims.ByIndex(schedulingCacheResourceClaimDomainUIDIndex, fixture.domainUID)
					if err != nil || len(claims) != schedulingCacheClaimsPerDomain {
						b.Fatalf("borrowed Claims: %d items, err=%v", len(claims), err)
					}
					for _, item := range claims {
						if item.(*resourceapi.ResourceClaim).Namespace != "default" {
							b.Fatal("unexpected Claim namespace")
						}
					}
				}
			},
		},
		{
			name: "snapshot_deep_copy",
			run: func(b *testing.B) {
				for range b.N {
					claims, err := fixture.claims.ByIndex(schedulingCacheResourceClaimDomainUIDIndex, fixture.domainUID)
					if err != nil || len(claims) != schedulingCacheClaimsPerDomain {
						b.Fatalf("copied Claims: %d items, err=%v", len(claims), err)
					}
					for _, item := range claims {
						copy := item.(*resourceapi.ResourceClaim).DeepCopy()
						if copy.Namespace != "default" {
							b.Fatal("unexpected Claim namespace")
						}
					}
				}
			},
		},
	}

	for _, benchmark := range benchmarks {
		b.Run(benchmark.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			benchmark.run(b)
		})
	}
}

type schedulingCacheBenchmarkFixture struct {
	resourceSlices      kcache.Indexer
	claims              kcache.Indexer
	computeDomains      kcache.Indexer
	nodeName            string
	poolIndexValue      string
	domainName          string
	domainUID           string
	cliqueID            string
	nodes               []corev1.Node
	representativeClaim *resourceapi.ResourceClaim
}

func newSchedulingCacheBenchmarkFixture(b testing.TB) schedulingCacheBenchmarkFixture {
	b.Helper()
	resourceSlices := kcache.NewIndexer(kcache.MetaNamespaceKeyFunc, kcache.Indexers{
		schedulingCacheResourceSliceNodeNameIndex: schedulingCacheResourceSliceNodeName,
	})
	claims := kcache.NewIndexer(kcache.MetaNamespaceKeyFunc, kcache.Indexers{
		schedulingCacheResourceClaimDomainUIDIndex: schedulingCacheResourceClaimDomainUID,
		schedulingCacheResourceClaimPoolsIndex:     schedulingCacheResourceClaimPools,
	})
	computeDomains := kcache.NewIndexer(kcache.MetaNamespaceKeyFunc, kcache.Indexers{
		schedulingCacheComputeDomainUIDIndex:     schedulingCacheComputeDomainUID,
		schedulingCacheComputeDomainCliquesIndex: schedulingCacheComputeDomainCliques,
	})
	nodes := make([]corev1.Node, 0, schedulingCacheCliqueCount*schedulingCacheNodesPerClique)

	cliqueNodes := make([]string, schedulingCacheCliqueCount)
	for clique := 0; clique < schedulingCacheCliqueCount; clique++ {
		cliqueID := fmt.Sprintf("clique-%03d", clique)
		for node := 0; node < schedulingCacheNodesPerClique; node++ {
			nodeName := fmt.Sprintf("%s-node-%d", cliqueID, node)
			if node == 0 {
				cliqueNodes[clique] = nodeName
			}
			slice := testChannelSlice(nodeName, constants.PPUDriverName, nodeName, 1, 1, testAbstractChannelDevice(8))
			nodeObject := testChannelNode(nodeName, constants.DefaultCliqueLabel, cliqueID)
			nodes = append(nodes, nodeObject)
			if err := resourceSlices.Add(&slice); err != nil {
				b.Fatal(err)
			}
		}
	}

	boundClaims := 0
	var representativeClaim *resourceapi.ResourceClaim
	cliqueChannelOrdinals := make([]int, schedulingCacheCliqueCount)
	for domainIndex := 0; domainIndex < schedulingCacheDomainCount; domainIndex++ {
		domainName := fmt.Sprintf("domain-%03d", domainIndex)
		domain := testSchedulingDomain(domainName)
		acceptSchedulingDomain(domain)
		for claimIndex := 0; claimIndex < schedulingCacheClaimsPerDomain; claimIndex++ {
			clique := (domainIndex*schedulingCacheClaimsPerDomain + claimIndex) % schedulingCacheCliqueCount
			claim := testAllocatedChannelClaim(domain, fmt.Sprintf("%s-claim-%02d", domainName, claimIndex), cliqueNodes[clique], nil)
			if boundClaims >= schedulingCacheBoundClaims {
				claim.Status.Allocation = nil
			} else {
				cliqueChannelOrdinals[clique]++
				channelID := strconv.Itoa(cliqueChannelOrdinals[clique])
				domain.Status.Bindings = append(domain.Status.Bindings, resourcev1alpha1.ComputeDomainBinding{
					DriverName: constants.PPUDriverName,
					CliqueID:   fmt.Sprintf("clique-%03d", clique),
					ChannelID:  channelID,
				})
				shareID := string(*claim.Status.Allocation.Devices.Results[0].ShareID)
				claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{{Driver: constants.PPUDriverName, Pool: cliqueNodes[clique], Device: constants.ChannelDeviceName, ShareID: &shareID, Conditions: []metav1.Condition{{Type: constants.ChannelBoundCondition, Status: metav1.ConditionTrue, ObservedGeneration: claim.Generation, Reason: reasonChannelBound, Message: fmt.Sprintf("actual channel %q is bound in clique %q", channelID, fmt.Sprintf("clique-%03d", clique))}}}}
				boundClaims++
			}
			if err := claims.Add(claim); err != nil {
				b.Fatal(err)
			}
			if representativeClaim == nil && claim.Status.Allocation != nil {
				representativeClaim = claim.DeepCopy()
			}
		}
		if err := computeDomains.Add(domain); err != nil {
			b.Fatal(err)
		}
	}
	if boundClaims != schedulingCacheBoundClaims {
		b.Fatalf("synthetic bindings = %d, want %d", boundClaims, schedulingCacheBoundClaims)
	}

	return schedulingCacheBenchmarkFixture{
		resourceSlices:      resourceSlices,
		claims:              claims,
		computeDomains:      computeDomains,
		nodeName:            cliqueNodes[0],
		poolIndexValue:      schedulingCachePoolKey(constants.PPUDriverName, cliqueNodes[0]),
		domainName:          "domain-000",
		domainUID:           "domain-000-uid",
		cliqueID:            "clique-000",
		nodes:               nodes,
		representativeClaim: representativeClaim,
	}
}

func schedulingCacheResourceSliceNodeName(object interface{}) ([]string, error) {
	slice, ok := object.(*resourceapi.ResourceSlice)
	if !ok || slice.Spec.Pool.Name == "" {
		return nil, nil
	}
	return []string{slice.Spec.Pool.Name}, nil
}

func schedulingCacheResourceClaimDomainUID(object interface{}) ([]string, error) {
	claim, ok := object.(*resourceapi.ResourceClaim)
	if !ok || claim.Labels[constants.ComputeDomainUIDLabel] == "" {
		return nil, nil
	}
	return []string{claim.Labels[constants.ComputeDomainUIDLabel]}, nil
}

func schedulingCacheResourceClaimPools(object interface{}) ([]string, error) {
	claim, ok := object.(*resourceapi.ResourceClaim)
	if !ok || claim.Status.Allocation == nil {
		return nil, nil
	}
	keys := map[string]struct{}{}
	for _, allocation := range claim.Status.Allocation.Devices.Results {
		if allocation.Device == constants.ChannelDeviceName && allocation.Driver != "" && allocation.Pool != "" {
			keys[schedulingCachePoolKey(allocation.Driver, allocation.Pool)] = struct{}{}
		}
	}
	result := make([]string, 0, len(keys))
	for key := range keys {
		result = append(result, key)
	}
	return result, nil
}

func schedulingCacheComputeDomainUID(object interface{}) ([]string, error) {
	domain, ok := object.(*resourcev1alpha1.ComputeDomain)
	if !ok || domain.UID == "" {
		return nil, nil
	}
	return []string{string(domain.UID)}, nil
}

func schedulingCacheComputeDomainCliques(object interface{}) ([]string, error) {
	domain, ok := object.(*resourcev1alpha1.ComputeDomain)
	if !ok {
		return nil, nil
	}
	keys := map[string]struct{}{}
	for _, binding := range domain.Status.Bindings {
		if binding.CliqueID != "" {
			keys[binding.CliqueID] = struct{}{}
		}
	}
	result := make([]string, 0, len(keys))
	for key := range keys {
		result = append(result, key)
	}
	return result, nil
}

func schedulingCachePoolKey(driver, pool string) string {
	return strconv.Itoa(len(driver)) + ":" + driver + pool
}

// BenchmarkSchedulingCacheModelPaths drives the unmodified production methods
// through an Indexer-backed cache model and a read-only indexed APIReader.
// It records client call counts but excludes network and API-server latency.
func BenchmarkSchedulingCacheModelPaths(b *testing.B) {
	f := newSchedulingCacheBenchmarkFixture(b)
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		b.Fatal(err)
	}
	if err := resourceapi.AddToScheme(scheme); err != nil {
		b.Fatal(err)
	}
	if err := resourcev1alpha1.AddToScheme(scheme); err != nil {
		b.Fatal(err)
	}
	objects := []ctrlclient.Object{&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}}
	for _, item := range f.resourceSlices.List() {
		objects = append(objects, item.(*resourceapi.ResourceSlice))
	}
	for _, item := range f.computeDomains.List() {
		objects = append(objects, item.(*resourcev1alpha1.ComputeDomain))
	}
	for _, item := range f.claims.List() {
		objects = append(objects, item.(*resourceapi.ResourceClaim))
	}
	for i := range f.nodes {
		objects = append(objects, &f.nodes[i])
	}
	base := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&resourceapi.ResourceClaim{}, &resourcev1alpha1.ComputeDomain{}).WithObjects(objects...).Build()
	model := &schedulingCacheListModel{fixture: f}
	client := interceptor.NewClient(base, interceptor.Funcs{List: func(_ context.Context, _ ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
		return model.list(list, opts...)
	}, SubResourcePatch: func(_ context.Context, _ ctrlclient.Client, _ string, object ctrlclient.Object, _ ctrlclient.Patch, _ ...ctrlclient.SubResourcePatchOption) error {
		return fmt.Errorf("steady-state benchmark unexpectedly patched %T", object)
	}})
	domains := map[ctrlclient.ObjectKey]*resourcev1alpha1.ComputeDomain{}
	claims := map[ctrlclient.ObjectKey]*resourceapi.ResourceClaim{}
	for _, item := range f.computeDomains.List() {
		domain := item.(*resourcev1alpha1.ComputeDomain)
		domains[ctrlclient.ObjectKeyFromObject(domain)] = domain
	}
	for _, item := range f.claims.List() {
		claim := item.(*resourceapi.ResourceClaim)
		claims[ctrlclient.ObjectKeyFromObject(claim)] = claim
	}
	reader := newSchedulingPerformanceReader(domains, claims)
	r := &ComputeDomainReconciler{Client: client, APIReader: reader, Scheme: scheme}
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"current_channel_view", func() error {
			view, owners, err := r.currentChannelView(ctx, cliqueKey{constants.PPUDriverName, f.cliqueID})
			if err == nil && (len(view.inventory.cliqueCapacities) != schedulingCacheCliqueCount || len(owners) == 0 || len(view.owners) != len(owners)) {
				return fmt.Errorf("unexpected view cardinality")
			}
			return err
		}},
		{"claim_event_mapping", func() error {
			if got := r.cliqueKeysForClaim(ctx, f.representativeClaim); len(got) != schedulingCacheClaimsPerDomain {
				return fmt.Errorf("keys=%d", len(got))
			}
			return nil
		}},
		{"steady_state_single_clique_reconcile", func() error {
			_, err := r.reconcileClique(ctx, cliqueKey{DriverName: constants.PPUDriverName, CliqueID: f.cliqueID})
			return err
		}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			reader.counter.reset()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := tc.run(); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			reportSchedulingClientCalls(b, reader.counter, "reader")
		})
	}
}

type schedulingCacheListModel struct {
	fixture schedulingCacheBenchmarkFixture
}

func (m *schedulingCacheListModel) list(list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	lo := (&ctrlclient.ListOptions{}).ApplyOptions(opts)
	var indexer kcache.Indexer
	switch list.(type) {
	case *resourceapi.ResourceSliceList:
		indexer = m.fixture.resourceSlices
	case *resourceapi.ResourceClaimList:
		indexer = m.fixture.claims
	case *resourcev1alpha1.ComputeDomainList:
		indexer = m.fixture.computeDomains
	case *corev1.NodeList:
	default:
		return fmt.Errorf("unsupported list %T", list)
	}
	var items []interface{}
	if lo.FieldSelector != nil && !lo.FieldSelector.Empty() {
		if indexer == nil {
			return fmt.Errorf("Node field selectors unsupported in fixture")
		}
		requirements := lo.FieldSelector.Requirements()
		if len(requirements) != 1 || (requirements[0].Operator != selection.Equals && requirements[0].Operator != selection.DoubleEquals) {
			return fmt.Errorf("fixture requires one exact indexed field, got %s", lo.FieldSelector)
		}
		var err error
		items, err = indexer.ByIndex(requirements[0].Field, requirements[0].Value)
		if err != nil {
			return err
		}
	} else if indexer != nil {
		items = indexer.List()
	} else {
		for i := range m.fixture.nodes {
			items = append(items, &m.fixture.nodes[i])
		}
	}
	objects := make([]runtime.Object, 0, len(items))
	for _, item := range items {
		object := item.(ctrlclient.Object)
		if lo.Namespace != "" && object.GetNamespace() != lo.Namespace {
			continue
		}
		if lo.LabelSelector != nil && !lo.LabelSelector.Matches(labels.Set(object.GetLabels())) {
			continue
		}
		if lo.UnsafeDisableDeepCopy == nil || !*lo.UnsafeDisableDeepCopy {
			object = object.DeepCopyObject().(ctrlclient.Object)
		}
		objects = append(objects, object)
	}
	return meta.SetList(list, objects)
}

func TestSchedulingCacheModelSelectorsAndCopies(t *testing.T) {
	fixture := newSchedulingCacheBenchmarkFixture(t)
	model := schedulingCacheListModel{fixture: fixture}
	stored, exists, err := fixture.claims.GetByKey(ctrlclient.ObjectKeyFromObject(fixture.representativeClaim).String())
	if err != nil || !exists {
		t.Fatalf("representative Claim missing from cache: %v", err)
	}
	claim := stored.(*resourceapi.ResourceClaim)
	var claims resourceapi.ResourceClaimList
	if err := model.list(&claims, ctrlclient.InNamespace(claim.Namespace), ctrlclient.MatchingFields{schedulingCacheResourceClaimDomainUIDIndex: claim.Labels[constants.ComputeDomainUIDLabel]}); err != nil {
		t.Fatal(err)
	}
	if len(claims.Items) != schedulingCacheClaimsPerDomain {
		t.Fatalf("indexed claims=%d", len(claims.Items))
	}
	claims.Items[0].Labels[constants.ComputeDomainUIDLabel] = "changed-copy"
	if claim.Labels[constants.ComputeDomainUIDLabel] == "changed-copy" {
		t.Fatal("default List returned a shared object")
	}
	if err := model.list(&claims, ctrlclient.InNamespace("other")); err != nil || len(claims.Items) != 0 {
		t.Fatalf("namespace filter: count=%d err=%v", len(claims.Items), err)
	}
	if err := model.list(&claims, ctrlclient.MatchingLabels{"missing-label": "value"}); err != nil || len(claims.Items) != 0 {
		t.Fatalf("label filter: count=%d err=%v", len(claims.Items), err)
	}
	if err := model.list(&claims, ctrlclient.MatchingFields{"unknown-index": "value"}); err == nil {
		t.Fatal("missing index silently ignored")
	}
	if err := model.list(&claims, ctrlclient.MatchingFields{schedulingCacheResourceClaimDomainUIDIndex: claim.Labels[constants.ComputeDomainUIDLabel]}, ctrlclient.UnsafeDisableDeepCopy); err != nil {
		t.Fatal(err)
	}
	for i := range claims.Items {
		if claims.Items[i].Name == claim.Name {
			claims.Items[i].Labels["test-borrow"] = "shared"
			if claim.Labels["test-borrow"] != "shared" {
				t.Fatal("unsafe List did not model shared cache objects")
			}
			delete(claim.Labels, "test-borrow")
			return
		}
	}
	t.Fatal("representative Claim missing from index")
}

// BenchmarkSchedulingInventoryPaths measures the two whole-inventory paths
// affected by inventory reuse. It deliberately uses the same 4,000 Node, 500
// clique, 500 ComputeDomain, 10,000 Claim, and 9,740 binding fixture as the
// cache-index benchmarks. All source objects have stable, non-empty UID and
// ResourceVersion values so a version-validated inventory cache can safely hit.
//
// The initial call warms an eventual inventory cache outside the timed region.
// The timed calls use only unmodified production methods, which keeps this
// benchmark comparable with b1d3a49. API reader and controller-cache calls are
// reported separately; this fixture has no API server or network latency.
func BenchmarkSchedulingInventoryPaths(b *testing.B) {
	for _, tc := range []struct {
		name string
		run  func(*schedulingInventoryBenchmarkHarness) error
	}{
		{
			name: "warm_current_channel_view",
			run: func(h *schedulingInventoryBenchmarkHarness) error {
				view, owners, err := h.reconciler.currentChannelView(context.Background(), cliqueKey{h.domain.Spec.DriverName, h.fixture.cliqueID})
				if err != nil {
					return err
				}
				if len(view.inventory.cliqueCapacities) != schedulingCacheCliqueCount || len(owners) == 0 || len(view.owners) != len(owners) {
					return fmt.Errorf("view cardinality: capacities=%d owners=%d", len(view.inventory.cliqueCapacities), len(view.owners))
				}
				return nil
			},
		},
		{
			name: "healthy_unroutable_claim_lifecycle",
			run: func(h *schedulingInventoryBenchmarkHarness) error {
				return h.reconciler.reconcileUnroutableChannelClaims(context.Background(), h.domain)
			},
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			h := newSchedulingInventoryBenchmarkHarness(b)

			// A miss is part of initialization, not steady-state resync cost.
			if err := tc.run(h); err != nil {
				b.Fatalf("warm inventory: %v", err)
			}
			h.assertReadOnly(b)
			h.resetCounters()

			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := tc.run(h); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()

			h.assertReadOnly(b)
			h.reportCalls(b)
		})
	}
}

type schedulingInventoryBenchmarkHarness struct {
	fixture     schedulingCacheBenchmarkFixture
	reconciler  *ComputeDomainReconciler
	reader      *schedulingPerformanceReader
	cacheCalls  schedulingInventoryCacheCounter
	domain      *resourcev1alpha1.ComputeDomain
	sourceState map[string]ctrlclient.Object
	nodes       []corev1.Node
}

type schedulingInventoryCacheCounter struct {
	lists   atomic.Int64
	patches atomic.Int64
}

func newSchedulingInventoryBenchmarkHarness(b testing.TB) *schedulingInventoryBenchmarkHarness {
	b.Helper()
	fixture := newSchedulingCacheBenchmarkFixture(b)
	stampSchedulingInventoryVersions(fixture)

	scheme := runtime.NewScheme()
	for _, addToScheme := range []func(*runtime.Scheme) error{
		corev1.AddToScheme,
		resourceapi.AddToScheme,
		resourcev1alpha1.AddToScheme,
	} {
		if err := addToScheme(scheme); err != nil {
			b.Fatal(err)
		}
	}

	objects := []ctrlclient.Object{&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}}
	objects = append(objects, schedulingInventoryFixtureObjects(fixture)...)
	base := ctrlclientfake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&resourceapi.ResourceClaim{}, &resourcev1alpha1.ComputeDomain{}).
		WithObjects(objects...).
		Build()
	model := &schedulingCacheListModel{fixture: fixture}
	h := &schedulingInventoryBenchmarkHarness{fixture: fixture, sourceState: snapshotSchedulingInventory(fixture)}
	cacheClient := interceptor.NewClient(base, interceptor.Funcs{
		List: func(_ context.Context, _ ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
			h.cacheCalls.lists.Add(1)
			return model.list(list, opts...)
		},
		Patch: func(_ context.Context, _ ctrlclient.WithWatch, object ctrlclient.Object, _ ctrlclient.Patch, _ ...ctrlclient.PatchOption) error {
			h.cacheCalls.patches.Add(1)
			return fmt.Errorf("read-only inventory benchmark unexpectedly patched %T", object)
		},
		SubResourcePatch: func(_ context.Context, _ ctrlclient.Client, _ string, object ctrlclient.Object, _ ctrlclient.Patch, _ ...ctrlclient.SubResourcePatchOption) error {
			h.cacheCalls.patches.Add(1)
			return fmt.Errorf("read-only inventory benchmark unexpectedly patched %T", object)
		},
	})

	domains := map[ctrlclient.ObjectKey]*resourcev1alpha1.ComputeDomain{}
	claims := map[ctrlclient.ObjectKey]*resourceapi.ResourceClaim{}
	for _, item := range fixture.computeDomains.List() {
		domain := item.(*resourcev1alpha1.ComputeDomain)
		domains[ctrlclient.ObjectKeyFromObject(domain)] = domain
	}
	for _, item := range fixture.claims.List() {
		claim := item.(*resourceapi.ResourceClaim)
		claims[ctrlclient.ObjectKeyFromObject(claim)] = claim
	}
	h.reader = newSchedulingPerformanceReader(domains, claims)
	h.reconciler = &ComputeDomainReconciler{Client: cacheClient, APIReader: h.reader, Scheme: scheme}
	domain, found, err := fixture.computeDomains.GetByKey("default/" + fixture.domainName)
	if err != nil || !found {
		b.Fatalf("representative ComputeDomain: found=%t err=%v", found, err)
	}
	h.domain = domain.(*resourcev1alpha1.ComputeDomain).DeepCopy()
	return h
}

func stampSchedulingInventoryVersions(f schedulingCacheBenchmarkFixture) {
	for i := range f.nodes {
		f.nodes[i].UID = types.UID(f.nodes[i].Name + "-uid")
		f.nodes[i].ResourceVersion = "1"
	}
	for _, indexer := range []interface{ List() []interface{} }{f.resourceSlices, f.computeDomains, f.claims} {
		for _, item := range indexer.List() {
			object := item.(ctrlclient.Object)
			if object.GetUID() == "" {
				object.SetUID(types.UID(object.GetName() + "-uid"))
			}
			object.SetResourceVersion("1")
		}
	}
}

func schedulingInventoryFixtureObjects(f schedulingCacheBenchmarkFixture) []ctrlclient.Object {
	objects := make([]ctrlclient.Object, 0, len(f.nodes)+len(f.resourceSlices.List())+len(f.computeDomains.List())+len(f.claims.List()))
	for _, indexer := range []interface{ List() []interface{} }{f.resourceSlices, f.computeDomains, f.claims} {
		for _, item := range indexer.List() {
			objects = append(objects, item.(ctrlclient.Object))
		}
	}
	for i := range f.nodes {
		objects = append(objects, &f.nodes[i])
	}
	return objects
}

func snapshotSchedulingInventory(f schedulingCacheBenchmarkFixture) map[string]ctrlclient.Object {
	snapshot := make(map[string]ctrlclient.Object, len(f.resourceSlices.List())+len(f.computeDomains.List())+len(f.claims.List())+len(f.nodes))
	for _, object := range schedulingInventoryFixtureObjects(f) {
		snapshot[schedulingInventoryObjectKey(object)] = object.DeepCopyObject().(ctrlclient.Object)
	}
	return snapshot
}

func schedulingInventoryObjectKey(object ctrlclient.Object) string {
	return fmt.Sprintf("%T/%s/%s", object, object.GetNamespace(), object.GetName())
}

func (h *schedulingInventoryBenchmarkHarness) assertReadOnly(b testing.TB) {
	b.Helper()
	if patches := h.cacheCalls.patches.Load(); patches != 0 {
		b.Fatalf("write calls = %d, want zero", patches)
	}
	for _, object := range schedulingInventoryFixtureObjects(h.fixture) {
		before := h.sourceState[schedulingInventoryObjectKey(object)]
		if before == nil || !reflect.DeepEqual(before, object) {
			b.Fatalf("source inventory object mutated: %s", schedulingInventoryObjectKey(object))
		}
	}
}

func (h *schedulingInventoryBenchmarkHarness) resetCounters() {
	h.cacheCalls.lists.Store(0)
	h.cacheCalls.patches.Store(0)
	h.reader.counter.reset()
}

func (h *schedulingInventoryBenchmarkHarness) reportCalls(b *testing.B) {
	b.Helper()
	b.ReportMetric(float64(h.cacheCalls.lists.Load())/float64(b.N), "cache_list_calls/op")
	b.ReportMetric(float64(h.cacheCalls.patches.Load())/float64(b.N), "cache_patch_calls/op")
	reportSchedulingClientCalls(b, h.reader.counter, "reader")
}

type schedulingPerformanceClientCounter struct {
	lists atomic.Int64
	gets  atomic.Int64
}

// schedulingPerformanceReader models APIReader's indexed object lookup for
// reconcileClique. The controller still makes and reports every Get/List; this
// avoids measuring fake client's O(all Claims) selector implementation 500
// times instead of the scheduler's work.
type schedulingPerformanceReader struct {
	domains        map[ctrlclient.ObjectKey]*resourcev1alpha1.ComputeDomain
	claims         map[ctrlclient.ObjectKey]*resourceapi.ResourceClaim
	claimsByDomain map[ctrlclient.ObjectKey][]*resourceapi.ResourceClaim
	counter        *schedulingPerformanceClientCounter
}

func (r *schedulingPerformanceReader) Get(_ context.Context, key ctrlclient.ObjectKey, object ctrlclient.Object, _ ...ctrlclient.GetOption) error {
	r.counter.gets.Add(1)
	switch typed := object.(type) {
	case *resourcev1alpha1.ComputeDomain:
		domain := r.domains[key]
		if domain == nil {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "computedomains"}, key.Name)
		}
		*typed = *domain.DeepCopy()
		return nil
	case *resourceapi.ResourceClaim:
		claim := r.claims[key]
		if claim == nil {
			return apierrors.NewNotFound(schema.GroupResource{Resource: "resourceclaims"}, key.Name)
		}
		*typed = *claim.DeepCopy()
		return nil
	case *corev1.Namespace:
		typed.ObjectMeta = metav1.ObjectMeta{Name: key.Name}
		return nil
	default:
		return fmt.Errorf("unexpected performance APIReader Get object %T", object)
	}
}

func (r *schedulingPerformanceReader) List(_ context.Context, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
	r.counter.lists.Add(1)
	claims, ok := list.(*resourceapi.ResourceClaimList)
	if !ok {
		return fmt.Errorf("unexpected performance APIReader List object %T", list)
	}
	options := (&ctrlclient.ListOptions{}).ApplyOptions(opts)
	claims.Items = claims.Items[:0]
	uid, exact := options.LabelSelector.RequiresExactMatch(constants.ComputeDomainUIDLabel)
	if !exact || options.Namespace == "" {
		return fmt.Errorf("APIReader fixture requires namespace and exact domain UID")
	}
	for _, claim := range r.claimsByDomain[ctrlclient.ObjectKey{Namespace: options.Namespace, Name: uid}] {
		if options.Namespace != "" && claim.Namespace != options.Namespace {
			continue
		}
		if options.LabelSelector != nil && !options.LabelSelector.Matches(labels.Set(claim.Labels)) {
			continue
		}
		claims.Items = append(claims.Items, *claim.DeepCopy())
	}
	return nil
}

func (c *schedulingPerformanceClientCounter) reset() {
	c.lists.Store(0)
	c.gets.Store(0)
}

func newSchedulingPerformanceReader(domains map[ctrlclient.ObjectKey]*resourcev1alpha1.ComputeDomain, claims map[ctrlclient.ObjectKey]*resourceapi.ResourceClaim) *schedulingPerformanceReader {
	r := &schedulingPerformanceReader{domains: domains, claims: claims, counter: &schedulingPerformanceClientCounter{}, claimsByDomain: map[ctrlclient.ObjectKey][]*resourceapi.ResourceClaim{}}
	for _, claim := range claims {
		key := ctrlclient.ObjectKey{Namespace: claim.Namespace, Name: claim.Labels[constants.ComputeDomainUIDLabel]}
		r.claimsByDomain[key] = append(r.claimsByDomain[key], claim)
	}
	return r
}

func reportSchedulingClientCalls(b *testing.B, counter *schedulingPerformanceClientCounter, prefix string) {
	b.Helper()
	b.ReportMetric(float64(counter.lists.Load())/float64(b.N), prefix+"_list_calls/op")
	b.ReportMetric(float64(counter.gets.Load())/float64(b.N), prefix+"_get_calls/op")
}
