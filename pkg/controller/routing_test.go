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
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestChannelSchedulerWorkers(t *testing.T) {
	for _, test := range []struct {
		name       string
		configured int
		want       int
	}{
		{name: "uses backward-compatible default", want: 8},
		{name: "uses configured value", configured: 12, want: 12},
	} {
		t.Run(test.name, func(t *testing.T) {
			reconciler := &ComputeDomainReconciler{ChannelSchedulerWorkers: test.configured}
			if got := reconciler.channelSchedulerWorkers(); got != test.want {
				t.Fatalf("channel scheduler workers = %d, want %d", got, test.want)
			}
		})
	}
}

type testCliqueQueueSource struct {
	ready chan struct{}
	queue workqueue.TypedRateLimitingInterface[cliqueKey]
}

func (s *testCliqueQueueSource) Start(_ context.Context, queue workqueue.TypedRateLimitingInterface[cliqueKey]) error {
	s.queue = queue
	close(s.ready)
	return nil
}

type testCliqueWorkqueueReconciler struct {
	hot         cliqueKey
	hotEntered  chan struct{}
	releaseHot  chan struct{}
	coldDone    chan struct{}
	hotSecond   chan struct{}
	mu          sync.Mutex
	hotCalls    int
	hotInflight int
	hotMax      int
}

func (r *testCliqueWorkqueueReconciler) Reconcile(ctx context.Context, key cliqueKey) (reconcile.Result, error) {
	if key != r.hot {
		close(r.coldDone)
		return reconcile.Result{}, nil
	}
	r.mu.Lock()
	r.hotCalls++
	call := r.hotCalls
	r.hotInflight++
	if r.hotInflight > r.hotMax {
		r.hotMax = r.hotInflight
	}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.hotInflight--
		r.mu.Unlock()
	}()
	if call == 1 {
		close(r.hotEntered)
		select {
		case <-ctx.Done():
			return reconcile.Result{}, ctx.Err()
		case <-r.releaseHot:
		}
	} else if call == 2 {
		close(r.hotSecond)
	}
	return reconcile.Result{}, nil
}

func TestTypedCliqueControllerSerializesHotKeyAndRunsColdKeyConcurrently(t *testing.T) {
	hot := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "hot"}
	cold := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "cold"}
	reconciler := &testCliqueWorkqueueReconciler{
		hot: hot, hotEntered: make(chan struct{}), releaseHot: make(chan struct{}),
		coldDone: make(chan struct{}), hotSecond: make(chan struct{}),
	}
	skipNameValidation := true
	controller, err := crcontroller.NewTypedUnmanaged("typed-clique-workqueue-test", crcontroller.TypedOptions[cliqueKey]{
		Reconciler:              reconciler,
		MaxConcurrentReconciles: 2,
		Logger:                  logr.Discard(),
		SkipNameValidation:      &skipNameValidation,
	})
	if err != nil {
		t.Fatal(err)
	}
	source := &testCliqueQueueSource{ready: make(chan struct{})}
	if err := controller.Watch(source); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	controllerDone := make(chan error, 1)
	go func() { controllerDone <- controller.Start(ctx) }()
	waitForTestSignal(t, source.ready, "typed source start")
	source.queue.Add(hot)
	waitForTestSignal(t, reconciler.hotEntered, "first hot reconcile")
	for range 5 {
		source.queue.Add(hot)
	}
	source.queue.Add(cold)
	waitForTestSignal(t, reconciler.coldDone, "cold reconcile while hot is blocked")
	close(reconciler.releaseHot)
	waitForTestSignal(t, reconciler.hotSecond, "dirty hot rerun")
	cancel()
	if err := waitForTestSignal(t, controllerDone, "typed controller shutdown"); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("controller stop: %v", err)
	}
	reconciler.mu.Lock()
	defer reconciler.mu.Unlock()
	if reconciler.hotCalls != 2 {
		t.Fatalf("hot reconcile calls = %d, want initial plus one dirty rerun", reconciler.hotCalls)
	}
	if reconciler.hotMax != 1 {
		t.Fatalf("hot max inflight = %d, want one", reconciler.hotMax)
	}
}

func TestTypedKeyHandlerUpdateEnqueuesOldAndNewKeysOnce(t *testing.T) {
	handler := handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, node *corev1.Node) []cliqueKey {
		return []cliqueKey{{DriverName: constants.PPUDriverName, CliqueID: node.Labels[constants.DefaultCliqueLabel]}}
	})
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[cliqueKey]())
	defer queue.ShutDown()
	oldNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{constants.DefaultCliqueLabel: "old"}}}
	newNode := oldNode.DeepCopy()
	newNode.Labels[constants.DefaultCliqueLabel] = "new"
	handler.Update(context.Background(), event.TypedUpdateEvent[*corev1.Node]{ObjectOld: oldNode, ObjectNew: newNode}, queue)
	if queue.Len() != 2 {
		t.Fatalf("queued keys = %d, want old and new exactly once", queue.Len())
	}
	seen := map[cliqueKey]bool{}
	for range 2 {
		key, shutdown := queue.Get()
		if shutdown {
			t.Fatal("queue shut down while reading update keys")
		}
		seen[key] = true
		queue.Done(key)
	}
	for _, want := range []cliqueKey{{DriverName: constants.PPUDriverName, CliqueID: "old"}, {DriverName: constants.PPUDriverName, CliqueID: "new"}} {
		if !seen[want] {
			t.Fatalf("missing update key %#v from %#v", want, seen)
		}
	}
}

func TestNodeDeployModeUpdateDoesNotEnqueueClique(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	node.Labels[constants.DeployModeLabel] = constants.DeployModeDynamic
	updated := node.DeepCopy()
	updated.Labels[constants.DeployModeLabel] = "static"
	if nodeRoutingChanged(&node, updated, constants.DefaultCliqueLabel) {
		t.Fatal("deploy mode transition should not enqueue a clique")
	}
}

func TestSchedulingUpdatePredicatesIgnoreUnrelatedStatusChanges(t *testing.T) {
	t.Run("Node status and unrelated labels", func(t *testing.T) {
		oldNode := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
		newNode := oldNode.DeepCopy()
		newNode.Status.Phase = corev1.NodeRunning
		newNode.Labels["unrelated"] = "changed"
		if nodeRoutingChanged(&oldNode, newNode, constants.DefaultCliqueLabel) {
			t.Fatal("unrelated Node update marked relevant to channel routing")
		}
		newNode.Labels[constants.DefaultCliqueLabel] = "clique-b"
		if !nodeRoutingChanged(&oldNode, newNode, constants.DefaultCliqueLabel) {
			t.Fatal("Node clique transition marked irrelevant to channel routing")
		}
	})

	t.Run("ResourceClaim device status", func(t *testing.T) {
		cd := testSchedulingDomain("domain-a")
		oldClaim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
		newClaim := oldClaim.DeepCopy()
		newClaim.Status.Devices = []resourceapi.AllocatedDeviceStatus{{
			Driver: constants.PPUDriverName, Pool: "worker-a", Device: constants.ChannelDeviceName,
		}}
		if claimSchedulingChanged(oldClaim, newClaim) {
			t.Fatal("ResourceClaim device-status write marked relevant to scheduling")
		}
		newClaim.Status.Allocation.Devices.Results[0].Pool = "worker-b"
		if !claimSchedulingChanged(oldClaim, newClaim) {
			t.Fatal("ResourceClaim allocation transition marked irrelevant to scheduling")
		}
		newClaim = oldClaim.DeepCopy()
		newClaim.Labels["resource.t-head.cn/compute-domain-name"] = "domain-a"
		if !claimSchedulingChanged(oldClaim, newClaim) {
			t.Fatal("ResourceClaim Domain name change marked irrelevant to scheduling")
		}
	})

	t.Run("ResourceSlice metadata", func(t *testing.T) {
		oldSlice := testChannelSlice(
			"slice-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1),
		)
		newSlice := oldSlice.DeepCopy()
		newSlice.Labels = map[string]string{"unrelated": "changed"}
		if resourceSliceRoutingChanged(&oldSlice, newSlice) {
			t.Fatal("ResourceSlice metadata update marked relevant to channel routing")
		}
		newSlice.Spec.Pool.Generation++
		if !resourceSliceRoutingChanged(&oldSlice, newSlice) {
			t.Fatal("ResourceSlice pool transition marked irrelevant to channel routing")
		}
	})
}

func TestCliqueKeysForClaimRoutesCurrentAndPreviouslyBoundCliquesWithoutGlobalLists(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: constants.PPUDriverName, CliqueID: "clique-old", ChannelID: "1",
	}}
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-new", nil)
	node := testChannelNode("worker-new", constants.DefaultCliqueLabel, "clique-new")
	slice := testChannelSlice(
		"slice-new", constants.PPUDriverName, "worker-new", 1, 1, testAbstractChannelDevice(1),
	)
	base := testChannelClient(t, cd, claim, &node, &slice)
	listCalls := map[string]int{}
	nodeGets := 0
	wrapped := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(
			ctx context.Context,
			kubeClient ctrlclient.WithWatch,
			key ctrlclient.ObjectKey,
			object ctrlclient.Object,
			opts ...ctrlclient.GetOption,
		) error {
			if _, ok := object.(*corev1.Node); ok {
				nodeGets++
				if key.Name != node.Name {
					return fmt.Errorf("Node Get = %q, want %q", key.Name, node.Name)
				}
			}
			return kubeClient.Get(ctx, key, object, opts...)
		},
		List: func(
			ctx context.Context,
			kubeClient ctrlclient.WithWatch,
			list ctrlclient.ObjectList,
			opts ...ctrlclient.ListOption,
		) error {
			switch list.(type) {
			case *resourceapi.ResourceSliceList:
				listCalls["ResourceSlice"]++
			case *corev1.NodeList:
				listCalls["Node"]++
			case *resourcev1alpha1.ComputeDomainList:
				listCalls["ComputeDomain"]++
			case *resourceapi.ResourceClaimList:
				listCalls["ResourceClaim"]++
			}
			return kubeClient.List(ctx, list, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: wrapped, APIReader: base, Scheme: base.Scheme()}

	keys := reconciler.cliqueKeysForClaim(context.Background(), claim)
	want := []cliqueKey{
		{DriverName: constants.PPUDriverName, CliqueID: "clique-new"},
		{DriverName: constants.PPUDriverName, CliqueID: "clique-old"},
	}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("claim clique keys = %#v, want %#v", keys, want)
	}
	wantListCalls := map[string]int{"ComputeDomain": 1}
	if !reflect.DeepEqual(listCalls, wantListCalls) {
		t.Fatalf("claim routing list calls = %#v, want Domain lookup %#v", listCalls, wantListCalls)
	}
	if nodeGets != 1 {
		t.Fatalf("claim routing Node Gets = %d, want 1", nodeGets)
	}
}

func TestCliqueKeysForSliceIncludesPreviousBindingForNodeClaim(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: constants.PPUDriverName, CliqueID: "clique-old", ChannelID: "1",
	}}
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-new", nil)
	newNode := testChannelNode("worker-new", constants.DefaultCliqueLabel, "clique-new")
	newSlice := testChannelSlice(
		"slice-new", constants.PPUDriverName, "worker-new", 1, 1, testAbstractChannelDevice(1),
	)
	reconciler := testChannelReconciler(t, cd, claim, &newNode, &newSlice)

	keys := reconciler.cliqueKeysForSlice(context.Background(), &newSlice)
	want := []cliqueKey{
		{DriverName: constants.PPUDriverName, CliqueID: "clique-new"},
		{DriverName: constants.PPUDriverName, CliqueID: "clique-old"},
	}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("moved pool clique keys = %#v, want current and previous %#v", keys, want)
	}
}

func TestCliqueKeysForSliceIncludesAssumedBindingWhenNodeIsGone(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-gone", nil)
	slice := testChannelSlice(
		"slice-a", constants.PPUDriverName, "worker-gone", 1, 1, testAbstractChannelDevice(1),
	)
	reconciler := testChannelReconciler(t, cd, claim, &slice)
	assumed := channelKey{
		DriverName: constants.PPUDriverName, CliqueID: "clique-assumed", ChannelID: "1",
	}
	if err := reconciler.assumedChannels.record(cd.UID, assumed, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}

	keys := reconciler.cliqueKeysForSlice(context.Background(), &slice)
	want := []cliqueKey{{DriverName: assumed.DriverName, CliqueID: assumed.CliqueID}}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("Slice assumption fallback keys = %#v, want %#v", keys, want)
	}
}

func TestPoolRoutingUsesPoolNameAsNodeIdentity(t *testing.T) {
	for _, test := range []struct {
		name     string
		selector *string
		nodes    []corev1.Node
		want     []cliqueKey
	}{
		{
			name: "pool name is sufficient without reading the node selector",
			nodes: []corev1.Node{
				testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a"),
			},
			want: []cliqueKey{{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}},
		},
		{
			name:     "node selector does not add a second clique",
			selector: ptr.To("worker-b"),
			nodes: []corev1.Node{
				testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a"),
				testChannelNode("worker-b", constants.DefaultCliqueLabel, "clique-b"),
			},
			want: []cliqueKey{
				{DriverName: constants.PPUDriverName, CliqueID: "clique-a"},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
			slice := testChannelSlice(
				"slice-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1),
			)
			slice.Spec.NodeName = test.selector
			objects := []ctrlclient.Object{cd, claim, &slice}
			for i := range test.nodes {
				objects = append(objects, &test.nodes[i])
			}
			reconciler := testChannelReconciler(t, objects...)

			if got := reconciler.cliqueKeysForSlice(context.Background(), &slice); !reflect.DeepEqual(got, test.want) {
				t.Fatalf("Slice routing keys = %#v, want %#v", got, test.want)
			}
			if got := reconciler.cliqueKeysForClaim(context.Background(), claim); !reflect.DeepEqual(got, test.want) {
				t.Fatalf("Claim routing keys = %#v, want %#v", got, test.want)
			}
			got, err := reconciler.bootstrapCliqueKeys(context.Background())
			if err != nil || !reflect.DeepEqual(got, test.want) {
				t.Fatalf("bootstrap routing keys = %#v, %v, want %#v", got, err, test.want)
			}
		})
	}
}

func TestPoolCliqueKeysRoutesKnownNodeWithoutSlices(t *testing.T) {
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	reconciler := testChannelReconciler(t, &node)
	keys, err := reconciler.poolCliqueKeys(context.Background(), constants.PPUDriverName, node.Name)
	want := []cliqueKey{{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}}
	if err != nil || !reflect.DeepEqual(keys, want) {
		t.Fatalf("pool without ResourceSlices = %#v, %v, want clique routing %#v", keys, err, want)
	}
}

func TestCliqueKeysForNodeUsesBindingWhenSlicesAreAlreadyGone(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1",
	}}
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	reconciler := testChannelReconciler(t, cd, &node)

	keys := reconciler.cliqueKeysForNode(context.Background(), &node)
	want := []cliqueKey{{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("Node deletion fallback keys = %#v, want binding key %#v", keys, want)
	}
}

func TestPoolCliqueKeysReturnsNodeGetFailure(t *testing.T) {
	injected := errors.New("injected Node Get failure")
	base := testChannelClient(t)
	wrapped := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(
			context.Context,
			ctrlclient.WithWatch,
			ctrlclient.ObjectKey,
			ctrlclient.Object,
			...ctrlclient.GetOption,
		) error {
			return injected
		},
	})
	reconciler := &ComputeDomainReconciler{Client: wrapped, APIReader: base, Scheme: base.Scheme()}

	if _, err := reconciler.poolCliqueKeys(context.Background(), constants.PPUDriverName, "pool-a"); !errors.Is(err, injected) {
		t.Fatalf("poolCliqueKeys() error = %v, want injected Node Get failure", err)
	}
}

func waitForTestSignal[T any](t *testing.T, signal <-chan T, description string) T {
	t.Helper()
	select {
	case value := <-signal:
		return value
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
		var zero T
		return zero
	}
}

type bootstrapCacheFunc func(context.Context) bool

func (f bootstrapCacheFunc) WaitForCacheSync(ctx context.Context) bool { return f(ctx) }

func TestCliqueBootstrapSourceSyncOutcomes(t *testing.T) {
	t.Run("success seeds incomplete target", func(t *testing.T) {
		cd := testSchedulingDomain("domain-a")
		claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
		node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
		incomplete := testChannelSlice("worker-a-0", constants.PPUDriverName, "worker-a", 2, 2, testAbstractChannelDevice(1))
		owner := testChannelReconciler(t, cd, claim, &node, &incomplete)
		source := &cliqueBootstrapSource{cache: bootstrapCacheFunc(func(context.Context) bool { return true }), owner: owner}
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[cliqueKey]())
		defer queue.ShutDown()
		ctx, cancel := context.WithCancel(context.Background())
		if err := source.Start(ctx, queue); err != nil {
			t.Fatal(err)
		}
		if err := source.WaitForSync(context.Background()); err != nil {
			t.Fatal(err)
		}
		queued := make(chan cliqueKey, 1)
		go func() {
			item, _ := queue.Get()
			queued <- item
			queue.Done(item)
		}()
		item := waitForTestSignal(t, queued, "initial bootstrap seed")
		want := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
		if item != want {
			t.Fatalf("bootstrap key = %#v, want %#v", item, want)
		}
		cancel()
		waitForTestSignal(t, source.stopped, "bootstrap source shutdown")
	})

	t.Run("periodic resync retries discovery failure and seeds new key", func(t *testing.T) {
		base := testChannelClient(t)
		sliceLists := 0
		wrapped := interceptor.NewClient(base, interceptor.Funcs{
			List: func(ctx context.Context, kubeClient ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
				if _, isSliceList := list.(*resourceapi.ResourceSliceList); isSliceList {
					sliceLists++
					if sliceLists == 2 {
						return errors.New("injected periodic discovery failure")
					}
				}
				return kubeClient.List(ctx, list, opts...)
			},
		})
		owner := &ComputeDomainReconciler{Client: wrapped, APIReader: base, Scheme: base.Scheme()}
		source := &cliqueBootstrapSource{
			cache: bootstrapCacheFunc(func(context.Context) bool { return true }),
			owner: owner, resyncInterval: 10 * time.Millisecond,
		}
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[cliqueKey]())
		defer queue.ShutDown()
		ctx, cancel := context.WithCancel(context.Background())
		if err := source.Start(ctx, queue); err != nil {
			t.Fatal(err)
		}
		if err := source.WaitForSync(context.Background()); err != nil {
			t.Fatal(err)
		}
		cd := testSchedulingDomain("domain-a")
		claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
		node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
		incomplete := testChannelSlice("worker-a-0", constants.PPUDriverName, "worker-a", 2, 2, testAbstractChannelDevice(1))
		for _, object := range []ctrlclient.Object{cd, claim, &node, &incomplete} {
			if err := base.Create(context.Background(), object); err != nil {
				t.Fatal(err)
			}
		}
		queued := make(chan cliqueKey, 1)
		go func() {
			item, _ := queue.Get()
			queued <- item
			queue.Done(item)
		}()
		item := waitForTestSignal(t, queued, "periodic clique rediscovery")
		cancel()
		waitForTestSignal(t, source.stopped, "periodic bootstrap source shutdown")
		want := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
		if item != want || sliceLists < 3 {
			t.Fatalf("periodic seed = %#v after %d slice lists, want %#v after retry", item, sliceLists, want)
		}
	})

	t.Run("sync failure is visible", func(t *testing.T) {
		source := &cliqueBootstrapSource{cache: bootstrapCacheFunc(func(context.Context) bool { return false })}
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[cliqueKey]())
		defer queue.ShutDown()
		if err := source.Start(context.Background(), queue); err != nil {
			t.Fatal(err)
		}
		if err := source.WaitForSync(context.Background()); err == nil {
			t.Fatal("WaitForSync error = nil, want cache sync failure")
		}
		waitForTestSignal(t, source.stopped, "failed bootstrap source shutdown")
	})

	t.Run("cancellation unblocks sync", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		source := &cliqueBootstrapSource{cache: bootstrapCacheFunc(func(ctx context.Context) bool {
			<-ctx.Done()
			return false
		})}
		queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[cliqueKey]())
		defer queue.ShutDown()
		if err := source.Start(ctx, queue); err != nil {
			t.Fatal(err)
		}
		cancel()
		if err := source.WaitForSync(context.Background()); !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitForSync error = %v, want context canceled", err)
		}
		waitForTestSignal(t, source.stopped, "canceled bootstrap source shutdown")
	})
}

func TestCliqueReconcilerLeavesInvalidAllocationRetryToScheduler(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	acceptSchedulingDomain(cd)
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	incomplete := testChannelSlice(
		"worker-a-new-0", constants.PPUDriverName, "worker-a", 2, 2, testAbstractChannelDevice(1),
	)
	reconciler := &cliqueReconciler{owner: testChannelReconciler(t, cd, claim, &node, &incomplete)}

	result, err := reconciler.Reconcile(context.Background(), cliqueKey{
		DriverName: constants.PPUDriverName, CliqueID: "clique-a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("targeted retry interval = %v, want scheduler to retry the failed allocation", result.RequeueAfter)
	}
}

func TestBootstrapCliqueKeysListsInventoryOnceRegardlessOfClaimCount(t *testing.T) {
	for _, claimCount := range []int{1, 20} {
		t.Run(fmt.Sprintf("claims-%d", claimCount), func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
			slice := testChannelSlice(
				"worker-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1),
			)
			objects := []ctrlclient.Object{cd, &node, &slice}
			for i := range claimCount {
				objects = append(objects, testAllocatedChannelClaim(
					cd, fmt.Sprintf("claim-%d", i), "worker-a", nil,
				))
			}

			base := testChannelClient(t, objects...)
			listCalls := map[string]int{}
			wrapped := interceptor.NewClient(base, interceptor.Funcs{
				List: func(
					ctx context.Context,
					kubeClient ctrlclient.WithWatch,
					list ctrlclient.ObjectList,
					opts ...ctrlclient.ListOption,
				) error {
					switch list.(type) {
					case *resourceapi.ResourceSliceList:
						listCalls["ResourceSlice"]++
					case *corev1.NodeList:
						listCalls["Node"]++
					case *resourcev1alpha1.ComputeDomainList:
						listCalls["ComputeDomain"]++
					case *resourceapi.ResourceClaimList:
						listCalls["ResourceClaim"]++
					}
					return kubeClient.List(ctx, list, opts...)
				},
			})
			reconciler := &ComputeDomainReconciler{
				Client: wrapped, APIReader: base, Scheme: base.Scheme(),
			}

			keys, err := reconciler.bootstrapCliqueKeys(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			wantKey := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
			if len(keys) != 1 || keys[0] != wantKey {
				t.Fatalf("bootstrap keys = %#v, want %#v", keys, []cliqueKey{wantKey})
			}
			wantCalls := map[string]int{
				"ResourceSlice": 1,
				"Node":          1,
				"ComputeDomain": 1,
				"ResourceClaim": 1,
			}
			if !reflect.DeepEqual(listCalls, wantCalls) {
				t.Fatalf("bootstrap list calls = %#v, want %#v", listCalls, wantCalls)
			}
		})
	}
}

func TestSchedulingPoolIndexPreservesDriverAndPoolIdentity(t *testing.T) {
	if schedulerPoolIndexValue("ab", "c") == schedulerPoolIndexValue("a", "bc") {
		t.Fatal("pool index aliases distinct driver and pool pairs")
	}
}

func TestSchedulingIndexesSelectOnlyRelatedObjects(t *testing.T) {
	firstDomain := testSchedulingDomain("domain-a")
	firstDomain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{
		{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1"},
		{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "2"},
	}
	secondDomain := testSchedulingDomain("domain-b")
	secondDomain.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
		DriverName: constants.PPUDriverName, CliqueID: "clique-b", ChannelID: "1",
	}}
	firstClaim := testAllocatedChannelClaim(firstDomain, "claim-a", "worker-a", nil)
	secondClaim := testAllocatedChannelClaim(secondDomain, "claim-b", "worker-b", nil)
	firstNode := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	secondNode := testChannelNode("worker-b", constants.DefaultCliqueLabel, "clique-b")
	firstSlice := testChannelSlice("slice-a", constants.PPUDriverName, "worker-a", 1, 1, testAbstractChannelDevice(1))
	secondSlice := testChannelSlice("slice-b", constants.PPUDriverName, "worker-b", 1, 1, testAbstractChannelDevice(1))
	// The publisher owns spec.nodeName; scheduler indexes use the pool name.
	firstSlice.Spec.NodeName = nil
	reconciler := testChannelReconciler(
		t, firstDomain, secondDomain, firstClaim, secondClaim, &firstNode, &secondNode, &firstSlice, &secondSlice,
	)

	slicesByNode, err := reconciler.slicesForNode(context.Background(), "worker-a")
	if err != nil || len(slicesByNode) != 1 || slicesByNode[0].Name != firstSlice.Name {
		t.Fatalf("slicesForNode() = %#v, %v, want slice-a", slicesByNode, err)
	}
	claims, err := reconciler.claimsForPool(context.Background(), constants.PPUDriverName, "worker-a")
	if err != nil || len(claims) != 1 || claims[0].Name != firstClaim.Name {
		t.Fatalf("claimsForPool() = %#v, %v, want claim-a once", claims, err)
	}
	domainsByUID, err := reconciler.domainsForUID(context.Background(), firstDomain.UID)
	if err != nil || len(domainsByUID) != 1 || domainsByUID[0].Name != firstDomain.Name {
		t.Fatalf("domainsForUID() = %#v, %v, want domain-a", domainsByUID, err)
	}
	domainsByClique, err := reconciler.domainsWithBindingInClique(context.Background(), "clique-a")
	if err != nil || len(domainsByClique) != 1 || domainsByClique[0].Name != firstDomain.Name {
		t.Fatalf("domainsWithBindingInClique() = %#v, %v, want domain-a once", domainsByClique, err)
	}
}

func TestSchedulingIndexExtractorsDropUnassociatedObjects(t *testing.T) {
	claim := &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{
		Labels: map[string]string{constants.ComputeDomainUIDLabel: ""},
	}}
	domain := &resourcev1alpha1.ComputeDomain{}
	for name, values := range map[string][]string{
		"claim domain":  resourceClaimDomainUIDIndexValues(claim),
		"claim pools":   resourceClaimPoolIndexValues(claim),
		"domain clique": computeDomainBindingCliqueIndexValues(domain),
	} {
		if len(values) != 0 {
			t.Fatalf("%s index values = %#v, want none", name, values)
		}
	}
}

func TestNodeClaimHandlerRoutesDeletedNodeClaimsToDomains(t *testing.T) {
	firstDomain := nodeRoutingDomain("domain-a")
	secondDomain := nodeRoutingDomain("domain-b")
	thirdDomain := nodeRoutingDomain("domain-c")
	objects := []ctrlclient.Object{
		allocatedNodeRoutingClaim(firstDomain, "claim-a-1", "worker-a"),
		allocatedNodeRoutingClaim(firstDomain, "claim-a-2", "worker-a"),
		allocatedNodeRoutingClaim(secondDomain, "claim-b", "worker-a"),
		allocatedNodeRoutingClaim(thirdDomain, "claim-c-other-node", "worker-b"),
	}
	kubeClient := newIndexedTestClientBuilder(newTestScheme(t)).
		WithStatusSubresource(&resourceapi.ResourceClaim{}).
		WithObjects(objects...).
		Build()
	reconciler := &ComputeDomainReconciler{Client: kubeClient, APIReader: kubeClient}
	h := handler.EnqueueRequestsFromMapFunc(reconciler.computeDomainsForNode)
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer queue.ShutDown()

	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-a"}}
	h.Delete(context.Background(), event.DeleteEvent{Object: node}, queue)

	want := map[types.NamespacedName]bool{
		{Namespace: "default", Name: firstDomain.Name}:  false,
		{Namespace: "default", Name: secondDomain.Name}: false,
	}
	if queue.Len() != len(want) {
		t.Fatalf("deleted Node queued %d ComputeDomains, want %d", queue.Len(), len(want))
	}
	for range len(want) {
		request, shutdown := queue.Get()
		if shutdown {
			t.Fatal("queue shut down while reading ComputeDomain request")
		}
		if _, found := want[request.NamespacedName]; !found {
			t.Fatalf("deleted Node queued unexpected request %#v", request)
		}
		want[request.NamespacedName] = true
		queue.Done(request)
		domain := firstDomain
		if request.Name == secondDomain.Name {
			domain = secondDomain
		}
		if err := reconciler.reconcileUnroutableChannelClaims(context.Background(), domain); err != nil {
			t.Fatalf("reconcile queued ComputeDomain %s: %v", request.NamespacedName, err)
		}
	}
	for domain, found := range want {
		if !found {
			t.Fatalf("deleted Node did not queue ComputeDomain %s", domain)
		}
	}
	for _, name := range []string{"claim-a-1", "claim-a-2", "claim-b"} {
		assertNodeRoutingClaimFailed(
			t,
			kubeClient,
			types.NamespacedName{Namespace: "default", Name: name},
			"is missing or has no clique label",
		)
	}
	var unaffected resourceapi.ResourceClaim
	if err := kubeClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "claim-c-other-node"}, &unaffected); err != nil {
		t.Fatalf("get unaffected ResourceClaim: %v", err)
	}
	if len(unaffected.Status.Devices) != 0 {
		t.Fatalf("unrelated Node Claim device status = %#v, want untouched", unaffected.Status.Devices)
	}
}

func TestNodeClaimHandlerRoutesCliqueLabelRemoval(t *testing.T) {
	domain := nodeRoutingDomain("domain-a")
	claim := allocatedNodeRoutingClaim(domain, "claim-a", "worker-a")
	oldNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "worker-a",
		Labels: map[string]string{
			constants.DefaultCliqueLabel: "clique-a",
		},
	}}
	newNode := oldNode.DeepCopy()
	delete(newNode.Labels, constants.DefaultCliqueLabel)
	kubeClient := newIndexedTestClientBuilder(newTestScheme(t)).
		WithStatusSubresource(&resourceapi.ResourceClaim{}).
		WithObjects(claim, newNode).
		Build()
	reconciler := &ComputeDomainReconciler{Client: kubeClient, APIReader: kubeClient}
	h := handler.EnqueueRequestsFromMapFunc(reconciler.computeDomainsForNode)
	p := nodeClaimRoutingPredicate(constants.DefaultCliqueLabel)
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer queue.ShutDown()

	update := event.UpdateEvent{ObjectOld: oldNode, ObjectNew: newNode}
	if !p.Update(update) {
		t.Fatal("clique label removal was filtered out")
	}
	h.Update(context.Background(), update, queue)

	if queue.Len() != 1 {
		t.Fatalf("clique label removal queued %d ComputeDomains, want one", queue.Len())
	}
	request, shutdown := queue.Get()
	if shutdown {
		t.Fatal("queue shut down while reading ComputeDomain request")
	}
	defer queue.Done(request)
	want := types.NamespacedName{Namespace: domain.Namespace, Name: domain.Name}
	if request.NamespacedName != want {
		t.Fatalf("clique label removal queued %#v, want %s", request, want)
	}
	if err := reconciler.reconcileUnroutableChannelClaims(context.Background(), domain); err != nil {
		t.Fatalf("reconcile queued ComputeDomain: %v", err)
	}
	assertNodeRoutingClaimFailed(t, kubeClient, ctrlclient.ObjectKeyFromObject(claim), "has no clique label")
}

func TestNodeClaimRoutingIgnoresUnrelatedNodesAndUpdates(t *testing.T) {
	domain := nodeRoutingDomain("domain-a")
	claim := allocatedNodeRoutingClaim(domain, "claim-a", "worker-a")
	reconciler := &ComputeDomainReconciler{Client: newIndexedTestClientBuilder(newTestScheme(t)).WithObjects(claim).Build()}
	h := handler.EnqueueRequestsFromMapFunc(reconciler.computeDomainsForNode)
	p := nodeClaimRoutingPredicate(constants.DefaultCliqueLabel)
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	defer queue.ShutDown()

	unrelatedNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-b"}}
	h.Delete(context.Background(), event.DeleteEvent{Object: unrelatedNode}, queue)
	if queue.Len() != 0 {
		t.Fatalf("unrelated Node deletion queued %d ComputeDomains, want none", queue.Len())
	}

	oldNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name:   "worker-a",
		Labels: map[string]string{constants.DefaultCliqueLabel: "clique-a"},
	}}
	newNode := oldNode.DeepCopy()
	newNode.Status.Phase = corev1.NodeRunning
	newNode.Labels["unrelated"] = "changed"
	if p.Update(event.UpdateEvent{ObjectOld: oldNode, ObjectNew: newNode}) {
		t.Fatal("Node status and unrelated-label update passed the routing predicate")
	}
	oldNode.Labels[constants.DeployModeLabel] = constants.DeployModeDynamic
	for _, mode := range []string{"static", "", "unknown"} {
		newNode = oldNode.DeepCopy()
		if mode == "" {
			delete(newNode.Labels, constants.DeployModeLabel)
		} else {
			newNode.Labels[constants.DeployModeLabel] = mode
		}
		if p.Update(event.UpdateEvent{ObjectOld: oldNode, ObjectNew: newNode}) {
			t.Fatalf("Node deploy mode change to %q passed the routing predicate", mode)
		}
	}
}

func nodeRoutingDomain(name string) *resourcev1alpha1.ComputeDomain {
	return &resourcev1alpha1.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID(name + "-uid"),
		},
		Spec: resourcev1alpha1.ComputeDomainSpec{DriverName: constants.PPUDriverName},
	}
}

func allocatedNodeRoutingClaim(
	domain *resourcev1alpha1.ComputeDomain,
	name string,
	pool string,
) *resourceapi.ResourceClaim {
	shareID := types.UID(name + "-share")
	return &resourceapi.ResourceClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: domain.Namespace, UID: types.UID(name + "-uid"),
			Labels: map[string]string{
				constants.ComputeDomainNameLabel: domain.Name,
				constants.ComputeDomainUIDLabel:  string(domain.UID),
			},
		},
		Status: resourceapi.ResourceClaimStatus{Allocation: &resourceapi.AllocationResult{
			Devices: resourceapi.DeviceAllocationResult{Results: []resourceapi.DeviceRequestAllocationResult{{
				Request: "channel", Driver: constants.PPUDriverName, Pool: pool,
				Device: constants.ChannelDeviceName, ShareID: &shareID,
				BindingConditions:        []string{constants.ChannelBoundCondition},
				BindingFailureConditions: []string{constants.ChannelBindingFailedCondition},
			}}},
		}},
	}
}

func assertNodeRoutingClaimFailed(
	t *testing.T,
	kubeClient ctrlclient.Client,
	key types.NamespacedName,
	wantMessage string,
) {
	t.Helper()
	var claim resourceapi.ResourceClaim
	if err := kubeClient.Get(context.Background(), key, &claim); err != nil {
		t.Fatalf("get ResourceClaim %s: %v", key, err)
	}
	if len(claim.Status.Devices) != 1 {
		t.Fatalf("ResourceClaim %s device statuses = %#v, want one", key, claim.Status.Devices)
	}
	failure := meta.FindStatusCondition(claim.Status.Devices[0].Conditions, constants.ChannelBindingFailedCondition)
	if failure == nil || failure.Status != metav1.ConditionTrue || failure.Reason != reasonInvalidAllocation {
		t.Fatalf("ResourceClaim %s failure = %#v, want True/%s", key, failure, reasonInvalidAllocation)
	}
	if !strings.Contains(failure.Message, wantMessage) {
		t.Fatalf("ResourceClaim %s failure message = %q, want substring %q", key, failure.Message, wantMessage)
	}
}

func TestCliqueKeysForClaimRoutesIncompleteHighestGeneration(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	node := testChannelNode("worker-a", constants.DefaultCliqueLabel, "clique-a")
	incomplete := testChannelSlice(
		"worker-a-new-0", constants.PPUDriverName, "worker-a", 2, 2, testAbstractChannelDevice(1),
	)
	reconciler := testChannelReconciler(t, cd, claim, &node, &incomplete)

	keys := reconciler.cliqueKeysForClaim(context.Background(), claim)
	want := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
	if len(keys) != 1 || keys[0] != want {
		t.Fatalf("claim clique keys = %#v, want %#v", keys, []cliqueKey{want})
	}
}
