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
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

func (r *ComputeDomainReconciler) setupCliqueController(mgr ctrl.Manager) error {
	workers := r.channelSchedulerWorkers()
	if workers <= 0 {
		return fmt.Errorf("channel scheduler workers must be greater than zero, got %d", workers)
	}
	if err := registerSchedulingIndexes(context.Background(), mgr.GetFieldIndexer()); err != nil {
		return err
	}
	cache := mgr.GetCache()
	nodeChanged := func(oldNode, newNode *corev1.Node) bool {
		return nodeRoutingChanged(oldNode, newNode, r.cliqueLabel())
	}
	bootstrap := &cliqueBootstrapSource{cache: cache, owner: r}
	return builder.TypedControllerManagedBy[cliqueKey](mgr).
		Named("channel-scheduler").
		WatchesRawSource(source.TypedKind(
			cache, &resourcev1alpha1.ComputeDomain{},
			handler.TypedEnqueueRequestsFromMapFunc(r.cliqueKeysForDomain),
		)).
		WatchesRawSource(source.TypedKind(
			cache, &resourceapi.ResourceClaim{},
			handler.TypedEnqueueRequestsFromMapFunc(r.cliqueKeysForClaim), onUpdate(claimSchedulingChanged),
		)).
		WatchesRawSource(source.TypedKind(
			cache, &resourceapi.ResourceSlice{},
			handler.TypedEnqueueRequestsFromMapFunc(r.cliqueKeysForSlice), onUpdate(resourceSliceRoutingChanged),
		)).
		WatchesRawSource(source.TypedKind(
			cache, &corev1.Node{},
			handler.TypedEnqueueRequestsFromMapFunc(r.cliqueKeysForNode), onUpdate(nodeChanged),
		)).
		WatchesRawSource(bootstrap).
		WithOptions(crcontroller.TypedOptions[cliqueKey]{MaxConcurrentReconciles: workers}).
		Complete(&cliqueReconciler{owner: r})
}

func (r *ComputeDomainReconciler) channelSchedulerWorkers() int {
	if r.ChannelSchedulerWorkers == 0 {
		return DefaultChannelSchedulerWorkers
	}
	return r.ChannelSchedulerWorkers
}

func onUpdate[T client.Object](changed func(T, T) bool) predicate.TypedPredicate[T] {
	return predicate.TypedFuncs[T]{UpdateFunc: func(e event.TypedUpdateEvent[T]) bool {
		return changed(e.ObjectOld, e.ObjectNew)
	}}
}

func (r *ComputeDomainReconciler) cliqueKeysForSlice(ctx context.Context, slice *resourceapi.ResourceSlice) []cliqueKey {
	set := map[cliqueKey]struct{}{}
	var node corev1.Node
	err := r.Get(ctx, types.NamespacedName{Name: slice.Spec.Pool.Name}, &node)
	if err == nil {
		if cliqueID := node.Labels[r.cliqueLabel()]; cliqueID != "" {
			set[cliqueKey{DriverName: slice.Spec.Driver, CliqueID: cliqueID}] = struct{}{}
		}
	} else if !apierrors.IsNotFound(err) {
		log.FromContext(ctx).Error(err, "route ResourceSlice to clique", "operation", "route_slice", "driverName", slice.Spec.Driver, "node", slice.Spec.Pool.Name)
	}
	for _, key := range r.cliqueKeysForPoolClaims(ctx, slice.Spec.Driver, slice.Spec.Pool.Name) {
		set[key] = struct{}{}
	}
	return sortedCliqueKeys(set)
}

func (r *ComputeDomainReconciler) cliqueKeysForNode(ctx context.Context, node *corev1.Node) []cliqueKey {
	cliqueID := node.Labels[r.cliqueLabel()]
	if cliqueID == "" {
		return nil
	}
	slicesForNode, err := r.slicesForNode(ctx, node.Name)
	if err != nil {
		log.FromContext(ctx).Error(err, "route Node to cliques", "operation", "route_node", "node", node.Name, "cliqueID", cliqueID)
	}
	set := map[cliqueKey]struct{}{}
	for i := range slicesForNode {
		set[cliqueKey{DriverName: slicesForNode[i].Spec.Driver, CliqueID: cliqueID}] = struct{}{}
	}
	domains, err := r.domainsWithBindingInClique(ctx, cliqueID)
	if err != nil {
		log.FromContext(ctx).Error(err, "route Node binding owners to cliques", "operation", "route_node", "node", node.Name, "cliqueID", cliqueID)
	} else {
		for i := range domains {
			for _, binding := range domains[i].Status.Bindings {
				if binding.CliqueID == cliqueID {
					set[cliqueKey{DriverName: binding.DriverName, CliqueID: binding.CliqueID}] = struct{}{}
				}
			}
		}
	}
	r.addAssumedCliqueKeys(set, cliqueID)
	return sortedCliqueKeys(set)
}

func nodeRoutingChanged(oldNode, newNode *corev1.Node, cliqueLabel string) bool {
	return oldNode.Name != newNode.Name ||
		oldNode.UID != newNode.UID ||
		oldNode.Labels[cliqueLabel] != newNode.Labels[cliqueLabel] ||
		!apiequality.Semantic.DeepEqual(oldNode.DeletionTimestamp, newNode.DeletionTimestamp)
}

func resourceSliceRoutingChanged(oldSlice, newSlice *resourceapi.ResourceSlice) bool {
	return oldSlice.Name != newSlice.Name ||
		oldSlice.UID != newSlice.UID ||
		!apiequality.Semantic.DeepEqual(oldSlice.DeletionTimestamp, newSlice.DeletionTimestamp) ||
		!apiequality.Semantic.DeepEqual(oldSlice.Spec, newSlice.Spec)
}

func claimSchedulingChanged(oldClaim, newClaim *resourceapi.ResourceClaim) bool {
	return oldClaim.Namespace != newClaim.Namespace ||
		oldClaim.Name != newClaim.Name ||
		oldClaim.UID != newClaim.UID ||
		oldClaim.Labels[constants.ComputeDomainUIDLabel] != newClaim.Labels[constants.ComputeDomainUIDLabel] ||
		oldClaim.Labels[constants.ComputeDomainNameLabel] != newClaim.Labels[constants.ComputeDomainNameLabel] ||
		!apiequality.Semantic.DeepEqual(oldClaim.DeletionTimestamp, newClaim.DeletionTimestamp) ||
		!apiequality.Semantic.DeepEqual(oldClaim.Status.Allocation, newClaim.Status.Allocation)
}

func (r *ComputeDomainReconciler) cliqueKeysForDomain(ctx context.Context, domain *resourcev1alpha1.ComputeDomain) []cliqueKey {
	set := map[cliqueKey]struct{}{}
	for _, binding := range domain.Status.Bindings {
		set[cliqueKey{DriverName: binding.DriverName, CliqueID: binding.CliqueID}] = struct{}{}
	}
	r.addAssumedKeys(set, domain.UID)
	claims, err := r.claimsForDomain(ctx, domain)
	if err == nil {
		for _, key := range r.cliqueKeysForClaims(ctx, claims) {
			set[key] = struct{}{}
		}
	} else {
		log.FromContext(ctx).Error(err, "route ComputeDomain claims to cliques", "operation", "route_domain", "ComputeDomain", client.ObjectKeyFromObject(domain).String())
	}
	return sortedCliqueKeys(set)
}

func (r *ComputeDomainReconciler) cliqueKeysForClaim(ctx context.Context, claim *resourceapi.ResourceClaim) []cliqueKey {
	set := map[cliqueKey]struct{}{}
	for _, key := range r.cliqueKeysForClaims(ctx, []resourceapi.ResourceClaim{*claim}) {
		set[key] = struct{}{}
	}
	uid := types.UID(claim.Labels[constants.ComputeDomainUIDLabel])
	if uid != "" {
		domains, err := r.domainsForUID(ctx, uid)
		if err == nil {
			for i := range domains {
				for _, binding := range domains[i].Status.Bindings {
					set[cliqueKey{DriverName: binding.DriverName, CliqueID: binding.CliqueID}] = struct{}{}
				}
			}
		} else {
			log.FromContext(ctx).Error(err, "route ResourceClaim owner bindings to cliques", "operation", "route_claim", "ResourceClaim", client.ObjectKeyFromObject(claim).String())
		}
		r.addAssumedKeys(set, uid)
	}
	return sortedCliqueKeys(set)
}

func (r *ComputeDomainReconciler) cliqueKeysForClaims(ctx context.Context, claims []resourceapi.ResourceClaim) []cliqueKey {
	set := map[cliqueKey]struct{}{}
	// allocation.Pool names the Node. Resolve each driver/Node pair once even
	// when several Claims reference the same pool.
	cliquesByNode := map[nodeKey][]cliqueKey{}
	for i := range claims {
		if claims[i].Status.Allocation == nil {
			continue
		}
		for _, allocation := range claims[i].Status.Allocation.Devices.Results {
			if allocation.Device != constants.ChannelDeviceName {
				continue
			}
			node := nodeKey{DriverName: allocation.Driver, NodeName: allocation.Pool}
			keys, found := cliquesByNode[node]
			if !found {
				keys = r.poolCliqueKeysForRouting(ctx, node.DriverName, node.NodeName)
				cliquesByNode[node] = keys
			}
			for _, key := range keys {
				set[key] = struct{}{}
			}
		}
	}
	return sortedCliqueKeys(set)
}

func (r *ComputeDomainReconciler) cliqueKeysForPoolClaims(ctx context.Context, driver, pool string) []cliqueKey {
	claims, err := r.claimsForPool(ctx, driver, pool)
	if err != nil {
		log.FromContext(ctx).Error(err, "route ResourceSlice pool claims to cliques", "operation", "route_pool_claims", "driverName", driver, "pool", pool)
		return nil
	}
	set := map[cliqueKey]struct{}{}
	domainUIDs := map[types.UID]struct{}{}
	for i := range claims {
		uid := types.UID(claims[i].Labels[constants.ComputeDomainUIDLabel])
		if uid != "" {
			domainUIDs[uid] = struct{}{}
		}
	}
	for uid := range domainUIDs {
		domains, domainErr := r.domainsForUID(ctx, uid)
		if domainErr != nil {
			log.FromContext(ctx).Error(domainErr, "route ResourceSlice claim owner to cliques", "operation", "route_pool_claims", "driverName", driver, "pool", pool, "computeDomainUID", uid)
		} else {
			for j := range domains {
				for _, binding := range domains[j].Status.Bindings {
					set[cliqueKey{DriverName: binding.DriverName, CliqueID: binding.CliqueID}] = struct{}{}
				}
			}
		}
		r.addAssumedKeys(set, uid)
	}
	return sortedCliqueKeys(set)
}

func (r *ComputeDomainReconciler) poolCliqueKeys(ctx context.Context, driver, pool string) ([]cliqueKey, error) {
	// Pool names are Node identities. Routing does not require valid capacity
	// or a currently published ResourceSlice.
	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: pool}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get Node %q for driver %q: %w", pool, driver, err)
	}
	if cliqueID := node.Labels[r.cliqueLabel()]; cliqueID != "" {
		return []cliqueKey{{DriverName: driver, CliqueID: cliqueID}}, nil
	}
	return nil, nil
}

func (r *ComputeDomainReconciler) poolCliqueKeysForRouting(ctx context.Context, driver, pool string) []cliqueKey {
	keys, err := r.poolCliqueKeys(ctx, driver, pool)
	if err != nil {
		log.FromContext(ctx).Error(err, "resolve ResourceClaim pool to clique", "operation", "route_pool", "driverName", driver, "pool", pool)
		return nil
	}
	return keys
}

func sortedCliqueKeys(set map[cliqueKey]struct{}) []cliqueKey {
	keys := make([]cliqueKey, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b cliqueKey) int {
		return cmp.Or(cmp.Compare(a.DriverName, b.DriverName), cmp.Compare(a.CliqueID, b.CliqueID))
	})
	return keys
}

type cliqueBootstrapSource struct {
	cache          interface{ WaitForCacheSync(context.Context) bool }
	owner          *ComputeDomainReconciler
	once           sync.Once
	done           chan struct{}
	stopped        chan struct{}
	err            error
	resyncInterval time.Duration
}

func (s *cliqueBootstrapSource) Start(ctx context.Context, queue workqueue.TypedRateLimitingInterface[cliqueKey]) error {
	s.once.Do(func() {
		s.done = make(chan struct{})
		s.stopped = make(chan struct{})
		go func() {
			defer close(s.stopped)
			if !s.cache.WaitForCacheSync(ctx) {
				if ctx.Err() != nil {
					s.err = fmt.Errorf("wait for channel scheduler cache sync: %w", ctx.Err())
				} else {
					s.err = fmt.Errorf("channel scheduler cache sync stopped before completion")
				}
				close(s.done)
				return
			}
			keys, err := s.owner.bootstrapCliqueKeys(ctx)
			if err != nil {
				s.err = err
				close(s.done)
				return
			}
			enqueueCliqueKeys(queue, keys)
			log.FromContext(ctx).Info("seeded channel scheduler clique queue", "cliques", len(keys))
			close(s.done)

			interval := s.resyncInterval
			if interval <= 0 {
				interval = fullCliqueRepairInterval
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					keys, err := s.owner.bootstrapCliqueKeys(ctx)
					if err != nil {
						log.FromContext(ctx).Error(err, "periodic clique discovery failed", "operation", "periodic_resync")
						continue
					}
					enqueueCliqueKeys(queue, keys)
					log.FromContext(ctx).V(4).Info("periodic clique discovery completed", "operation", "periodic_resync", "cliques", len(keys))
				}
			}
		}()
	})
	return nil
}

func enqueueCliqueKeys(queue workqueue.TypedRateLimitingInterface[cliqueKey], keys []cliqueKey) {
	for _, key := range keys {
		queue.Add(key)
	}
}

func (s *cliqueBootstrapSource) WaitForSync(ctx context.Context) error {
	if s.done == nil {
		return fmt.Errorf("channel scheduler bootstrap source was not started")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return s.err
	}
}

func (r *ComputeDomainReconciler) bootstrapCliqueKeys(ctx context.Context) ([]cliqueKey, error) {
	var resourceSlices resourceapi.ResourceSliceList
	if err := r.List(ctx, &resourceSlices); err != nil {
		return nil, fmt.Errorf("list ResourceSlices for scheduler bootstrap: %w", err)
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return nil, fmt.Errorf("list Nodes for scheduler bootstrap: %w", err)
	}
	var domains resourcev1alpha1.ComputeDomainList
	if err := r.List(ctx, &domains); err != nil {
		return nil, fmt.Errorf("list ComputeDomains for scheduler bootstrap: %w", err)
	}
	var claims resourceapi.ResourceClaimList
	if err := r.List(ctx, &claims); err != nil {
		return nil, fmt.Errorf("list ResourceClaims for scheduler bootstrap: %w", err)
	}

	inventory := buildNodeInventory(resourceSlices.Items, nodes.Items, r.cliqueLabel())
	set := map[cliqueKey]struct{}{}
	for key := range inventory.cliqueCapacities {
		set[key] = struct{}{}
	}
	for i := range domains.Items {
		for _, binding := range domains.Items[i].Status.Bindings {
			set[cliqueKey{binding.DriverName, binding.CliqueID}] = struct{}{}
		}
		r.addAssumedKeys(set, domains.Items[i].UID)
	}
	for i := range claims.Items {
		claim := &claims.Items[i]
		if claim.Status.Allocation == nil {
			continue
		}
		for _, allocation := range claim.Status.Allocation.Devices.Results {
			if allocation.Device != constants.ChannelDeviceName {
				continue
			}
			if cliqueID := inventory.nodeCliques[allocation.Pool]; cliqueID != "" {
				set[cliqueKey{DriverName: allocation.Driver, CliqueID: cliqueID}] = struct{}{}
			}
		}
	}
	return sortedCliqueKeys(set), nil
}

func (r *ComputeDomainReconciler) computeDomainsForProfile(
	ctx context.Context,
	_ client.Object,
) []reconcile.Request {
	var domains resourcev1alpha1.ComputeDomainList
	if err := r.List(ctx, &domains); err != nil {
		log.FromContext(ctx).Error(err, "list ComputeDomains after profile change")
		return nil
	}
	requests := make([]reconcile.Request, 0, len(domains.Items))
	for i := range domains.Items {
		if meta.IsStatusConditionTrue(domains.Items[i].Status.Conditions, resourcev1alpha1.ConditionAccepted) {
			continue
		}
		requests = append(requests, reconcile.Request{
			NamespacedName: client.ObjectKeyFromObject(&domains.Items[i]),
		})
	}
	return requests
}

// computeDomainForClaim routes notifications without reading the Domain. The
// reconciliation selects Claims by UID, so a same-name replacement cannot
// inherit the old Domain's Claims.
func (r *ComputeDomainReconciler) computeDomainForClaim(
	_ context.Context,
	object client.Object,
) []reconcile.Request {
	name := object.GetLabels()[constants.ComputeDomainNameLabel]
	if name == "" || object.GetNamespace() == "" || object.GetLabels()[constants.ComputeDomainUIDLabel] == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{
		Namespace: object.GetNamespace(),
		Name:      name,
	}}}
}

// computeDomainsForNode routes Node lifecycle changes to Claims allocated from
// that Node. Domain reconciliation then verifies Claim ownership and publishes
// any binding failure; event routing itself does not read Domain objects.
func (r *ComputeDomainReconciler) computeDomainsForNode(
	ctx context.Context,
	object client.Object,
) []reconcile.Request {
	claims, err := r.claimsForNode(ctx, object.GetName())
	if err != nil {
		log.FromContext(ctx).Error(
			err,
			"route Node claims to ComputeDomains",
			"operation", "route_node_claims",
			"node", object.GetName(),
		)
		return nil
	}
	seen := make(map[types.NamespacedName]struct{})
	requests := make([]reconcile.Request, 0, len(claims))
	for i := range claims {
		for _, request := range r.computeDomainForClaim(ctx, &claims[i]) {
			if _, found := seen[request.NamespacedName]; found {
				continue
			}
			seen[request.NamespacedName] = struct{}{}
			requests = append(requests, request)
		}
	}
	return requests
}

func nodeClaimRoutingPredicate(cliqueLabel string) predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, oldOK := e.ObjectOld.(*corev1.Node)
			newNode, newOK := e.ObjectNew.(*corev1.Node)
			return !oldOK || !newOK || nodeRoutingChanged(oldNode, newNode, cliqueLabel)
		},
	}
}

const (
	schedulerResourceSliceNodeIndex          = "scheduler.resourceSlice.nodeName"
	schedulerResourceClaimDomainUIDIndex     = "scheduler.resourceClaim.computeDomainUID"
	schedulerResourceClaimPoolIndex          = "scheduler.resourceClaim.channelPools"
	schedulerResourceClaimNodeIndex          = "scheduler.resourceClaim.channelNodes"
	schedulerComputeDomainUIDIndex           = "scheduler.computeDomain.uid"
	schedulerComputeDomainBindingCliqueIndex = "scheduler.computeDomain.bindingCliques"
)

type schedulingIndex struct {
	object  client.Object
	field   string
	extract client.IndexerFunc
}

func schedulingIndexes() []schedulingIndex {
	return []schedulingIndex{
		{object: &resourceapi.ResourceSlice{}, field: schedulerResourceSliceNodeIndex, extract: resourceSliceNodeIndexValues},
		{object: &resourceapi.ResourceClaim{}, field: schedulerResourceClaimDomainUIDIndex, extract: resourceClaimDomainUIDIndexValues},
		{object: &resourceapi.ResourceClaim{}, field: schedulerResourceClaimPoolIndex, extract: resourceClaimPoolIndexValues},
		{object: &resourceapi.ResourceClaim{}, field: schedulerResourceClaimNodeIndex, extract: resourceClaimNodeIndexValues},
		{object: &resourcev1alpha1.ComputeDomain{}, field: schedulerComputeDomainUIDIndex, extract: computeDomainUIDIndexValues},
		{object: &resourcev1alpha1.ComputeDomain{}, field: schedulerComputeDomainBindingCliqueIndex, extract: computeDomainBindingCliqueIndexValues},
	}
}

// registerSchedulingIndexes adds informer indexes for event routing. Live claim
// queries use the namespace and domain UID label.
func registerSchedulingIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	for _, index := range schedulingIndexes() {
		if err := indexer.IndexField(ctx, index.object, index.field, index.extract); err != nil {
			return fmt.Errorf("register channel scheduler index %q: %w", index.field, err)
		}
	}
	return nil
}

// Index extractors read persisted API objects, whose required identity fields
// have already passed API validation. Optional Domain labels still need checks.
func resourceSliceNodeIndexValues(object client.Object) []string {
	slice := object.(*resourceapi.ResourceSlice)
	return []string{slice.Spec.Pool.Name}
}

func resourceClaimDomainUIDIndexValues(object client.Object) []string {
	uid := object.GetLabels()[constants.ComputeDomainUIDLabel]
	if uid == "" {
		return nil
	}
	return []string{uid}
}

func resourceClaimPoolIndexValues(object client.Object) []string {
	claim := object.(*resourceapi.ResourceClaim)
	if claim.Status.Allocation == nil {
		return nil
	}
	set := make(map[string]struct{})
	for _, allocation := range claim.Status.Allocation.Devices.Results {
		if allocation.Device != constants.ChannelDeviceName {
			continue
		}
		set[schedulerPoolIndexValue(allocation.Driver, allocation.Pool)] = struct{}{}
	}
	return sortedStrings(set)
}

func resourceClaimNodeIndexValues(object client.Object) []string {
	claim := object.(*resourceapi.ResourceClaim)
	if claim.Status.Allocation == nil {
		return nil
	}
	set := make(map[string]struct{})
	for _, allocation := range claim.Status.Allocation.Devices.Results {
		if allocation.Device == constants.ChannelDeviceName {
			set[allocation.Pool] = struct{}{}
		}
	}
	return sortedStrings(set)
}

func computeDomainUIDIndexValues(object client.Object) []string {
	return []string{string(object.GetUID())}
}

func computeDomainBindingCliqueIndexValues(object client.Object) []string {
	domain := object.(*resourcev1alpha1.ComputeDomain)
	set := make(map[string]struct{})
	for _, binding := range domain.Status.Bindings {
		set[binding.CliqueID] = struct{}{}
	}
	return sortedStrings(set)
}

func schedulerPoolIndexValue(driver, pool string) string {
	return strconv.Itoa(len(driver)) + ":" + driver + pool
}

func sortedStrings(set map[string]struct{}) []string {
	values := make([]string, 0, len(set))
	for value := range set {
		values = append(values, value)
	}
	slices.Sort(values)
	return values
}

func (r *ComputeDomainReconciler) slicesForNode(ctx context.Context, nodeName string) ([]resourceapi.ResourceSlice, error) {
	var list resourceapi.ResourceSliceList
	if err := r.List(ctx, &list, client.MatchingFields{schedulerResourceSliceNodeIndex: nodeName}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *ComputeDomainReconciler) claimsForPool(ctx context.Context, driver, pool string) ([]resourceapi.ResourceClaim, error) {
	var list resourceapi.ResourceClaimList
	if err := r.List(ctx, &list, client.MatchingFields{
		schedulerResourceClaimPoolIndex: schedulerPoolIndexValue(driver, pool),
	}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *ComputeDomainReconciler) claimsForNode(ctx context.Context, nodeName string) ([]resourceapi.ResourceClaim, error) {
	var list resourceapi.ResourceClaimList
	if err := r.List(ctx, &list, client.MatchingFields{
		schedulerResourceClaimNodeIndex: nodeName,
	}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *ComputeDomainReconciler) domainsForUID(ctx context.Context, uid types.UID) ([]resourcev1alpha1.ComputeDomain, error) {
	var list resourcev1alpha1.ComputeDomainList
	if err := r.List(ctx, &list, client.MatchingFields{
		schedulerComputeDomainUIDIndex: string(uid),
	}); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *ComputeDomainReconciler) domainsWithBindingInClique(ctx context.Context, cliqueID string) ([]resourcev1alpha1.ComputeDomain, error) {
	var list resourcev1alpha1.ComputeDomainList
	if err := r.List(ctx, &list, client.MatchingFields{
		schedulerComputeDomainBindingCliqueIndex: cliqueID,
	}, client.UnsafeDisableDeepCopy); err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (r *ComputeDomainReconciler) claimsForDomain(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
) ([]resourceapi.ResourceClaim, error) {
	var claims resourceapi.ResourceClaimList
	if err := r.List(
		ctx,
		&claims,
		client.InNamespace(cd.Namespace),
		client.MatchingFields{schedulerResourceClaimDomainUIDIndex: string(cd.UID)},
	); err != nil {
		return nil, fmt.Errorf("list ResourceClaims for ComputeDomain %s/%s: %w", cd.Namespace, cd.Name, err)
	}
	return claims.Items, nil
}
