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
	"strings"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func TestComputeDomainLogConstructorUsesOneResourceIdentity(t *testing.T) {
	var entries []recordedLogEntry
	base := newRecordingLogger(&entries)
	logger := computeDomainLogConstructor(base)(&ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "default", Name: "domain-a"},
	})
	logger.Info("test message")

	if len(entries) != 1 {
		t.Fatalf("recorded %d log entries, want one", len(entries))
	}
	fields := entries[0].Fields
	if got := fields["ComputeDomain"]; got != "default/domain-a" {
		t.Fatalf("ComputeDomain = %#v, want %q", got, "default/domain-a")
	}
	for _, redundant := range []string{
		"controller", "controllerGroup", "controllerKind", "namespace", "name", "computeDomain",
	} {
		if _, exists := fields[redundant]; exists {
			t.Fatalf("log entry contains redundant field %q: %#v", redundant, fields)
		}
	}
}

type recordedLogEntry struct {
	Message string
	Fields  map[string]any
}

type recordingLogSink struct {
	entries *[]recordedLogEntry
	values  []any
}

func newRecordingLogger(entries *[]recordedLogEntry) logr.Logger {
	return logr.New(&recordingLogSink{entries: entries})
}

func (*recordingLogSink) Init(logr.RuntimeInfo) {}

func (*recordingLogSink) Enabled(int) bool { return true }

func (sink *recordingLogSink) Info(_ int, message string, keysAndValues ...any) {
	fields := make(map[string]any)
	recordLogValues(fields, sink.values...)
	recordLogValues(fields, keysAndValues...)
	*sink.entries = append(*sink.entries, recordedLogEntry{Message: message, Fields: fields})
}

func (sink *recordingLogSink) Error(_ error, _ string, keysAndValues ...any) {
	sink.Info(0, "", keysAndValues...)
}

func (sink *recordingLogSink) WithValues(keysAndValues ...any) logr.LogSink {
	return &recordingLogSink{
		entries: sink.entries,
		values:  append(append([]any(nil), sink.values...), keysAndValues...),
	}
}

func (sink *recordingLogSink) WithName(string) logr.LogSink { return sink }

func recordLogValues(fields map[string]any, keysAndValues ...any) {
	for i := 0; i+1 < len(keysAndValues); i += 2 {
		key, ok := keysAndValues[i].(string)
		if ok {
			fields[key] = keysAndValues[i+1]
		}
	}
}

func TestControllerNameKeepsWorkqueueMetricLabelStable(t *testing.T) {
	if computeDomainControllerName != "compute-domain-controller" {
		t.Fatalf("controller name = %q, want stable workqueue label compute-domain-controller", computeDomainControllerName)
	}
}

func TestComputeDomainForClaimRoutesByNameWithoutLookup(t *testing.T) {
	for _, name := range []string{"training", strings.Repeat("a", 63)} {
		t.Run(name, func(t *testing.T) {
			claim := &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Labels:    map[string]string{constants.ComputeDomainUIDLabel: "domain-uid", "resource.t-head.cn/compute-domain-name": name},
			}}
			base := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
			reconciler := &ComputeDomainReconciler{Client: interceptor.NewClient(base, interceptor.Funcs{
				List: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectList, ...ctrlclient.ListOption) error {
					return fmt.Errorf("event routing must not list ComputeDomains")
				},
				Get: func(context.Context, ctrlclient.WithWatch, ctrlclient.ObjectKey, ctrlclient.Object, ...ctrlclient.GetOption) error {
					return fmt.Errorf("event routing must not fetch ComputeDomains")
				},
			})}
			requests := reconciler.computeDomainForClaim(context.Background(), claim)
			want := types.NamespacedName{Namespace: "default", Name: name}
			if len(requests) != 1 || requests[0].NamespacedName != want {
				t.Fatalf("claim routes = %#v, want one request for %s", requests, want)
			}
		})
	}
}

func TestComputeDomainForClaimIgnoresIncompleteIdentity(t *testing.T) {
	for _, missing := range []string{"namespace", "name", "uid"} {
		t.Run(missing, func(t *testing.T) {
			claim := &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Labels:    map[string]string{constants.ComputeDomainUIDLabel: "domain-uid", "resource.t-head.cn/compute-domain-name": "training"},
			}}
			switch missing {
			case "namespace":
				claim.Namespace = ""
			case "name":
				delete(claim.Labels, "resource.t-head.cn/compute-domain-name")
			case "uid":
				delete(claim.Labels, constants.ComputeDomainUIDLabel)
			}
			reconciler := &ComputeDomainReconciler{Client: fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()}
			if requests := reconciler.computeDomainForClaim(context.Background(), claim); len(requests) != 0 {
				t.Fatalf("claim missing %s routed to %#v", missing, requests)
			}
		})
	}
}

func TestSetupRequiresAPIReader(t *testing.T) {
	reconciler := &ComputeDomainReconciler{}
	if err := reconciler.SetupWithManager(nil); err == nil {
		t.Fatal("setup accepted a reconciler without APIReader")
	}
}

func TestReconcileCreatesResourceClaimTemplateAndAcceptsDomain(t *testing.T) {
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	profile := testProfileConfigMap()
	namespace := testNamespace()
	kubeClient := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd, profile, namespace).
		Build()
	reconciler := &ComputeDomainReconciler{
		Client:           kubeClient,
		APIReader:        kubeClient,
		Scheme:           scheme,
		ProfileNamespace: profile.Namespace,
		ProfileName:      profile.Name,
	}
	_, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: ctrlclient.ObjectKeyFromObject(cd),
	})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	var template resourceapi.ResourceClaimTemplate
	templateKey := types.NamespacedName{Namespace: cd.Namespace, Name: "training-channel"}
	if err := kubeClient.Get(context.Background(), templateKey, &template); err != nil {
		t.Fatalf("get ResourceClaimTemplate: %v", err)
	}
	if !metav1.IsControlledBy(&template, cd) {
		t.Fatal("ResourceClaimTemplate is not controlled by ComputeDomain")
	}
	if got := template.Spec.Labels[constants.ComputeDomainUIDLabel]; got != string(cd.UID) {
		t.Fatalf("claim UID label = %q, want %q", got, cd.UID)
	}
	if got := template.Spec.Labels["resource.t-head.cn/compute-domain-name"]; got != cd.Name {
		t.Fatalf("claim name label = %q, want %q", got, cd.Name)
	}

	var reconciled resourcev1alpha1.ComputeDomain
	if err := kubeClient.Get(
		context.Background(),
		ctrlclient.ObjectKeyFromObject(cd),
		&reconciled,
	); err != nil {
		t.Fatalf("get ComputeDomain: %v", err)
	}
	accepted := meta.FindStatusCondition(reconciled.Status.Conditions, resourcev1alpha1.ConditionAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionTrue {
		t.Fatalf("Accepted condition = %#v, want True", accepted)
	}
	if reconciled.Status.ObservedGeneration != cd.Generation {
		t.Fatalf(
			"observedGeneration = %d, want %d",
			reconciled.Status.ObservedGeneration,
			cd.Generation,
		)
	}
}

func TestReconcileInitializesAfterTemplateConflictIsRemoved(t *testing.T) {
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	conflict := &resourceapi.ResourceClaimTemplate{ObjectMeta: metav1.ObjectMeta{Name: "training-channel", Namespace: cd.Namespace}}
	kubeClient := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd, conflict, testProfileConfigMap(), testNamespace()).
		Build()
	reconciler := &ComputeDomainReconciler{Client: kubeClient, APIReader: kubeClient, Scheme: scheme}
	request := ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(cd)}
	result, err := reconciler.Reconcile(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter <= 0 {
		t.Fatal("template conflict has no owner event to wake this Domain; want a bounded retry")
	}
	if err := kubeClient.Delete(context.Background(), conflict); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("Reconcile() after conflict removal error = %v", err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := kubeClient.Get(context.Background(), request.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	accepted := meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionTrue {
		t.Fatalf("Accepted = %#v, want successful first initialization", accepted)
	}
}

func TestReconcileClassifiesResourceClaimTemplateAlreadyExistsRace(t *testing.T) {
	for _, test := range []struct {
		name       string
		owned      bool
		wantStatus metav1.ConditionStatus
		wantReason string
	}{
		{name: "owned", owned: true, wantStatus: metav1.ConditionTrue, wantReason: resourcev1alpha1.ReasonAccepted},
		{name: "unowned", owned: false, wantStatus: metav1.ConditionFalse, wantReason: resourcev1alpha1.ReasonResourceClaimTemplateConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			scheme := newTestScheme(t)
			cd := testComputeDomain()
			profile := testProfileConfigMap()
			var template *resourceapi.ResourceClaimTemplate
			if test.owned {
				template = testOwnedResourceClaimTemplate(t, scheme, cd)
			} else {
				template = &resourceapi.ResourceClaimTemplate{ObjectMeta: metav1.ObjectMeta{
					Name: cd.Spec.ResourceClaimTemplateName, Namespace: cd.Namespace,
				}}
			}

			baseCache := newIndexedTestClientBuilder(scheme).
				WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
				WithObjects(cd.DeepCopy(), profile, testNamespace()).
				Build()
			profileReads := 0
			writer := interceptor.NewClient(baseCache, interceptor.Funcs{
				Get: func(
					ctx context.Context,
					kubeClient ctrlclient.WithWatch,
					key ctrlclient.ObjectKey,
					object ctrlclient.Object,
					opts ...ctrlclient.GetOption,
				) error {
					if _, isProfile := object.(*corev1.ConfigMap); isProfile {
						profileReads++
						if profileReads > 1 {
							return apierrors.NewInternalError(fmt.Errorf("profile was read more than once"))
						}
					}
					return kubeClient.Get(ctx, key, object, opts...)
				},
				Create: func(
					_ context.Context,
					_ ctrlclient.WithWatch,
					object ctrlclient.Object,
					_ ...ctrlclient.CreateOption,
				) error {
					if _, isTemplate := object.(*resourceapi.ResourceClaimTemplate); isTemplate {
						return apierrors.NewAlreadyExists(
							schema.GroupResource{Group: resourceapi.GroupName, Resource: "resourceclaimtemplates"},
							object.GetName(),
						)
					}
					return fmt.Errorf("unexpected create of %T", object)
				},
			})
			templateReads := 0
			authoritativeBase := newIndexedTestClientBuilder(scheme).
				WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
				WithObjects(cd.DeepCopy(), template, testNamespace()).
				Build()
			authoritative := interceptor.NewClient(authoritativeBase, interceptor.Funcs{
				Get: func(
					ctx context.Context,
					kubeClient ctrlclient.WithWatch,
					key ctrlclient.ObjectKey,
					object ctrlclient.Object,
					opts ...ctrlclient.GetOption,
				) error {
					if _, isTemplate := object.(*resourceapi.ResourceClaimTemplate); isTemplate {
						templateReads++
						if templateReads == 1 {
							return apierrors.NewNotFound(
								schema.GroupResource{Group: resourceapi.GroupName, Resource: "resourceclaimtemplates"},
								key.Name,
							)
						}
					}
					return kubeClient.Get(ctx, key, object, opts...)
				},
			})
			reconciler := &ComputeDomainReconciler{Client: writer, APIReader: authoritative, Scheme: scheme}
			request := ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(cd)}

			if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			if profileReads != 1 || templateReads != 2 {
				t.Fatalf("profile reads = %d, template reads = %d; want 1 and 2", profileReads, templateReads)
			}
			var current resourcev1alpha1.ComputeDomain
			if err := baseCache.Get(context.Background(), request.NamespacedName, &current); err != nil {
				t.Fatal(err)
			}
			accepted := meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
			if accepted == nil || accepted.Status != test.wantStatus || accepted.Reason != test.wantReason {
				t.Fatalf("Accepted = %#v, want status=%s reason=%s", accepted, test.wantStatus, test.wantReason)
			}
			var cachedTemplate resourceapi.ResourceClaimTemplate
			if err := baseCache.Get(context.Background(), ctrlclient.ObjectKeyFromObject(template), &cachedTemplate); !apierrors.IsNotFound(err) {
				t.Fatalf("cached template lookup = %v, want no overwrite/create", err)
			}
		})
	}
}

func TestSetAcceptedPreservesSuccessfulInitialization(t *testing.T) {
	for _, acceptDuringRetry := range []bool{false, true} {
		t.Run(fmt.Sprintf("acceptDuringRetry=%t", acceptDuringRetry), func(t *testing.T) {
			ctx := context.Background()
			stale := testComputeDomain()
			persisted := stale.DeepCopy()
			if !acceptDuringRetry {
				setTestAccepted(persisted, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted)
			}
			base := newIndexedTestClientBuilder(newTestScheme(t)).
				WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
				WithObjects(persisted).Build()
			patchCalls := 0
			writer := interceptor.NewClient(base, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, writer ctrlclient.Client, subresource string, object ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.SubResourcePatchOption) error {
					patchCalls++
					var current resourcev1alpha1.ComputeDomain
					if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(stale), &current); err != nil {
						return err
					}
					setTestAccepted(&current, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted)
					if err := base.Status().Update(ctx, &current); err != nil {
						return err
					}
					return apierrors.NewConflict(schema.GroupResource{Group: resourcev1alpha1.GroupVersion.Group, Resource: "computedomains"}, stale.Name, fmt.Errorf("initialization succeeded before stale rejection"))
				},
			})
			observer := &recordingObserver{}
			reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Observer: observer}
			if err := reconciler.reject(ctx, stale, resourcev1alpha1.ReasonInvalidProfile, "stale initialization failure", nil); err != nil {
				t.Fatal(err)
			}
			var current resourcev1alpha1.ComputeDomain
			if err := base.Get(ctx, ctrlclient.ObjectKeyFromObject(stale), &current); err != nil {
				t.Fatal(err)
			}
			if !meta.IsStatusConditionTrue(current.Status.Conditions, resourcev1alpha1.ConditionAccepted) ||
				!meta.IsStatusConditionTrue(stale.Status.Conditions, resourcev1alpha1.ConditionAccepted) {
				t.Fatal("stale rejection revoked initialization success")
			}
			wantPatches := 0
			if acceptDuringRetry {
				wantPatches = 1
			}
			if patchCalls != wantPatches || len(observer.rejections) != 0 {
				t.Fatalf("patches/rejections = %d/%d, want %d/0", patchCalls, len(observer.rejections), wantPatches)
			}
		})
	}
}

func TestReconcileSkipsWritesWhileNamespaceIsTerminating(t *testing.T) {
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	profile := testProfileConfigMap()
	namespace := testNamespace()
	now := metav1.Now()
	namespace.DeletionTimestamp = &now
	namespace.Finalizers = []string{"kubernetes"}

	kubeClient := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd, profile, namespace).
		Build()
	reconciler := &ComputeDomainReconciler{
		Client:           kubeClient,
		APIReader:        kubeClient,
		Scheme:           scheme,
		ProfileNamespace: profile.Namespace,
		ProfileName:      profile.Name,
	}

	_, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: ctrlclient.ObjectKeyFromObject(cd),
	})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	var template resourceapi.ResourceClaimTemplate
	templateKey := types.NamespacedName{Namespace: cd.Namespace, Name: "training-channel"}
	if err := kubeClient.Get(context.Background(), templateKey, &template); err == nil {
		t.Fatal("ResourceClaimTemplate was created in a terminating namespace")
	} else if !apierrors.IsNotFound(err) {
		t.Fatalf("get ResourceClaimTemplate: %v", err)
	}

	var reconciled resourcev1alpha1.ComputeDomain
	if err := kubeClient.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &reconciled); err != nil {
		t.Fatalf("get ComputeDomain: %v", err)
	}
	if len(reconciled.Status.Conditions) != 0 {
		t.Fatalf("ComputeDomain conditions = %#v, want no status write", reconciled.Status.Conditions)
	}
}

func TestReconcileIgnoresCreateFailureWhenNamespaceStartsTerminating(t *testing.T) {
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	profile := testProfileConfigMap()
	namespace := testNamespace()

	kubeClient := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd, profile, namespace).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(
				ctx context.Context,
				interceptedClient ctrlclient.WithWatch,
				object ctrlclient.Object,
				opts ...ctrlclient.CreateOption,
			) error {
				if _, ok := object.(*resourceapi.ResourceClaimTemplate); ok {
					return apierrors.NewForbidden(
						schema.GroupResource{
							Group:    resourceapi.GroupName,
							Resource: "resourceclaimtemplates",
						},
						object.GetName(),
						fmt.Errorf("namespace is terminating"),
					)
				}
				return interceptedClient.Create(ctx, object, opts...)
			},
		}).
		Build()

	namespaceReads := 0
	apiReader := newIndexedTestClientBuilder(scheme).
		WithObjects(cd.DeepCopy(), namespace).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(
				ctx context.Context,
				interceptedClient ctrlclient.WithWatch,
				key ctrlclient.ObjectKey,
				object ctrlclient.Object,
				opts ...ctrlclient.GetOption,
			) error {
				if currentNamespace, ok := object.(*corev1.Namespace); ok {
					namespaceReads++
					if namespaceReads == 2 {
						*currentNamespace = *testNamespace()
						now := metav1.Now()
						currentNamespace.DeletionTimestamp = &now
						return nil
					}
				}
				return interceptedClient.Get(ctx, key, object, opts...)
			},
		}).
		Build()

	reconciler := &ComputeDomainReconciler{
		Client:           kubeClient,
		APIReader:        apiReader,
		Scheme:           scheme,
		ProfileNamespace: profile.Namespace,
		ProfileName:      profile.Name,
	}

	_, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: ctrlclient.ObjectKeyFromObject(cd),
	})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if namespaceReads != 2 {
		t.Fatalf("namespace reads = %d, want 2", namespaceReads)
	}

	var reconciled resourcev1alpha1.ComputeDomain
	if err := kubeClient.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &reconciled); err != nil {
		t.Fatalf("get ComputeDomain: %v", err)
	}
	if len(reconciled.Status.Conditions) != 0 {
		t.Fatalf("ComputeDomain conditions = %#v, want no status write", reconciled.Status.Conditions)
	}
}

func TestFinalizeRetainsFinalizerWhileResourceClaimExists(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	now := metav1.Now()
	cd.DeletionTimestamp = &now
	claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
	claim.Status.Allocation = nil
	reconciler := testChannelReconciler(t, cd, claim)

	if err := reconciler.finalize(context.Background(), cd); err != nil {
		t.Fatal(err)
	}

	var persisted resourcev1alpha1.ComputeDomain
	if err := reconciler.Get(
		context.Background(),
		ctrlclient.ObjectKeyFromObject(cd),
		&persisted,
	); err != nil {
		t.Fatal(err)
	}
	if len(persisted.Finalizers) != 1 ||
		persisted.Finalizers[0] != constants.ComputeDomainFinalizer {
		t.Fatalf("finalizers = %#v, want ComputeDomain finalizer retained", persisted.Finalizers)
	}
}

func TestFinalizeRemovesFinalizerAfterLastClaim(t *testing.T) {
	for _, terminating := range []bool{false, true} {
		t.Run(fmt.Sprintf("terminatingNamespace=%t", terminating), func(t *testing.T) {
			ctx := context.Background()
			cd := testSchedulingDomain("domain-a")
			now := metav1.Now()
			cd.DeletionTimestamp = &now
			key := cliqueKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a"}
			cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
				DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1",
			}}
			claim := testAllocatedChannelClaim(cd, "claim-a", "worker-a", nil)
			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cd.Namespace}}
			if terminating {
				namespace.DeletionTimestamp = &now
				namespace.Finalizers = []string{"kubernetes"}
			}
			reconciler := testChannelReconciler(t, cd, claim, namespace)
			channel := channelKey{DriverName: key.DriverName, CliqueID: key.CliqueID, ChannelID: "1"}
			if err := reconciler.assumedChannels.record(cd.UID, channel, assumedBindingCommitted); err != nil {
				t.Fatal(err)
			}

			if err := reconciler.finalize(ctx, cd); err != nil {
				t.Fatal(err)
			}
			var retained resourcev1alpha1.ComputeDomain
			if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(cd), &retained); err != nil {
				t.Fatal(err)
			}
			if !controllerutil.ContainsFinalizer(&retained, constants.ComputeDomainFinalizer) {
				t.Fatal("live Claim did not retain ComputeDomain finalizer")
			}
			if _, found := reconciler.assumedChannels.phase(cd.UID, channel); !found {
				t.Fatal("live Claim cleared the channel assumption")
			}

			if err := reconciler.Delete(ctx, claim); err != nil {
				t.Fatal(err)
			}
			if err := reconciler.finalize(ctx, &retained); err != nil {
				t.Fatal(err)
			}
			var finalized resourcev1alpha1.ComputeDomain
			err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(cd), &finalized)
			if err != nil && !apierrors.IsNotFound(err) {
				t.Fatal(err)
			}
			if err == nil && controllerutil.ContainsFinalizer(&finalized, constants.ComputeDomainFinalizer) {
				t.Fatalf("last Claim deletion retained finalizer: %#v", finalized.Finalizers)
			}
			if _, found := reconciler.assumedChannels.phase(cd.UID, channel); found {
				t.Fatal("finalized ComputeDomain retained the channel assumption")
			}
		})
	}
}

func TestFinalizeRetainsFinalizerWhenAuthoritativeReadFails(t *testing.T) {
	for _, test := range []struct {
		name   string
		reader func(ctrlclient.WithWatch) ctrlclient.WithWatch
	}{
		{
			name: "Claim list",
			reader: func(base ctrlclient.WithWatch) ctrlclient.WithWatch {
				return interceptor.NewClient(base, interceptor.Funcs{
					List: func(ctx context.Context, reader ctrlclient.WithWatch, list ctrlclient.ObjectList, opts ...ctrlclient.ListOption) error {
						if _, ok := list.(*resourceapi.ResourceClaimList); ok {
							return apierrors.NewInternalError(apierrors.NewBadRequest("injected Claim list failure"))
						}
						return reader.List(ctx, list, opts...)
					},
				})
			},
		},
		{
			name: "Domain read",
			reader: func(base ctrlclient.WithWatch) ctrlclient.WithWatch {
				return interceptor.NewClient(base, interceptor.Funcs{
					Get: func(ctx context.Context, reader ctrlclient.WithWatch, key ctrlclient.ObjectKey, object ctrlclient.Object, opts ...ctrlclient.GetOption) error {
						if _, ok := object.(*resourcev1alpha1.ComputeDomain); ok {
							return apierrors.NewInternalError(apierrors.NewBadRequest("injected Domain read failure"))
						}
						return reader.Get(ctx, key, object, opts...)
					},
				})
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cd := testSchedulingDomain("domain-a")
			now := metav1.Now()
			cd.DeletionTimestamp = &now
			cd.Status.Bindings = []resourcev1alpha1.ComputeDomainBinding{{
				DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1",
			}}
			namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cd.Namespace}}
			reconciler := testChannelReconciler(t, cd, namespace)
			base := reconciler.Client.(ctrlclient.WithWatch)
			reconciler.APIReader = test.reader(base)

			if err := reconciler.finalize(context.Background(), cd); !apierrors.IsInternalError(err) {
				t.Fatalf("finalize error = %v, want authoritative read failure", err)
			}
			var current resourcev1alpha1.ComputeDomain
			if err := base.Get(context.Background(), ctrlclient.ObjectKeyFromObject(cd), &current); err != nil {
				t.Fatal(err)
			}
			if !controllerutil.ContainsFinalizer(&current, constants.ComputeDomainFinalizer) {
				t.Fatalf("%s failure removed finalizer", test.name)
			}
		})
	}
}

func TestFinalizeIgnoresNotFoundRemovingFinalizer(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	base := testChannelClient(t, cd)
	patchCalls := 0
	wrapped := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(
			_ context.Context,
			_ ctrlclient.WithWatch,
			object ctrlclient.Object,
			_ ctrlclient.Patch,
			_ ...ctrlclient.PatchOption,
		) error {
			patchCalls++
			return apierrors.NewNotFound(
				schema.GroupResource{
					Group:    resourcev1alpha1.GroupVersion.Group,
					Resource: "computedomains",
				},
				object.GetName(),
			)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: wrapped, APIReader: base, Scheme: base.Scheme()}

	if err := reconciler.finalize(context.Background(), cd); err != nil {
		t.Fatalf("finalize() error = %v, want NotFound to be ignored", err)
	}
	if patchCalls != 1 {
		t.Fatalf("finalizer patch calls = %d, want 1", patchCalls)
	}
}

func TestFinalizeForgetsAssumptionWhenDomainIsAlreadyGone(t *testing.T) {
	cd := testSchedulingDomain("domain-a")
	base := testChannelClient(t)
	reconciler := &ComputeDomainReconciler{Client: base, APIReader: base, Scheme: base.Scheme()}
	channel := channelKey{
		DriverName: constants.PPUDriverName,
		CliqueID:   "clique-a",
		ChannelID:  "1",
	}
	if err := reconciler.assumedChannels.record(cd.UID, channel, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}

	if err := reconciler.finalize(context.Background(), cd); err != nil {
		t.Fatalf("finalize() error = %v, want missing Domain ignored", err)
	}
	if _, found := reconciler.assumedChannels.phase(cd.UID, channel); found {
		t.Fatal("missing ComputeDomain retained channel assumption")
	}
}

func TestFinalizePreservesReplacementDomain(t *testing.T) {
	ctx := context.Background()
	stale := testSchedulingDomain("domain-a")
	now := metav1.Now()
	stale.DeletionTimestamp = &now
	replacement := testSchedulingDomain(stale.Name)
	replacement.UID = types.UID("replacement-domain")
	claim := testAllocatedChannelClaim(replacement, "new-claim", "worker-a", nil)
	reconciler := testChannelReconciler(t, replacement, claim)
	channel := channelKey{DriverName: constants.PPUDriverName, CliqueID: "clique-a", ChannelID: "1"}
	if err := reconciler.assumedChannels.record(stale.UID, channel, assumedBindingCommitted); err != nil {
		t.Fatal(err)
	}
	if err := reconciler.finalize(ctx, stale); err != nil {
		t.Fatal(err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(replacement), &current); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(&current, constants.ComputeDomainFinalizer) {
		t.Fatal("stale finalization removed replacement's finalizer while its Claim exists")
	}
	if _, found := reconciler.assumedChannels.phase(stale.UID, channel); found {
		t.Fatal("replaced Domain retained its old assumption")
	}
}

func TestSetAcceptedRejectsReplacementDomain(t *testing.T) {
	ctx := context.Background()
	stale := testComputeDomain()
	replacement := stale.DeepCopy()
	replacement.UID = types.UID("replacement-domain")
	reconciler := testChannelReconciler(t, replacement)
	if err := reconciler.setAccepted(ctx, stale, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted, "old Domain initialized"); !apierrors.IsNotFound(err) {
		t.Fatalf("setAccepted error = %v, want old-object NotFound", err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := reconciler.Get(ctx, ctrlclient.ObjectKeyFromObject(replacement), &current); err != nil {
		t.Fatal(err)
	}
	if meta.IsStatusConditionTrue(current.Status.Conditions, resourcev1alpha1.ConditionAccepted) {
		t.Fatal("stale initialization accepted the replacement Domain")
	}
}

func TestSetAcceptedStopsConflictRetryOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	domain := testComputeDomain()
	reconciler := testChannelReconciler(t, domain)
	base := reconciler.Client.(ctrlclient.WithWatch)
	patches := 0
	reconciler.Client = interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(context.Context, ctrlclient.Client, string, ctrlclient.Object, ctrlclient.Patch, ...ctrlclient.SubResourcePatchOption) error {
			patches++
			cancel()
			return apierrors.NewConflict(resourcev1alpha1.GroupVersion.WithResource("computedomains").GroupResource(), domain.Name, fmt.Errorf("injected status conflict"))
		},
	})
	if err := reconciler.setAccepted(ctx, domain, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted, "initialized"); !errors.Is(err, context.Canceled) {
		t.Fatalf("setAccepted error = %v, want context cancellation", err)
	}
	if patches != 1 {
		t.Fatalf("status patches after cancellation = %d, want 1", patches)
	}
}

func TestFinalizerPatchPreservesConcurrentWriter(t *testing.T) {
	ctx := context.Background()
	domain := testSchedulingDomain("domain-a")
	domain.Finalizers = nil
	base := testChannelClient(t, domain)
	req := ctrl.Request{NamespacedName: ctrlclient.ObjectKeyFromObject(domain)}
	const otherFinalizer = "example.org/retain"
	writer := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, c ctrlclient.WithWatch, obj ctrlclient.Object, patch ctrlclient.Patch, opts ...ctrlclient.PatchOption) error {
			var concurrent resourcev1alpha1.ComputeDomain
			if err := c.Get(ctx, req.NamespacedName, &concurrent); err != nil {
				return err
			}
			if controllerutil.AddFinalizer(&concurrent, otherFinalizer) {
				if err := c.Update(ctx, &concurrent); err != nil {
					return err
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	r := &ComputeDomainReconciler{Client: writer, APIReader: base}
	if _, err := r.Reconcile(ctx, req); !apierrors.IsConflict(err) {
		t.Fatalf("concurrent metadata update returned %v, want Conflict", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := base.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	if !controllerutil.ContainsFinalizer(&current, otherFinalizer) || !controllerutil.ContainsFinalizer(&current, constants.ComputeDomainFinalizer) {
		t.Fatalf("retry did not preserve both finalizers: %v", current.Finalizers)
	}
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for name, add := range map[string]func(*runtime.Scheme) error{
		"core":          corev1.AddToScheme,
		"resource.k8s":  resourceapi.AddToScheme,
		"ComputeDomain": resourcev1alpha1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("register %s scheme: %v", name, err)
		}
	}
	return scheme
}

func testComputeDomain() *resourcev1alpha1.ComputeDomain {
	return &resourcev1alpha1.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "training",
			Namespace:  "default",
			UID:        types.UID("domain-uid"),
			Generation: 3,
			Finalizers: []string{constants.ComputeDomainFinalizer},
		},
		Spec: resourcev1alpha1.ComputeDomainSpec{
			DriverName:                "compute-domain.example.com",
			ResourceClaimTemplateName: "training-channel",
		},
	}
}

func testProfileConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      constants.DefaultProfileName,
			Namespace: constants.DefaultProfileNamespace,
		},
		Data: map[string]string{
			constants.ProfileDataKey: `
- name: compute-domain.example.com
  devices:
    requests:
    - name: channel
      exactly:
        deviceClassName: compute-domain-channel.example.com
        allocationMode: ExactCount
        count: 1
`,
		},
	}
}

func testNamespace() *corev1.Namespace {
	return &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "default"},
	}
}

func setTestAccepted(cd *resourcev1alpha1.ComputeDomain, status metav1.ConditionStatus, reason string) {
	meta.SetStatusCondition(&cd.Status.Conditions, metav1.Condition{
		Type:               resourcev1alpha1.ConditionAccepted,
		Status:             status,
		ObservedGeneration: cd.Generation,
		Reason:             reason,
		Message:            reason,
	})
	cd.Status.ObservedGeneration = cd.Generation
}

func testOwnedResourceClaimTemplate(
	t *testing.T,
	scheme *runtime.Scheme,
	cd *resourcev1alpha1.ComputeDomain,
) *resourceapi.ResourceClaimTemplate {
	t.Helper()
	template, err := resourceClaimTemplateFor(cd, ProfileSet{
		cd.Spec.DriverName: {
			Name: cd.Spec.DriverName,
			Devices: ProfileDevices{Requests: []resourceapi.DeviceRequest{{
				Name: "channel",
				Exactly: &resourceapi.ExactDeviceRequest{
					DeviceClassName: "compute-domain-channel.example.com",
					AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
					Count:           1,
				},
			}}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := controllerutil.SetControllerReference(cd, template, scheme); err != nil {
		t.Fatal(err)
	}
	return template
}

// Keep cache-backed tests on the same field-index contract as the manager.
func newIndexedTestClientBuilder(scheme *runtime.Scheme) *fake.ClientBuilder {
	builder := fake.NewClientBuilder().WithScheme(scheme)
	for _, index := range schedulingIndexes() {
		builder.WithIndex(index.object, index.field, index.extract)
	}
	return builder
}
