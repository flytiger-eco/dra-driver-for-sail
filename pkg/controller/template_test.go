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
	"strings"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestResourceClaimTemplateFor(t *testing.T) {
	cd := &resourcev1alpha1.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "training",
			Namespace: "default",
			UID:       types.UID("domain-uid"),
		},
		Spec: resourcev1alpha1.ComputeDomainSpec{
			DriverName:                "compute-domain.example.com",
			ResourceClaimTemplateName: "training-channel",
		},
	}
	profiles := ProfileSet{
		"compute-domain.example.com": {
			Name: "compute-domain.example.com",
			Devices: ProfileDevices{
				Requests: []resourceapi.DeviceRequest{
					{
						Name: "channel",
						Exactly: &resourceapi.ExactDeviceRequest{
							DeviceClassName: "channel.example.com",
							AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
							Count:           1,
						},
					},
				},
			},
		},
	}

	template, err := resourceClaimTemplateFor(cd, profiles)
	if err != nil {
		t.Fatalf("resourceClaimTemplateFor() error = %v", err)
	}
	if template.Name != "training-channel" || template.Namespace != "default" {
		t.Fatalf("unexpected template identity: %s/%s", template.Namespace, template.Name)
	}
	if got := template.Labels[constants.ComputeDomainUIDLabel]; got != "domain-uid" {
		t.Fatalf("template ComputeDomain UID label = %q, want domain-uid", got)
	}
	if got := template.Spec.Labels[constants.ComputeDomainUIDLabel]; got != "domain-uid" {
		t.Fatalf("claim ComputeDomain UID label = %q, want domain-uid", got)
	}
	if got := template.Spec.Labels["resource.t-head.cn/compute-domain-name"]; got != "training" {
		t.Fatalf("claim ComputeDomain name label = %q, want training", got)
	}

	requests := template.Spec.Spec.Devices.Requests
	if len(requests) != 1 || requests[0].Exactly == nil {
		t.Fatalf("unexpected requests: %#v", requests)
	}
	if requests[0].Exactly.DeviceClassName != "channel.example.com" {
		t.Fatalf("unexpected DeviceClass: %q", requests[0].Exactly.DeviceClassName)
	}
}

func TestResourceClaimTemplateForUsesDefaultName(t *testing.T) {
	cd := &resourcev1alpha1.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "training",
			Namespace: "default",
			UID:       types.UID("domain-uid"),
		},
		Spec: resourcev1alpha1.ComputeDomainSpec{
			DriverName: "compute-domain.example.com",
		},
	}
	profiles := validProfilesForTest()

	template, err := resourceClaimTemplateFor(cd, profiles)
	if err != nil {
		t.Fatalf("resourceClaimTemplateFor() error = %v", err)
	}
	if template.Name != "training-channel" {
		t.Fatalf("template name = %q, want training-channel", template.Name)
	}
}

func TestResourceClaimTemplateForRejectsUnregisteredDriver(t *testing.T) {
	cd := &resourcev1alpha1.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{Name: "training", UID: types.UID("domain-uid")},
		Spec: resourcev1alpha1.ComputeDomainSpec{
			DriverName: "missing.example.com",
		},
	}

	if _, err := resourceClaimTemplateFor(cd, validProfilesForTest()); err == nil {
		t.Fatal("resourceClaimTemplateFor() succeeded with an unregistered driver")
	}
}

func TestResourceClaimTemplateForPreservesMaximumLengthDomainName(t *testing.T) {
	cd := testComputeDomain()
	cd.Name = strings.Repeat("a", 63)
	template, err := resourceClaimTemplateFor(cd, validProfilesForTest())
	if err != nil {
		t.Fatal(err)
	}
	if got := template.Spec.Labels["resource.t-head.cn/compute-domain-name"]; got != cd.Name {
		t.Fatalf("claim Domain name = %q, want the full %q", got, cd.Name)
	}
}

func validProfilesForTest() ProfileSet {
	return ProfileSet{
		"compute-domain.example.com": testProfile(
			"compute-domain.example.com",
			"channel",
		),
	}
}

func testProfile(driverName, requestName string) DriverProfile {
	return DriverProfile{
		Name: driverName,
		Devices: ProfileDevices{
			Requests: []resourceapi.DeviceRequest{
				{
					Name: requestName,
					Exactly: &resourceapi.ExactDeviceRequest{
						DeviceClassName: "compute-domain-channel.example.com",
						AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
						Count:           1,
					},
				},
			},
		},
	}
}

func TestParseProfiles(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{
			name: "default single allocation",
			raw: `
- name: compute-domain.example.com
  devices:
    requests:
    - name: channel
      exactly:
        deviceClassName: compute-domain-channel.example.com
`,
		},
		{
			name: "explicit single allocation",
			raw: `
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

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			profiles, err := parseProfiles([]byte(tt.raw))
			if err != nil {
				t.Fatalf("parseProfiles() error = %v", err)
			}
			profile, exists := profiles["compute-domain.example.com"]
			if !exists {
				t.Fatal("compute-domain.example.com profile was not indexed")
			}
			if len(profile.Devices.Requests) != 1 {
				t.Fatalf("request count = %d, want 1", len(profile.Devices.Requests))
			}
			if profile.Name != "compute-domain.example.com" {
				t.Fatalf("profile name = %q, want driver name", profile.Name)
			}
		})
	}
}

func TestRequestsForDriverDefaultsSingleAllocationAndReturnsCopy(t *testing.T) {
	profiles, err := parseProfiles([]byte(`
- name: compute-domain.example.com
  devices:
    requests:
    - name: channel
      exactly:
        deviceClassName: compute-domain-channel.example.com
`))
	if err != nil {
		t.Fatalf("parseProfiles() error = %v", err)
	}

	requests, err := requestsForDriver("compute-domain.example.com", profiles)
	if err != nil {
		t.Fatalf("requestsForDriver() error = %v", err)
	}
	if len(requests) != 1 || requests[0].Exactly == nil {
		t.Fatalf("requestsForDriver() = %#v, want one exactly request", requests)
	}
	if requests[0].Exactly.AllocationMode != resourceapi.DeviceAllocationModeExactCount {
		t.Fatalf("allocationMode = %q, want ExactCount", requests[0].Exactly.AllocationMode)
	}
	if requests[0].Exactly.Count != 1 {
		t.Fatalf("count = %d, want 1", requests[0].Exactly.Count)
	}

	requests[0].Exactly.DeviceClassName = "mutated.example.com"
	requestsAgain, err := requestsForDriver("compute-domain.example.com", profiles)
	if err != nil {
		t.Fatalf("second requestsForDriver() error = %v", err)
	}
	if got := requestsAgain[0].Exactly.DeviceClassName; got != "compute-domain-channel.example.com" {
		t.Fatalf("second deviceClassName = %q, want original profile value", got)
	}
}

func TestParseProfilesRejectsAdminAccess(t *testing.T) {
	_, err := parseProfiles([]byte(`
- name: compute-domain.example.com
  devices:
    requests:
    - name: channel
      exactly:
        deviceClassName: compute-domain-channel.example.com
        adminAccess: true
`))
	if err == nil || !strings.Contains(err.Error(), "adminAccess") {
		t.Fatalf("parseProfiles() error = %v, want adminAccess rejection", err)
	}
}

func TestParseProfilesRejectsNonSingleAllocationRequests(t *testing.T) {
	tests := []struct {
		name    string
		request string
		wantErr string
	}{
		{
			name: "multiple requests",
			request: `
    - name: channel-a
      exactly:
        deviceClassName: compute-domain-channel.example.com
    - name: channel-b
      exactly:
        deviceClassName: compute-domain-channel.example.com`,
			wantErr: "exactly one request",
		},
		{
			name: "first available",
			request: `
    - name: channel
      firstAvailable:
      - name: preferred
        deviceClassName: compute-domain-channel.example.com`,
			wantErr: "must use exactly",
		},
		{
			name: "all matching devices",
			request: `
    - name: channel
      exactly:
        deviceClassName: compute-domain-channel.example.com
        allocationMode: All`,
			wantErr: "allocationMode",
		},
		{
			name: "two devices",
			request: `
    - name: channel
      exactly:
        deviceClassName: compute-domain-channel.example.com
        allocationMode: ExactCount
        count: 2`,
			wantErr: "count",
		},
		{
			name: "negative device count",
			request: `
    - name: channel
      exactly:
        deviceClassName: compute-domain-channel.example.com
        allocationMode: ExactCount
        count: -1`,
			wantErr: "count",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := parseProfiles([]byte(`
- name: compute-domain.example.com
  devices:
    requests:` + tt.request + "\n"))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("parseProfiles() error = %v, want rejection containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestParseProfilesRejectsDuplicateDrivers(t *testing.T) {
	_, err := parseProfiles([]byte(`
- name: compute-domain.example.com
  devices:
    requests:
    - name: channel-a
      exactly:
        deviceClassName: compute-domain-channel.example.com
- name: compute-domain.example.com
  devices:
    requests:
    - name: channel-b
      exactly:
        deviceClassName: compute-domain-channel.example.com
`))
	if err == nil || !strings.Contains(err.Error(), "registered more than once") {
		t.Fatalf("parseProfiles() error = %v, want duplicate driver rejection", err)
	}
}

func TestParseProfilesUsesStrictSchema(t *testing.T) {
	_, err := parseProfiles([]byte(`
- name: compute-domain.example.com
  unexpected: true
  devices:
    requests:
    - name: channel
      exactly:
        deviceClassName: compute-domain-channel.example.com
`))
	if err == nil || !strings.Contains(err.Error(), "unexpected") {
		t.Fatalf("parseProfiles() error = %v, want unknown field rejection", err)
	}
}

func TestReconcileRejectsUnownedResourceClaimTemplate(t *testing.T) {
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	profile := testProfileConfigMap()
	namespace := testNamespace()
	conflict := &resourceapi.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "training-channel",
			Namespace: cd.Namespace,
		},
	}
	kubeClient := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd, profile, conflict, namespace).
		Build()
	reconciler := &ComputeDomainReconciler{
		Client:           kubeClient,
		APIReader:        kubeClient,
		Scheme:           scheme,
		ProfileNamespace: profile.Namespace,
		ProfileName:      profile.Name,
	}
	observer := &recordingObserver{}
	reconciler.Observer = observer

	_, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: client.ObjectKeyFromObject(cd),
	})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	var reconciled resourcev1alpha1.ComputeDomain
	if err := kubeClient.Get(
		context.Background(),
		client.ObjectKeyFromObject(cd),
		&reconciled,
	); err != nil {
		t.Fatalf("get ComputeDomain: %v", err)
	}
	accepted := meta.FindStatusCondition(reconciled.Status.Conditions, resourcev1alpha1.ConditionAccepted)
	if accepted == nil ||
		accepted.Status != metav1.ConditionFalse ||
		accepted.Reason != resourcev1alpha1.ReasonResourceClaimTemplateConflict {
		t.Fatalf("Accepted condition = %#v, want ResourceClaimTemplateConflict", accepted)
	}
	if len(observer.rejections) != 1 || observer.rejections[0] != resourcev1alpha1.ReasonResourceClaimTemplateConflict {
		t.Fatalf("rejection events = %#v, want one template conflict", observer.rejections)
	}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: client.ObjectKeyFromObject(cd),
	}); err != nil {
		t.Fatalf("repeated Reconcile() error = %v", err)
	}
	if len(observer.rejections) != 1 {
		t.Fatalf("repeated reconcile emitted another rejection: %#v", observer.rejections)
	}
}

func TestReconcileEstablishedTemplateDoesNotReadCurrentProfileOrCompareSpec(t *testing.T) {
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	setTestAccepted(cd, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted)
	template := testOwnedResourceClaimTemplate(t, scheme, cd)
	// An established template is a snapshot. Its request no longer has to match
	// whatever the current profile would generate.
	template.Spec.Spec.Devices.Requests = nil
	badProfile := testProfileConfigMap()
	badProfile.Data[constants.ProfileDataKey] = "not: [valid"
	kubeClient := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd, template, badProfile, testNamespace()).
		Build()
	reconciler := &ComputeDomainReconciler{Client: kubeClient, APIReader: kubeClient, Scheme: scheme}

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cd)}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(cd), &current); err != nil {
		t.Fatal(err)
	}
	accepted := meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionTrue || accepted.Reason != resourcev1alpha1.ReasonAccepted {
		t.Fatalf("Accepted = %#v, want established", accepted)
	}
	if err := kubeClient.Delete(context.Background(), badProfile); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cd)}); err != nil {
		t.Fatalf("Reconcile() after profile deletion error = %v", err)
	}
}

func TestReconcileKeepsAcceptedAfterTemplateDeletion(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	setTestAccepted(cd, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted)
	template := testOwnedResourceClaimTemplate(t, scheme, cd)
	base := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd, template, testNamespace()).Build()
	if err := base.Delete(ctx, template); err != nil {
		t.Fatal(err)
	}
	reader := interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, reader client.WithWatch, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
			if _, ok := object.(*resourceapi.ResourceClaimTemplate); ok {
				return fmt.Errorf("accepted Domain must not read its template again")
			}
			return reader.Get(ctx, key, object, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: base, APIReader: reader, Scheme: scheme}
	for i := 0; i < 3; i++ {
		if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cd)}); err != nil {
			t.Fatal(err)
		}
	}
	var current resourcev1alpha1.ComputeDomain
	if err := base.Get(ctx, client.ObjectKeyFromObject(cd), &current); err != nil {
		t.Fatal(err)
	}
	if !meta.IsStatusConditionTrue(current.Status.Conditions, resourcev1alpha1.ConditionAccepted) {
		t.Fatalf("Accepted changed after template deletion: %#v", current.Status.Conditions)
	}
	var missing resourceapi.ResourceClaimTemplate
	if err := base.Get(ctx, client.ObjectKeyFromObject(template), &missing); !apierrors.IsNotFound(err) {
		t.Fatalf("deleted template lookup = %v, want NotFound without rebuilding", err)
	}
}

func TestReconcileKeepsAcceptedAfterTemplateIdentityChanges(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*resourceapi.ResourceClaimTemplate)
	}{
		{
			name: "different controller owner",
			mutate: func(template *resourceapi.ResourceClaimTemplate) {
				template.OwnerReferences[0].UID = types.UID("different-domain-uid")
			},
		},
		{
			name: "outer UID label mismatch",
			mutate: func(template *resourceapi.ResourceClaimTemplate) {
				template.Labels[constants.ComputeDomainUIDLabel] = "different-domain-uid"
			},
		},
		{
			name: "inner UID label mismatch",
			mutate: func(template *resourceapi.ResourceClaimTemplate) {
				template.Spec.ObjectMeta.Labels[constants.ComputeDomainUIDLabel] = "different-domain-uid"
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			scheme := newTestScheme(t)
			cd := testComputeDomain()
			setTestAccepted(cd, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted)
			template := testOwnedResourceClaimTemplate(t, scheme, cd)
			test.mutate(template)
			base := newIndexedTestClientBuilder(scheme).
				WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
				WithObjects(cd, template, testNamespace()).
				Build()
			createCalls := 0
			writer := interceptor.NewClient(base, interceptor.Funcs{
				Create: func(
					ctx context.Context,
					kubeClient client.WithWatch,
					object client.Object,
					opts ...client.CreateOption,
				) error {
					if _, isTemplate := object.(*resourceapi.ResourceClaimTemplate); isTemplate {
						createCalls++
					}
					return kubeClient.Create(ctx, object, opts...)
				},
			})
			reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: scheme}
			request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cd)}

			if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			if createCalls != 0 {
				t.Fatalf("ResourceClaimTemplate create calls = %d, want 0", createCalls)
			}
			var current resourcev1alpha1.ComputeDomain
			if err := base.Get(context.Background(), request.NamespacedName, &current); err != nil {
				t.Fatal(err)
			}
			accepted := meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
			if accepted == nil || accepted.Status != metav1.ConditionTrue || accepted.Reason != resourcev1alpha1.ReasonAccepted {
				t.Fatalf("Accepted = %#v, want initialization success preserved", accepted)
			}
		})
	}
}

func TestReconcileAcceptsAuthoritativeControlledTemplateWithoutProfile(t *testing.T) {
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	template := testOwnedResourceClaimTemplate(t, scheme, cd)
	cacheClient := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd.DeepCopy(), testNamespace()).
		Build()
	authoritative := newIndexedTestClientBuilder(scheme).
		WithObjects(cd.DeepCopy(), template, testNamespace()).
		Build()
	reconciler := &ComputeDomainReconciler{Client: cacheClient, APIReader: authoritative, Scheme: scheme}

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cd)}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := cacheClient.Get(context.Background(), client.ObjectKeyFromObject(cd), &current); err != nil {
		t.Fatal(err)
	}
	accepted := meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionTrue || accepted.Reason != resourcev1alpha1.ReasonAccepted {
		t.Fatalf("Accepted = %#v, want authoritative existing template accepted", accepted)
	}
}

func TestReconcileUsesAuthoritativeAcceptedStateBeforeTemplateCreation(t *testing.T) {
	scheme := newTestScheme(t)
	cached := testComputeDomain()
	authoritativeDomain := cached.DeepCopy()
	setTestAccepted(authoritativeDomain, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted)
	baseCache := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cached, testProfileConfigMap(), testNamespace()).
		Build()
	createCalls := 0
	writer := interceptor.NewClient(baseCache, interceptor.Funcs{
		Create: func(
			ctx context.Context,
			kubeClient client.WithWatch,
			object client.Object,
			opts ...client.CreateOption,
		) error {
			if _, isTemplate := object.(*resourceapi.ResourceClaimTemplate); isTemplate {
				createCalls++
			}
			return kubeClient.Create(ctx, object, opts...)
		},
	})
	authoritative := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(authoritativeDomain, testNamespace()).
		Build()
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: authoritative, Scheme: scheme}
	initialized, err := reconciler.ensureResourceClaimTemplate(context.Background(), cached)
	if err != nil || !initialized {
		t.Fatalf("ensureResourceClaimTemplate() = %t, %v, want initialized", initialized, err)
	}
	if createCalls != 0 {
		t.Fatalf("ResourceClaimTemplate create calls = %d, want 0", createCalls)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := authoritative.Get(context.Background(), client.ObjectKeyFromObject(cached), &current); err != nil {
		t.Fatal(err)
	}
	accepted := meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionTrue || accepted.Reason != resourcev1alpha1.ReasonAccepted {
		t.Fatalf("Accepted = %#v, want authoritative success preserved", accepted)
	}
	if !meta.IsStatusConditionTrue(cached.Status.Conditions, resourcev1alpha1.ConditionAccepted) {
		t.Fatal("cached initialization candidate did not adopt authoritative success")
	}
}

func TestReconcileDoesNotInitializeReplacedAuthoritativeComputeDomain(t *testing.T) {
	scheme := newTestScheme(t)
	cached := testComputeDomain()
	replacement := cached.DeepCopy()
	replacement.UID = types.UID("replacement-domain-uid")
	baseCache := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cached, testProfileConfigMap(), testNamespace()).
		Build()
	createCalls := 0
	writer := interceptor.NewClient(baseCache, interceptor.Funcs{
		Create: func(
			ctx context.Context,
			kubeClient client.WithWatch,
			object client.Object,
			opts ...client.CreateOption,
		) error {
			if _, isTemplate := object.(*resourceapi.ResourceClaimTemplate); isTemplate {
				createCalls++
			}
			return kubeClient.Create(ctx, object, opts...)
		},
	})
	authoritative := newIndexedTestClientBuilder(scheme).
		WithObjects(replacement, testNamespace()).Build()
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: authoritative, Scheme: scheme}

	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cached)}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if createCalls != 0 {
		t.Fatalf("ResourceClaimTemplate create calls = %d, want 0 for replaced UID", createCalls)
	}
}

func TestReconcileRetriesAcceptedStatusFromExistingTemplateWithoutProfile(t *testing.T) {
	scheme := newTestScheme(t)
	cd := testComputeDomain()
	template := testOwnedResourceClaimTemplate(t, scheme, cd)
	base := newIndexedTestClientBuilder(scheme).
		WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
		WithObjects(cd, template, testNamespace()).
		Build()
	statusWrites := 0
	writer := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(
			ctx context.Context,
			kubeClient client.Client,
			subResourceName string,
			object client.Object,
			patch client.Patch,
			opts ...client.SubResourcePatchOption,
		) error {
			if _, isDomain := object.(*resourcev1alpha1.ComputeDomain); isDomain {
				statusWrites++
				if statusWrites == 1 {
					return apierrors.NewInternalError(fmt.Errorf("injected Accepted status failure"))
				}
			}
			return kubeClient.SubResource(subResourceName).Patch(ctx, object, patch, opts...)
		},
	})
	reconciler := &ComputeDomainReconciler{Client: writer, APIReader: base, Scheme: scheme}
	request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cd)}
	if _, err := reconciler.Reconcile(context.Background(), request); err == nil {
		t.Fatal("first Reconcile() succeeded despite injected status failure")
	}
	if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
		t.Fatalf("second Reconcile() error = %v", err)
	}
	var current resourcev1alpha1.ComputeDomain
	if err := base.Get(context.Background(), request.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	accepted := meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
	if accepted == nil || accepted.Status != metav1.ConditionTrue {
		t.Fatalf("Accepted = %#v, want retry from existing template to succeed", accepted)
	}
}

func TestReconcileRecoversInitialProfileFailure(t *testing.T) {
	for _, test := range []struct {
		name          string
		initial       *corev1.ConfigMap
		initialReason string
	}{
		{name: "not found", initialReason: resourcev1alpha1.ReasonProfileNotFound},
		{name: "invalid", initial: func() *corev1.ConfigMap {
			profile := testProfileConfigMap()
			profile.Data[constants.ProfileDataKey] = "not: [valid"
			return profile
		}(), initialReason: resourcev1alpha1.ReasonInvalidProfile},
	} {
		t.Run(test.name, func(t *testing.T) {
			scheme := newTestScheme(t)
			cd := testComputeDomain()
			objects := []client.Object{cd, testNamespace()}
			if test.initial != nil {
				objects = append(objects, test.initial)
			}
			kubeClient := newIndexedTestClientBuilder(scheme).
				WithStatusSubresource(&resourcev1alpha1.ComputeDomain{}).
				WithObjects(objects...).
				Build()
			reconciler := &ComputeDomainReconciler{Client: kubeClient, APIReader: kubeClient, Scheme: scheme}
			request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cd)}

			if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
				t.Fatalf("initial Reconcile() error = %v", err)
			}
			var current resourcev1alpha1.ComputeDomain
			if err := kubeClient.Get(context.Background(), request.NamespacedName, &current); err != nil {
				t.Fatal(err)
			}
			accepted := meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
			if accepted == nil || accepted.Reason != test.initialReason {
				t.Fatalf("initial Accepted = %#v, want %s", accepted, test.initialReason)
			}
			fixed := testProfileConfigMap()
			if test.initial == nil {
				if err := kubeClient.Create(context.Background(), fixed); err != nil {
					t.Fatal(err)
				}
			} else {
				var persisted corev1.ConfigMap
				if err := kubeClient.Get(context.Background(), client.ObjectKeyFromObject(test.initial), &persisted); err != nil {
					t.Fatal(err)
				}
				persisted.Data = fixed.Data
				if err := kubeClient.Update(context.Background(), &persisted); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := reconciler.Reconcile(context.Background(), request); err != nil {
				t.Fatalf("Reconcile() after profile repair error = %v", err)
			}
			if err := kubeClient.Get(context.Background(), request.NamespacedName, &current); err != nil {
				t.Fatal(err)
			}
			accepted = meta.FindStatusCondition(current.Status.Conditions, resourcev1alpha1.ConditionAccepted)
			if accepted == nil || accepted.Status != metav1.ConditionTrue || accepted.Reason != resourcev1alpha1.ReasonAccepted {
				t.Fatalf("Accepted after profile repair = %#v, want initialized", accepted)
			}
		})
	}
}

func TestComputeDomainsForProfileRetriesOnlyUnacceptedDomains(t *testing.T) {
	scheme := newTestScheme(t)
	uninitialized := testComputeDomain()
	uninitialized.Name = "uninitialized"
	established := testComputeDomain()
	established.Name = "established"
	setTestAccepted(established, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted)
	rejected := testComputeDomain()
	rejected.Name = "rejected"
	setTestAccepted(rejected, metav1.ConditionFalse, resourcev1alpha1.ReasonInvalidProfile)
	kubeClient := newIndexedTestClientBuilder(scheme).
		WithObjects(uninitialized, established, rejected).Build()
	reconciler := &ComputeDomainReconciler{Client: kubeClient}

	requests := reconciler.computeDomainsForProfile(context.Background(), testProfileConfigMap())
	if len(requests) != 2 {
		t.Fatalf("profile requests = %#v, want uninitialized and rejected Domains", requests)
	}
	for _, request := range requests {
		if request.Name != uninitialized.Name && request.Name != rejected.Name {
			t.Fatalf("profile change retried initialized Domain %q", request.Name)
		}
	}
}
