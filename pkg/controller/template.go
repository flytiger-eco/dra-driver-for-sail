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

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/yaml"
)

// ensureResourceClaimTemplate initializes the template once per domain UID.
// Once Accepted is true, the controller leaves the template alone even if it is deleted.
func (r *ComputeDomainReconciler) ensureResourceClaimTemplate(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
) (bool, error) {
	var authoritative resourcev1alpha1.ComputeDomain
	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(cd), &authoritative); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("authoritatively read ComputeDomain before ResourceClaimTemplate initialization: %w", err)
	}
	if authoritative.UID != cd.UID {
		log.FromContext(ctx).V(2).Info(
			"skipping ResourceClaimTemplate initialization for replaced ComputeDomain",
			"cachedUID", cd.UID,
			"authoritativeUID", authoritative.UID,
		)
		return false, nil
	}
	if !authoritative.DeletionTimestamp.IsZero() ||
		!controllerutil.ContainsFinalizer(&authoritative, constants.ComputeDomainFinalizer) {
		log.FromContext(ctx).V(2).Info(
			"skipping ResourceClaimTemplate initialization for non-active ComputeDomain",
			"deleting", !authoritative.DeletionTimestamp.IsZero(),
			"hasFinalizer", controllerutil.ContainsFinalizer(&authoritative, constants.ComputeDomainFinalizer),
		)
		return false, nil
	}
	// Read Accepted from the API server so informer lag cannot repeat initialization.
	cd.Spec = authoritative.Spec
	cd.Generation = authoritative.Generation
	cd.Status = authoritative.Status

	if meta.IsStatusConditionTrue(cd.Status.Conditions, resourcev1alpha1.ConditionAccepted) {
		return true, nil
	}
	key, err := resourceClaimTemplateKey(cd)
	if err != nil {
		return false, r.reject(ctx, cd, resourcev1alpha1.ReasonInvalidResourceClaimTemplate, err.Error(), nil)
	}
	var existing resourceapi.ResourceClaimTemplate
	readErr := r.APIReader.Get(ctx, key, &existing)

	if readErr == nil {
		if !resourceClaimTemplateOwnedByDomain(&existing, cd) {
			return false, r.reject(
				ctx, cd, resourcev1alpha1.ReasonResourceClaimTemplateConflict,
				fmt.Sprintf("ResourceClaimTemplate %s already exists and is not controlled by this ComputeDomain", key), nil,
			)
		}
		return true, r.setAccepted(ctx, cd, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted,
			fmt.Sprintf("ResourceClaimTemplate %s was initialized", key))
	}
	if !apierrors.IsNotFound(readErr) {
		return false, r.reject(
			ctx, cd, resourcev1alpha1.ReasonResourceClaimTemplateFailed,
			fmt.Sprintf("Failed to read ResourceClaimTemplate %s", key), readErr,
		)
	}

	profiles, err := loadProfiles(ctx, r.Client, r.profileKey())
	if err != nil {
		switch {
		case apierrors.IsNotFound(err):
			return false, r.reject(ctx, cd, resourcev1alpha1.ReasonProfileNotFound,
				fmt.Sprintf("ComputeDomainProfile ConfigMap %s was not found", r.profileKey()), nil)
		default:
			var invalidProfile *invalidProfileError
			if errors.As(err, &invalidProfile) {
				return false, r.reject(ctx, cd, resourcev1alpha1.ReasonInvalidProfile, err.Error(), nil)
			}
			return false, r.reject(ctx, cd, resourcev1alpha1.ReasonProfileReadFailed,
				fmt.Sprintf("Failed to read ComputeDomainProfile ConfigMap %s", r.profileKey()), err)
		}
	}
	desired, err := resourceClaimTemplateFor(cd, profiles)
	if err != nil {
		var unregistered *driverNotRegisteredError
		if errors.As(err, &unregistered) {
			return false, r.reject(ctx, cd, resourcev1alpha1.ReasonDriverNotRegistered, err.Error(), nil)
		}
		return false, r.reject(ctx, cd, resourcev1alpha1.ReasonInvalidResourceClaimTemplate, err.Error(), nil)
	}
	if err := controllerutil.SetControllerReference(cd, desired, r.Scheme); err != nil {
		return false, r.reject(ctx, cd, resourcev1alpha1.ReasonResourceClaimTemplateFailed,
			"Failed to set the ResourceClaimTemplate owner reference", fmt.Errorf("set ResourceClaimTemplate owner: %w", err))
	}
	if createErr := r.Create(ctx, desired); createErr != nil {
		if apierrors.IsAlreadyExists(createErr) {
			return r.acceptResourceClaimTemplateCreateRace(ctx, cd, key, createErr)
		}
		terminating, namespaceErr := r.namespaceTerminating(ctx, cd.Namespace)
		if namespaceErr == nil && terminating {
			return false, nil
		}
		if namespaceErr != nil {
			createErr = errors.Join(createErr, namespaceErr)
		}
		return false, r.reject(ctx, cd, resourcev1alpha1.ReasonResourceClaimTemplateFailed,
			fmt.Sprintf("Failed to create ResourceClaimTemplate %s", key), createErr)
	}
	log.FromContext(ctx).Info("created ResourceClaimTemplate", "resourceClaimTemplate", key.String())
	return true, r.setAccepted(ctx, cd, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted,
		fmt.Sprintf("ResourceClaimTemplate %s was initialized", key))
}

func (r *ComputeDomainReconciler) acceptResourceClaimTemplateCreateRace(
	ctx context.Context,
	cd *resourcev1alpha1.ComputeDomain,
	key types.NamespacedName,
	createErr error,
) (bool, error) {
	var existing resourceapi.ResourceClaimTemplate
	if err := r.APIReader.Get(ctx, key, &existing); err != nil {
		return false, r.reject(ctx, cd, resourcev1alpha1.ReasonResourceClaimTemplateFailed,
			fmt.Sprintf("ResourceClaimTemplate %s appeared during creation but could not be verified", key), errors.Join(createErr, err))
	}
	if !resourceClaimTemplateOwnedByDomain(&existing, cd) {
		return false, r.reject(ctx, cd, resourcev1alpha1.ReasonResourceClaimTemplateConflict,
			fmt.Sprintf("ResourceClaimTemplate %s already exists and is not controlled by this ComputeDomain", key), nil)
	}
	return true, r.setAccepted(ctx, cd, metav1.ConditionTrue, resourcev1alpha1.ReasonAccepted,
		fmt.Sprintf("ResourceClaimTemplate %s was initialized", key))
}

func (r *ComputeDomainReconciler) profileKey() types.NamespacedName {
	namespace := r.ProfileNamespace
	if namespace == "" {
		namespace = constants.DefaultProfileNamespace
	}
	name := r.ProfileName
	if name == "" {
		name = constants.DefaultProfileName
	}
	return types.NamespacedName{Namespace: namespace, Name: name}
}

func resourceClaimTemplateKey(cd *resourcev1alpha1.ComputeDomain) (types.NamespacedName, error) {
	templateName := cd.Spec.ResourceClaimTemplateName
	if templateName == "" {
		templateName = cd.Name + "-channel"
	}
	if problems := validation.IsDNS1123Subdomain(templateName); len(problems) > 0 {
		return types.NamespacedName{}, fmt.Errorf("ResourceClaimTemplate name %q is invalid: %s", templateName, problems[0])
	}
	return types.NamespacedName{Namespace: cd.Namespace, Name: templateName}, nil
}

func resourceClaimTemplateFor(
	cd *resourcev1alpha1.ComputeDomain,
	profiles ProfileSet,
) (*resourceapi.ResourceClaimTemplate, error) {
	key, err := resourceClaimTemplateKey(cd)
	if err != nil {
		return nil, err
	}

	requests, err := requestsForDriver(cd.Spec.DriverName, profiles)
	if err != nil {
		return nil, err
	}

	// Use the UID to distinguish domains recreated under the same name.
	claimLabels := map[string]string{
		constants.ComputeDomainUIDLabel:  string(cd.UID),
		constants.ComputeDomainNameLabel: cd.Name,
	}
	return &resourceapi.ResourceClaimTemplate{
		TypeMeta: metav1.TypeMeta{
			APIVersion: resourceapi.SchemeGroupVersion.String(),
			Kind:       "ResourceClaimTemplate",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      key.Name,
			Namespace: key.Namespace,
			Labels: map[string]string{
				constants.ComputeDomainUIDLabel: string(cd.UID),
			},
		},
		Spec: resourceapi.ResourceClaimTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels: claimLabels,
			},
			Spec: resourceapi.ResourceClaimSpec{
				Devices: resourceapi.DeviceClaim{
					Requests: requests,
				},
			},
		},
	}, nil
}

func resourceClaimTemplateOwnedByDomain(
	template *resourceapi.ResourceClaimTemplate,
	cd *resourcev1alpha1.ComputeDomain,
) bool {
	uid := string(cd.UID)
	return metav1.IsControlledBy(template, cd) &&
		template.Labels[constants.ComputeDomainUIDLabel] == uid &&
		template.Spec.ObjectMeta.Labels[constants.ComputeDomainUIDLabel] == uid
}

// DriverProfile defines the ResourceClaim requests registered for one DRA
// driver. Name is the driver name used by ComputeDomain.spec.driverName.
type DriverProfile struct {
	Name    string         `json:"name"`
	Devices ProfileDevices `json:"devices"`
}

type ProfileDevices struct {
	Requests []resourceapi.DeviceRequest `json:"requests"`
}

// ProfileSet is indexed by ComputeDomain.spec.driverName.
type ProfileSet map[string]DriverProfile

type driverNotRegisteredError struct {
	driverName string
}

func (e *driverNotRegisteredError) Error() string {
	return fmt.Sprintf("driver %q is not registered", e.driverName)
}

type invalidProfileError struct {
	cause error
}

func (e *invalidProfileError) Error() string {
	return e.cause.Error()
}

func (e *invalidProfileError) Unwrap() error {
	return e.cause
}

func loadProfiles(
	ctx context.Context,
	kubeClient client.Client,
	key types.NamespacedName,
) (ProfileSet, error) {
	var configMap corev1.ConfigMap
	if err := kubeClient.Get(ctx, key, &configMap); err != nil {
		return nil, err
	}
	raw, exists := configMap.Data[constants.ProfileDataKey]
	if !exists {
		return nil, &invalidProfileError{cause: fmt.Errorf(
			"ConfigMap %s is missing data key %q",
			key,
			constants.ProfileDataKey,
		)}
	}
	profiles, err := parseProfiles([]byte(raw))
	if err != nil {
		return nil, &invalidProfileError{cause: fmt.Errorf(
			"parse ConfigMap %s data %q: %w",
			key,
			constants.ProfileDataKey,
			err,
		)}
	}
	return profiles, nil
}

func parseProfiles(raw []byte) (ProfileSet, error) {
	var entries []DriverProfile
	if err := yaml.UnmarshalStrict(raw, &entries); err != nil {
		return nil, fmt.Errorf("decode driver profiles: %w", err)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("at least one driver profile is required")
	}

	profiles := make(ProfileSet, len(entries))
	for i := range entries {
		profile := &entries[i]
		if err := validateDriverProfile(profile); err != nil {
			return nil, fmt.Errorf("driver profile %d: %w", i, err)
		}
		if _, exists := profiles[profile.Name]; exists {
			return nil, fmt.Errorf("driver name %q is registered more than once", profile.Name)
		}
		profiles[profile.Name] = *profile
	}
	return profiles, nil
}

// validateDriverProfile requires a single exact request for one device. Template
// generation fills in omitted defaults.
func validateDriverProfile(profile *DriverProfile) error {
	if profile.Name == "" {
		return fmt.Errorf("name must not be empty")
	}
	if len(profile.Name) > 63 {
		return fmt.Errorf("driver name %q is longer than 63 bytes", profile.Name)
	}
	if problems := validation.IsDNS1123Subdomain(profile.Name); len(problems) > 0 {
		return fmt.Errorf("driver name %q is invalid: %s", profile.Name, problems[0])
	}
	if len(profile.Devices.Requests) != 1 {
		return fmt.Errorf("devices.requests must contain exactly one request")
	}

	request := &profile.Devices.Requests[0]
	if request.Exactly == nil || len(request.FirstAvailable) != 0 {
		return fmt.Errorf("devices.requests[0] %q must use exactly", request.Name)
	}
	if request.Exactly.AllocationMode != "" &&
		request.Exactly.AllocationMode != resourceapi.DeviceAllocationModeExactCount {
		return fmt.Errorf(
			"devices.requests[0] %q allocationMode must be ExactCount",
			request.Name,
		)
	}
	if request.Exactly.Count != 0 && request.Exactly.Count != 1 {
		return fmt.Errorf("devices.requests[0] %q count must be 1", request.Name)
	}
	if request.Exactly.AdminAccess != nil && *request.Exactly.AdminAccess {
		return fmt.Errorf(
			"devices.requests[0] %q must not enable adminAccess",
			request.Name,
		)
	}
	return nil
}

func requestsForDriver(driverName string, profiles ProfileSet) ([]resourceapi.DeviceRequest, error) {
	profile, exists := profiles[driverName]
	if !exists {
		return nil, &driverNotRegisteredError{driverName: driverName}
	}
	request := *profile.Devices.Requests[0].DeepCopy()
	if request.Exactly.AllocationMode == "" {
		request.Exactly.AllocationMode = resourceapi.DeviceAllocationModeExactCount
	}
	if request.Exactly.Count == 0 {
		request.Exactly.Count = 1
	}
	return []resourceapi.DeviceRequest{request}, nil
}
