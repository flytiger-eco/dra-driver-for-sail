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

package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

const (
	// ConditionAccepted records successful one-time template initialization.
	// Once true, the controller never revokes it for this Domain UID.
	ConditionAccepted = "Accepted"

	ReasonAccepted                      = "Accepted"
	ReasonProfileNotFound               = "ProfileNotFound"
	ReasonProfileReadFailed             = "ProfileReadFailed"
	ReasonInvalidProfile                = "InvalidProfile"
	ReasonDriverNotRegistered           = "DriverNotRegistered"
	ReasonInvalidResourceClaimTemplate  = "InvalidResourceClaimTemplate"
	ReasonResourceClaimTemplateConflict = "ResourceClaimTemplateConflict"
	ReasonResourceClaimTemplateFailed   = "ResourceClaimTemplateFailed"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced,shortName=cd
// +kubebuilder:subresource:status
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="ComputeDomain name must not exceed 63 characters"
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=".status.conditions[?(@.type=='Accepted')].status"
// +kubebuilder:printcolumn:name="Template",type=string,JSONPath=".spec.resourceClaimTemplateName"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// ComputeDomain groups workloads which share one actual channel for the
// selected driver in each hardware clique.
// Its name is limited to 63 characters so Claims can carry it as a label value.
type ComputeDomain struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ComputeDomainSpec   `json:"spec"`
	Status ComputeDomainStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ComputeDomainList contains a list of ComputeDomain objects.
type ComputeDomainList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []ComputeDomain `json:"items"`
}

// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="ComputeDomain spec is immutable"

// ComputeDomainSpec defines the registered driver and the generated
// ResourceClaimTemplate identity.
type ComputeDomainSpec struct {
	// DriverName selects one driver registered through the ComputeDomainProfile
	// ConfigMap.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	DriverName string `json:"driverName"`

	// ResourceClaimTemplateName is the name of the generated template. When
	// omitted, <ComputeDomain name>-channel is used.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ResourceClaimTemplateName string `json:"resourceClaimTemplateName,omitempty"`
}

// ComputeDomainStatus contains controller-owned observed state.
type ComputeDomainStatus struct {
	// ObservedGeneration is the most recent spec generation processed by the
	// controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// Conditions reports initialization results. Accepted=True is permanent.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Bindings is populated by the channel scheduler in phase three. A
	// channel ID is meaningful only within its driver and clique.
	// +optional
	// +listType=map
	// +listMapKey=driverName
	// +listMapKey=cliqueID
	Bindings []ComputeDomainBinding `json:"bindings,omitempty"`
}

// ComputeDomainBinding is a durable actual-channel allocation.
type ComputeDomainBinding struct {
	// +kubebuilder:validation:MinLength=1
	DriverName string `json:"driverName"`
	// +kubebuilder:validation:MinLength=1
	CliqueID string `json:"cliqueID"`
	// +kubebuilder:validation:MinLength=1
	ChannelID string `json:"channelID"`
}
