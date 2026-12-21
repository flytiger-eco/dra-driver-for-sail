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

package query

const (
	associationConfirmed = "associated"
	associationPending   = "association-pending"
	associationFiltered  = "details-filtered"
)

// Options describes one read-only query. Argument parsing is owned by the
// command package; Run still validates the values that affect query semantics.
type Options struct {
	CliqueLabel, DeployModeLabel string
	Resource, Name, Namespace    string
	AllNamespaces                bool
	AllHypernodes                bool
	Hypernode, Channel, Domain   string
	DRANamespace, Release        string
	Output                       string
}

type PodReference struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
	Node      string `json:"node,omitempty"`
	Phase     string `json:"phase"`
	Issue     string `json:"issue,omitempty"`
}

type DomainSummary struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
	Driver    string `json:"driver"`
	Bindings  int    `json:"bindings"`
	Pods      int    `json:"pods"`
}

type DomainList struct {
	APIVersion string          `json:"apiVersion"`
	Kind       string          `json:"kind"`
	Items      []DomainSummary `json:"items"`
}

type DomainChannel struct {
	Hypernode string         `json:"hypernode"`
	Driver    string         `json:"driver"`
	Channel   string         `json:"channel"`
	State     string         `json:"state"`
	Pods      []PodReference `json:"pods"`
}

type DomainDetail struct {
	APIVersion     string          `json:"apiVersion"`
	Kind           string          `json:"kind"`
	Namespace      string          `json:"namespace"`
	Name           string          `json:"name"`
	UID            string          `json:"uid"`
	Driver         string          `json:"driver"`
	Channels       []DomainChannel `json:"channels"`
	PendingPods    []PodReference  `json:"pendingPods"`
	UnresolvedPods []PodReference  `json:"unresolvedPods"`
}

type ChannelAllocation struct {
	Hypernode     string         `json:"hypernode"`
	Driver        string         `json:"driver"`
	Channel       string         `json:"channel"`
	ComputeDomain string         `json:"computeDomain"`
	State         string         `json:"state"`
	Pods          []PodReference `json:"pods"`
}

type ChannelsView struct {
	APIVersion string              `json:"apiVersion"`
	Kind       string              `json:"kind"`
	Hypernode  string              `json:"hypernode"`
	Scope      string              `json:"scope"`
	Nodes      int                 `json:"nodes"`
	Dynamic    int                 `json:"dynamic"`
	Ready      int                 `json:"ready"`
	Status     string              `json:"status"`
	Channels   []ChannelAllocation `json:"channels"`
}

// ChannelsList preserves a separate readiness summary for each hypernode.
type ChannelsList struct {
	APIVersion string         `json:"apiVersion"`
	Kind       string         `json:"kind"`
	Items      []ChannelsView `json:"items"`
}
