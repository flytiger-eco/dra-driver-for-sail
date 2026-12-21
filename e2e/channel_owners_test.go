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

package main

import (
	"context"
	"strings"
	"testing"

	resourcev1alpha1 "github.com/flytiger-eco/dra-driver-for-sail/api/resource/v1alpha1"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestValidateClusterChannelOwnersChecksAllNamespaces(t *testing.T) {
	const driver = "target.example.com"
	scheme := oracleTestScheme(t)
	first := boundDomain("namespace-a", "first", "uid-a", driver, "clique-a", "7")
	second := boundDomain("namespace-b", "second", "uid-b", driver, "clique-a", "7")
	second.Labels = map[string]string{caseLabel: "some-other-case", runLabel: "some-other-run"}
	r := &runner{
		cfg:    config{Namespace: "namespace-a", Driver: driver, RunID: "current-run"},
		client: ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(first, second).Build(),
	}

	err := r.validateClusterChannelOwners(context.Background(), "current-case")
	if err == nil {
		t.Fatal("validateClusterChannelOwners() did not detect a cluster-wide duplicate owner")
	}
	for _, want := range []string{"namespace-a/first", "namespace-b/second", "target.example.com,clique-a,7"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

func TestValidateChannelOwnersIgnoresUnrelatedDrivers(t *testing.T) {
	const driver = "target.example.com"
	domains := []resourcev1alpha1.ComputeDomain{
		*boundDomain("namespace-a", "target", "uid-a", driver, "clique-a", "7"),
		*boundDomain("namespace-b", "unrelated", "uid-b", "other.example.com", "clique-a", "7"),
	}
	if err := validateChannelOwners(domains, driver); err != nil {
		t.Fatalf("validateChannelOwners() rejected an unrelated driver: %v", err)
	}
	// Even malformed status from a different driver is outside this driver's
	// channel space and must not turn this acceptance run into a false failure.
	domains[1].Status.Bindings[0].ChannelID = "07"
	if err := validateChannelOwners(domains, driver); err != nil {
		t.Fatalf("validateChannelOwners() validated an unrelated driver: %v", err)
	}
}

func TestValidateChannelOwnersRejectsNonCanonicalTargetChannel(t *testing.T) {
	domain := boundDomain("namespace-a", "target", "uid-a", "target.example.com", "clique-a", "07")
	if err := validateChannelOwners([]resourcev1alpha1.ComputeDomain{*domain}, "target.example.com"); err == nil {
		t.Fatal("validateChannelOwners() accepted a non-canonical target channel")
	}
}

func oracleTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for name, add := range map[string]func(*runtime.Scheme) error{
		"core":           corev1.AddToScheme,
		"resource":       resourceapi.AddToScheme,
		"compute-domain": resourcev1alpha1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("add %s types to scheme: %v", name, err)
		}
	}
	return scheme
}

func boundDomain(namespace, name string, uid types.UID, driver, clique, channel string) *resourcev1alpha1.ComputeDomain {
	return &resourcev1alpha1.ComputeDomain{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: uid},
		Status: resourcev1alpha1.ComputeDomainStatus{Bindings: []resourcev1alpha1.ComputeDomainBinding{{
			DriverName: driver,
			CliqueID:   clique,
			ChannelID:  channel,
		}}},
	}
}

func TestClaimChannelDataUsesCurrentShare(t *testing.T) {
	r := &runner{cfg: config{Driver: defaultDriver}}
	node := &topologyNode{Name: "worker"}
	topo := &topology{PoolNode: map[string]string{"worker": "worker"}}
	share := types.UID("current")
	current, previous := string(share), "previous"
	allocation := resourceapi.DeviceRequestAllocationResult{Driver: defaultDriver, Pool: node.Name, Device: constants.ChannelDeviceName, ShareID: &share}
	status := resourceapi.AllocatedDeviceStatus{
		Driver: allocation.Driver, Pool: allocation.Pool, Device: allocation.Device, ShareID: &current,
		Conditions: []metav1.Condition{{Type: constants.ChannelBoundCondition, Status: metav1.ConditionTrue}},
		Data:       &runtime.RawExtension{Raw: []byte(`{"channelID":"7","computeDomainUID":"domain"}`)},
	}
	stale := status
	stale.ShareID, stale.Data = &previous, nil
	claim := &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{constants.ComputeDomainUIDLabel: "domain"}}}
	claim.Status.Allocation = &resourceapi.AllocationResult{Devices: resourceapi.DeviceAllocationResult{Results: []resourceapi.DeviceRequestAllocationResult{allocation}}}
	claim.Status.Devices = []resourceapi.AllocatedDeviceStatus{stale, status}
	data, err := r.claimChannelData(claim, node, topo)
	if err != nil || data.ChannelID != "7" || data.ComputeDomainUID != "domain" {
		t.Fatalf("current share = %+v, %v", data, err)
	}
	claim.Status.Devices[0] = status
	if _, err := r.claimChannelData(claim, node, topo); err == nil {
		t.Fatal("accepted duplicate status for current share")
	}
	claim.Status.Devices = claim.Status.Devices[:1]
	claim.Status.Devices[0].Data = nil
	if _, err := r.claimChannelData(claim, node, topo); err == nil {
		t.Fatal("accepted Bound without channel data")
	}
}
