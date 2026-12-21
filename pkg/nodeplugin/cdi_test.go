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

package nodeplugin

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"tags.cncf.io/container-device-interface/pkg/cdi"
	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

func TestClaimCDISpecMetadataRoundTrip(t *testing.T) {
	root := filepath.Join(t.TempDir(), "cdi")
	metadata := testClaimCDIMetadata("claim-a")
	edits := testClaimCDIEdits()

	if err := writeClaimCDISpec(newCDIWriter(root), constants.PPUDriverName, metadata, edits); err != nil {
		t.Fatalf("writeClaimCDISpec() error = %v", err)
	}

	got, err := readClaimCDIMetadata(root, constants.PPUDriverName, metadata.Claim.UID)
	if err != nil {
		t.Fatalf("readClaimCDIMetadata() error = %v", err)
	}
	if got == nil {
		t.Fatal("readClaimCDIMetadata() = nil, want stored spec")
	}
	if *got != metadata {
		t.Fatalf("metadata = %#v, want %#v", *got, metadata)
	}

	listed, err := listClaimCDIMetadata(t.Context(), root, constants.PPUDriverName)
	if err != nil {
		t.Fatalf("listClaimCDIMetadata() error = %v", err)
	}
	if len(listed) != 1 || listed[0] != metadata {
		t.Fatalf("listClaimCDIMetadata() = %#v, want round-tripped spec", listed)
	}

	cache, _ := cdi.NewCache(cdi.WithSpecDirs(root), cdi.WithAutoRefresh(false))
	device := cache.GetDevice("k8s.compute-domain.t-head.cn/channel=claim-a")
	if device == nil {
		t.Fatal("written CDI device not visible to runtime cache")
	}
	if len(device.ContainerEdits.DeviceNodes) != 1 || device.ContainerEdits.DeviceNodes[0].Path != "/dev/alixpu-caps-imex-channels/channel3" {
		t.Fatalf("CDI device edits = %#v, want channel3 device node", device.ContainerEdits)
	}
}

func TestReadClaimCDISpecReturnsNilWhenAbsent(t *testing.T) {
	got, err := readClaimCDIMetadata(filepath.Join(t.TempDir(), "missing"), constants.PPUDriverName, "claim-a")
	if err != nil {
		t.Fatalf("readClaimCDIMetadata() error = %v", err)
	}
	if got != nil {
		t.Fatalf("readClaimCDIMetadata() = %#v, want nil", got)
	}
}

func TestWriteClaimCDISpecRejectsIncompleteState(t *testing.T) {
	validMetadata := testClaimCDIMetadata("claim-a")
	validEdits := testClaimCDIEdits()

	for _, test := range []struct {
		name     string
		metadata claimCDIMetadata
		edits    cdispec.ContainerEdits
		want     string
	}{
		{name: "missing namespace", metadata: func() claimCDIMetadata { m := validMetadata; m.Claim.Namespace = ""; return m }(), edits: validEdits, want: "claim namespace"},
		{name: "missing name", metadata: func() claimCDIMetadata { m := validMetadata; m.Claim.Name = ""; return m }(), edits: validEdits, want: "claim name"},
		{name: "missing claim UID", metadata: func() claimCDIMetadata { m := validMetadata; m.Claim.UID = ""; return m }(), edits: validEdits, want: "claim UID"},
		{name: "missing ComputeDomain UID", metadata: func() claimCDIMetadata { m := validMetadata; m.ComputeDomainUID = ""; return m }(), edits: validEdits, want: "ComputeDomain UID"},
		{name: "missing share", metadata: func() claimCDIMetadata { m := validMetadata; m.ShareID = ""; return m }(), edits: validEdits, want: "share ID"},
		{name: "missing channel", metadata: func() claimCDIMetadata { m := validMetadata; m.ChannelID = ""; return m }(), edits: validEdits, want: "channel ID"},
		{name: "noncanonical channel", metadata: func() claimCDIMetadata { m := validMetadata; m.ChannelID = "03"; return m }(), edits: validEdits, want: "canonical positive integer"},
		{name: "empty edits", metadata: validMetadata, edits: cdispec.ContainerEdits{}, want: "write claim CDI spec"},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := writeClaimCDISpec(newCDIWriter(t.TempDir()), constants.PPUDriverName, test.metadata, test.edits)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("writeClaimCDISpec() error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestReadClaimCDISpecRejectsMalformedOwnedState(t *testing.T) {
	root := t.TempDir()
	metadata := testClaimCDIMetadata("claim-a")

	for _, test := range []struct {
		name string
		yaml string
		want string
	}{
		{
			name: "missing metadata",
			yaml: `cdiVersion: 0.8.0
kind: k8s.compute-domain.t-head.cn/channel
devices:
- name: claim-a
  containerEdits:
    env: ["A=B"]
`,
			want: "claim namespace",
		},
		{
			name: "noncanonical channel",
			yaml: strings.Replace(validClaimCDIYAML, `channel-id: "3"`, `channel-id: "03"`, 1),
			want: "canonical positive integer",
		},
		{
			name: "wrong kind",
			yaml: strings.Replace(validClaimCDIYAML,
				"kind: k8s.compute-domain.t-head.cn/channel",
				"kind: k8s.other.example.com/channel",
				1,
			),
			want: "kind",
		},
		{
			name: "claim UID annotation mismatch",
			yaml: strings.Replace(validClaimCDIYAML,
				"claim-uid: claim-a",
				"claim-uid: claim-b",
				1,
			),
			want: "claim UID annotation",
		},
		{
			name: "device name mismatch",
			yaml: strings.Replace(validClaimCDIYAML,
				"- name: claim-a",
				"- name: claim-b",
				1,
			),
			want: "device name",
		},
		{
			name: "multiple devices",
			yaml: `cdiVersion: 0.8.0
kind: k8s.compute-domain.t-head.cn/channel
annotations:
  resource.t-head.cn/claim-namespace: default
  resource.t-head.cn/claim-name: workload
  resource.t-head.cn/claim-uid: claim-a
  resource.t-head.cn/compute-domain-uid: domain-a
  resource.t-head.cn/share-id: share-a
  resource.t-head.cn/channel-id: "3"
devices:
- name: claim-a
  containerEdits:
    env: ["A=B"]
- name: claim-b
  containerEdits:
    env: ["A=B"]
`,
			want: "exactly one device",
		},
		{
			name: "empty edits",
			yaml: `cdiVersion: 0.8.0
kind: k8s.compute-domain.t-head.cn/channel
annotations:
  resource.t-head.cn/claim-namespace: default
  resource.t-head.cn/claim-name: workload
  resource.t-head.cn/claim-uid: claim-a
  resource.t-head.cn/compute-domain-uid: domain-a
  resource.t-head.cn/share-id: share-a
  resource.t-head.cn/channel-id: "3"
devices:
- name: claim-a
  containerEdits: {}
`,
			want: "device edits",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := claimCDISpecPath(root, constants.PPUDriverName, metadata.Claim.UID)
			if err := os.WriteFile(path, []byte(test.yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := readClaimCDIMetadata(root, constants.PPUDriverName, metadata.Claim.UID)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("readClaimCDIMetadata() error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestListClaimCDISpecsIgnoresForeignFilesAndRejectsMalformedOwnedFile(t *testing.T) {
	root := t.TempDir()
	if err := writeClaimCDISpec(newCDIWriter(root), constants.PPUDriverName, testClaimCDIMetadata("claim-a"), testClaimCDIEdits()); err != nil {
		t.Fatal(err)
	}
	if err := writeClaimCDISpec(newCDIWriter(root), "other.example.com", testClaimCDIMetadata("foreign"), testClaimCDIEdits()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "unrelated.yaml"), []byte("not: [valid"), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := listClaimCDIMetadata(t.Context(), root, constants.PPUDriverName)
	if err != nil {
		t.Fatalf("listClaimCDIMetadata() error = %v", err)
	}
	if len(got) != 1 || got[0].Claim.UID != "claim-a" {
		t.Fatalf("listClaimCDIMetadata() = %#v, want only PPU claim-a", got)
	}

	ownedPath := claimCDISpecPath(root, constants.PPUDriverName, "broken")
	if err := os.WriteFile(ownedPath, []byte("not: [valid"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = listClaimCDIMetadata(t.Context(), root, constants.PPUDriverName)
	if err == nil || !strings.Contains(err.Error(), filepath.Base(ownedPath)) {
		t.Fatalf("listClaimCDIMetadata() error = %v, want malformed owned file path", err)
	}
}

func TestDeleteClaimCDISpecIsExactAndIdempotent(t *testing.T) {
	root := t.TempDir()
	metadata := testClaimCDIMetadata("claim-a")
	if err := writeClaimCDISpec(newCDIWriter(root), constants.PPUDriverName, metadata, testClaimCDIEdits()); err != nil {
		t.Fatal(err)
	}
	if err := writeClaimCDISpec(newCDIWriter(root), "other.example.com", metadata, testClaimCDIEdits()); err != nil {
		t.Fatal(err)
	}

	for range 2 {
		if err := deleteClaimCDISpec(root, constants.PPUDriverName, metadata.Claim.UID); err != nil {
			t.Fatalf("deleteClaimCDISpec() error = %v", err)
		}
	}
	if got, err := readClaimCDIMetadata(root, constants.PPUDriverName, metadata.Claim.UID); err != nil || got != nil {
		t.Fatalf("deleted PPU spec = %#v, error = %v", got, err)
	}
	if got, err := readClaimCDIMetadata(root, "other.example.com", metadata.Claim.UID); err != nil || got == nil {
		t.Fatalf("foreign driver spec = %#v, error = %v, want preserved", got, err)
	}
}

func TestWriteClaimCDISpecReportsFilesystemErrorsWithoutPartialSpec(t *testing.T) {
	root := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(root, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	err := writeClaimCDISpec(newCDIWriter(root), constants.PPUDriverName, testClaimCDIMetadata("claim-a"), testClaimCDIEdits())
	if err == nil || !strings.Contains(err.Error(), "write claim CDI spec") {
		t.Fatalf("writeClaimCDISpec() error = %v, want filesystem error", err)
	}
	if matches, globErr := filepath.Glob(root + "*"); globErr != nil || len(matches) != 1 {
		t.Fatalf("partial paths = %v, glob error = %v, want only root file", matches, globErr)
	}
}

func testClaimCDIMetadata(uid types.UID) claimCDIMetadata {
	return claimCDIMetadata{
		Claim: kubeletplugin.NamespacedObject{
			NamespacedName: types.NamespacedName{Namespace: "default", Name: "workload"},
			UID:            uid,
		},
		ComputeDomainUID: "domain-a",
		ShareID:          "share-a",
		ChannelID:        "3",
	}
}

func testClaimCDIEdits() cdispec.ContainerEdits {
	mode := os.FileMode(0o666)
	return cdispec.ContainerEdits{
		DeviceNodes: []*cdispec.DeviceNode{{
			Path:        "/dev/alixpu-caps-imex-channels/channel3",
			Type:        "c",
			Major:       509,
			Minor:       3,
			FileMode:    &mode,
			Permissions: "rw",
		}},
	}
}

const validClaimCDIYAML = `cdiVersion: 0.8.0
kind: k8s.compute-domain.t-head.cn/channel
annotations:
  resource.t-head.cn/claim-namespace: default
  resource.t-head.cn/claim-name: workload
  resource.t-head.cn/claim-uid: claim-a
  resource.t-head.cn/compute-domain-uid: domain-a
  resource.t-head.cn/share-id: share-a
  resource.t-head.cn/channel-id: "3"
devices:
- name: claim-a
  containerEdits:
    env: ["A=B"]
`
