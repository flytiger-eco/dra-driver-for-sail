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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"tags.cncf.io/container-device-interface/pkg/cdi"
	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

const (
	cdiClaimNamespaceAnnotation   = "resource.t-head.cn/claim-namespace"
	cdiClaimNameAnnotation        = "resource.t-head.cn/claim-name"
	cdiClaimUIDAnnotation         = "resource.t-head.cn/claim-uid"
	cdiComputeDomainUIDAnnotation = "resource.t-head.cn/compute-domain-uid"
	cdiShareIDAnnotation          = "resource.t-head.cn/share-id"
	cdiChannelIDAnnotation        = "resource.t-head.cn/channel-id"
)

type claimCDIMetadata struct {
	Claim            kubeletplugin.NamespacedObject
	ComputeDomainUID types.UID
	ShareID          types.UID
	ChannelID        string
}

func newCDIWriter(root string) *cdi.Cache {
	// CDI v1.1 always returns a non-nil cache and nil error. WriteSpec needs no watcher.
	cache, _ := cdi.NewCache(cdi.WithSpecDirs(root), cdi.WithAutoRefresh(false))
	return cache
}

func writeClaimCDISpec(cache *cdi.Cache, driverName string, metadata claimCDIMetadata, edits cdispec.ContainerEdits) error {
	if err := validateClaimCDIMetadata(metadata); err != nil {
		return err
	}

	vendor := cdiVendor(driverName)
	spec := &cdispec.Spec{
		Version: "0.8.0",
		Kind:    vendor + "/" + constants.CDIChannelClass,
		Annotations: map[string]string{
			cdiClaimNamespaceAnnotation:   metadata.Claim.Namespace,
			cdiClaimNameAnnotation:        metadata.Claim.Name,
			cdiClaimUIDAnnotation:         string(metadata.Claim.UID),
			cdiComputeDomainUIDAnnotation: string(metadata.ComputeDomainUID),
			cdiShareIDAnnotation:          string(metadata.ShareID),
			cdiChannelIDAnnotation:        metadata.ChannelID,
		},
		Devices: []cdispec.Device{{
			Name:           string(metadata.Claim.UID),
			ContainerEdits: edits,
		}},
	}

	name := cdi.GenerateTransientSpecName(vendor, constants.CDIChannelClass, string(metadata.Claim.UID))
	if err := cache.WriteSpec(spec, name); err != nil {
		return fmt.Errorf("write claim CDI spec: %w", err)
	}
	return nil
}

func readClaimCDIMetadata(root, driverName string, claimUID types.UID) (*claimCDIMetadata, error) {
	metadata, _, err := readClaimCDISpec(root, driverName, claimUID)
	return metadata, err
}

func readClaimCDISpec(root, driverName string, claimUID types.UID) (*claimCDIMetadata, *cdispec.ContainerEdits, error) {
	path := claimCDISpecPath(root, driverName, claimUID)
	spec, err := cdi.ReadSpec(path, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read claim CDI spec %q: %w", path, err)
	}

	metadata, err := claimMetadataFromCDISpec(spec.Spec, driverName, claimUID)
	if err != nil {
		return nil, nil, fmt.Errorf("validate claim CDI spec %q: %w", path, err)
	}
	return &metadata, &spec.Devices[0].ContainerEdits, nil
}

// listClaimCDIMetadata returns valid records alongside errors for individual files.
// Writers publish specs by atomic rename, so the initial scan can run unlocked.
func listClaimCDIMetadata(ctx context.Context, root, driverName string) ([]claimCDIMetadata, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read CDI directory: %w", err)
	}

	prefix := cdi.GenerateTransientSpecName(cdiVendor(driverName), constants.CDIChannelClass, "")
	var metadata []claimCDIMetadata
	var errs []error
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, errors.Join(append(errs, err)...)
		}
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if filepath.Ext(name) != ".yaml" {
			continue
		}
		base := strings.TrimSuffix(name, ".yaml")
		if !strings.HasPrefix(base, prefix) {
			continue
		}

		claimUID := types.UID(strings.TrimPrefix(base, prefix))
		if claimUID == "" {
			errs = append(errs, fmt.Errorf("invalid owned claim CDI spec filename %q", filepath.Join(root, name)))
			continue
		}
		claim, err := readClaimCDIMetadata(root, driverName, claimUID)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if claim == nil {
			// The entry was removed after ReadDir. It is already absent.
			continue
		}
		metadata = append(metadata, *claim)
	}
	return metadata, errors.Join(errs...)
}

func deleteClaimCDISpec(root, driverName string, claimUID types.UID) error {
	if err := os.Remove(claimCDISpecPath(root, driverName, claimUID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove claim CDI spec: %w", err)
	}
	return nil
}

func claimCDISpecPath(root, driverName string, claimUID types.UID) string {
	name := cdi.GenerateTransientSpecName(cdiVendor(driverName), constants.CDIChannelClass, string(claimUID)) + ".yaml"
	return filepath.Join(root, name)
}

func claimMetadataFromCDISpec(spec *cdispec.Spec, driverName string, expectedUID types.UID) (claimCDIMetadata, error) {
	expectedKind := cdiVendor(driverName) + "/" + constants.CDIChannelClass
	if spec.Kind != expectedKind {
		return claimCDIMetadata{}, fmt.Errorf("kind %q, want %q", spec.Kind, expectedKind)
	}
	if len(spec.Devices) != 1 {
		return claimCDIMetadata{}, fmt.Errorf("found %d devices, want exactly one device", len(spec.Devices))
	}

	metadata := claimCDIMetadata{
		Claim: kubeletplugin.NamespacedObject{
			NamespacedName: types.NamespacedName{
				Namespace: spec.Annotations[cdiClaimNamespaceAnnotation],
				Name:      spec.Annotations[cdiClaimNameAnnotation],
			},
			UID: types.UID(spec.Annotations[cdiClaimUIDAnnotation]),
		},
		ComputeDomainUID: types.UID(spec.Annotations[cdiComputeDomainUIDAnnotation]),
		ShareID:          types.UID(spec.Annotations[cdiShareIDAnnotation]),
		ChannelID:        spec.Annotations[cdiChannelIDAnnotation],
	}
	if err := validateClaimCDIMetadata(metadata); err != nil {
		return claimCDIMetadata{}, err
	}
	if metadata.Claim.UID != expectedUID {
		return claimCDIMetadata{}, fmt.Errorf("claim UID annotation %q, want %q", metadata.Claim.UID, expectedUID)
	}
	device := &spec.Devices[0]
	if device.Name != string(metadata.Claim.UID) {
		return claimCDIMetadata{}, fmt.Errorf("device name %q, want claim UID %q", device.Name, metadata.Claim.UID)
	}
	return metadata, nil
}

func validateClaimCDIMetadata(metadata claimCDIMetadata) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "claim namespace", value: metadata.Claim.Namespace},
		{name: "claim name", value: metadata.Claim.Name},
		{name: "claim UID", value: string(metadata.Claim.UID)},
		{name: "ComputeDomain UID", value: string(metadata.ComputeDomainUID)},
		{name: "share ID", value: string(metadata.ShareID)},
		{name: "channel ID", value: metadata.ChannelID},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("%s must not be empty", field.name)
		}
	}
	channel, err := strconv.ParseInt(metadata.ChannelID, 10, 64)
	if err != nil || channel <= 0 || strconv.FormatInt(channel, 10) != metadata.ChannelID {
		return fmt.Errorf("channel ID %q must be a canonical positive integer", metadata.ChannelID)
	}
	return nil
}

func cdiVendor(driverName string) string {
	return "k8s." + driverName
}

func claimCDIDeviceID(driverName string, claimUID types.UID) string {
	return fmt.Sprintf("%s/%s=%s", cdiVendor(driverName), constants.CDIChannelClass, claimUID)
}
