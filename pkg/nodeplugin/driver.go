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
	"reflect"
	"time"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"

	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/dynamic-resource-allocation/resourceslice"
	"k8s.io/klog/v2"
	"tags.cncf.io/container-device-interface/pkg/cdi"
)

const (
	// DefaultCDIRoot is the runtime-scanned directory for generated CDI specs.
	DefaultCDIRoot               = "/var/run/cdi"
	resourceClaimRetryMaxTimeout = 45 * time.Second
)

type Config struct {
	NodeName               string
	RegistrarDirectoryPath string
	PluginsDirectoryPath   string
	CDIRoot                string
}

type Driver struct {
	cdiWriter *cdi.Cache
	config    Config
	nodeInfo  channelprovider.NodeInfo
	provider  channelprovider.Provider
	// getClaim is bound to the typed API client before cleanup starts.
	getClaim   func(ctx context.Context, namespace, name string) (*resourceapi.ResourceClaim, error)
	helper     *kubeletplugin.Helper
	runContext context.Context
	cancel     context.CancelCauseFunc
}

func Start(
	ctx context.Context,
	config Config,
	client kubernetes.Interface,
	provider channelprovider.Provider,
) (*Driver, error) {
	if config.NodeName == "" {
		return nil, fmt.Errorf("node name must not be empty")
	}
	if client == nil {
		return nil, fmt.Errorf("Kubernetes client must not be nil")
	}
	if provider == nil {
		return nil, fmt.Errorf("channel provider must not be nil")
	}
	info := provider.NodeInfo()
	if err := channelprovider.ValidateNodeInfo(info); err != nil {
		return nil, fmt.Errorf("validate provider node info: %w", err)
	}
	pluginDataDirectory := filepath.Join(config.PluginsDirectoryPath, info.DriverName)
	if err := os.MkdirAll(pluginDataDirectory, 0o750); err != nil {
		return nil, fmt.Errorf("create plugin data directory: %w", err)
	}
	runContext, cancel := context.WithCancelCause(ctx)
	driver := newDriver(config, info, provider)
	driver.getClaim = func(ctx context.Context, namespace, name string) (*resourceapi.ResourceClaim, error) {
		return client.ResourceV1().ResourceClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	}
	driver.runContext, driver.cancel = runContext, cancel
	helper, err := kubeletplugin.Start(
		runContext,
		driver,
		kubeletplugin.KubeClient(client),
		kubeletplugin.NodeName(config.NodeName),
		kubeletplugin.DriverName(info.DriverName),
		// DaemonSets replace the old Pod before starting the new one, so use
		// fixed sockets. The CDI lock coordinates RPCs and background cleanup.
		kubeletplugin.Serialize(false),
		kubeletplugin.RegistrarDirectoryPath(config.RegistrarDirectoryPath),
		kubeletplugin.PluginDataDirectoryPath(pluginDataDirectory),
	)
	if err != nil {
		cancel(nil)
		return nil, fmt.Errorf("start DRA kubelet plugin: %w", err)
	}
	driver.helper = helper

	// Pool.Generation is intentionally left at zero. The ResourceSlice
	// controller advances it whenever the published device snapshot changes.
	resources := resourceslice.DriverResources{
		Pools: map[string]resourceslice.Pool{
			config.NodeName: {
				Slices: []resourceslice.Slice{{Devices: resourceDevices(info)}},
			},
		},
	}
	if err := helper.PublishResources(runContext, resources); err != nil {
		helper.Stop()
		cancel(nil)
		return nil, fmt.Errorf("publish channel ResourceSlice: %w", err)
	}

	klog.InfoS(
		"published ComputeDomain channel resources",
		"node", config.NodeName,
		"driver", info.DriverName,
		"channelCapacity", info.ChannelCapacity,
	)
	go driver.runPeriodicCleanup(runContext)
	return driver, nil
}

func newDriver(config Config, info channelprovider.NodeInfo, provider channelprovider.Provider) *Driver {
	if config.CDIRoot == "" {
		config.CDIRoot = DefaultCDIRoot
	}
	return &Driver{
		config:    config,
		cdiWriter: newCDIWriter(config.CDIRoot),
		nodeInfo:  info,
		provider:  provider,
	}
}

func (d *Driver) Stop() {
	if d == nil {
		return
	}
	if d.cancel != nil {
		d.cancel(nil)
	}
	if d.helper != nil {
		d.helper.Stop()
	}
}

// A fatal helper error can itself wrap context.Canceled. Keep its origin
// explicit so Wait does not mistake it for a shutdown signal.
type fatalHelperError struct{ error }

func (e fatalHelperError) Unwrap() error { return e.error }

// Wait exposes background failures to the process owner. A signal or Stop is a
// normal shutdown; a fatal helper error must make main exit with a failure.
func (d *Driver) Wait() error {
	<-d.runContext.Done()
	err := context.Cause(d.runContext)
	if failure, ok := err.(fatalHelperError); ok {
		return failure.error
	}
	// On Go 1.26.1, signal.NotifyContext sets Err to context.Canceled
	// but its signal-specific cause does not wrap context.Canceled.
	if d.runContext.Err() == context.Canceled {
		return nil
	}
	return err
}

// PrepareResourceClaims receives existing, allocated Claims with matching UIDs
// from the kubelet helper. This layer validates the current binding and
// persists node-local preparation; it does not repeat the helper's API checks.
func (d *Driver) PrepareResourceClaims(ctx context.Context, claims []*resourceapi.ResourceClaim) (map[types.UID]kubeletplugin.PrepareResult, error) {
	results := make(map[types.UID]kubeletplugin.PrepareResult, len(claims))
	claimsByUID := make(map[types.UID]*resourceapi.ResourceClaim, len(claims))
	uids := make([]types.UID, 0, len(claims))
	for _, claim := range claims {
		claimsByUID[claim.UID] = claim
		uids = append(uids, claim.UID)
	}
	errs := retryClaimOperations(ctx, uids, func(ctx context.Context, uid types.UID) error {
		devices, err := d.prepareClaim(ctx, claimsByUID[uid])
		results[uid] = kubeletplugin.PrepareResult{Devices: devices, Err: err}
		return err
	})
	for uid, err := range errs {
		if err != nil {
			results[uid] = kubeletplugin.PrepareResult{Err: err}
		}
	}
	return results, nil
}

// A CDI file is a cached rendering of the current allocation. Never use it
// as a fallback when the Claim no longer carries a valid binding.
func (d *Driver) prepareClaim(ctx context.Context, claim *resourceapi.ResourceClaim) ([]kubeletplugin.Device, error) {
	// Only a new RPC will fetch a fresh Claim snapshot.
	metadata, err := d.resolvePreparation(claim)
	if err != nil {
		return nil, permanent(fmt.Errorf("ResourceClaim %s/%s: %w", claim.Namespace, claim.Name, err))
	}
	unlock, err := d.lockNodeOperation(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()

	current, storedEdits, err := readClaimCDISpec(d.config.CDIRoot, d.nodeInfo.DriverName, claim.UID)
	if err != nil {
		return nil, err
	}
	if current != nil {
		if current.Claim != metadata.Claim || current.ComputeDomainUID != metadata.ComputeDomainUID {
			return nil, permanent(fmt.Errorf("ResourceClaim %s/%s CDI ownership does not match the request", claim.Namespace, claim.Name))
		}
		if current.ShareID == metadata.ShareID && current.ChannelID != metadata.ChannelID {
			return nil, permanent(fmt.Errorf("channel changed for the same share ID %q", metadata.ShareID))
		}
	}
	edits, err := d.provider.PrepareChannel(ctx, metadata.ChannelID)
	if err != nil {
		return nil, fmt.Errorf("provider prepare channel %q: %w", metadata.ChannelID, err)
	}
	if current == nil || *current != metadata || !reflect.DeepEqual(*storedEdits, edits) {
		if err := writeClaimCDISpec(d.cdiWriter, d.nodeInfo.DriverName, metadata, edits); err != nil {
			return nil, err
		}
	}

	result := claim.Status.Allocation.Devices.Results[0]
	return []kubeletplugin.Device{{
		Requests:     []string{result.Request},
		PoolName:     result.Pool,
		DeviceName:   result.Device,
		CDIDeviceIDs: []string{claimCDIDeviceID(result.Driver, claim.UID)},
		ShareID:      result.ShareID,
	}}, nil
}

func (d *Driver) UnprepareResourceClaims(ctx context.Context, claims []kubeletplugin.NamespacedObject) (map[types.UID]error, error) {
	uids := make([]types.UID, 0, len(claims))
	for _, claim := range claims {
		uids = append(uids, claim.UID)
	}
	return retryClaimOperations(ctx, uids, d.unprepareClaim), nil
}

// unprepareClaim validates persisted ownership before removing only this Claim's
// CDI file. There is no separate provider state to release; absence is success.
func (d *Driver) unprepareClaim(ctx context.Context, uid types.UID) error {
	unlock, err := d.lockNodeOperation(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	metadata, err := readClaimCDIMetadata(d.config.CDIRoot, d.nodeInfo.DriverName, uid)
	if err != nil || metadata == nil {
		return err
	}
	return deleteClaimCDISpec(d.config.CDIRoot, d.nodeInfo.DriverName, uid)
}

func (d *Driver) HandleError(ctx context.Context, err error, msg string) {
	utilruntime.HandleErrorWithContext(ctx, err, msg)
	if !errors.Is(err, kubeletplugin.ErrRecoverable) && d.cancel != nil {
		d.cancel(fatalHelperError{fmt.Errorf("%s: %w", msg, err)})
	}
}
