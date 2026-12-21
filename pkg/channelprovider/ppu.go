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

package channelprovider

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	"k8s.io/klog/v2"
	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

const (
	PPUChannelDeviceName      = "alixpu-caps-imex-channels"
	DefaultPPUDeviceRoot      = "/dev/alixpu-caps-imex-channels"
	DefaultPPUDeviceCountPath = "/host/proc/driver/alixpu/ppus"
	ppuChannelCountPath       = "/sys/module/alixpu/parameters/ImexChannelCount"
)

// Config identifies the host interfaces used to discover PPU resources. Mock
// skips hardware discovery and creates the development provider instead.
type Config struct {
	Mock            bool
	ProcDevicesPath string
	DeviceCountPath string
	DeviceRoot      string
}

type ppuProvider struct {
	info            NodeInfo
	procDevicesPath string
	deviceRoot      string
	deviceMajor     int
}

// New constructs the local PPU channel provider.
func New(config Config) (Provider, error) {
	if config.Mock {
		return newMockPPU(config.DeviceRoot), nil
	}
	if config.ProcDevicesPath == "" {
		config.ProcDevicesPath = "/proc/devices"
	}
	if config.DeviceCountPath == "" {
		config.DeviceCountPath = DefaultPPUDeviceCountPath
	}
	if config.DeviceRoot == "" {
		config.DeviceRoot = DefaultPPUDeviceRoot
	}

	deviceCount, err := nodeDeviceCount(config.DeviceCountPath)
	if err != nil {
		return nil, fmt.Errorf("discover ppu device count: %w", err)
	}
	info := NodeInfo{
		DriverName:      constants.PPUDriverName,
		ChannelCapacity: deviceCount,
	}
	deviceMajor, err := deviceMajor(config.ProcDevicesPath, PPUChannelDeviceName)
	if err != nil {
		return nil, err
	}

	if data, err := os.ReadFile(ppuChannelCountPath); err != nil {
		klog.ErrorS(err, "Could not read PPU IMEX channel count", "path", ppuChannelCountPath)
	} else {
		klog.InfoS("Detected PPU IMEX channel count", "path", ppuChannelCountPath, "count", strings.TrimSpace(string(data)))
	}

	return &ppuProvider{
		info:            info,
		procDevicesPath: config.ProcDevicesPath,
		deviceRoot:      config.DeviceRoot,
		deviceMajor:     deviceMajor,
	}, nil
}

func (p *ppuProvider) NodeInfo() NodeInfo {
	return p.info
}

// PrepareChannel describes the PPU device for the runtime to create, after
// checking that its major still matches the startup snapshot.
func (p *ppuProvider) PrepareChannel(_ context.Context, channelID string) (cdispec.ContainerEdits, error) {
	minor, err := parseChannelID(channelID, constants.MaxPPUChannelID+1)
	if err != nil {
		return cdispec.ContainerEdits{}, err
	}
	if err := checkDeviceRegistration(p.procDevicesPath, PPUChannelDeviceName, p.deviceMajor); err != nil {
		return cdispec.ContainerEdits{}, err
	}
	return channelDeviceEdits(p.deviceRoot, p.deviceMajor, minor), nil
}
