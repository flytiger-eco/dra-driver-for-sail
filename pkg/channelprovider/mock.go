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

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"

	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

const (
	mockPPUDeviceMajor     = 511
	mockPPUChannelCapacity = 8
)

type mockPPUProvider struct {
	deviceRoot string
}

func newMockPPU(deviceRoot string) Provider {
	if deviceRoot == "" {
		deviceRoot = DefaultPPUDeviceRoot
	}
	return &mockPPUProvider{
		deviceRoot: deviceRoot,
	}
}

func (p *mockPPUProvider) NodeInfo() NodeInfo {
	return NodeInfo{
		DriverName:      constants.PPUDriverName,
		ChannelCapacity: mockPPUChannelCapacity,
	}
}

func (p *mockPPUProvider) PrepareChannel(_ context.Context, channelID string) (cdispec.ContainerEdits, error) {
	// Capacity counts local slots; the controller assigns physical IDs across
	// the clique, so a valid ID can exceed this mock node's eight slots.
	minor, err := parseChannelID(channelID, constants.MaxPPUChannelID+1)
	if err != nil {
		return cdispec.ContainerEdits{}, err
	}
	return channelDeviceEdits(p.deviceRoot, mockPPUDeviceMajor, minor), nil
}
