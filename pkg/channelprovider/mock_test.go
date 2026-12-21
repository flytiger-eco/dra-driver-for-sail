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
	"path/filepath"
	"testing"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

func TestMockPPUPreparesWithoutHostDiscovery(t *testing.T) {
	client := newMockPPU("")

	info := client.NodeInfo()
	if info.DriverName != constants.PPUDriverName || info.ChannelCapacity != mockPPUChannelCapacity {
		t.Fatalf("NodeInfo() = %#v", info)
	}
	info.ChannelCapacity = 99
	secondInfo := client.NodeInfo()
	if secondInfo.ChannelCapacity != mockPPUChannelCapacity {
		t.Fatalf("NodeInfo() exposed mutable state: %#v", secondInfo)
	}

	for i := 0; i < 2; i++ {
		edits, err := client.PrepareChannel(context.Background(), "32")
		if err != nil {
			t.Fatalf("PrepareChannel() attempt %d error = %v", i+1, err)
		}
		node := edits.DeviceNodes[0]
		if node.Path != DefaultPPUDeviceRoot+"/channel32" || node.Type != "c" || node.Major != mockPPUDeviceMajor || node.Minor != 32 {
			t.Fatalf("unexpected device node: %#v", node)
		}
	}
}

func TestNewMockPPUDoesNotDiscoverHardware(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	client, err := New(Config{
		Mock:            true,
		ProcDevicesPath: missing,
		DeviceCountPath: missing,
		DeviceRoot:      "/dev/mock-ppu",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	info := client.NodeInfo()
	if info.DriverName != constants.PPUDriverName || info.ChannelCapacity != mockPPUChannelCapacity {
		t.Fatalf("mock provider info = %#v, want PPU capacity %d", info, mockPPUChannelCapacity)
	}
	edits, err := client.PrepareChannel(t.Context(), "32")
	if err != nil {
		t.Fatal(err)
	}
	device := edits.DeviceNodes[0]
	if device.Path != "/dev/mock-ppu/channel32" || device.Major != mockPPUDeviceMajor || device.Minor != 32 {
		t.Fatalf("mock channel device = %#v", device)
	}
}

func TestMockPPUUsesCustomDeviceRoot(t *testing.T) {
	client := newMockPPU("/test/channels/")
	edits, err := client.PrepareChannel(context.Background(), "1")
	if err != nil {
		t.Fatal(err)
	}
	if got := edits.DeviceNodes[0].Path; got != "/test/channels/channel1" {
		t.Fatalf("device path = %q", got)
	}
}

func TestMockPPURejectsInvalidRequests(t *testing.T) {
	client := newMockPPU("")
	_, err := client.PrepareChannel(context.Background(), "2048")
	ppuRequireErrorCode(t, err, ErrorCodeInvalidArgument)
}
