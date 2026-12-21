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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

func TestPPUDiscoversNodeAndPreparesChannels(t *testing.T) {
	config, _ := ppuTestConfig(t, 3, 509)
	config.DeviceRoot = ""

	client, err := New(config)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	info := client.NodeInfo()
	if info.DriverName != constants.PPUDriverName || info.ChannelCapacity != 3 {
		t.Fatalf("NodeInfo() = %#v", info)
	}
	info.ChannelCapacity = 99
	secondInfo := client.NodeInfo()
	if secondInfo.ChannelCapacity != 3 {
		t.Fatalf("NodeInfo() exposed mutable state: %#v", secondInfo)
	}

	for i := 0; i < 2; i++ {
		edits, err := client.PrepareChannel(context.Background(), "32")
		if err != nil {
			t.Fatalf("PrepareChannel() attempt %d error = %v", i+1, err)
		}
		if len(edits.DeviceNodes) != 1 {
			t.Fatalf("device nodes = %#v, want one", edits.DeviceNodes)
		}
		node := edits.DeviceNodes[0]
		if node.Path != DefaultPPUDeviceRoot+"/channel32" || node.HostPath != "" || node.Type != "c" || node.Major != 509 || node.Minor != 32 || node.Permissions != "" {
			t.Fatalf("unexpected device node: %#v", node)
		}
		if node.FileMode == nil || *node.FileMode != 0o666 {
			t.Fatalf("device mode = %v, want 0666", node.FileMode)
		}
		if len(edits.Env) != 0 {
			t.Fatalf("PPU edits unexpectedly set environment: %#v", edits.Env)
		}
	}
}

func TestPPUUsesFixedPhysicalChannelRange(t *testing.T) {
	config, _ := ppuTestConfig(t, 1, 509)
	client, err := New(config)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := client.PrepareChannel(context.Background(), "2047"); err != nil {
		t.Fatalf("PrepareChannel(2047) error = %v", err)
	}
	_, err = client.PrepareChannel(context.Background(), "2048")
	ppuRequireErrorCode(t, err, ErrorCodeInvalidArgument)
}

func TestPPURejectsInvalidRequests(t *testing.T) {
	config, _ := ppuTestConfig(t, 1, 509)
	client, err := New(config)
	if err != nil {
		t.Fatal(err)
	}

	for _, channelID := range []string{"", "0", "-1", "01", "2048", "not-a-number", strings.Repeat("1", 1024)} {
		t.Run(channelID, func(t *testing.T) {
			_, err := client.PrepareChannel(context.Background(), channelID)
			ppuRequireErrorCode(t, err, ErrorCodeInvalidArgument)
		})
	}
}

func TestPPUPrepareChecksDeviceRegistration(t *testing.T) {
	for _, test := range []struct {
		name     string
		contents string
		wantCode ErrorCode
	}{
		{name: "driver disappeared", contents: "", wantCode: ErrorCodeUnavailable},
		{name: "major changed", contents: "510 " + PPUChannelDeviceName + "\n", wantCode: ErrorCodeStaleTopology},
	} {
		t.Run(test.name, func(t *testing.T) {
			config, procDevices := ppuTestConfig(t, 1, 509)
			client, err := New(config)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(procDevices, []byte(test.contents), 0o600); err != nil {
				t.Fatal(err)
			}

			_, err = client.PrepareChannel(context.Background(), "1")
			ppuRequireErrorCode(t, err, test.wantCode)
		})
	}
}

func TestNewRequiresDiscoverableHardware(t *testing.T) {
	root := t.TempDir()
	procDevices := filepath.Join(root, "devices")
	if err := os.WriteFile(procDevices, []byte("509 "+PPUChannelDeviceName+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	_, err := New(Config{
		ProcDevicesPath: procDevices,
		DeviceCountPath: filepath.Join(root, "missing-ppus"),
	})
	if err == nil {
		t.Fatal("New() accepted a missing PPU inventory")
	}

	deviceCountPath := filepath.Join(root, "ppus")
	if err := os.Mkdir(deviceCountPath, 0o700); err != nil {
		t.Fatal(err)
	}
	_, err = New(Config{
		ProcDevicesPath: procDevices,
		DeviceCountPath: deviceCountPath,
	})
	if err == nil {
		t.Fatal("New() accepted an empty PPU inventory")
	}
}

func TestNewReportsPPUDiscoveryFailure(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	_, err := New(Config{
		ProcDevicesPath: missing,
		DeviceCountPath: missing,
	})
	if err == nil || !strings.Contains(err.Error(), "discover ppu device count") {
		t.Fatalf("New() error = %v, want PPU discovery error", err)
	}
}

func ppuTestConfig(t *testing.T, deviceCount, major int) (Config, string) {
	t.Helper()
	root := t.TempDir()
	deviceCountPath := filepath.Join(root, "ppus")
	if err := os.Mkdir(deviceCountPath, 0o700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < deviceCount; i++ {
		if err := os.Mkdir(filepath.Join(deviceCountPath, "ppu-"+strconv.Itoa(i)), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(deviceCountPath, "version"), []byte("ignored"), 0o600); err != nil {
		t.Fatal(err)
	}
	procDevices := filepath.Join(root, "devices")
	if err := os.WriteFile(procDevices, []byte("Character devices:\n\n"+strconv.Itoa(major)+" "+PPUChannelDeviceName+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return Config{
		ProcDevicesPath: procDevices,
		DeviceCountPath: deviceCountPath,
		DeviceRoot:      filepath.Join(root, "channels"),
	}, procDevices
}

func ppuRequireErrorCode(t *testing.T, err error, want ErrorCode) {
	t.Helper()
	if got, ok := ErrorCodeOf(err); !ok || got != want {
		t.Fatalf("error = %v, want code %s", err, want)
	}
}
