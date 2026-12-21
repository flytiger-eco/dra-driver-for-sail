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
	"fmt"
	"os"
	"strconv"
	"strings"

	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

func nodeDeviceCount(deviceCountPath string) (int, error) {
	entries, err := os.ReadDir(deviceCountPath)
	if err != nil {
		return 0, fmt.Errorf("read device directory %q: %w", deviceCountPath, err)
	}
	count := 0
	for _, entry := range entries {
		if entry.IsDir() {
			// TODO: Skip devices whose information file marks them as Excluded.
			count++
		}
	}
	if count == 0 {
		return 0, fmt.Errorf("no device directories found under %q", deviceCountPath)
	}
	return count, nil
}

// deviceMajor resolves a registered character-device major from procfs.
func deviceMajor(procDevicesPath, deviceName string) (int, error) {
	raw, err := os.ReadFile(procDevicesPath)
	if err != nil {
		return 0, fmt.Errorf("read proc devices %q: %w", procDevicesPath, err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 || fields[1] != deviceName {
			continue
		}
		major, err := strconv.Atoi(fields[0])
		if err != nil || major <= 0 {
			return 0, fmt.Errorf("parse major for %q from %q", deviceName, line)
		}
		return major, nil
	}
	return 0, fmt.Errorf("device %q is not registered in %q", deviceName, procDevicesPath)
}

// parseChannelID keeps physical IDs canonical and within the driver's range.
// Node capacity counts allocatable slots and is not the physical ID limit.
func parseChannelID(channelID string, channelIDLimitExclusive int) (int64, error) {
	channelNumber, err := strconv.ParseInt(channelID, 10, 64)
	if err != nil || channelNumber <= 0 || strconv.FormatInt(channelNumber, 10) != channelID {
		return 0, NewError(ErrorCodeInvalidArgument, fmt.Sprintf("channel %q is not a canonical positive integer", channelID))
	}
	if channelNumber >= int64(channelIDLimitExclusive) {
		return 0, NewError(ErrorCodeInvalidArgument, fmt.Sprintf("channel %q is outside the provider range [1,%d)", channelID, channelIDLimitExclusive))
	}
	return channelNumber, nil
}

// checkDeviceRegistration prevents new prepares from using a disappeared or
// replaced driver while preserving the major captured at provider startup.
func checkDeviceRegistration(procDevicesPath, deviceName string, expectedMajor int) error {
	major, err := deviceMajor(procDevicesPath, deviceName)
	if err != nil {
		return WrapError(ErrorCodeUnavailable, "IMEX channel driver is not registered", err)
	}
	if major != expectedMajor {
		return NewError(ErrorCodeStaleTopology, fmt.Sprintf("IMEX channel major changed from %d to %d", expectedMajor, major))
	}
	return nil
}

func channelDeviceEdits(deviceRoot string, major int, minor int64) cdispec.ContainerEdits {
	mode := os.FileMode(0o666)
	return cdispec.ContainerEdits{
		DeviceNodes: []*cdispec.DeviceNode{{
			Path:     strings.TrimRight(deviceRoot, "/") + "/channel" + strconv.FormatInt(minor, 10),
			Type:     "c",
			Major:    int64(major),
			Minor:    minor,
			FileMode: &mode,
		}},
	}
}
