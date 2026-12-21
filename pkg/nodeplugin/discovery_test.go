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
	"testing"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/constants"
)

func TestResourceDevicesPublishOnlyAbstractCapacity(t *testing.T) {
	info := channelprovider.NodeInfo{
		DriverName:      constants.PPUDriverName,
		ChannelCapacity: 8,
	}
	devices := resourceDevices(info)
	if len(devices) != 1 {
		t.Fatalf("resourceDevices() returned %d devices, want one abstract device", len(devices))
	}
	abstract := devices[0]
	if abstract.Name != constants.ChannelDeviceName || abstract.AllowMultipleAllocations == nil || !*abstract.AllowMultipleAllocations {
		t.Fatalf("unexpected abstract device: %#v", abstract)
	}
	channelCapacity := abstract.Capacity[constants.ChannelCapacityName]
	if got := channelCapacity.Value.Value(); got != 8 {
		t.Fatalf("abstract capacity = %d, want 8", got)
	}
	if len(abstract.Attributes) != 0 {
		t.Fatalf("abstract channel must not publish redundant attributes: %#v", abstract.Attributes)
	}
}
