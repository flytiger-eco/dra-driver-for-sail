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

// Package computedomain defines the channel handoff between the controller and node plugin.
package computedomain

import (
	"encoding/json"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// ChannelData is published together with Bound on one allocated device.
// Driver, pool, device and share ID are already carried by the enclosing status.
type ChannelData struct {
	ChannelID        string    `json:"channelID"`
	ComputeDomainUID types.UID `json:"computeDomainUID"`
}

func (data ChannelData) Encode() (*runtime.RawExtension, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return nil, fmt.Errorf("encode channel data: %w", err)
	}
	return &runtime.RawExtension{Raw: raw}, nil
}
