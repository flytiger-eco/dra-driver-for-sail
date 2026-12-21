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

// Package channelprovider implements the node-local PPU provider used by the
// ComputeDomain kubelet plugin.
package channelprovider

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/util/validation"
	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

const (
	// MaxDriverNameLength matches resource.k8s.io ResourceSlice validation.
	MaxDriverNameLength = 63

	// MaxChannelCapacity is a defensive limit for the node-local consumable
	// capacity published through ResourceSlice.
	MaxChannelCapacity = 4096
)

// Provider is the hardware interface used by the ComputeDomain kubelet plugin.
type Provider interface {
	// NodeInfo returns one internally consistent capability snapshot.
	NodeInfo() NodeInfo

	// PrepareChannel returns the container edits for one actual channel.
	PrepareChannel(context.Context, string) (cdispec.ContainerEdits, error)
}

// NodeInfo is the minimal provider capability snapshot published on one node.
// ChannelCapacity counts workload-allocatable channels and does not include
// the reserved channel 0.
type NodeInfo struct {
	DriverName      string
	ChannelCapacity int
}

// ValidateNodeInfo validates a provider snapshot before it is used to
// register a driver or publish resources.
func ValidateNodeInfo(info NodeInfo) error {
	if err := validateDriverName(info.DriverName); err != nil {
		return err
	}
	if info.ChannelCapacity <= 0 || info.ChannelCapacity > MaxChannelCapacity {
		return invalid(
			"channel capacity %d must be between 1 and %d",
			info.ChannelCapacity,
			MaxChannelCapacity,
		)
	}
	return nil
}

func validateDriverName(driverName string) error {
	if driverName == "" {
		return invalid("driver name must not be empty")
	}
	if len(driverName) > MaxDriverNameLength {
		return invalid("driver name %q is longer than %d bytes", driverName, MaxDriverNameLength)
	}
	if problems := validation.IsDNS1123Subdomain(driverName); len(problems) > 0 {
		return invalid("driver name %q is invalid: %s", driverName, problems[0])
	}
	return nil
}

func invalid(format string, args ...any) error {
	return &Error{
		Code:    ErrorCodeInvalidArgument,
		Message: fmt.Sprintf(format, args...),
	}
}
