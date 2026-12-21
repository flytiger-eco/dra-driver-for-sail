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

package constants

const (
	PPUDriverName   = "compute-domain.t-head.cn"
	MaxPPUChannelID = 2047

	CliqueLabelEnv = "SAIL_DRA_CLIQUE_LABEL"

	ComputeDomainFinalizer = "resource.t-head.cn/computeDomain"
	ComputeDomainUIDLabel  = "resource.t-head.cn/compute-domain-uid"
	ComputeDomainNameLabel = "resource.t-head.cn/compute-domain-name"

	DefaultProfileNamespace = "compute-domain-system"
	DefaultProfileName      = "compute-domain-profile"
	ProfileDataKey          = "drivers.yaml"

	ChannelDeviceName   = "channel"
	ChannelCapacityName = "channels"

	ChannelBoundCondition         = PPUDriverName + "/ChannelBound"
	ChannelBindingFailedCondition = PPUDriverName + "/ChannelBindingFailed"

	DefaultCliqueLabel = "t-head.cn/ppu-clique-id"
	DeployModeLabel    = "t-head.cn/hypernode-link.deploy_mode"
	DeployModeDynamic  = "dynamic"

	CDIChannelClass = "channel"
)
