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
	"strings"
	"testing"
)

const testDriverName = "compute-domain.example.com"

func validNodeInfo() NodeInfo {
	return NodeInfo{
		DriverName:      testDriverName,
		ChannelCapacity: 4,
	}
}

func TestValidateNodeInfo(t *testing.T) {
	if err := ValidateNodeInfo(validNodeInfo()); err != nil {
		t.Fatalf("ValidateNodeInfo() error = %v", err)
	}

	tests := []struct {
		name    string
		mutate  func(*NodeInfo)
		wantErr string
	}{
		{
			name: "invalid driver",
			mutate: func(info *NodeInfo) {
				info.DriverName = "Invalid_Driver"
			},
			wantErr: "driver name",
		},
		{
			name: "zero capacity",
			mutate: func(info *NodeInfo) {
				info.ChannelCapacity = 0
			},
			wantErr: "channel capacity 0",
		},
		{
			name: "capacity over limit",
			mutate: func(info *NodeInfo) {
				info.ChannelCapacity = MaxChannelCapacity + 1
			},
			wantErr: "channel capacity",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			info := validNodeInfo()
			test.mutate(&info)
			err := ValidateNodeInfo(info)
			if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("ValidateNodeInfo() error = %v, want substring %q", err, test.wantErr)
			}
			if code, ok := ErrorCodeOf(err); !ok || code != ErrorCodeInvalidArgument {
				t.Fatalf("error code = %q, %t; want %q, true", code, ok, ErrorCodeInvalidArgument)
			}
		})
	}
}
