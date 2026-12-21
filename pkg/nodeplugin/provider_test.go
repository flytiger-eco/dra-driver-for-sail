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
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"

	cdispec "tags.cncf.io/container-device-interface/specs-go"
)

// fakeProvider is a thread-safe programmable provider. Prepare calls are recorded
// before the configured function is invoked.
type fakeProvider struct {
	Info               channelprovider.NodeInfo
	PrepareChannelFunc func(context.Context, string) (cdispec.ContainerEdits, error)

	mu              sync.Mutex
	prepareRequests []string
}

var _ channelprovider.Provider = (*fakeProvider)(nil)

func (p *fakeProvider) NodeInfo() channelprovider.NodeInfo {
	return p.Info
}

func (p *fakeProvider) PrepareChannel(ctx context.Context, channelID string) (cdispec.ContainerEdits, error) {
	p.mu.Lock()
	p.prepareRequests = append(p.prepareRequests, channelID)
	fn := p.PrepareChannelFunc
	p.mu.Unlock()
	if fn == nil {
		return cdispec.ContainerEdits{}, fmt.Errorf("fake PrepareChannel is not configured")
	}
	return fn(ctx, channelID)
}

func (p *fakeProvider) PrepareRequests() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.prepareRequests...)
}

func TestProviderReportsUnconfiguredPrepareAsOrdinaryError(t *testing.T) {
	provider := &fakeProvider{}

	_, err := provider.PrepareChannel(context.Background(), "1")
	if err == nil || !strings.Contains(err.Error(), "is not configured") {
		t.Fatalf("PrepareChannel() error = %v, want an unconfigured-operation error", err)
	}
}

func TestProviderRecordsIndependentRequestCopies(t *testing.T) {
	provider := &fakeProvider{
		PrepareChannelFunc: func(context.Context, string) (cdispec.ContainerEdits, error) {
			return cdispec.ContainerEdits{}, nil
		},
	}

	if _, err := provider.PrepareChannel(context.Background(), "3"); err != nil {
		t.Fatalf("PrepareChannel() error = %v", err)
	}

	recorded := provider.PrepareRequests()
	if len(recorded) != 1 || recorded[0] != "3" {
		t.Fatalf("recorded requests = %#v, want [3]", recorded)
	}
	recorded[0] = "5"
	if provider.PrepareRequests()[0] != "3" {
		t.Fatal("PrepareRequests() exposed internal call records")
	}
}
