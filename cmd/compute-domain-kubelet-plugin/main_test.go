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

package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestKubernetesConfigSetsUserAgent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	raw := []byte(`
apiVersion: v1
kind: Config
clusters:
- name: local
  cluster:
    server: https://127.0.0.1:6443
contexts:
- name: local
  context:
    cluster: local
    user: local
current-context: local
users:
- name: local
  user:
    token: test-token
`)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}

	config, err := kubernetesConfig(path)
	if err != nil {
		t.Fatalf("kubernetesConfig() error = %v", err)
	}
	if config.UserAgent != "compute-domain-kubelet-plugin" {
		t.Fatalf("config user agent = %q, want stable kubelet plugin identity", config.UserAgent)
	}
}
