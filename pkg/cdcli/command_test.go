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

package cdcli

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestParseApprovedCommands(t *testing.T) {
	tests := []struct {
		args                               []string
		command, resource, name, namespace string
		all                                bool
	}{
		{[]string{"get", "-A"}, "get", "computedomain", "", "", true},
		{[]string{"get", "computedomain", "training-a", "-n", "train"}, "get", "computedomain", "training-a", "train", false},
		{[]string{"--kubeconfig", "/tmp/kube", "get", "channels", "--hypernode", "hn-a"}, "get", "channels", "", "", false},
		{[]string{"get", "channels", "--hypernode", "hn-a", "-A"}, "get", "channels", "", "", true},
	}
	for _, tt := range tests {
		t.Run(tt.command+"/"+tt.resource+"/"+tt.name, func(t *testing.T) {
			opts, err := parseOptions(tt.args)
			if err != nil {
				t.Fatal(err)
			}
			if opts.command != tt.command || opts.resource != tt.resource || opts.name != tt.name || opts.namespace != tt.namespace || opts.allNamespaces != tt.all {
				t.Fatalf("unexpected options: %#v", opts)
			}
		})
	}
}

func TestQueryNodeLabelFlags(t *testing.T) {
	opts, err := parseOptions([]string{"get", "channels", "--all", "--clique-label", "example.org/group", "--deploy-mode-label", "example.org/mode"})
	if err != nil || opts.cliqueLabel != "example.org/group" || opts.deployModeLabel != "example.org/mode" {
		t.Fatalf("unexpected label options: %+v, err=%v", opts, err)
	}
	for _, flag := range []string{"--clique-label", "--deploy-mode-label"} {
		if _, err := parseOptions([]string{"get", "channels", "--all", flag, "invalid/key/name"}); err == nil {
			t.Fatalf("%s accepted an invalid key", flag)
		}
	}
}

func kubeconfigForServer(t *testing.T, server string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config")
	data := "apiVersion: v1\nkind: Config\ncurrent-context: test\ncontexts:\n- name: test\n  context:\n    cluster: test\nclusters:\n- name: test\n  cluster:\n    server: " + server + "\nusers: []\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRunCancellationAndTimeoutExitCodes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer server.Close()
	path := kubeconfigForServer(t, server.URL)
	for _, test := range []struct {
		name     string
		canceled bool
		want     int
	}{
		{"interrupt", true, 130}, {"command-timeout", false, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if test.canceled {
				cancel()
			}
			var stderr bytes.Buffer
			code := Run(ctx, []string{"get", "--kubeconfig", path, "--timeout", "30ms"}, io.Discard, &stderr)
			if code != test.want || stderr.Len() == 0 {
				t.Fatalf("code=%d, stderr=%q", code, stderr.String())
			}
		})
	}
}

func TestRequestTimeoutLimitsHTTPCall(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer server.Close()
	opts, err := parseOptions([]string{"get", "--kubeconfig", kubeconfigForServer(t, server.URL), "--request-timeout", "30ms"})
	if err != nil {
		t.Fatal(err)
	}
	clients, _, err := loadClients(opts, "test")
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	_, err = clients.kube.CoreV1().Nodes().List(context.Background(), metav1.ListOptions{})
	if err == nil || time.Since(started) > time.Second {
		t.Fatalf("request timeout ineffective: err=%v duration=%s", err, time.Since(started))
	}
}

func TestInvalidArgumentsFailBeforeLoadingKubeconfig(t *testing.T) {
	for _, args := range [][]string{
		{"get", "computedomain", "name", "-A"},
		{"get", "channels"}, {"get", "--channel", "1"},
		{"recover", "--hypernode", "hn-a"}, {"describe", "name"}, {"channels", "--hypernode", "hn-a"},
		{"get", "-o", "xml"},
		{"get", "channels", "--hypernode", "hn-a", "-n", "train", "-A"},
	} {
		if code := Run(context.Background(), args, io.Discard, io.Discard); code != 2 {
			t.Fatalf("args %v: exit %d, want 2", args, code)
		}
	}
}

func TestHelpAndVersionDoNotRequireCluster(t *testing.T) {
	for _, args := range [][]string{nil, {"--help"}, {"get", "--help"}, {"--version"}} {
		if code := Run(context.Background(), args, io.Discard, io.Discard); code != 0 {
			t.Fatalf("args %v: exit %d", args, code)
		}
	}
}

func TestClientsUsePluginUserAgentAndKubeconfigNamespace(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if got := r.Header.Get("User-Agent"); got != "kubectl-computedomain/test-version" {
			t.Errorf("User-Agent=%q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"NodeList","items":[]}`)
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	config := "apiVersion: v1\nkind: Config\ncurrent-context: test\ncontexts:\n- name: test\n  context:\n    cluster: test\n    namespace: train\nclusters:\n- name: test\n  cluster:\n    server: " + server.URL + "\nusers: []\n"
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	opts, err := parseOptions([]string{"get", "--kubeconfig", path})
	if err != nil {
		t.Fatal(err)
	}
	clients, namespace, err := loadClients(opts, "test-version")
	if err != nil {
		t.Fatal(err)
	}
	if namespace != "train" {
		t.Fatalf("namespace=%q", namespace)
	}
	if _, err := clients.kube.CoreV1().Nodes().List(context.Background(), metav1.ListOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := clients.dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "nodes"}).List(context.Background(), metav1.ListOptions{}); err != nil {
		t.Fatal(err)
	}
	if requests != 2 {
		t.Fatalf("requests=%d", requests)
	}
}

func TestAllChannelArguments(t *testing.T) {
	if _, err := parseOptions([]string{"get", "channels", "--all"}); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"get", "channels", "--all", "--hypernode", "hn-a"},
		{"get", "--all"},
	} {
		if _, err := parseOptions(args); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}
