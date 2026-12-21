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
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestControllerFlagsDoNotRedefineKubeconfig(t *testing.T) {
	fs := flag.NewFlagSet("controller", flag.ContinueOnError)
	fs.String("kubeconfig", "", "registered by controller-runtime")

	options := controllerOptions{}
	options.addFlags(fs, "default")

	if fs.Lookup("kubeconfig") == nil {
		t.Fatal("kubeconfig flag is not registered")
	}
}

func TestControllerPprofFlag(t *testing.T) {
	for _, test := range []struct {
		name    string
		args    []string
		address string
	}{
		{name: "disabled by default"},
		{name: "enabled", args: []string{"--pprof"}, address: "127.0.0.1:6060"},
		{name: "explicitly enabled", args: []string{"--pprof=true"}, address: "127.0.0.1:6060"},
		{name: "explicitly disabled", args: []string{"--pprof=false"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fs := flag.NewFlagSet("controller", flag.ContinueOnError)
			options := controllerOptions{}
			options.addFlags(fs, "default")
			pprofFlag := fs.Lookup("pprof")
			if pprofFlag == nil {
				t.Fatal("pprof flag is not registered")
			}
			if pprofFlag.DefValue != "false" {
				t.Fatalf("pprof default = %q, want false", pprofFlag.DefValue)
			}
			if err := fs.Parse(test.args); err != nil {
				t.Fatal(err)
			}
			if got := options.managerOptions(nil).PprofBindAddress; got != test.address {
				t.Fatalf("manager pprof address = %q, want %q", got, test.address)
			}
		})
	}
}

func TestProfileInformerScope(t *testing.T) {
	opts := controllerOptions{profileNamespace: "driver-system", profileName: "custom-profile"}
	for obj, config := range opts.managerOptions(nil).Cache.ByObject {
		if _, ok := obj.(*corev1.ConfigMap); !ok {
			continue
		}
		_, scoped := config.Namespaces["driver-system"]
		if !scoped || len(config.Namespaces) != 1 || config.Field.String() != "metadata.name=custom-profile" {
			t.Fatalf("unexpected profile informer scope: %+v", config)
		}
		return
	}
	t.Fatal("no ConfigMap informer configured")
}

func TestControllerChannelSchedulerWorkersFlag(t *testing.T) {
	for _, test := range []struct {
		name    string
		args    []string
		want    int
		wantErr bool
	}{
		{name: "defaults to eight", want: 8},
		{name: "accepts positive value", args: []string{"--channel-scheduler-workers=12"}, want: 12},
		{name: "rejects zero", args: []string{"--channel-scheduler-workers=0"}, wantErr: true},
		{name: "rejects negative value", args: []string{"--channel-scheduler-workers=-1"}, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			fs := flag.NewFlagSet("controller", flag.ContinueOnError)
			options := controllerOptions{}
			options.addFlags(fs, "default")
			if err := fs.Parse(test.args); err != nil {
				t.Fatal(err)
			}

			err := options.validate()
			if test.wantErr {
				if err == nil {
					t.Fatal("controller options accepted a non-positive channel scheduler worker count")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if options.channelSchedulerWorkers != test.want {
				t.Fatalf("channel scheduler workers = %d, want %d", options.channelSchedulerWorkers, test.want)
			}
		})
	}
}

func TestControllerConfigFromKubeconfig(t *testing.T) {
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

	setKubeconfigFlag(t, path)
	config, err := controllerConfig()
	if err != nil {
		t.Fatalf("controllerConfig() error = %v", err)
	}
	if config.Host != "https://127.0.0.1:6443" {
		t.Fatalf("config host = %q, want https://127.0.0.1:6443", config.Host)
	}
	if config.BearerToken != "test-token" {
		t.Fatalf("config bearer token = %q, want test-token", config.BearerToken)
	}
	if config.UserAgent != "compute-domain-controller" {
		t.Fatalf("config user agent = %q, want stable controller identity", config.UserAgent)
	}
}

func TestControllerConfigReportsKubeconfigPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing")

	setKubeconfigFlag(t, path)
	_, err := controllerConfig()
	if err == nil {
		t.Fatal("controllerConfig() succeeded for a missing kubeconfig")
	}
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("controllerConfig() error = %q, want kubeconfig path", err)
	}
}

func setKubeconfigFlag(t *testing.T, value string) {
	t.Helper()

	kubeconfigFlag := flag.CommandLine.Lookup("kubeconfig")
	if kubeconfigFlag == nil {
		t.Fatal("controller-runtime did not register the kubeconfig flag")
	}
	previous := kubeconfigFlag.Value.String()
	if err := flag.CommandLine.Set("kubeconfig", value); err != nil {
		t.Fatalf("set kubeconfig flag: %v", err)
	}
	t.Cleanup(func() {
		if err := flag.CommandLine.Set("kubeconfig", previous); err != nil {
			t.Errorf("restore kubeconfig flag: %v", err)
		}
	})
}
