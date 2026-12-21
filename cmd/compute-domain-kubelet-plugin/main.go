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
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/flytiger-eco/dra-driver-for-sail/pkg/channelprovider"
	"github.com/flytiger-eco/dra-driver-for-sail/pkg/nodeplugin"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/dynamic-resource-allocation/kubeletplugin"
	"k8s.io/klog/v2"
)

const kubeletPluginUserAgent = "compute-domain-kubelet-plugin"

func main() {
	var (
		nodeName           string
		kubeconfig         string
		registrarDirectory string
		pluginsDirectory   string
		cdiRoot            string
		procDevicesPath    string
		ppuDeviceRoot      string
		mock               bool
	)

	klog.InitFlags(nil)
	flag.StringVar(&nodeName, "node-name", os.Getenv("NODE_NAME"), "Name of the Kubernetes node.")
	flag.StringVar(&kubeconfig, "kubeconfig", "", "Path to kubeconfig; empty uses in-cluster configuration.")
	flag.StringVar(&registrarDirectory, "kubelet-registrar-directory-path", kubeletplugin.KubeletRegistryDir, "Kubelet plugin registry directory.")
	flag.StringVar(&pluginsDirectory, "kubelet-plugins-directory-path", kubeletplugin.KubeletPluginsDir, "Kubelet plugin data directory.")
	flag.StringVar(&cdiRoot, "cdi-root", nodeplugin.DefaultCDIRoot, "Host directory for generated CDI specifications; must be scanned by the container runtime.")
	flag.StringVar(&procDevicesPath, "proc-devices-path", "/proc/devices", "Path used to discover registered IMEX character-device majors.")
	flag.StringVar(&ppuDeviceRoot, "ppu-channel-device-root", channelprovider.DefaultPPUDeviceRoot, "PPU IMEX channel path exposed inside workload containers.")
	flag.BoolVar(&mock, "mock", false, "Use the synthetic PPU device provider (development only).")
	flag.Parse()

	if nodeName == "" {
		must(fmt.Errorf("--node-name or NODE_NAME is required"), "validate flags")
	}
	provider, err := channelprovider.New(channelprovider.Config{
		Mock:            mock,
		ProcDevicesPath: procDevicesPath,
		DeviceRoot:      ppuDeviceRoot,
	})
	must(err, "create channel provider")

	restConfig, err := kubernetesConfig(kubeconfig)
	must(err, "create Kubernetes configuration")
	client, err := kubernetes.NewForConfig(restConfig)
	must(err, "create Kubernetes client")
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	driver, err := nodeplugin.Start(ctx, nodeplugin.Config{
		NodeName:               nodeName,
		RegistrarDirectoryPath: registrarDirectory,
		PluginsDirectoryPath:   pluginsDirectory,
		CDIRoot:                cdiRoot,
	}, client, provider)
	must(err, "start compute-domain kubelet plugin")

	err = driver.Wait()
	klog.InfoS("stopping compute-domain-kubelet-plugin")
	driver.Stop()
	must(err, "compute-domain kubelet plugin failed")
}

func kubernetesConfig(kubeconfig string) (*rest.Config, error) {
	var (
		config *rest.Config
		err    error
	)
	if kubeconfig != "" {
		config, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		config, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, err
	}
	config.UserAgent = kubeletPluginUserAgent
	return config, nil
}

func must(err error, action string) {
	if err == nil {
		return
	}
	klog.ErrorS(err, action)
	os.Exit(1)
}
