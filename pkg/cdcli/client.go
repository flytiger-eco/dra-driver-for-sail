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
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

type clients struct {
	kube    kubernetes.Interface
	dynamic dynamic.Interface
}

func loadClients(opts options, version string) (clients, string, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = opts.kubeconfig
	overrides := &clientcmd.ConfigOverrides{CurrentContext: opts.context}
	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides)
	config, err := loader.ClientConfig()
	if err != nil {
		return clients{}, "", err
	}
	namespace, _, err := loader.Namespace()
	if err != nil {
		return clients{}, "", err
	}
	config.UserAgent = "kubectl-computedomain/" + version
	config.Timeout = opts.requestTimeout
	kube, err := kubernetes.NewForConfig(config)
	if err != nil {
		return clients{}, "", err
	}
	dynamicClient, err := dynamic.NewForConfig(config)
	if err != nil {
		return clients{}, "", err
	}
	return clients{kube: kube, dynamic: dynamicClient}, namespace, nil
}
