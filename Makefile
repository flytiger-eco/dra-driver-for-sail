# Copyright 2026 flytiger.
# SPDX-License-Identifier: Apache-2.0

GO ?= go
CLI_VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || printf dev)
CONTROLLER_GEN_VERSION ?= v0.20.1
CONTROLLER_IMAGE ?= ghcr.io/flytiger-eco/dra-driver-for-sail-controller:0.1.0
PPU_KUBELET_PLUGIN_IMAGE ?= ghcr.io/flytiger-eco/dra-driver-for-sail-kubelet-plugin:0.1.0

.PHONY: build image generate

build:
	@mkdir -p bin
	CGO_ENABLED=0 $(GO) build -trimpath -o bin/compute-domain-controller ./cmd/compute-domain-controller
	CGO_ENABLED=0 $(GO) build -trimpath -o bin/compute-domain-kubelet-plugin ./cmd/compute-domain-kubelet-plugin
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags '-X github.com/flytiger-eco/dra-driver-for-sail/pkg/cdcli.Version=$(CLI_VERSION)' -o bin/kubectl-computedomain ./cmd/kubectl-computedomain
	ln -sf kubectl-computedomain bin/kubectl-cd
	GO="$(GO)" CGO_ENABLED=0 bash hack/collect-notices.sh bin/licenses ./cmd/...

image:
	docker build -f Dockerfile.controller -t $(CONTROLLER_IMAGE) .
	docker build -f Dockerfile.kubelet-plugin -t $(PPU_KUBELET_PLUGIN_IMAGE) .

generate:
	$(GO) run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION) \
		object:headerFile=api/boilerplate.go.txt paths=./api/resource/v1alpha1
	$(GO) run sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION) \
		crd:generateEmbeddedObjectMeta=true paths=./api/resource/v1alpha1 \
		output:crd:artifacts:config=config/crd/bases
	cp config/crd/bases/resource.t-head.cn_computedomains.yaml \
		deployments/helm/dra-driver-for-sail/crds/resource.t-head.cn_computedomains.yaml
