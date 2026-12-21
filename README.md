# dra-driver-for-sail

`dra-driver-for-sail` is a Kubernetes Dynamic Resource Allocation (DRA) driver
for PPU IMEX channels. It contains a controller that assigns a
channel within a hardware clique and a kubelet plugin that publishes the assigned
channel through CDI.

## Why isolate IMEX channels?

Two distributed jobs can run on the same PPU hardware clique. Workers in each
job need a common IMEX channel for cross-node communication. If every worker
receives the same statically configured channel, unrelated jobs share it too.

Give each job its own `ComputeDomain` and have its workers request that
domain's channel through a ResourceClaim. Within the clique, workers in the
same domain receive the same channel ID across nodes. Concurrent domains
receive distinct IDs. With the companion device plugin in dynamic mode, CDI
exposes only the assigned channel device for each claim. This lets jobs share
the clique without having to coordinate channel IDs themselves.

## Compatibility and scope

- Go 1.26.11 or later
- Kubernetes 1.36 or later
- API group: `resource.t-head.cn/v1alpha1`
- DRA driver: `compute-domain.t-head.cn`
- DeviceClass: `compute-domain-channel.t-head.cn`

The driver assumes a SAIL PPU host driver and the companion
[device-plugin-for-sail](https://github.com/flytiger-eco/device-plugin-for-sail)
are already installed. It does not install host drivers, configure fabric, or
prove that a published channel can carry workload traffic. See
[hardware interfaces](docs/hardware-interfaces.md) for the currently
implemented host-interface assumptions.

## Quick path

1. Label each participating Node with a stable clique ID and opt it into PPU
   scheduling:

   ```sh
   kubectl label node <node-name> t-head.cn/ppu.schedule=true
   kubectl label node <node-name> t-head.cn/ppu-clique-id=<clique-id>
   ```

2. Put the companion device plugin in dynamic IMEX mode and restart its
   DaemonSet where needed. This is a manual operation; follow
   [operations](docs/operations.md) before deploying the DRA driver.

3. Build and publish images to a registry available to your cluster, then
   install the Helm chart with image overrides:

   ```sh
   make image \
     CONTROLLER_IMAGE=registry.example.com/dra-driver-for-sail-controller:0.1.0 \
     PPU_KUBELET_PLUGIN_IMAGE=registry.example.com/dra-driver-for-sail-kubelet-plugin:0.1.0
   docker push registry.example.com/dra-driver-for-sail-controller:0.1.0
   docker push registry.example.com/dra-driver-for-sail-kubelet-plugin:0.1.0
   helm upgrade --install dra-driver-for-sail deployments/helm/dra-driver-for-sail \
     --namespace compute-domain-system --create-namespace \
     --set controller.image.repository=registry.example.com/dra-driver-for-sail-controller \
     --set controller.image.tag=0.1.0 \
     --set kubeletPlugin.image.repository=registry.example.com/dra-driver-for-sail-kubelet-plugin \
     --set kubeletPlugin.image.tag=0.1.0 --wait
   ```

The default image names are
`ghcr.io/flytiger-eco/dra-driver-for-sail-controller:0.1.0` and
`ghcr.io/flytiger-eco/dra-driver-for-sail-kubelet-plugin:0.1.0`. They are
repository conventions only: this documentation does not claim the tags are
published or that they have completed cluster acceptance.

4. Check the control-plane objects before creating a workload:

   ```sh
   kubectl get deviceclass compute-domain-channel.t-head.cn
   kubectl get resourceslices -o wide
   kubectl get computedomains -A
   ```

The chart's mock mode is useful for ResourceSlice and scheduler development,
but it cannot validate CDI injection or PPU hardware.

5. On a prepared hardware cluster, apply the minimal example:

   ```sh
   kubectl apply -f config/samples/ppu-channel.yaml
   kubectl get computedomain,resourceclaim,pod
   kubectl logs ppu-channel-example
   ```

The example requests one PPU and one IMEX channel and lists its device node.
It does not test communication. To clean up, delete the example Pod before
deleting its ComputeDomain and confirm that its ResourceClaim has disappeared.

## Labels and names

The ComputeDomain finalizer is `resource.t-head.cn/computeDomain`. Claims
carry `resource.t-head.cn/compute-domain-uid` and
`resource.t-head.cn/compute-domain-name`. CDI annotations also use
`resource.t-head.cn/`. The DRA binding conditions are
`compute-domain.t-head.cn/ChannelBound` and
`compute-domain.t-head.cn/ChannelBindingFailed`.

The PPU plugins use these Node labels by default. See the
[Helm overrides](deployments/helm/dra-driver-for-sail/README.md#custom-node-labels)
to match an existing cluster and configure CLI queries.

| Key | Value | Purpose |
| --- | --- | --- |
| `t-head.cn/ppu.schedule` | `true` | schedules the PPU plugins onto the Node |
| `t-head.cn/ppu-clique-id` | non-empty stable ID | assigns the Node to a channel-allocation clique |
| `t-head.cn/hypernode-link.deploy_mode` | `dynamic` | selects dynamic mode with `device-plugin-for-sail` |

The chart sets `SAIL_DRA_CLIQUE_LABEL=t-head.cn/ppu-clique-id`
on the controller. The kubelet plugin DaemonSet requires the label in its
Node affinity. The plugin reads the assigned channel from the ResourceClaim
during [Prepare](docs/design/kubelet-node-prepare.md).

## Read-only inspection

The optional `kubectl cd` plugin is query-only. `make build` produces both the
driver binaries and the CLI. Add the output directory to your `PATH`:

```sh
make build
export PATH="$PWD/bin:$PATH"
kubectl cd get -A
kubectl cd get channels --hypernode <clique-id>
```

It does not perform mode-switching operations.

## Development

```sh
go test ./...
go vet ./...
helm lint deployments/helm/dra-driver-for-sail --strict
helm template dra-driver-for-sail deployments/helm/dra-driver-for-sail \
  --namespace compute-domain-system --kube-version 1.36.0 --include-crds >/dev/null
```

`make build` writes local binaries under `bin/`; on managed workstations, use
the repository's source-level checks unless local binary execution is permitted.
See [CONTRIBUTING.md](CONTRIBUTING.md) for the contribution workflow and
[`docs/design`](docs/design) for component behaviour.

## License

Copyright 2026 flytiger. Licensed under the Apache License 2.0; see
[LICENSE](LICENSE). Third-party Go dependencies are declared in [go.mod](go.mod)
and remain subject to their own licenses; see [NOTICE](NOTICE). Distribute the
`bin/licenses/` directory alongside binaries built with `make build`.
