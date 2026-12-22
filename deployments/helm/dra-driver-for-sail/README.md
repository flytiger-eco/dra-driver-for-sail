# dra-driver-for-sail Helm chart

This chart installs the PPU-only DRA driver for SAIL:

- a `compute-domain-controller` Deployment;
- a `compute-domain-kubelet-plugin` DaemonSet;
- the `ComputeDomain` CRD, RBAC, a driver profile, and the
  `compute-domain-channel.t-head.cn` DeviceClass.

It requires Kubernetes 1.36 or later. For a published release, use Helm 3.8
or later to install the OCI chart from GHCR. Both images default to the
chart's `appVersion`. Set `controller.image.tag` or `kubeletPlugin.image.tag`
to override a tag. An explicit image digest takes precedence over the tag.

## Node prerequisites

The plugin DaemonSet selects Nodes only when all of these labels are present:

```text
t-head.cn/ppu.schedule=true
t-head.cn/ppu-clique-id=<stable-clique-id>
t-head.cn/hypernode-link.deploy_mode=dynamic
```

The chart sets `SAIL_DRA_CLIQUE_LABEL=t-head.cn/ppu-clique-id` on the
controller. The DaemonSet affinity checks that the key exists. The controller
requires a non-empty value for new allocations. Keep the value stable for the
lifetime of the allocations on that Node.

The kubelet plugin reads channel assignments from ResourceClaims. Its
ServiceAccount can get ResourceClaims, get Nodes for ResourceSlice ownership,
and manage ResourceSlices, including list and watch. The chart grants the
plugin no ComputeDomain access.

The host must provide the PPU driver interfaces described in
[`docs/hardware-interfaces.md`](../../../docs/hardware-interfaces.md). The
driver does not install or configure the host driver.

Before installing this chart, configure the companion
[device-plugin-for-sail](https://github.com/flytiger-eco/device-plugin-for-sail)
for dynamic mode. See [`docs/operations.md`](../../../docs/operations.md) for
the manual restart and rollback boundary.

## Custom Node labels

To use existing Node labels, supply a values file with `helm upgrade --install ... -f labels.yaml`.

```yaml
nodeLabels:
  clique: example.org/fabric-id
  deployMode: example.org/link-mode
additionalNodeMatchExpressions:
  - key: example.org/ppu
    operator: Exists
```

The controller and plugin affinity use the same clique key. The plugin
requires the mode value `dynamic` and all additional expressions. The list
replaces the default PPU selector. Use `[]` to remove only that selector.
Configure the companion device plugin separately to use the same mode key.
Keep the clique identity stable while allocations are active.

The CLI does not read Helm values. Supply the same keys when querying:

```sh
kubectl cd get channels --all --clique-label example.org/fabric-id --deploy-mode-label example.org/link-mode
```

For the E2E runner, pass `--clique-label example.org/fabric-id`.

## Install a published release

Use a version available on GHCR. For example, once `0.1.0` is published:

```sh
helm upgrade --install dra-driver-for-sail \
  oci://ghcr.io/flytiger-eco/charts/dra-driver-for-sail \
  --version 0.1.0 \
  --namespace compute-domain-system --create-namespace --wait
```

## Build and install

For an unreleased commit, run these commands from the repository root.
Replace `registry.example.com` with a registry accessible to your cluster.

```sh
make image \
  CONTROLLER_IMAGE=registry.example.com/dra-driver-for-sail-controller:0.1.0 \
  PPU_KUBELET_PLUGIN_IMAGE=registry.example.com/dra-driver-for-sail-kubelet-plugin:0.1.0
docker push registry.example.com/dra-driver-for-sail-controller:0.1.0
docker push registry.example.com/dra-driver-for-sail-kubelet-plugin:0.1.0
helm upgrade --install dra-driver-for-sail \
  deployments/helm/dra-driver-for-sail \
  --namespace compute-domain-system \
  --create-namespace \
  --set controller.image.repository=registry.example.com/dra-driver-for-sail-controller \
  --set controller.image.tag=0.1.0 \
  --set kubeletPlugin.image.repository=registry.example.com/dra-driver-for-sail-kubelet-plugin \
  --set kubeletPlugin.image.tag=0.1.0 \
  --wait
```

## Verify the installation

Check that the resources were created and that the selected Nodes have a
ResourceSlice for `compute-domain.t-head.cn`:

```sh
kubectl get deployment,daemonset -n compute-domain-system
kubectl get deviceclass compute-domain-channel.t-head.cn
kubectl get resourceslices -o wide
```

After a workload starts, check its ResourceClaim. The device status matching
the allocated share should contain `ChannelBound=True`, `data.channelID` and
`data.computeDomainUID`.

## Mock mode

`kubeletPlugin.mock.enabled=true` is for control-plane and scheduling tests. It
publishes synthetic PPU capacity and has no IMEX device backing. Do not use it
to validate workload injection or hardware behaviour.

## Node label changes and removal

The chart does not implement cluster-wide mode switching. Treat a label or
clique-identity change as an operational change: drain or recreate affected
workloads as appropriate, confirm the companion device-plugin configuration,
then roll out the DRA plugin. Existing allocations are not retroactively
rewritten.

Remove the Helm release only after workload ResourceClaims and their consumers
have been removed or migrated:

```sh
helm uninstall dra-driver-for-sail --namespace compute-domain-system
```

This command does not remove node labels, the host PPU driver, or the companion
device plugin.
