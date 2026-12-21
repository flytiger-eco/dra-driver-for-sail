# Operations

## Before installing the DRA driver

The DRA kubelet plugin is scheduled only on Nodes with all of these labels:

```text
t-head.cn/ppu.schedule=true
t-head.cn/ppu-clique-id=<stable-clique-id>
t-head.cn/hypernode-link.deploy_mode=dynamic
```

Use the same non-empty clique ID for Nodes that share the channel-allocation
domain. Confirm that the SAIL PPU driver exposes the interfaces in
[hardware-interfaces.md](hardware-interfaces.md), and that the cluster has a
Kubernetes 1.36-compatible DRA environment. The labels only select software;
they do not configure hardware fabric or establish hardware readiness.

## Move the companion device plugin to dynamic mode

`dra-driver-for-sail` does not provide a cluster-wide mode-switching workflow.
It relies on the shared
`t-head.cn/hypernode-link.deploy_mode=dynamic` contract used by
[device-plugin-for-sail](https://github.com/flytiger-eco/device-plugin-for-sail).

The companion plugin watches the label and normally applies changes to later
allocations. Explicit `IMEX_CHANNEL_IDS` configuration takes priority over the
label, however. Before changing to dynamic mode, remove any explicit channel-0
configuration from the companion DaemonSet or its Helm values, including a
setting equivalent to `IMEX_CHANNEL_IDS=0`; otherwise the label does not select
the effective mode.

For the public standalone manifest, the DaemonSet is
`device-plugin-for-sail-ds` in `kube-system`. Check the deployed object before
restarting because a Helm release or a local manifest may use a different
namespace or name:

```sh
kubectl get daemonset -A | grep device-plugin-for-sail
kubectl label node <node-name> t-head.cn/hypernode-link.deploy_mode=dynamic --overwrite
kubectl rollout restart daemonset/device-plugin-for-sail-ds -n kube-system
kubectl rollout status daemonset/device-plugin-for-sail-ds -n kube-system
```

Apply the label and restart only to the Nodes and rollout scope you intend to
change. Restarting the DaemonSet reinitializes the companion plugin's device
inventory; it is not a hardware validation and does not make existing workload
allocations change mode. Recreate a test workload after the rollout and verify
its expected device injection before proceeding with broader rollout.

## Rollback boundary

To return subsequent companion-plugin allocations to label-driven static mode,
set the label to `static` and roll out the companion DaemonSet again:

```sh
kubectl label node <node-name> t-head.cn/hypernode-link.deploy_mode=static --overwrite
kubectl rollout restart daemonset/device-plugin-for-sail-ds -n kube-system
kubectl rollout status daemonset/device-plugin-for-sail-ds -n kube-system
```

This does not alter running containers, existing DRA ResourceClaims, or a
ComputeDomain binding. Coordinate workload recreation or migration separately.
Removing the DRA Helm release also leaves node labels, the host driver, and the
companion device plugin in place.

## Basic diagnosis

Set `CONTROLLER_POD` to the name of the controller Pod you want to inspect.
Choose the leader for `channel-view get` because only the leader tracks
pending channel reservations. The JSON snapshot includes cluster-wide
channel capacity and ownership, including ComputeDomain UIDs across namespaces.
Limit exec access to operators who can inspect these details and change logging.

```sh
kubectl exec -n compute-domain-system "$CONTROLLER_POD" -- /usr/bin/compute-domain-controller channel-view get
kubectl exec -n compute-domain-system "$CONTROLLER_POD" -- /usr/bin/compute-domain-controller log-level get
kubectl exec -n compute-domain-system "$CONTROLLER_POD" -- /usr/bin/compute-domain-controller log-level set 4 --ttl=10m
```

Each replica has its own log level. The chart starts at verbosity 2.
Use 4 for detailed diagnostics. The command accepts levels 0 through 6 and
restores the startup value after the TTL (default 30 minutes, range 1 minute
to 2 hours).

The commands connect to `/var/run/dra-driver-for-sail/control.sock` (mode
`0600`) inside the container. The chart mounts a writable `emptyDir` there
at the parent directory. No additional network port is required.

Start with the controller, plugin, and resource inventory:

```sh
kubectl get deployment,daemonset -n <dra-namespace>
kubectl get resourceslices -o wide
kubectl get computedomain,resourceclaim -A
kubectl logs -n <dra-namespace> deployment/<controller-deployment>
```

If a new Prepare request fails after a host-driver update, restore the expected
host driver interfaces first, then roll out the affected DRA kubelet-plugin
Pod. Do not infer a PPU hardware or fabric fault solely from an absent
ResourceSlice or an unfinished controller binding.
