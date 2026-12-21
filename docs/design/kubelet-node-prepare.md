# Kubelet Prepare and Unprepare

The kubelet plugin turns a controller-selected PPU channel into a CDI device
node for one workload container. It operates after Kubernetes has allocated a
ResourceClaim and the controller has recorded the `(driver, clique, channel)`
binding.

## Prepare

On every Prepare, the plugin checks the ResourceClaim supplied by the kubelet
helper, even when a local CDI file exists. It expects one allocation for
`compute-domain.t-head.cn`, the local Node as pool, device `channel`, and a
non-empty share ID. Exactly one entry in `status.devices` must match all four
fields. The plugin ignores entries for previous shares.

The matching entry must have `ChannelBound=True` and no active
`ChannelBindingFailed` condition. Its `data.computeDomainUID` must match the
claim's `resource.t-head.cn/compute-domain-uid` label. Missing or inconsistent
data fails Prepare. The plugin never falls back to a cached CDI file or a
ComputeDomain lookup.

The plugin validates that `data.channelID` is a canonical
positive integer in `[1, 2048)`. It re-reads `/proc/devices` and rejects the
request if `alixpu-caps-imex-channels` is absent or its character-device major
has changed since plugin startup. This prevents a new allocation from using a
replaced host driver registration.

On success it publishes a CDI edit for:

```text
/dev/alixpu-caps-imex-channels/channel<N>
```

with the discovered major, channel ID as minor, type `c`, and mode `0666`. The
plugin does not create that host device or probe IMEX connectivity.

## Unprepare and recovery

Unprepare releases the plugin-side CDI record; channel ownership remains the
controller's responsibility and is released through the ComputeDomain and
ResourceClaim lifecycle. SIGTERM and SIGINT stop the plugin cleanly and leave
CDI files in place. Fatal background errors still cause a nonzero exit.

On restart, Prepare rebuilds a missing file from the claim and current host
registration. For an existing file, the plugin checks the claim identity and
ComputeDomain UID. It rejects a channel change for the same share ID. A new
share or changed device edits trigger atomic replacement after the provider
check succeeds. Matching metadata and edits allow reuse.

The CDI record is local state. A valid control-plane allocation alone is not
proof that the host hardware path works. Validate the resulting workload on a
PPU node before relying on it for a production workload.

See [`hardware-interfaces.md`](../hardware-interfaces.md) for the host
interfaces and their current evidence boundary.
