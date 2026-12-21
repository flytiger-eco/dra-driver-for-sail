# Channel scheduler

The controller assigns one PPU IMEX channel to a ComputeDomain per hardware
clique. A clique is identified by the value of `t-head.cn/ppu-clique-id` by
default, or by the valid label key supplied through `SAIL_DRA_CLIQUE_LABEL`.

Each node-local ResourceSlice advertises abstract `channel` capacity for
`compute-domain.t-head.cn`; it does not list physical channel IDs. The controller
sums valid node capacity within a clique and allocates a durable channel identity
`(driverName, cliqueID, channelID)`. The scheduler limits PPU assignments to channel IDs 1 through
2047, even when the sum of the node capacities is larger.

The allocation record in `ComputeDomain.status.bindings` is the ownership source
of truth. Event delivery only schedules reconciliation; it is not allocation
state. A ResourceSlice generation that is incomplete or fails validation
contributes no capacity, and the controller does not fall back to an earlier
generation.

Once the binding is durable, the controller sets
`compute-domain.t-head.cn/ChannelBound=True` and writes `channelID` and
`computeDomainUID` in the same ResourceClaim `status.devices[].data` update.
The driver, pool, device and share ID identify the allocation. A failed
allocation receives `ChannelBindingFailed=True` without channel data. The
[kubelet plugin](kubelet-node-prepare.md) needs only the claim to find the
assigned channel.

New allocations require a current node, a non-empty clique label, and valid
ResourceSlice capacity. Existing bindings are retained while Kubernetes removes
or replaces inventory so that cleanup can follow the normal claim lifecycle.
This avoids silently reassigning a physical channel after a temporary inventory
gap.

The scheduler serializes decisions for each `(driverName, cliqueID)` while
allowing different cliques to reconcile concurrently. It does not configure
fabric topology, change node labels, or switch the companion device plugin
between static and dynamic modes.

For a pending channel allocation, the controller looks up the node named by the pool.

```mermaid
flowchart TD
    A["Claim allocation"] --> B{"Does the node have a clique label?"}
    B -->|Yes| C["Clique queue · driver and clique ID"]
    B -->|No| D["Domain queue · namespace and name"]
    C --> E["Validate allocation and resolve the domain binding"]
    E --> F["Publish the allocation result"]
    D --> G["Mark an unroutable pending allocation as failed"]
```
