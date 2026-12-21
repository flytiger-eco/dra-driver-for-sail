# ComputeDomain E2E runner

This directory contains a kubeconfig-driven E2E runner for the ComputeDomain
channel scheduling path. It creates all workload objects in a new, isolated
namespace and never reuses an existing namespace.

## Cases

The default run executes these cases in order:

1. `single-clique`: one ComputeDomain has two Pods in one clique. Both claims
   must become bound and the ComputeDomain must contain exactly one binding for
   that driver and clique.
2. `multi-clique`: one ComputeDomain has one Pod in each of two cliques. It
   must contain exactly one binding per clique.
3. `multiple-domains`: several ComputeDomains are scheduled in one clique.
   Their physical `(driver, clique, channel)` keys must be unique.
4. `stress`: 20 ComputeDomains and Pods are created together in one clique.
   All Pods and claims must converge and all channel keys must be unique.
5. `node-transition`: 64 one-replica Deployments fill one clean eight-Node
   clique in exact channel order. An operator stops kubelet or powers off the
   Node that runs the workloads initially bound to channels 25 through 32, then
   deletes that Node object. Those eight Deployments must recreate in a second
   clique. The remaining source-clique workloads and bindings, including
   channels 57 through 64, must remain unchanged while source capacity contracts
   from 64 to 56.

`node-transition` is intentionally last because its Node is removed until an
operator restores it after the migration and source-capacity oracles finish.

The node transition is a human-assisted failure test. The runner temporarily
cordons selected test Nodes to make the initial channel-to-Node placement
deterministic and restores every original `spec.unschedulable` value before
the failure. It then prints the exact Node which an operator must stop or power
off and delete. The runner never changes a clique label, stops or starts a
kubelet, powers a Node off or on, or deletes a Node object.

## Run

Build the tool:

```bash
mkdir -p bin
CGO_ENABLED=0 go build -trimpath -o bin/compute-domain-e2e ./e2e
```

Run the complete suite:

```bash
bin/compute-domain-e2e \
  --kubeconfig /path/to/test.kubeconfig \
  --driver compute-domain.t-head.cn \
  --node-transition-node worker-3 \
  --allow-node-mutation
```

Use an explicit Node allowlist when the cluster contains Nodes that must not be
used by tests:

```bash
bin/compute-domain-e2e \
  --kubeconfig /path/to/test.kubeconfig \
  --nodes worker-a,worker-b,worker-c \
  --cases single-clique,multiple-domains,stress
```

Useful options:

```text
--context <name>                  override the kubeconfig current context
--system-namespace <namespace>    controller/profile namespace
--profile-name <name>             ComputeDomain profile ConfigMap
--clique-label <key>              stable clique identity label
--multi-domain-count <n>          default 4
--stress-count <n>                default 20
--node-transition-node <name>     Node that initially runs workloads bound to channels 25-32; optional
--image <image>                   long-running workload image
--case-timeout <duration>         default 10m
--overall-timeout <duration>      default 60m
--cleanup success|always|never    default success
```

`--cleanup=never` is limited to one selected case so retained objects cannot
consume capacity and invalidate later cases.

## Preconditions and safety

The runner checks these shared prerequisites before creating the namespace:

- API server readiness, kubeconfig target, and required RBAC;
- the selected driver is registered in the configured profile;
- Ready Nodes have the stable clique label and complete highest-generation
  ResourceSlice pools;
- per-Node claim slots and per-clique actual channel capacity are sufficient;
- existing ComputeDomain bindings do not already conflict.

The stress case requires at least 20 free ResourceClaim capacity shares and 20
free actual channels in one clique. Claims already allocated elsewhere in the
cluster and existing ComputeDomain bindings are included in the preflight
accounting.

The node-transition source clique must have exactly eight selectable Nodes,
each with eight unused claim slots, exactly 64 total/free actual channels, and
no existing binding or allocated claim usage. A second clique must expose at
least eight selectable free claim slots and actual channels. The optional
`--node-transition-node` must name one of the eight source Nodes; otherwise the
runner selects the fourth Node in stable name order. An explicit Node allowlist
must include all eight source Nodes and enough target-clique Nodes.

This case requires `--allow-node-mutation` and `patch nodes` permission only
because initial placement temporarily changes `spec.unschedulable` on the
selected source and target Nodes. The exact original values are restored before
the operator prompt and on every earlier failure path. The external operator
needs permission to delete the selected Node after stopping kubelet or powering
it off; the runner never needs `delete nodes` permission. On recovery, the
same Node name must rejoin with the original hostname and clique label, a new
Node UID, Ready status, and a complete eight-slot ResourceSlice pool; its
provider kubelet-plugin Pod must be created no earlier than the replacement
Node. Wait for the runner to identify the Node before stopping its kubelet or
powering it off. Keep it offline after deleting its Node object. Restore it
when the runner reports that the eight workloads migrated and the other 56
bindings stayed in place. If the run is interrupted after taking the Node
offline, restore it and verify its Ready condition and schedulability.

The node-transition capacity oracle rebuilds the source-clique state from the
current Node, ResourceSlice, and ComputeDomain API objects using the
controller's membership rule. It does not inspect the controller's socket,
cache, or live channel view. A missing Node's stale ResourceSlices therefore
do not contribute capacity, while a present NotReady Node still does.

Successful cases are cleaned before the next case. With the default
`--cleanup=success`, the namespace is deleted after a fully successful run and
retained after a failure. `--cleanup=always` also deletes it after failure.

## Oracles and artifacts

A case passes only after all of the following are observed:

- ComputeDomain `status.observedGeneration`, and the `Accepted` condition's
  `observedGeneration`, both equal `metadata.generation`; `Accepted=True` with
  `reason=Accepted`;
- the generated ResourceClaimTemplate is owned by the exact ComputeDomain UID;
- every Pod reaches the Node or clique required by its case and becomes Ready;
- every generated ResourceClaim allocation resolves to that Node's pool;
- exactly one device status matches the allocated driver, pool, device and
  share ID, with `compute-domain.t-head.cn/ChannelBound=True`;
- its `data.channelID` and `data.computeDomainUID` match the binding in the
  selected clique and the ComputeDomain UID;
- the expected ComputeDomain bindings exist and different ComputeDomains do
  not share a physical channel key.

Here, "current generation" means the ComputeDomain's own
`metadata.generation`. It is checked independently from
`ResourceSlice.spec.pool.generation`, for which topology discovery continues to
consume only the highest complete pool generation.

Reports are written to `e2e-artifacts/<run-id>/`. On failure, the directory also
contains the isolated namespace objects, Deployments, ReplicaSets, relevant
Nodes and ResourceSlices, events, controller/plugin Pod state, and bounded
component logs. Kubeconfig contents and Secrets are never collected.

After the node-transition deletion and rejoin oracles converge, the runner also
writes `node-transition-after-deletion.json` and
`node-transition-after-rejoin.json`. Each contains the source Node names,
per-Node capacity, total capacity, and channel owners for that phase.

These cases verify DRA scheduling and binding. Cross-node IMEX communication
requires a separate hardware workload that records the transport and validates
the transferred data.

## Unit test scope

Unit tests in this directory protect the checks that decide whether an E2E
scenario is valid and whether it passes:

- `topology_test.go`: complete highest-generation pools, usable capacity,
  deterministic failure placement, and expected Domain bindings;
- `channel_owners_test.go`: cluster-wide channel ownership conflicts and
  driver isolation;
- `node_transition_test.go`: deleted versus NotReady membership, retained
  channel owners, and recovery identity and inventory requirements.

Validate runner configuration, Kubernetes object construction, artifact
collection, and simple helpers through actual E2E runs rather than separate
unit tests. Prefer adding real cluster scenarios; add a unit test when a mistake
in an acceptance check or prerequisite could make the E2E result misleading.

## Possible framework evolution

The current implementation intentionally remains a standalone, kubeconfig-
driven acceptance runner. It keeps the hardware-aware topology planner,
ComputeDomain/DRA identity checks, bounded state oracles, cleanup policy, and
the human-assisted `node-transition` workflow explicit and under this
project's control.

If the number of cases and CI execution modes grows, consider adopting
[`sigs.k8s.io/e2e-framework`](https://github.com/kubernetes-sigs/e2e-framework)
instead of depending on Kubernetes' internal `test/e2e/framework`. Useful
adoption signals include:

- a need for independently runnable per-case fixtures and namespaces;
- feature labels, filtering, or standard `go test` integration;
- reusable setup, assessment, teardown, and LIFO cleanup steps;
- standard JUnit reporting or broader CI-system integration;
- enough cases that the static case registry and shared runner lifecycle
  become difficult to maintain.

Any migration should reuse, rather than rewrite, the current domain-specific
logic:

- topology discovery and planning should remain test inputs and preconditions;
- ComputeDomain generation, ownership, allocation, binding, and uniqueness
  oracles should become assessment steps;
- evidence capture and cleanup should become environment/test teardown hooks;
- disruptive hardware cases must remain explicitly serial and retain their
  manual failure-injection and recovery boundaries.

Introducing the framework changes the test dependency and execution model, so
it requires a separate design review. This section records a possible future
direction, not a commitment to migrate the current runner immediately.
