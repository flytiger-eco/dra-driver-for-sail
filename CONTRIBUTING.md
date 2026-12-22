# Contributing

Thanks for improving `dra-driver-for-sail`. This repository is an Apache-2.0
project maintained by the flytiger community.

## Development setup

Use Go 1.26 and a Kubernetes 1.36-compatible API surface. The usual source
checks are:

```sh
go test ./...
go vet ./...
helm lint deployments/helm/dra-driver-for-sail --strict
helm template dra-driver-for-sail deployments/helm/dra-driver-for-sail \
  --namespace compute-domain-system --kube-version 1.36.0 --include-crds >/dev/null
```

`make build` creates the driver and CLI binaries under `bin/`. Do not
commit generated binaries, test artifacts, credentials, kubeconfigs, cluster
logs, or image pull secrets.

After changing the API types, run `make generate` and include the regenerated
deep-copy code and both CRD copies. The generated Go copyright header comes
from `api/boilerplate.go.txt`.

## Publishing images and the Helm chart

The [release workflow](.github/workflows/release-images.yml) uses the
repository's `GITHUB_TOKEN` with `packages: write`. PRs and pushes to `main`
only build and verify artifacts.

For a development build, open **Actions → Release images and Helm chart →
Run workflow** and select the branch to test. The default run builds and
checks both Linux amd64 images and the chart locally on the runner. Select
**Publish development images and Helm chart to GHCR** to publish all three.

For example, with chart version `0.1.0` in `Chart.yaml` and a commit starting
with `012345678901`, the development chart version is `0.1.0-dev.sha-012345678901`.
Its `appVersion` and both image tags are `sha-012345678901`. Use the exact
version from the run summary to inspect the chart:

```sh
helm template dra-driver-for-sail oci://ghcr.io/flytiger-eco/charts/dra-driver-for-sail \
  --version 0.1.0-dev.sha-012345678901 --kube-version 1.36.0
```

For a stable release, push a `vMAJOR.MINOR.PATCH` tag after CI passes on the
selected commit. For example, `v0.1.0` sets the chart version, `appVersion`,
and both image tags to `0.1.0`. Tag pushes publish automatically.

For both release types, the workflow checks the image references in the
rendered chart before publishing. It pushes both images first, then pushes
the chart and compares the downloaded archive with the original.

Check the run summary for all three references. Before announcing the first
release, set the GHCR packages for both images and `charts/dra-driver-for-sail`
to **Public**. From a machine without GHCR credentials, verify the release
using the published version:

```sh
version=0.1.0
helm pull oci://ghcr.io/flytiger-eco/charts/dra-driver-for-sail --version "$version"
docker pull "ghcr.io/flytiger-eco/dra-driver-for-sail-controller:$version"
docker pull "ghcr.io/flytiger-eco/dra-driver-for-sail-kubelet-plugin:$version"
```

## Change boundaries

- Keep the driver PPU-only unless a separately reviewed design expands scope.
- Preserve the public names `resource.t-head.cn/v1alpha1`, `compute-domain.t-head.cn`,
  `compute-domain-channel.t-head.cn`, and the documented `t-head.cn` label contracts unless a
  compatibility plan is included.
- Use `resource.t-head.cn/` for the ComputeDomain finalizer, Claim labels
  and CDI annotations. Qualify binding conditions with the driver name
  `compute-domain.t-head.cn`. Preserve the Node labels in the
  [installation contract](README.md#labels-and-names), including the mode
  label shared with `device-plugin-for-sail` and the existing clique key.
- Treat `/proc`, `/sys`, `/dev/alixpu-*`, and SAIL SDK interactions as hardware
  interfaces. Update `docs/hardware-interfaces.md` when code changes their
  use, and do not claim runtime compatibility without suitable hardware tests.

## Pull requests

Keep a pull request focused, explain the user-visible effect, and include the
checks actually run. Update Helm values, examples, and documentation whenever a
public flag, label, CRD, DeviceClass, or operational workflow changes. If a
change needs a PPU cluster, clearly distinguish static checks from runtime
validation and describe the remaining environment-level evidence.

Do not add proprietary drivers, SDK libraries, customer data, or material whose
redistribution rights are unclear. Preserve third-party notices and license
headers when modifying copied or generated code.
