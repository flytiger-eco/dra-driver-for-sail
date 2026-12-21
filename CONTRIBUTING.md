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

## Publishing images

The [Release images workflow](.github/workflows/release-images.yml) builds
both Linux amd64 images and checks their licenses before pushing either image.
The regular PR and main branch CI only builds and verifies images.

- For a manual build, open **Actions → Release images → Run workflow** and
  select a ref. Leave **Push both images to GHCR** unchecked for a dry run.
  Checking it publishes both images with a `sha-<12-character-commit>` tag.
- For a release, push a Git tag such as `v0.1.0` to the GitHub repository
  after CI passes on the selected commit. Only `vMAJOR.MINOR.PATCH` tags
  trigger publication. The image tag drops the leading `v`, giving `0.1.0`.

The workflow uses the repository's `GITHUB_TOKEN` with `packages: write`.
Check the run summary for the two image references. Before announcing a public
release, verify that both packages allow anonymous pulls.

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
