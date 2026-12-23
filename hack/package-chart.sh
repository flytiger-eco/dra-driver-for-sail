#!/usr/bin/env bash
# Copyright 2026 flytiger.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

version=${1:?expected a chart version}
app_version=${2:?expected an image tag}
destination=${3:?expected an output directory}
chart=dra-driver-for-sail
source_dir="deployments/helm/$chart"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT

# Keep the checkout unchanged when publishing from a different GHCR owner.
cp -R "$source_dir" "$work/$chart"
sed -e "s|ghcr\.io/flytiger-eco/$chart-controller|${CONTROLLER_IMAGE%:*}|" \
    -e "s|ghcr\.io/flytiger-eco/$chart-kubelet-plugin|${PPU_KUBELET_PLUGIN_IMAGE%:*}|" \
    "$source_dir/values.yaml" > "$work/$chart/values.yaml"

helm lint "$work/$chart" --strict
helm package "$work/$chart" --version "$version" --app-version "$app_version" \
  --destination "$destination"
helm template "$chart" "$destination/$chart-$version.tgz" --kube-version 1.36.0 \
  > "$work/rendered.yaml"
for image in "$CONTROLLER_IMAGE" "$PPU_KUBELET_PLUGIN_IMAGE"; do
  if ! grep -Fq "image: \"$image\"" "$work/rendered.yaml"; then
    echo "Packaged chart does not reference $image" >&2
    exit 1
  fi
done
