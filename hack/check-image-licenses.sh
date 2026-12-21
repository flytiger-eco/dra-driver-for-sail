#!/usr/bin/env bash
# Copyright 2026 flytiger.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

for image in "$@"; do
  docker run --rm --entrypoint sh "$image" -ec '
    cd /usr/share/licenses/dra-driver-for-sail
    test -s LICENSE
    test -s NOTICE
    test -s go/LICENSE
    test -s modules/k8s.io/api@*/LICENSE
  '
done
