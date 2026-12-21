#!/usr/bin/env bash
# Copyright 2026 flytiger.
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

# Run from the module root with the same build environment and main packages
# used for the distributed binaries.
destination=$1
shift
mkdir -p "$destination"
destination=$(cd "$destination" && pwd)
modules=$(mktemp)
trap 'rm -f "$modules"' EXIT
go_bin=${GO:-go}
"$go_bin" list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}}{{"\t"}}{{.Version}}{{"\t"}}{{.Dir}}{{end}}{{end}}' "$@" | sort -u > "$modules"

copy_notices() (
  cd "$1"
  local out="$2"
  shift 2
  find "$@" -type f \( -iname 'LICENSE*' -o -iname 'LICENCE*' -o -iname 'NOTICE*' \
    -o -iname 'COPYING*' -o -iname 'COPYRIGHT*' -o -iname 'PATENTS*' -o -iname 'AUTHORS' \) -print0 |
    while IFS= read -r -d '' file; do
      mkdir -p "$out/$(dirname "$file")"
      cp -f "$file" "$out/$file"
    done
)

cp LICENSE NOTICE "$destination/"
goroot=$("$go_bin" env GOROOT)
# Include the standard library and its bundled dependencies.
mkdir -p "$destination/go"
cp -f "$goroot/LICENSE" "$goroot/PATENTS" "$destination/go/"
copy_notices "$goroot" "$destination/go" src

while IFS=$'\t' read -r module version dir; do
  [[ -n "$module" ]] || continue
  out="$destination/modules/$module@$version"
  copy_notices "$dir" "$out" .
  if ! find "$out" -type f \( -iname 'LICENSE*' -o -iname 'LICENCE*' -o -iname 'COPYING*' \) | grep . >/dev/null; then
    echo "Missing license for $module@$version" >&2
    exit 1
  fi
done < "$modules"
