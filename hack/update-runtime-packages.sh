#!/bin/sh
# Copyright 2026 flytiger.
# SPDX-License-Identifier: Apache-2.0

set -eu

# Ubuntu 24.04 runtime only. Fail the build if a mirror still serves vulnerable packages.
apt-get update --error-on=any
DEBIAN_FRONTEND=noninteractive apt-get install -y --only-upgrade --no-install-recommends \
    login passwd dpkg perl-base
rm -rf /var/lib/apt/lists/*

require_version() {
    installed=$(dpkg-query -W -f='${Version}' "$1")
    if ! dpkg --compare-versions "$installed" ge "$2"; then
        echo "$1 $installed is older than the required $2" >&2
        exit 1
    fi
}

require_version login '1:4.13+dfsg1-4ubuntu3.4'
require_version passwd '1:4.13+dfsg1-4ubuntu3.4'
require_version dpkg '1.22.6ubuntu6.7'
require_version perl-base '5.38.2-3.2ubuntu0.8'
