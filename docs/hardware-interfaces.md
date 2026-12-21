# PPU hardware interfaces

This document records the host interfaces used by the PPU provider. It describes
the current code path, not a public hardware ABI guarantee. The actual driver,
firmware, SAIL SDK compatibility, and redistribution terms require separate
hardware-owner review before a production release.

| Interface | Current use | Failure behaviour |
| --- | --- | --- |
| `/proc/devices` entry `alixpu-caps-imex-channels` | Discovers the IMEX character-device major at plugin startup and checks it again for every Prepare request | Plugin startup or a new Prepare request fails when the entry is absent, invalid, or has changed major number |
| `/host/proc/driver/alixpu/ppus` | Counts child directories to obtain node PPU capacity; the chart mounts host `/proc/driver` read-only here | Provider creation fails when it cannot read the directory or finds no device directories |
| `/dev/alixpu-caps-imex-channels/channel<N>` | CDI target path for a prepared channel | The plugin describes the device node in CDI; the container runtime creates it. The plugin does not test whether the device can be opened |
| `/sys/module/alixpu/parameters/ImexChannelCount` | Read once and logged for diagnostics | Read failure is logged; it does not change capacity or allocation behaviour |

## Channel identity

The provider accepts canonical decimal channel IDs from `1` through `2047`.
`0` is reserved and `2048` and larger values are rejected. For a valid channel
`N`, CDI declares a character device with:

```text
path:  /dev/alixpu-caps-imex-channels/channel<N>
type:  c
major: value discovered from /proc/devices
minor: N
mode:  0666
```

The fixed range and the relationship between capacity, channel IDs, and IMEX
fabric behaviour have not yet been independently validated against a public
hardware contract. Do not change these real interface names merely to simplify
branding, and do not treat a successful DRA allocation as evidence that the
hardware path or cross-node communication works.

## Validation boundary

Static review establishes only that the kubelet plugin reads these paths and
constructs CDI edits as documented. A hardware validation needs a supported PPU
node, matching host driver, container runtime CDI support, a dynamic-mode
companion device plugin, and a workload that exercises the intended channel.
