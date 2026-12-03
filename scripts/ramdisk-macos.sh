#!/usr/bin/env bash
# A RAM disk for local benchmarks on macOS (crates/owfs-volume/examples/volbench.rs):
# F_FULLFSYNC on the laptop SSD costs milliseconds and would dominate writes.
#   scripts/ramdisk-macos.sh [size in GiB, default 9]   -> prints the mount point
#   scripts/ramdisk-macos.sh detach
set -euo pipefail
NAME=owfsbench
if [ "${1:-}" = detach ]; then
  hdiutil detach "/Volumes/$NAME" >/dev/null && echo detached
  exit 0
fi
if [ -d "/Volumes/$NAME" ]; then echo "/Volumes/$NAME"; exit 0; fi
GB=${1:-9}
DEV=$(hdiutil attach -nomount "ram://$((GB * 2097152))" | awk '{print $1}')
diskutil erasevolume APFS "$NAME" "$DEV" >/dev/null
echo "/Volumes/$NAME"
