#!/usr/bin/env bash
# Run volbench on a fresh RAM disk (recreated each run: a RAM disk keeps the
# pages of deleted files, and swapping it out ruins the numbers).
#   scripts/volbench-macos.sh            (env: see volbench.rs; RAMDISK_GB, default 5)
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build -q --release -p owfs-volume --example volbench
for layout in ${LAYOUTS:-stripes segments}; do
  scripts/ramdisk-macos.sh detach >/dev/null 2>&1 || true
  D=$(scripts/ramdisk-macos.sh "${RAMDISK_GB:-5}")
  DIR=$D LAYOUT=$layout VOL_MB=${VOL_MB:-512} DRIVE_MB=${DRIVE_MB:-900} ./target/release/examples/volbench
done
scripts/ramdisk-macos.sh detach >/dev/null
