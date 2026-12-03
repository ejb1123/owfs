#!/usr/bin/env bash
# volbench (in-process cluster) on the Linux dev server, drive images in
# /dev/shm (tmpfs: never a real drive).   scripts/volbench-server.sh [env...]
# e.g. LAYOUTS=segments JOBS=seqwrite,randwrite scripts/volbench-server.sh
set -euo pipefail
cd "$(dirname "$0")/.."
exec scripts/remote.sh run "cargo build -q --release -p owfs-volume --example volbench && mkdir -p /dev/shm/owfs-perf && \
  for l in ${LAYOUTS:-stripes segments}; do DIR=/dev/shm/owfs-perf LAYOUT=\$l VOL_MB=${VOL_MB:-4096} DRIVE_MB=${DRIVE_MB:-6144} \
  SECS=${SECS:-10} ${JOBS:+JOBS=$JOBS} ./target/release/examples/volbench; done; rm -rf /dev/shm/owfs-perf"
