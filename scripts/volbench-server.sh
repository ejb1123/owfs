#!/usr/bin/env bash
# volbench (in-process cluster) on the Linux dev server, drive images in
# /dev/shm (tmpfs: never a real drive).   scripts/volbench-server.sh
# e.g. LAYOUTS=segments JOBS=seqwrite,randwrite scripts/volbench-server.sh
# Forwards volbench's knobs (see crates/owfs-volume/examples/volbench.rs).
set -euo pipefail
cd "$(dirname "$0")/.."
fwd="VOL_MB=${VOL_MB:-4096} DRIVE_MB=${DRIVE_MB:-12288} SECS=${SECS:-10}"
for v in JOBS NODES K M CS QD_RAND QD_SEQ BS_SEQ MAX_DIRTY CLIENT_THREADS SERVER_THREADS MIMALLOC RUST_LOG; do
  [ -n "${!v:-}" ] && fwd="$fwd $v=${!v}"
done
# Build under the shared lock, then run alone (remote.sh bench: exclusive
# server lock, so no other agent's builds, tests or benchmarks overlap).
scripts/remote.sh cargo build -q --release -p owfs-volume --example volbench
exec scripts/remote.sh bench "mkdir -p /dev/shm/owfs-perf && \
  for l in ${LAYOUTS:-stripes segments}; do DIR=/dev/shm/owfs-perf LAYOUT=\$l $fwd ./target/release/examples/volbench; done; rm -rf /dev/shm/owfs-perf"
