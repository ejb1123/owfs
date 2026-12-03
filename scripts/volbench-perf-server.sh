#!/usr/bin/env bash
# Profile one volbench job on the dev server with perf (flat, by thread
# group and symbol), alone under the exclusive server lock.
#   LAYOUT=segments JOBS=randread scripts/volbench-perf-server.sh [top N]
set -euo pipefail
cd "$(dirname "$0")/.."
TOP=${1:-40}
fwd="LAYOUT=${LAYOUT:-segments} JOBS=${JOBS:-randread} VOL_MB=${VOL_MB:-2048} DRIVE_MB=${DRIVE_MB:-4096} SECS=${SECS:-8}"
for v in NODES K M CS QD_RAND QD_SEQ BS_SEQ MAX_DIRTY; do
  [ -n "${!v:-}" ] && fwd="$fwd $v=${!v}"
done
scripts/remote.sh cargo build -q --release -p owfs-volume --example volbench
exec scripts/remote.sh bench "mkdir -p /dev/shm/owfs-perf && \
  sudo -n env $fwd DIR=/dev/shm/owfs-perf perf record -q -F 999 -o /dev/shm/owfs-perf.data -- ./target/release/examples/volbench 2>&1 | grep -v '^\[' ; \
  sudo -n perf report -i /dev/shm/owfs-perf.data --no-children --sort comm --stdio 2>/dev/null | grep -v '^#' | grep -v '^$' | head -12; \
  sudo -n perf report -i /dev/shm/owfs-perf.data --no-children --sort dso,symbol --stdio 2>/dev/null | grep -v '^#' | grep -v '^$' | head -$TOP; \
  sudo -n rm -rf /dev/shm/owfs-perf /dev/shm/owfs-perf.data"
