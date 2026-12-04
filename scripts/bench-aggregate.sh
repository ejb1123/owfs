#!/usr/bin/env bash
# Aggregate throughput of N volumes at once (each its own ublk device and
# owfs-ublk process) against the running cluster. Run it alone:
#   scripts/remote.sh bench 'sudo scripts/bench-aggregate.sh 8 segments'
# Clients on another host / the offbox VM / pinned CPUs: scripts/bench-clients.sh.
set -euo pipefail
N=${1:-8}
LAYOUT=${2:-segments}
RUNTIME=${RUNTIME:-15}
export LC_ALL=C.UTF-8
P=${VOL_PREFIX:-agg}   # volume names: $P1..$PN
source "$(dirname "$0")/bench-clients.sh"
W=$(mktemp -d /tmp/bench-agg.XXXX)
DEVS=()
cleanup() {
  for d in "${DEVS[@]}"; do client_unmap "$d"; done
  clients_done
  for i in $(seq "$N"); do owfsctl volume delete "$P$i" >/dev/null 2>&1 || true; done
  rm -rf "$W"
}
trap cleanup EXIT
# Leftovers of an interrupted run (same names; the EXIT trap would delete them anyway).
for i in $(seq "$N"); do
  owfsctl volume delete "$P$i" >/dev/null 2>&1 && echo "removed stale volume $P$i from an earlier run"
done
clients_init
for i in $(seq "$N"); do
  owfsctl volume create "$P$i" --size 32G --layout "$LAYOUT" >/dev/null
  DEVS+=("$(client_map "$P$i")")
done
run() {  # $1 label, rest: fio args
  local label=$1; shift
  local spec=()
  for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done
  client_fio "$W/agg.json" "$@" "${spec[@]}"
  python3 - "$label" "$W/agg.json" <<'PY'
import json, sys
j = json.load(open(sys.argv[2]))["jobs"][0]
s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
print(f"{sys.argv[1]:<34} {s['bw']/1024/1024:6.2f} GiB/s {s['iops']:10.0f} IOPS")
PY
}
echo "$N volumes ($LAYOUT), one ublk device each:"
run "seq write 1M qd32 per volume" --rw=write --bs=1M --iodepth=32 --size=8G
run "seq read 1M qd32 per volume" --rw=read --bs=1M --iodepth=32 --size=8G
run "rand read 4k qd64 per volume" --rw=randread --bs=4k --iodepth=64 --size=8G --time_based --runtime="$RUNTIME"
run "rand write 4k qd64 per volume" --rw=randwrite --bs=4k --iodepth=64 --size=8G --time_based --runtime="$RUNTIME"
