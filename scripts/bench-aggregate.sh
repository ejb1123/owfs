#!/usr/bin/env bash
# Aggregate throughput of N volumes at once (each its own ublk device and
# owfs-ublk process) against the running cluster. Run it alone:
#   scripts/remote.sh bench 'sudo scripts/bench-aggregate.sh 8 segments'
set -euo pipefail
N=${1:-8}
LAYOUT=${2:-segments}
RUNTIME=${RUNTIME:-15}
export LC_ALL=C.UTF-8
modprobe ublk_drv
DEVS=()
cleanup() {
  for d in "${DEVS[@]}"; do owfs-ublk unmap "$d" >/dev/null 2>&1 || true; done
  for i in $(seq "$N"); do owfsctl volume delete "agg$i" >/dev/null 2>&1 || true; done
}
trap cleanup EXIT
for i in $(seq "$N"); do
  owfsctl volume create "agg$i" --size 32G --layout "$LAYOUT" >/dev/null
  DEVS+=("$(owfs-ublk map "agg$i")")
done
run() {  # $1 label, rest: fio args
  local label=$1; shift
  local spec=()
  for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done
  fio --direct=1 --ioengine=io_uring --group_reporting "$@" "${spec[@]}" \
      --output-format=json --output=/tmp/agg.json >/dev/null 2>&1
  python3 - "$label" <<'EOF'
import json, sys
j = json.load(open("/tmp/agg.json"))["jobs"][0]
s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
print(f"{sys.argv[1]:<34} {s['bw']/1024/1024:6.2f} GiB/s {s['iops']:10.0f} IOPS")
EOF
}
echo "$N volumes ($LAYOUT), one ublk device each:"
run "seq write 1M qd32 per volume" --rw=write --bs=1M --iodepth=32 --size=8G
run "seq read 1M qd32 per volume" --rw=read --bs=1M --iodepth=32 --size=8G
run "rand read 4k qd64 per volume" --rw=randread --bs=4k --iodepth=64 --size=8G --time_based --runtime="$RUNTIME"
run "rand write 4k qd64 per volume" --rw=randwrite --bs=4k --iodepth=64 --size=8G --time_based --runtime="$RUNTIME"
