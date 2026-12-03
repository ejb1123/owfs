#!/usr/bin/env bash
# Queue-depth-1 latency through ublk against the running (shared) cluster:
# one volume per layout, one request at a time, fio clat percentiles.
# Run it alone:
#   scripts/remote.sh bench 'sudo scripts/bench-latency.sh'
#
# Env:
#   LAYOUTS     "segments stripes" (default)
#   TRANSPORTS  "rdma tcp" (default): OWFS_RDMA=on|off for the ublk client
#   JOBS        subset of: read4k write4k fsync4k dsync4k read64k write64k unwritten4k
#   RUNTIME     seconds per job (default 8)
#   BIN         where owfs-ublk / owfsctl come from (default: installed ones)
#   LAT=1       also print the per-stage breakdown (owfs_core::lat) of each
#               job: every owfs process on the host records stage timings
#               while /run/owfs/latency/enable exists
#   UBLK_ARGS   extra args for `owfs-ublk map`
#
# Jobs (all on a 1 GiB region written first, except unwritten4k):
#   read4k    random 4k reads           write4k  random 4k writes (no sync)
#   fsync4k   random 4k write + fsync   dsync4k  random 4k O_DSYNC writes (FUA)
#   read64k   random 64k reads          write64k random 64k writes
#   unwritten4k  random 4k reads of never-written blocks: ublk + session only
set -euo pipefail
LAYOUTS=${LAYOUTS:-segments stripes}
TRANSPORTS=${TRANSPORTS:-rdma tcp}
JOBS=${JOBS:-read4k write4k fsync4k dsync4k read64k write64k unwritten4k}
RUNTIME=${RUNTIME:-8}
BIN=${BIN:-/usr/bin}
LATDIR=/run/owfs/latency
W=$(mktemp -d /tmp/owfs-bench-latency.XXXXXX)
HERE=$(cd "$(dirname "$0")" && pwd)
export LC_ALL=C.UTF-8
modprobe ublk_drv
DEV=
VOLS=()
cleanup() {
  [ -n "$DEV" ] && { $BIN/owfs-ublk unmap "$DEV" >/dev/null 2>&1 || true; }
  for v in "${VOLS[@]}"; do $BIN/owfsctl volume delete "$v" >/dev/null 2>&1 || true; done
  rm -f $LATDIR/enable
  rm -rf "$W"
}
trap cleanup EXIT

lat_snap() {  # $1: output file; every process's cumulative stage histograms
  python3 "$HERE/lat-report.py" snap "$LATDIR" > "$1"
}

job() {  # $1 label, rest: fio args
  local label=$1; shift
  if [ -n "${LAT:-}" ]; then sleep 1.2; lat_snap $W/before.json; fi
  fio --name=lat --filename="$DEV" --direct=1 --ioengine=io_uring --iodepth=1 \
      --time_based --runtime="$RUNTIME" --percentile_list=50:99:99.9 \
      "$@" --output-format=json --output=$W/fio.json >/dev/null 2>&1
  python3 - "$label" $W/fio.json <<'EOF'
import json, sys
label, path = sys.argv[1], sys.argv[2]
j = json.load(open(path))["jobs"][0]
s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
def pct(lat):
    p = lat.get("percentile", {})
    g = lambda k: p.get(k, 0) / 1000
    return f"mean {lat['mean'] / 1000:6.1f}  p50 {g('50.000000'):6.1f}  p99 {g('99.000000'):7.1f}  p99.9 {g('99.900000'):7.1f} us"
line = f"{label:<26} {s['iops']:8.0f} IOPS  {pct(s['clat_ns'])}"
sy = j.get("sync", {})
if sy.get("total_ios", 0):
    line += f"  | fsync {pct(sy['lat_ns'])}"
print(line)
EOF
  if [ -n "${LAT:-}" ]; then
    sleep 1.2; lat_snap $W/after.json
    ios=$(python3 -c 'import json,sys; j=json.load(open(sys.argv[1]))["jobs"][0]; print(j["read"]["total_ios"]+j["write"]["total_ios"])' $W/fio.json)
    python3 "$HERE/lat-report.py" diff $W/before.json $W/after.json "$ios" | sed 's/^/      /'
  fi
}

[ -n "${LAT:-}" ] && { mkdir -p $LATDIR; touch $LATDIR/enable; }
echo "qd-1 latency, ublk, $(cat /var/lib/owfs-deployed 2>/dev/null || echo 'deployed build unknown'); client: $BIN/owfs-ublk"
for layout in $LAYOUTS; do
  vol=latency-$layout
  $BIN/owfsctl volume delete "$vol" >/dev/null 2>&1 || true
  $BIN/owfsctl volume create "$vol" --size 8G --layout "$layout" >/dev/null
  VOLS+=("$vol")
  for transport in $TRANSPORTS; do
    rdma=on; [ "$transport" = tcp ] && rdma=off
    DEV=$(OWFS_RDMA=$rdma $BIN/owfs-ublk map "$vol" ${UBLK_ARGS:-})
    # Written region for the read jobs (once; later maps see it).
    if [ "$transport" = "${TRANSPORTS%% *}" ]; then
      fio --name=fill --filename="$DEV" --direct=1 --ioengine=io_uring --rw=write --bs=1M --iodepth=16 \
          --size=1G --output-format=terse >/dev/null
    fi
    echo "== $layout, $transport ($DEV)"
    for j in $JOBS; do
      case $j in
        read4k)   job "$layout $transport read4k" --rw=randread --bs=4k --size=1G ;;
        write4k)  job "$layout $transport write4k" --rw=randwrite --bs=4k --size=1G ;;
        fsync4k)  job "$layout $transport fsync4k" --rw=randwrite --bs=4k --size=1G --fsync=1 ;;
        dsync4k)  job "$layout $transport dsync4k" --rw=randwrite --bs=4k --size=1G --sync=dsync ;;
        read64k)  job "$layout $transport read64k" --rw=randread --bs=64k --size=1G ;;
        write64k) job "$layout $transport write64k" --rw=randwrite --bs=64k --size=1G ;;
        unwritten4k) job "$layout $transport unwritten4k" --rw=randread --bs=4k --offset=7G --size=1G ;;
        *) echo "unknown job $j" >&2; exit 2 ;;
      esac
    done
    $BIN/owfs-ublk unmap "$DEV" >/dev/null; DEV=
  done
done
