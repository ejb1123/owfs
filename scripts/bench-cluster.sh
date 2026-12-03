#!/usr/bin/env bash
# fio against a running owfs cluster (configured in /etc/owfs), through
# ublk and through the kernel NBD client, on one fresh volume.
#   sudo scripts/bench-cluster.sh [size, default 64G]
# Env: RUNTIME (default 20 s per job), JOBS (fio numjobs for random I/O, 4),
# LAYOUT (volume layout, e.g. segments).
set -euo pipefail
SIZE=${1:-64G}
RUNTIME=${RUNTIME:-20}
NJ=${JOBS:-4}
SOCK=${OWFS_NBD_SOCKET:-/run/owfs/nbd.sock}
VOL=bench-$$
UB=
cleanup() {
  [ -n "$UB" ] && owfs-ublk unmap $UB >/dev/null 2>&1 || true
  nbd-client -d /dev/nbd0 >/dev/null 2>&1 || true
  owfsctl volume delete $VOL >/dev/null 2>&1 || true
}
trap cleanup EXIT

owfsctl volume create $VOL --size $SIZE ${LAYOUT:+--layout $LAYOUT} >/dev/null
modprobe ublk_drv; modprobe nbd

JOBS_LIST=(
  "seq write 1M qd32|--rw=write --bs=1M --iodepth=32 --numjobs=1 --size=16G"
  "seq read 1M qd32|--rw=read --bs=1M --iodepth=32 --numjobs=1 --size=16G"
  "rand read 4k qd32x$NJ|--rw=randread --bs=4k --iodepth=32 --numjobs=$NJ --size=16G --time_based --runtime=$RUNTIME"
  "rand write 4k qd32x$NJ|--rw=randwrite --bs=4k --iodepth=32 --numjobs=$NJ --size=16G --time_based --runtime=$RUNTIME"
  "rand write 4k qd1 fsync|--rw=randwrite --bs=4k --iodepth=1 --numjobs=1 --fsync=1 --size=16G --time_based --runtime=$RUNTIME"
  "rand read 64k qd16|--rw=randread --bs=64k --iodepth=16 --numjobs=2 --size=16G --time_based --runtime=$RUNTIME"
)
run() {  # $1 device, $2 label
  for j in "${JOBS_LIST[@]}"; do
    local name=${j%%|*} args=${j#*|}
    fio --name=b --filename=$1 --direct=1 --ioengine=io_uring --group_reporting $args \
        --output-format=json --output=/tmp/fio-cluster.json >/dev/null 2>&1 || { echo "$2 $name: fio failed"; continue; }
    python3 - "$2" "$name" /tmp/fio-cluster.json <<'EOF'
import json, sys
label, name, path = sys.argv[1:]
j = json.load(open(path))["jobs"][0]
s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
p50 = s["clat_ns"]["percentile"].get("50.000000", 0) / 1000
p99 = s["clat_ns"]["percentile"].get("99.000000", 0) / 1000
print(f"{label:<5} {name:<24} {s['bw']/1024:9.0f} MiB/s {s['iops']:10.0f} IOPS   p50 {p50:8.0f} us  p99 {p99:9.0f} us")
EOF
  done
}

UB=$(owfs-ublk map $VOL)
run $UB ublk
owfs-ublk unmap $UB; UB=
nbd-client -unix $SOCK -N $VOL /dev/nbd0 >/dev/null
run /dev/nbd0 nbd
nbd-client -d /dev/nbd0 >/dev/null
