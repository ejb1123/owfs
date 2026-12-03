#!/usr/bin/env bash
# Same owfs volume, same fio jobs, two kernel block devices:
#   /dev/nbd0 (kernel NBD client -> owfs-nbd over a unix socket)
#   /dev/ublkbN (ublk driver -> owfs-ublk over io_uring)
# Run inside the VM:  scripts/vm.sh bench-ublk
# Chunk servers sit on files in ~/fake-nvme (disk, not tmpfs), metadata on
# META_DEVICE (default /dev/vdb; DESTROYS IT). Numbers are relative only.
set -euo pipefail
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
META_DEV=${1:-/dev/vdb}
BIN=${BIN:-$PWD/target/release}
W=/tmp/owfs-bench-ublk
D=$HOME/fake-nvme/bench-ublk
SOCK=$W/nbd.sock
RUNTIME=${RUNTIME:-15}
PIDS=()
ctl() { $BIN/owfsctl --meta http://127.0.0.1:7000 "$@"; }
UBLK() { sudo env OWFS_TOKEN="$OWFS_TOKEN" $BIN/owfs-ublk --meta http://127.0.0.1:7000 "$@"; }
wait_http() { curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }
cleanup() {
  [ -n "${UB:-}" ] && UBLK unmap $UB >/dev/null 2>&1 || true
  sudo nbd-client -d /dev/nbd0 >/dev/null 2>&1 || true
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$D"
}
trap cleanup EXIT

rm -rf $W "$D" && mkdir -p $W "$D"
for i in 1 2 3 4 5 6; do
  $BIN/owfs-chunkserver --listen 127.0.0.1:740$i --device $D/cs$i.img --create-size 1G --slot-size 64K >$W/cs$i.log 2>&1 &
  PIDS+=($!)
done
for i in 1 2 3 4 5 6; do wait_http http://127.0.0.1:740$i/health; done
CS=(); for i in 1 2 3 4 5 6; do CS+=(--chunkserver "http://127.0.0.1:740$i"); done
$BIN/owfs-meta --listen 127.0.0.1:7000 --device "$META_DEV" --format "${CS[@]}" --layout 4+2 --chunk-size 64K >$W/meta.log 2>&1 &
PIDS+=($!)
wait_http http://127.0.0.1:7000/config
$BIN/owfs-nbd --meta http://127.0.0.1:7000 --socket $SOCK >$W/nbd.log 2>&1 &
PIDS+=($!)
for _ in $(seq 100); do [ -S $SOCK ] && break; sleep 0.1; done
sudo modprobe nbd; sudo modprobe ublk_drv

# name | fio args
JOBS=(
  "seq write 1M qd16|--rw=write --bs=1M --iodepth=16 --size=768M"
  "seq read 1M qd16|--rw=read --bs=1M --iodepth=16 --size=768M"
  "rand read 4k qd32|--rw=randread --bs=4k --iodepth=32 --size=768M --time_based --runtime=$RUNTIME"
  "rand write 4k qd32|--rw=randwrite --bs=4k --iodepth=32 --size=768M --time_based --runtime=$RUNTIME"
  "rand write 4k qd1 fsync|--rw=randwrite --bs=4k --iodepth=1 --fsync=1 --size=768M --time_based --runtime=$RUNTIME"
)

run() {  # $1 = device, $2 = label
  for j in "${JOBS[@]}"; do
    local name=${j%%|*} args=${j#*|}
    sudo fio --name=b --filename=$1 --direct=1 --ioengine=io_uring $args --output-format=json >$W/fio.json 2>/dev/null
    python3 - "$2" "$name" $W/fio.json <<'EOF'
import json, sys
label, name, path = sys.argv[1:]
j = json.load(open(path))["jobs"][0]
side = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
lat = side["clat_ns"]["percentile"].get("99.000000", 0) / 1000
print(f"{label:<6} {name:<24} {side['bw']/1024:9.1f} MiB/s {side['iops']:10.0f} IOPS   p99 {lat:9.0f} us")
EOF
  done
}

ctl volume create bench --size 1G >/dev/null
sudo nbd-client -unix $SOCK -N bench /dev/nbd0 >/dev/null
run /dev/nbd0 nbd
sudo nbd-client -d /dev/nbd0 >/dev/null
sleep 1
UB=$(UBLK map bench)
run $UB ublk

# What a VM sees: QEMU's own NBD client vs QEMU on the ublk device.
qb() {  # $1 label, $2 image, rest: qemu-img bench args
  local label=$1 img=$2; shift 2
  local t0=$(date +%s.%N)
  qemu-img bench -f raw "$@" "$img" >/dev/null 2>&1
  python3 -c "import sys; n=float(sys.argv[3]); t=float(sys.argv[2]) - float(sys.argv[1]); print(f'{sys.argv[4]:<6} {sys.argv[5]:<24} {n/t:9.1f} MiB/s')" "$t0" "$(date +%s.%N)" "$MB" "$label" "$NAME"
}
for spec in "qemu seq write 1M qd16|-w -s 1M -d 16 -c 512|512" "qemu seq read 1M qd16|-s 1M -d 16 -c 512|512" \
            "qemu rand-ish 4k write qd16|-w -s 4k -d 16 -c 20000 -S 200k|78"; do
  NAME=${spec%%|*}; rest=${spec#*|}; ARGS=${rest%|*}; MB=${rest##*|}
  qb qemu-nbd "nbd+unix:///bench?socket=$SOCK" $ARGS
  sudo chmod a+rw $UB
  qb q-ublk "$UB" -t none -i io_uring $ARGS
done
UBLK unmap $UB; UB=
