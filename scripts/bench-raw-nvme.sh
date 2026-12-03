#!/usr/bin/env bash
# Raw NVMe baseline with fio, before owfs: what the drives themselves can do.
# WRITES TO THE DRIVES (destroys their contents). Drives are chosen by model
# substring, never by index, and any drive with partitions or a mount is
# refused.
#
#   sudo scripts/bench-raw-nvme.sh KCD6        # all drives whose model contains KCD6
#   RUNTIME=30 sudo scripts/bench-raw-nvme.sh KCD6
set -euo pipefail
MODEL=${1:?usage: $0 MODEL_SUBSTRING}
RUNTIME=${RUNTIME:-15}

DEVS=()
for d in /sys/block/nvme*n1; do
  n=$(basename $d)
  grep -q "$MODEL" $d/device/model 2>/dev/null || continue
  if [ -n "$(lsblk -no NAME /dev/$n | tail -n +2)" ] || [ -n "$(lsblk -no MOUNTPOINTS /dev/$n | tr -d '[:space:]')" ]; then
    echo "refusing /dev/$n: it has partitions or is mounted" >&2; exit 1
  fi
  DEVS+=(/dev/$n)
done
[ ${#DEVS[@]} -gt 0 ] || { echo "no drives match $MODEL" >&2; exit 1; }
echo "drives (${#DEVS[@]}): ${DEVS[*]}  model: $(cat /sys/block/$(basename ${DEVS[0]})/device/model | xargs)"

# name | fio args (per drive)
JOBS=(
  "rand read 4k qd128|--rw=randread --bs=4k --iodepth=32 --numjobs=4"
  "rand write 4k qd128|--rw=randwrite --bs=4k --iodepth=32 --numjobs=4"
  "seq read 1M qd32|--rw=read --bs=1M --iodepth=32 --numjobs=1"
  "seq write 1M qd32|--rw=write --bs=1M --iodepth=32 --numjobs=1"
  "write 4k qd1 + fsync|--rw=randwrite --bs=4k --iodepth=1 --numjobs=1 --fsync=1"
)

report() {  # $1 label, $2 json
  python3 - "$1" "$2" <<'EOF'
import json, sys
label, path = sys.argv[1:]
jobs = json.load(open(path))["jobs"]
bw = iops = 0.0
lat = []
for j in jobs:
    for side in ("read", "write"):
        s = j[side]
        if s["io_bytes"]:
            bw += s["bw"] / 1024; iops += s["iops"]
            p = s["clat_ns"].get("percentile", {}).get("99.000000")
            if p: lat.append(p / 1000)
print(f"{label:<40} {bw:10.0f} MiB/s {iops:12.0f} IOPS   p99 {max(lat) if lat else 0:8.0f} us")
EOF
}

one=${DEVS[0]}
for j in "${JOBS[@]}"; do
  name=${j%%|*}; args=${j#*|}
  fio --name=b --filename=$one --direct=1 --ioengine=io_uring --time_based --runtime=$RUNTIME \
      --group_reporting $args --output-format=json --output=/tmp/fio-raw.json >/dev/null 2>&1
  report "1 drive   $name" /tmp/fio-raw.json
done
for j in "${JOBS[@]:0:4}"; do
  name=${j%%|*}; args=${j#*|}
  spec=()
  for d in "${DEVS[@]}"; do spec+=(--name=$(basename $d) --filename=$d $args); done
  fio --direct=1 --ioengine=io_uring --time_based --runtime=$RUNTIME "${spec[@]}" \
      --output-format=json --output=/tmp/fio-raw.json >/dev/null 2>&1
  report "${#DEVS[@]} drives  $name" /tmp/fio-raw.json
done
