#!/usr/bin/env bash
# Where the CPU goes: N segment volumes (one ublk device each) driven by fio
# while pidstat samples every process; prints CPU-seconds per GiB moved,
# split by process type. Run it alone:
#   scripts/remote.sh bench 'sudo scripts/bench-cpu.sh [N] [layout]'
set -euo pipefail
N=${1:-8}
LAYOUT=${2:-segments}
export LC_ALL=C.UTF-8
command -v pidstat >/dev/null || DEBIAN_FRONTEND=noninteractive apt-get install -y -qq sysstat >/dev/null
modprobe ublk_drv
DEVS=()
cleanup() {
  for d in "${DEVS[@]}"; do owfs-ublk unmap "$d" >/dev/null 2>&1 || true; done
  for i in $(seq "$N"); do owfsctl volume delete "cpu$i" >/dev/null 2>&1 || true; done
}
trap cleanup EXIT
for i in $(seq "$N"); do
  owfsctl volume create "cpu$i" --size 8G --layout "$LAYOUT" >/dev/null
  DEVS+=("$(owfs-ublk map "cpu$i")")
done
spec=()
for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done

measure() {  # $1 label, rest: fio args
  local label=$1; shift
  stdbuf -oL pidstat -u -h 1 > /tmp/bench-cpu.pidstat &
  local ps=$!
  fio --direct=1 --ioengine=io_uring --group_reporting "$@" "${spec[@]}" \
      --output-format=json --output=/tmp/bench-cpu.json >/dev/null 2>&1
  kill -INT "$ps"; wait "$ps" 2>/dev/null || true
  python3 - "$label" <<'EOF'
import collections, json, sys
label = sys.argv[1]
j = json.load(open("/tmp/bench-cpu.json"))["jobs"][0]
s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
gib = s["io_bytes"] / 2**30
cpu = collections.Counter()
for line in open("/tmp/bench-cpu.pidstat"):
    f = line.split()
    if len(f) < 10 or not f[1].isdigit() or not f[2].isdigit():
        continue
    cmd = f[-1]
    try:
        pct = float(f[-3])
    except ValueError:
        continue
    if cmd.startswith("owfs-chunkserv"): key = "chunk servers"
    elif cmd.startswith("owfs-ublk"): key = "ublk clients"
    elif cmd == "fio": key = "fio"
    elif cmd.startswith("owfs-meta"): key = "metadata"
    elif cmd.startswith(("kworker", "ksoftirq", "irq/")): key = "kernel threads"
    else: key = "other"
    cpu[key] += pct / 100.0
total = sum(cpu.values())
parts = "  ".join(f"{k} {v / gib:.2f}" for k, v in cpu.most_common())
print(f"{label}: {gib:.1f} GiB at {s['bw'] / 2**20:.2f} GiB/s | CPU-s/GiB total {total / gib:.2f}: {parts}")
EOF
}
echo "$N volumes ($LAYOUT):"
measure "seq write 1M qd32" --rw=write --bs=1M --iodepth=32 --size=6G
measure "seq read 1M qd32" --rw=read --bs=1M --iodepth=32 --size=6G
measure "rand write 4k qd64" --rw=randwrite --bs=4k --iodepth=64 --size=6G --time_based --runtime=15
