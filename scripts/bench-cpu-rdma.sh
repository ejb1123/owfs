#!/usr/bin/env bash
# Full stack, TCP vs RDMA: a throwaway cluster of this tree's binaries
# (1 metadata server, 5 chunk servers on tmpfs image files, 3+2, 64 KiB
# chunks; a fresh one per transport), N segment volumes through ublk, fio. Chunk servers listen on an
# RDMA-capable address; each run maps the volumes with OWFS_RDMA=off (TCP)
# or on. Prints throughput and CPU-seconds per GiB by process type, sampled
# with pidstat for this cluster's processes only (method of bench-cpu.sh).
# IMG_SIZE: per chunk server image (tmpfs, default 24G).
# LAYOUT=stripes for stripe volumes (default segments); UBLK_ARGS for map
# (e.g. --write-through).
# QD1=1 adds queue-depth-1 4k random read/write latency on one volume.
# VERIFY=1 first writes and CRC-verifies 512 MiB through each device.
# PERF=1 adds the top symbols (perf record) of each run.
# Leaves the installed cluster (/etc/owfs, systemd services, drives) alone.
#   scripts/remote.sh bench 'cargo build --release -q && sudo scripts/bench-cpu-rdma.sh [N] [ip]'
set -euo pipefail
N=${1:-4}
IP=${2:-172.16.1.12}
SIZE=${SIZE:-4G}
BIN=${BIN:-$PWD/target/release}
W=/dev/shm/owfs-bench-rdma
META=http://127.0.0.1:7300
export LC_ALL=C.UTF-8
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
command -v pidstat >/dev/null || DEBIAN_FRONTEND=noninteractive apt-get install -y -qq sysstat >/dev/null
modprobe ublk_drv
CS_PIDS=()
DEVS=()
ctl() { $BIN/owfsctl --meta $META "$@"; }
unmap_all() { for d in "${DEVS[@]}"; do $BIN/owfs-ublk --meta $META unmap "$d" >/dev/null 2>&1 || true; done; DEVS=(); }
trap 'stop_cluster' EXIT
start_cluster() {
  rm -rf $W && mkdir -p $W
  truncate -s 256M $W/meta.img
  CS=(); CS_PIDS=()
  for i in 1 2 3 4 5; do
    RUST_LOG=info,owfs_wire=debug $BIN/owfs-chunkserver --listen $IP:740$i --device $W/cs$i.img --create-size ${IMG_SIZE:-24G} --max-chunk 1M >$W/cs$i.log 2>&1 &
    CS_PIDS+=($!)
    CS+=(--chunkserver http://$IP:740$i)
  done
  $BIN/owfs-meta --listen 127.0.0.1:7300 --device $W/meta.img --format "${CS[@]}" --layout 3+2 --chunk-size 64K >$W/meta.log 2>&1 &
  META_PID=$!
  curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null $META/config
  sleep 1
  for i in $(seq "$N"); do ctl volume create "rb$i" --size 8G --layout ${LAYOUT:-segments} >/dev/null; done
}
stop_cluster() {
  unmap_all
  kill "${CS_PIDS[@]}" ${META_PID:-} 2>/dev/null || true
  wait 2>/dev/null || true
  mkdir -p /tmp/owfs-bench-rdma-logs && cp $W/*.log /tmp/owfs-bench-rdma-logs/ 2>/dev/null || true
  rm -rf $W
}

measure() {  # $1 label, rest: fio args
  local label=$1; shift
  local spec=() pids
  for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done
  pids=$(pgrep -d, -f "owfs-ublk --meta $META" || true),$(IFS=,; echo "${CS_PIDS[*]}")
  stdbuf -oL pidstat -u -h -p "$pids" 1 > $W/pidstat &
  local ps=$!
  local pf=
  if [ -n "${PERF:-}" ]; then  # where the CPU goes: top symbols per process type
    perf record -q -F ${PERF_FREQ:-499} ${PERF_CG:--g} -p "$pids" -o $W/perf.data >/dev/null 2>&1 &
    pf=$!
  fi
  fio --direct=1 --ioengine=io_uring --group_reporting "$@" "${spec[@]}" --output-format=json --output=$W/fio.json >/dev/null 2>&1
  kill -INT "$ps"; wait "$ps" 2>/dev/null || true
  if [ -n "$pf" ]; then
    kill -INT "$pf"; wait "$pf" 2>/dev/null || true
    [ -n "${PERF_KEEP:-}" ] && mkdir -p "$PERF_KEEP" && cp $W/perf.data "$PERF_KEEP/$(echo "$label" | tr ' ' _).data"
    perf report -q -i $W/perf.data --no-children -g none --sort ${PERF_SORT:-dso,sym} --percent-limit 0.8 2>/dev/null | grep -v "^$" | head -${PERF_LINES:-25} | sed "s/^/    /" || true
  fi
  python3 - "$label" $W <<'EOF'
import collections, json, sys
label, w = sys.argv[1], sys.argv[2]
j = json.load(open(f"{w}/fio.json"))["jobs"][0]
s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
gib = s["io_bytes"] / 2**30
cpu = collections.Counter()
for line in open(f"{w}/pidstat"):
    f = line.split()
    if len(f) < 10 or not f[1].isdigit() or not f[2].isdigit():
        continue
    try:
        pct = float(f[-3])
    except ValueError:
        continue
    cmd = f[-1]
    key = "chunk servers" if cmd.startswith("owfs-chunkserv") else "ublk clients" if cmd.startswith("owfs-ublk") else cmd
    cpu[key] += pct / 100.0
total = sum(cpu.values())
parts = "  ".join(f"{k} {v / gib:.2f}" for k, v in cpu.most_common())
lat = s.get("clat_ns", {}).get("mean", 0) / 1000
print(f"{label}: {gib:.1f} GiB at {s['bw'] / 2**20:.2f} GiB/s, {s['iops']:.0f} IOPS, mean {lat:.0f} us | CPU-s/GiB {total / gib:.2f}: {parts}")
EOF
}

for transport in ${TRANSPORTS:-tcp rdma}; do
  rdma=on; [ $transport = tcp ] && rdma=off
  start_cluster  # fresh for each transport: same free space, no leftovers
  for i in $(seq "$N"); do DEVS+=("$(OWFS_RDMA=$rdma RUST_LOG=info,owfs_wire=debug $BIN/owfs-ublk --meta $META map "rb$i" ${UBLK_ARGS:-} 2>>$W/ublk.log)"); done
  echo "== $transport: $N ${LAYOUT:-segments} volumes ${UBLK_ARGS:-}, chunk servers on $IP"
  pinned() {  # registered (pinned) memory, MiB, per process type
    local u=0 c=0 p
    for p in $(pgrep -f "owfs-ublk --meta $META"); do u=$((u + $(awk '/VmPin/{print $2}' /proc/$p/status 2>/dev/null || echo 0))); done
    for p in "${CS_PIDS[@]}"; do c=$((c + $(awk '/VmPin/{print $2}' /proc/$p/status 2>/dev/null || echo 0))); done
    echo "   pinned memory: ublk clients $((u / 1024)) MiB, chunk servers $((c / 1024)) MiB"
  }
  if [ -n "${VERIFY:-}" ]; then  # data integrity through ublk (mixed sizes, CRC-checked reads)
    for d in "${DEVS[@]}"; do
      fio --name=verify --filename="$d" --direct=1 --ioengine=io_uring --rw=randwrite --bsrange=4k-256k \
          --iodepth=32 --size=512M --verify=crc32c --verify_fatal=1 --do_verify=1 --output-format=terse >/dev/null \
        && echo "   verify $d: ok" || { echo "   verify $d: FAILED"; exit 1; }
    done
  fi
  measure "$transport seq write 1M qd32" --rw=write --bs=1M --iodepth=32 --size="$SIZE"
  pinned
  measure "$transport seq read 1M qd32" --rw=read --bs=1M --iodepth=32 --size="$SIZE"
  if [ -n "${QD1:-}" ]; then  # latency: one request at a time on one volume
    one=("${DEVS[@]}"); DEVS=("${one[0]}")
    measure "$transport rand read 4k qd1" --rw=randread --bs=4k --iodepth=1 --size="$SIZE" --time_based --runtime=10
    measure "$transport rand write 4k qd1" --rw=randwrite --bs=4k --iodepth=1 --size="$SIZE" --time_based --runtime=10
    # Never-written blocks (volumes are 8G, jobs touch $SIZE): the session
    # answers without network or store, so this is ublk + session overhead.
    measure "$transport rand read 4k qd1, unwritten" --rw=randread --bs=4k --iodepth=1 --offset=7G --size=1G --time_based --runtime=10
    DEVS=("${one[@]}")
  fi
  [ -n "${ONLY_SEQ:-}" ] && { echo "   (RDMA connections accepted by the chunk servers: $(cat $W/cs*.log | grep -c 'RDMA connection accepted'))"; stop_cluster; continue; }
  measure "$transport rand read 4k qd64" --rw=randread --bs=4k --iodepth=64 --size="$SIZE" --time_based --runtime=15
  measure "$transport rand write 4k qd64" --rw=randwrite --bs=4k --iodepth=64 --size="$SIZE" --time_based --runtime=15
  echo "   (RDMA connections accepted by the chunk servers: $(cat $W/cs*.log | grep -c 'RDMA connection accepted'))"
  stop_cluster
done
