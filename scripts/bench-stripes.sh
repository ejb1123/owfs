#!/usr/bin/env bash
# Stripe volumes (the default layout; what Proxmox attaches over NBD) through
# ublk and through the kernel NBD client, on a throwaway cluster of one or
# more builds, back to back: 1 metadata server, 5 chunk servers on tmpfs
# image files, 3+2, 64 KiB chunks, N stripe volumes. A fresh cluster per
# build and front end. Prints throughput and CPU-seconds per GiB split by
# process type (pidstat, whole box; this cluster's processes by PID).
# Leaves the installed cluster (/etc/owfs, systemd services, drives) alone.
#
#   scripts/remote.sh bench 'cargo build --release -q && sudo scripts/bench-stripes.sh [N]'
#
# Env:
#   BINS     space-separated label=dir pairs (default: this tree, "this=target/release")
#   FRONTS   "ublk nbd" (default both); also nbd-wt / ublk-wt: every volume
#            write-through (OWFS_WRITE_THROUGH=1, W11)
#   SIZE     bytes per volume for the sequential jobs (2G)
#   JOBS     subset of "seqwrite seqread randread randwrite rewrite randwrite1"
#            (default all but randwrite1 = 4k random writes at qd 1)
#   RUNTIME  seconds per random job (10)
#   IP       chunk-server address (172.16.1.12: RDMA-capable)
#   MAX_DIRTY  write-back buffer per ublk volume in stripes (owfs-ublk --max-dirty)
#   OWFS_WRITEBACK_BATCHES / OWFS_WRITEBACK_PARALLEL  pass through to the client
#   PERF=1   top symbols per job (perf record on this cluster's processes)
#   PERF_SYM=name  with PERF=1: also the call chains into that symbol
#            (DWARF unwinding; use PERF_FREQ=99 to keep perf.data small)
set -euo pipefail
# The shared RDMA client pool (default since rdma 87e7215) starves one NBD
# server carrying several volumes (BOARD 2026-12-04): per-connection pools
# until that's fixed. Override with OWFS_RDMA_SHARED=1.
export OWFS_RDMA_SHARED=${OWFS_RDMA_SHARED:-0}
N=${1:-8}
IP=${IP:-172.16.1.12}
SIZE=${SIZE:-2G}
RUNTIME=${RUNTIME:-10}
FRONTS=${FRONTS:-ublk nbd}
JOBS=${JOBS:-seqwrite seqread randread randwrite rewrite}
BINS=${BINS:-this=$PWD/target/release}
W=/dev/shm/owfs-bench-stripes
META=http://127.0.0.1:7310
export LC_ALL=C.UTF-8
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
command -v pidstat >/dev/null || DEBIAN_FRONTEND=noninteractive apt-get install -y -qq sysstat >/dev/null
command -v nbd-client >/dev/null || DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nbd-client >/dev/null
modprobe ublk_drv
modprobe nbd nbds_max=16 2>/dev/null || true
CS_PIDS=(); DEVS=(); NBD_PID=; META_PID=
# NBD devices 8..15: leave /dev/nbd0 to bench-cluster.sh and friends.
NBD_FIRST=8

unmap_all() {
  for d in "${DEVS[@]}"; do
    case $d in
      /dev/nbd*) nbd-client -d "$d" >/dev/null 2>&1 || true ;;
      *) $BIN/owfs-ublk --meta $META unmap "$d" >/dev/null 2>&1 || true ;;
    esac
  done
  DEVS=()
}
stop_cluster() {
  unmap_all
  [ -n "$NBD_PID" ] && { kill -INT $NBD_PID 2>/dev/null || true; wait $NBD_PID 2>/dev/null || true; NBD_PID=; }
  kill "${CS_PIDS[@]}" ${META_PID:-} 2>/dev/null || true
  wait 2>/dev/null || true
  CS_PIDS=(); META_PID=
  mkdir -p /tmp/owfs-bench-stripes-logs && cp $W/*.log /tmp/owfs-bench-stripes-logs/ 2>/dev/null || true
  rm -rf $W
}
trap stop_cluster EXIT

start_cluster() {
  rm -rf $W && mkdir -p $W
  truncate -s 256M $W/meta.img
  local cs=()
  for i in 1 2 3 4 5; do
    $BIN/owfs-chunkserver --listen $IP:741$i --device $W/cs$i.img --create-size 24G --max-chunk 1M >$W/cs$i.log 2>&1 &
    CS_PIDS+=($!)
    cs+=(--chunkserver http://$IP:741$i)
  done
  $BIN/owfs-meta --listen 127.0.0.1:7310 --device $W/meta.img --format "${cs[@]}" --layout 3+2 --chunk-size 64K >$W/meta.log 2>&1 &
  META_PID=$!
  curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null $META/config
  sleep 1
  for i in $(seq "$N"); do $BIN/owfsctl --meta $META volume create "st$i" --size 8G >/dev/null; done
}

attach() {  # $1 front end
  local wt=0
  case $1 in *-wt) wt=1 ;; esac
  case $1 in
    ublk*)
      for i in $(seq "$N"); do DEVS+=("$(OWFS_WRITE_THROUGH=$wt $BIN/owfs-ublk --meta $META map ${MAX_DIRTY:+--max-dirty $MAX_DIRTY} "st$i" 2>>$W/ublk.log)"); done ;;
    nbd*)
      OWFS_WRITE_THROUGH=$wt $BIN/owfs-nbd --meta $META --socket $W/nbd.sock >$W/nbd.log 2>&1 &
      NBD_PID=$!
      for _ in $(seq 50); do [ -S $W/nbd.sock ] && break; sleep 0.1; done
      for i in $(seq "$N"); do
        local d=/dev/nbd$((NBD_FIRST + i - 1))
        nbd-client -d $d >/dev/null 2>&1 || true
        nbd-client -unix $W/nbd.sock -N "st$i" $d -b 4096 >/dev/null
        DEVS+=("$d")
      done ;;
  esac
}

measure() {  # $1 label, rest: fio args
  local label=$1; shift
  local spec=() pids
  for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done
  pids="$(IFS=,; echo "${CS_PIDS[*]}"),$META_PID${NBD_PID:+,$NBD_PID}"
  local ub; ub=$(pgrep -d, -f "owfs-ublk --meta $META" || true)
  [ -n "$ub" ] && pids="$pids,$ub"
  stdbuf -oL pidstat -u -h 1 > $W/pidstat &
  local ps=$! pf=
  if [ -n "${PERF:-}" ]; then
    local cg=-g
    # Callers of one symbol need DWARF unwinding (no frame pointers in release builds).
    [ -n "${PERF_SYM:-}" ] && cg="--call-graph dwarf,16384"
    perf record -q -F ${PERF_FREQ:-499} $cg -p "$pids" -o $W/perf.data >/dev/null 2>&1 &
    pf=$!
  fi
  fio --direct=1 --ioengine=io_uring --group_reporting "$@" "${spec[@]}" --output-format=json --output=$W/fio.json >/dev/null 2>&1 \
    || { echo "  $label: fio failed"; kill -INT $ps; wait $ps 2>/dev/null || true; return; }
  kill -INT "$ps"; wait "$ps" 2>/dev/null || true
  if [ -n "$pf" ]; then
    kill -INT "$pf"; wait "$pf" 2>/dev/null || true
    perf report -q -i $W/perf.data --no-children -g none --sort comm,dso,sym --percent-limit 1 2>/dev/null | grep -v "^$" | head -${PERF_LINES:-30} | sed "s/^/    /" || true
    if [ -n "${PERF_SYM:-}" ]; then
      echo "    -- callers of $PERF_SYM (by process):"
      perf report -q -i $W/perf.data --no-children --sort comm --symbols="$PERF_SYM" -g caller,2,callee,function,percent --stdio 2>/dev/null \
        | grep -v "^$" | head -${PERF_SYM_LINES:-80} | sed "s/^/    /" || true
    fi
  fi
  python3 - "$label" $W "$pids" <<'EOF'
import collections, json, sys
label, w, pids = sys.argv[1], sys.argv[2], set(sys.argv[3].split(","))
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
    cmd, pid = f[-1], f[2]
    if pid in pids:
        key = ("chunk servers" if cmd.startswith("owfs-chunkserv") else "ublk" if cmd.startswith("owfs-ublk")
               else "nbd server" if cmd.startswith("owfs-nbd") else "meta" if cmd.startswith("owfs-meta") else cmd)
    elif cmd == "fio": key = "fio"
    elif cmd.startswith(("kworker", "ksoftirq", "knbd", "irq/")): key = "kernel"
    else: continue  # unrelated processes (idle services etc.)
    cpu[key] += pct / 100.0
total = sum(cpu.values())
parts = "  ".join(f"{k} {v / gib:.2f}" for k, v in cpu.most_common())
lat = s.get("clat_ns", {}).get("mean", 0) / 1000
print(f"  {label:<20} {s['bw'] / 2**20:6.2f} GiB/s {s['iops']:9.0f} IOPS mean {lat:7.0f} us | CPU-s/GiB {total / gib:6.2f}: {parts}")
EOF
}

has() { [[ " $JOBS " == *" $1 "* ]]; }
for pair in $BINS; do
  label=${pair%%=*}; BIN=${pair#*=}
  for front in $FRONTS; do
    # Builds without W11 ignore OWFS_WRITE_THROUGH: their "-wt" run would
    # silently be write-back, so skip it.
    if [[ $front == *-wt ]] && ! grep -q OWFS_WRITE_THROUGH "$BIN/owfs-nbd"; then
      echo "== $label ($BIN), $front: skipped (no write-through support)"
      continue
    fi
    start_cluster
    attach $front
    echo "== $label ($BIN), $front: $N stripe volumes"
    has seqwrite && measure "seq write 1M qd32" --rw=write --bs=1M --iodepth=32 --size="$SIZE"
    has seqread && measure "seq read 1M qd32" --rw=read --bs=1M --iodepth=32 --size="$SIZE"
    has randread && measure "rand read 4k qd64" --rw=randread --bs=4k --iodepth=64 --size="$SIZE" --time_based --runtime="$RUNTIME"
    has randwrite && measure "rand write 4k qd64" --rw=randwrite --bs=4k --iodepth=64 --size="$SIZE" --time_based --runtime="$RUNTIME"
    # Overwrite of written data: sequential, but every stripe already exists.
    has rewrite && measure "seq rewrite 1M qd32" --rw=write --bs=1M --iodepth=32 --size="$SIZE"
    has randwrite1 && measure "rand write 4k qd1" --rw=randwrite --bs=4k --iodepth=1 --size="$SIZE" --time_based --runtime="$RUNTIME"
    stop_cluster
  done
done
