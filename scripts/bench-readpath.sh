#!/usr/bin/env bash
# Read path of segment volumes, before/after: for each build given, a fresh
# throwaway cluster (1 metadata server, 5 chunk servers on tmpfs image
# files, 3+2, 64 KiB chunks, RDMA unless OWFS_RDMA=off), N segment volumes
# through ublk, filled sequentially, then reads only:
#   seq read 1M qd32, rand read 4k at qd 1 / 16 / 64 (per volume).
# Prints throughput and CPU-seconds per GiB (and CPU-µs per I/O for 4k) by
# process type (pidstat, this cluster's processes only; bench-cpu.sh method).
# Builds run back to back in one locked session, so they compare fairly.
#
#   scripts/remote.sh bench 'cargo build --release -q && sudo BUILDS="base=$HOME/dev/readpath-base new=$PWD/target/release" scripts/bench-readpath.sh'
#
# Env: BUILDS ("label=bindir ..."; default: this tree's release build),
# N (volumes, 8), SIZE (per volume, 2G), RUNTIME (s per job, 8),
# QDS ("1 16 64"), IP (172.16.1.12), PERF=1 (top symbols per job),
# PERF_KEEP=dir (keep perf.data), FAST=1 (skip qd 1/16 and seq),
# OPS=1 (chunk-server requests per I/O, by op, from their /metrics).
# Leaves the installed cluster (/etc/owfs, systemd services, drives) alone.
set -euo pipefail
N=${N:-8}
IP=${IP:-172.16.1.12}
SIZE=${SIZE:-2G}
RUNTIME=${RUNTIME:-8}
QDS=${QDS:-1 16 64}
BUILDS=${BUILDS:-cur=$PWD/target/release}
W=/dev/shm/owfs-bench-readpath
# Ports of the throwaway cluster: never the installed cluster's (its
# metadata servers listen on 7300+: a clash here once sent this script's
# requests to the installed cluster, refused only by the token).
MPORT=${MPORT:-7590}
META=http://127.0.0.1:$MPORT
for p in $MPORT $(seq $((MPORT + 1)) $((MPORT + 5))); do
  if ss -Hltn "sport = :$p" | grep -q .; then echo "port $p is in use: set MPORT to a free range" >&2; exit 1; fi
done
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
    $BIN/owfs-chunkserver --listen $IP:$((MPORT + i)) --device $W/cs$i.img --create-size 16G --max-chunk 1M >$W/cs$i.log 2>&1 &
    CS_PIDS+=($!)
    CS+=(--chunkserver http://$IP:$((MPORT + i)))
  done
  $BIN/owfs-meta --listen 127.0.0.1:$MPORT --device $W/meta.img --format "${CS[@]}" --layout 3+2 --chunk-size 64K >$W/meta.log 2>&1 &
  META_PID=$!
  curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null $META/config
  # Talk only to the metadata server started here.
  kill -0 $META_PID 2>/dev/null || { echo "metadata server exited:" >&2; tail -5 $W/meta.log >&2; exit 1; }
  sleep 1
  for i in $(seq "$N"); do ctl volume create "readpath$i" --size 8G --layout segments >/dev/null; done
}
stop_cluster() {
  unmap_all
  [ ${#CS_PIDS[@]} -gt 0 ] && kill "${CS_PIDS[@]}" ${META_PID:-} 2>/dev/null || true
  wait 2>/dev/null || true
  CS_PIDS=(); META_PID=
  rm -rf $W
}

cs_ops() {  # "op count" summed over this cluster's chunk servers
  for i in 1 2 3 4 5; do
    curl -s -H "Authorization: Bearer $OWFS_TOKEN" http://$IP:$((MPORT + i))/metrics
  done | awk '/^owfs_chunk_ops_total\{/ { match($0, /op="[^"]*"/); op = substr($0, RSTART + 4, RLENGTH - 5); n[op] += $NF } END { for (o in n) print o, n[o] }'
}

measure() {  # $1 label, rest: fio args
  local label=$1; shift
  local spec=() pids
  for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done
  pids=$(pgrep -d, -f "owfs-ublk --meta $META" || true),$(IFS=,; echo "${CS_PIDS[*]}")
  stdbuf -oL pidstat -u -h -p "$pids" 1 > $W/pidstat &
  local ps=$!
  local pf=
  if [ -n "${PERF:-}" ]; then
    perf record -q -F ${PERF_FREQ:-499} ${PERF_CG:--g} -p "$pids" -o $W/perf.data >/dev/null 2>&1 &
    pf=$!
  fi
  [ -n "${OPS:-}" ] && cs_ops > $W/ops.before
  fio --direct=1 --ioengine=io_uring --group_reporting "$@" "${spec[@]}" --output-format=json --output=$W/fio.json >/dev/null 2>&1
  [ -n "${OPS:-}" ] && cs_ops > $W/ops.after
  kill -INT "$ps"; wait "$ps" 2>/dev/null || true
  if [ -n "$pf" ]; then
    kill -INT "$pf"; wait "$pf" 2>/dev/null || true
    [ -n "${PERF_KEEP:-}" ] && mkdir -p "$PERF_KEEP" && cp $W/perf.data "$PERF_KEEP/$(echo "$label" | tr ' ' _).data"
    perf report -q -i $W/perf.data --no-children -g none --sort ${PERF_SORT:-comm,dso,sym} --percent-limit 0.8 2>/dev/null | grep -v "^$" | head -${PERF_LINES:-30} | sed "s/^/    /" || true
  fi
  python3 - "$label" $W <<'EOF'
import collections, json, sys
label, w = sys.argv[1], sys.argv[2]
j = json.load(open(f"{w}/fio.json"))["jobs"][0]
s = j["write"] if j["write"]["io_bytes"] > j["read"]["io_bytes"] else j["read"]
gib = s["io_bytes"] / 2**30
ios = s["total_ios"] or 1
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
    key = "cs" if cmd.startswith("owfs-chunkserv") else "ublk" if cmd.startswith("owfs-ublk") else cmd
    cpu[key] += pct / 100.0
total = sum(cpu.values())
p = s.get("clat_ns", {}).get("percentile", {})
p99 = p.get("99.000000", 0) / 1000
lat = s.get("clat_ns", {}).get("mean", 0) / 1000
small = gib * 2**30 / ios < 65536
per = (f" | CPU-us/IO {total * 1e6 / ios:.1f}: " + "  ".join(f"{k} {v * 1e6 / ios:.1f}" for k, v in cpu.most_common())) if small else ""
print(f"{label}: {s['bw'] / 2**20:.2f} GiB/s, {s['iops'] / 1000:.1f}k IOPS, mean {lat:.0f} us p99 {p99:.0f} us"
      f" | CPU-s/GiB {total / gib:.2f}: " + "  ".join(f"{k} {v / gib:.2f}" for k, v in cpu.most_common()) + per, flush=True)
import os
if os.path.exists(f"{w}/ops.after"):
    rd = lambda f: {l.split()[0]: float(l.split()[1]) for l in open(f) if l.strip()}
    b, a = rd(f"{w}/ops.before"), rd(f"{w}/ops.after")
    d = {o: a[o] - b.get(o, 0) for o in a if a[o] - b.get(o, 0) > 0}
    print(f"    chunk-server requests per I/O: {sum(d.values()) / ios:.2f} (" + ", ".join(f"{o} {v / ios:.2f}" for o, v in sorted(d.items(), key=lambda x: -x[1])) + ")", flush=True)
    os.remove(f"{w}/ops.after")
EOF
}

for b in $BUILDS; do
  label=${b%%=*}; BIN=${b#*=}
  start_cluster
  for i in $(seq "$N"); do DEVS+=("$(RUST_LOG=warn $BIN/owfs-ublk --meta $META map "readpath$i" ${UBLK_ARGS:-} 2>>$W/ublk.log)"); done
  echo "== $label ($BIN): $N segment volumes, RDMA ${OWFS_RDMA:-on}, $SIZE each"
  # Fill (not reported): sequential, so the map is one extent per segment.
  fio --direct=1 --ioengine=io_uring --rw=write --bs=1M --iodepth=32 --size="$SIZE" \
    $(for d in "${DEVS[@]}"; do echo --name="$(basename "$d")" --filename="$d"; done) --output-format=terse >/dev/null
  sync
  [ -z "${FAST:-}" ] && measure "$label seq read 1M qd32" --rw=read --bs=1M --iodepth=32 --size="$SIZE" --time_based --runtime="$RUNTIME"
  for qd in $QDS; do
    [ -n "${FAST:-}" ] && [ "$qd" != 64 ] && continue
    measure "$label rand read 4k qd$qd" --rw=randread --bs=4k --iodepth="$qd" --size="$SIZE" --time_based --runtime="$RUNTIME"
  done
  stop_cluster
done
