#!/usr/bin/env bash
# Small-I/O CPU cost by thread type: a throwaway cluster of this tree's
# binaries (1 metadata server, 5 chunk servers on tmpfs image files, 3+2,
# 64 KiB chunks), N segment volumes through ublk over RDMA, fio 4k random
# read and write at several queue depths (per volume). For each job: IOPS,
# mean latency, and CPU-microseconds per I/O, exactly, from every thread's
# utime+stime in /proc (before/after), split by process type and thread
# name (tokio workers, ublk queue threads, I/O driver, io_uring workers...),
# plus whole-box CPU from /proc/stat (softirq, kworkers, everything).
#
# CONFIGS runs the whole set once per configuration, each on a fresh
# cluster, back to back: "name=ENV=v+ENV2=v name2=..." (name alone = no
# extra env). The env applies to chunk servers, metadata and ublk servers.
# Per-instance CPU sets: CS_CPUS, UBLK_CPUS, META_CPUS are '/'-separated
# cpulists, instance i gets entry i (cycling), as its OWFS_CPUS; e.g.
# UBLK_CPUS=8-9,24-25/10-11,26-27 (two CCDs alternating). Entries may be
# l3:<n> or l3:<a>-<b> (L3 domains, see owfs_core::cpus): CS_CPUS=l3:0/l3:1/l3:2/l3:3/l3:4.
#   scripts/remote.sh bench 'cargo build --release -q && sudo CONFIGS="base pin=OWFS_PIN=1" scripts/bench-poll.sh 8'
# Env: QDS (default "1 16 64"), RUNTIME (s per job, default 8), SIZE (per
# volume, prefilled, default 2G), JOBS (default "randread randwrite"), BS
# (default 4k; e.g. BS=1M JOBS="read write" for large-I/O checks),
# PERF=1 (top symbols by thread name at qd PERF_QD, default 64; PERF_TARGET=ublk
# records only owfs-ublk; PERF_CG=dwarf for full user stacks; perf.data kept
# in /tmp/owfs-bench-poll-logs), THREADS=1 (per-thread
# breakdown, not only per process type), BIN, IP; per config also CS_ARGS
# (chunk server flags, e.g. --spin), UBLK_ARGS (owfs-ublk map flags, e.g.
# --queues=1), UBLK_THREADS (tokio workers per owfs-ublk only) and UBLK_ENV
# (comma-separated env for owfs-ublk only, e.g. UBLK_ENV=OWFS_RDMA_SPIN=20).
# UBLK_HOST=1: one `owfs-ublk host` daemon serves every volume (UBLK_THREADS,
# UBLK_ENV and the first UBLK_CPUS entry apply to it) instead of a process each.
set -euo pipefail
N=${1:-8}
IP=${IP:-172.16.1.12}
SIZE=${SIZE:-2G}
QDS=${QDS:-1 16 64}
RUNTIME=${RUNTIME:-8}
WRUNTIME=${WRUNTIME:-$RUNTIME}  # write jobs (client-buffered, ~800k IOPS: they fill small stores fast)
JOBS=${JOBS:-randread randwrite}
BIN=${BIN:-$PWD/target/release}
# FRONT=ublk (default) maps every volume with owfs-ublk and drives it with
# fio; FRONT=direct runs one polldrive process per volume instead (a
# Session served like owfs-ublk serves it, without the kernel/queue-thread
# hop; build it with: cargo build --release -p owfs-volume --example polldrive).
FRONT=${FRONT:-ublk}
# CS_DEV=file (default: images on tmpfs; io_uring falls back to io-wq
# workers) or nullb (/dev/nullb0-4 from `modprobe null_blk nr_devices=5
# memory_backed=1 poll_queues=2 ...`: blk-mq with polled queues, like NVMe;
# formatted by every run).
CS_DEV=${CS_DEV:-file}
POLLDRIVE=${POLLDRIVE:-$BIN/examples/polldrive}
W=/dev/shm/owfs-bench-poll
META=http://127.0.0.1:7500
HERE=$(cd "$(dirname "$0")" && pwd)
export LC_ALL=C.UTF-8
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
# Never hand our volumes to a host daemon this harness didn't start.
export OWFS_UBLK_HOST=off
modprobe ublk_drv
CS_PIDS=()
DEVS=()
ctl() { $BIN/owfsctl --meta $META "$@"; }
LOGS=/tmp/owfs-bench-poll-logs  # survives the run (tmpfs $W doesn't)
mkdir -p $LOGS
# Unmap only idle devices, one at a time: stopping a ublk server with
# requests in flight wedged devices in the kernel (2026-12-03, see BOARD).
unmap_all() {
  pkill -INT -x perf 2>/dev/null || true
  pkill -TERM -x fio 2>/dev/null || true
  for _ in $(seq 60); do pgrep -x fio >/dev/null || break; sleep 1; done
  for d in "${DEVS[@]}"; do
    local b=/sys/block/$(basename "$d")/inflight
    for _ in $(seq 60); do [ "$(awk '{print $1+$2}' $b 2>/dev/null || echo 0)" = 0 ] && break; sleep 1; done
    timeout 180 $BIN/owfs-ublk --meta $META unmap "$d" >/dev/null 2>>$LOGS/unmap.log || echo "   unmap $d failed or slow (rc $?)" >&2
  done
  DEVS=()
  if [ -n "${HOST_PID:-}" ]; then  # SIGTERM only: it unmaps what's left and exits
    kill -TERM "$HOST_PID" 2>/dev/null || true
    for _ in $(seq 180); do kill -0 "$HOST_PID" 2>/dev/null || break; sleep 1; done
    kill -0 "$HOST_PID" 2>/dev/null && echo "   ublk host $HOST_PID still running after 180 s (not killing it)" >&2
    HOST_PID=
  fi
}
stop_cluster() {
  unmap_all
  kill "${CS_PIDS[@]}" ${META_PID:-} 2>/dev/null || true
  wait 2>/dev/null || true
  cp $W/*.log $LOGS/ 2>/dev/null || true
  rm -rf $W
  CS_PIDS=(); META_PID=
}
trap stop_cluster EXIT

pick() {  # $1 'a/b/c', $2 1-based instance: its entry, cycling ("" if none)
  [ -z "$1" ] && return 0
  local IFS=/; local a=($1); echo "${a[$(( ($2 - 1) % ${#a[@]} ))]}"
}
start_cluster() {  # env for the daemons is already exported
  rm -rf $W && mkdir -p $W
  truncate -s 256M $W/meta.img
  local cs=()
  for i in 1 2 3 4 5; do
    if [ "$CS_DEV" = nullb ]; then dev=(--device /dev/nullb$((i - 1)) --format); else dev=(--device $W/cs$i.img --create-size 16G); fi
    RUST_LOG=${RUST_LOG:-info,owfs_wire::rdma=debug} OWFS_CPUS=$(pick "${CS_CPUS:-}" $i) $BIN/owfs-chunkserver --listen $IP:750$i "${dev[@]}" --max-chunk 1M ${CS_ARGS:-} >$W/cs$i.log 2>&1 &
    CS_PIDS+=($!)
    cs+=(--chunkserver http://$IP:750$i)
  done
  if [ -n "${CS_CPUS:-}" ]; then  # what the daemons really got (l3:<n> resolves in-process)
    sleep 0.5; for p in "${CS_PIDS[@]}"; do echo "   cs pid $p: $(taskset -cp $p 2>/dev/null | sed 's/.*: //')"; done
  fi
  OWFS_CPUS=$(pick "${META_CPUS:-}" 1) $BIN/owfs-meta --listen 127.0.0.1:7500 --device $W/meta.img --format "${cs[@]}" --layout 3+2 --chunk-size 64K >$W/meta.log 2>&1 &
  META_PID=$!
  curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null $META/config
  sleep 1
  for i in $(seq "$N"); do ctl volume create "poll$i" --size 8G --layout segments >/dev/null; done
  [ "$FRONT" = direct ] && return 0  # poll-direct.py opens the volumes itself
  if [ -n "${UBLK_HOST:-}" ]; then  # one owfs-ublk host daemon serves every volume
    export OWFS_UBLK_HOST=on OWFS_UBLK_HOST_SOCK=$W/ublk-host.sock
    env ${UBLK_THREADS:+OWFS_THREADS=$UBLK_THREADS} ${UBLK_ENV:+${UBLK_ENV//,/ }} OWFS_CPUS=$(pick "${UBLK_CPUS:-}" 1) OWFS_RDMA=on \
      $BIN/owfs-ublk --meta $META host >$W/ublk-host.out 2>$W/ublk-host.log &
    HOST_PID=$!
    for _ in $(seq 100); do [ -S "$OWFS_UBLK_HOST_SOCK" ] && break; sleep 0.1; done
  fi
  for i in $(seq "$N"); do DEVS+=("$(env ${UBLK_THREADS:+OWFS_THREADS=$UBLK_THREADS} ${UBLK_ENV:+${UBLK_ENV//,/ }} OWFS_CPUS=$(pick "${UBLK_CPUS:-}" $i) OWFS_RDMA=on $BIN/owfs-ublk --meta $META map "poll$i" ${UBLK_ARGS:-} 2>>$W/ublk.log)"); done
}

pids() { echo "$(pgrep -d' ' -f "owfs-ublk --meta $META" || true) ${CS_PIDS[*]} $META_PID"; }

measure() {  # $1 label, rest: fio args
  local label=$1; shift
  local spec=() pf=
  for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done
  python3 "$HERE/cpu-snap.py" snap $W/before.json $(pids)
  if [ -n "${PERF:-}" ] && [[ "$label" == *"qd${PERF_QD:-64}" ]]; then
    # PERF_TARGET=ublk records only the owfs-ublk processes (default: whole box).
    local tgt=(-a); [ "${PERF_TARGET:-}" = ublk ] && tgt=(-p "$(pgrep -d, -f "owfs-ublk --meta $META")")
    perf record -q -F ${PERF_FREQ:-999} --call-graph ${PERF_CG:-fp} "${tgt[@]}" -o $W/perf.data >/dev/null 2>&1 &
    pf=$!
  fi
  local rc=0
  # Bounded: a job never runs past its runtime plus a minute.
  timeout -s INT $((RUNTIME + 60)) ${FIO_CPUS:+taskset -c $FIO_CPUS} fio --direct=1 --ioengine=io_uring --group_reporting "$@" "${spec[@]}" \
    --output-format=json --output=$W/fio.json >/dev/null 2>$W/fio.err || rc=$?
  python3 "$HERE/cpu-snap.py" snap $W/after.json $(pids)
  if [ -n "$pf" ]; then
    kill -INT "$pf"; wait "$pf" 2>/dev/null || true
    cp $W/perf.data "$LOGS/perf-${label// /_}.data" 2>/dev/null || true  # kept for deeper reports
    perf report -q -i $W/perf.data --no-children -g none --sort comm,dso,sym --percent-limit 0.7 2>/dev/null \
      | grep -v "^$" | head -${PERF_LINES:-40} | sed "s/^/      /" || true
  fi
  if [ $rc != 0 ]; then
    echo "$label: fio failed (rc $rc): $(head -c 400 $W/fio.err)"
    cp $W/*.log $W/fio.err $LOGS/ 2>/dev/null || true
    return 1
  fi
  python3 "$HERE/cpu-snap.py" report "$label" $W/before.json $W/after.json $W/fio.json ${THREADS:+--threads}
}

for cfg in ${CONFIGS:-base}; do
  name=${cfg%%=*}
  envs=; [ "$cfg" != "$name" ] && envs=${cfg#*=}
  (
    IFS=+ ; for e in $envs; do export "$e"; done; unset IFS
    trap stop_cluster EXIT
    start_cluster
    echo "== $name (${envs:-defaults}): $N segment volumes via $FRONT, chunk stores on $CS_DEV, RDMA, chunk servers on $IP, $(nproc) CPUs"
    if [ "$FRONT" = direct ]; then
      W=$W WRUNTIME=$WRUNTIME python3 "$HERE/poll-direct.py" "$POLLDRIVE" $META "$N" $(numfmt --from=iec "$SIZE") "$RUNTIME" "$QDS" "$JOBS" "$name" \
        "${CS_PIDS[@]}" $META_PID || { cp $W/*.log $LOGS/ 2>/dev/null; exit 1; }
      stop_cluster
      exit 0
    fi
    # Prefill so reads hit written blocks (never-written blocks skip network and store).
    fio --direct=1 --ioengine=io_uring --rw=write --bs=1M --iodepth=32 --size="$SIZE" \
      $(for d in "${DEVS[@]}"; do echo --name="$(basename "$d")" --filename="$d"; done) --output-format=terse >/dev/null
    for qd in $QDS; do
      for job in $JOBS; do
        rt=$RUNTIME; [[ $job == *write* ]] && rt=$WRUNTIME
        measure "$name $job ${BS:-4k} qd$qd" --rw=$job --bs=${BS:-4k} --iodepth=$qd --size="$SIZE" --time_based --runtime=$rt
      done
    done
    echo "   (RDMA connections accepted: $(cat $W/cs*.log | grep -c 'RDMA connection accepted'))"
    stop_cluster
  ) || { echo "== $name FAILED (logs in $LOGS); next config"; failed=1; }
done
exit ${failed:-0}
