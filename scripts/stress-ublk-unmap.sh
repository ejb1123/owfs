#!/usr/bin/env bash
# Unmap ublk devices under load, repeatedly, and check the kernel is clean:
# a throwaway cluster of this tree's binaries (1 metadata server, 5 chunk
# servers on tmpfs images, 3+2), N segment volumes through owfs-ublk, random
# reads at qd64 on all of them, then every device stopped while the reads
# run. Odd rounds use `owfs-ublk unmap`, even rounds SIGTERM the servers (the
# path systemd and Ctrl-C take). After each round: no thread anywhere in D
# state (after a grace period), no owfs-ublk server left, none of our
# /dev/ublkb* left. Stops at the first failure and prints what it found.
#
#   scripts/remote.sh bench 'cargo build --release -q && sudo scripts/stress-ublk-unmap.sh [N] [rounds]'
#
# Regression test for the unmap-under-load wedge (a server that stopped its
# own device and exited while the stop waited for its requests).
set -euo pipefail
N=${1:-8}
ROUNDS=${2:-20}
IP=${IP:-127.0.0.1}
BIN=${BIN:-$PWD/target/release}
W=/dev/shm/owfs-stress-ublk
META=http://127.0.0.1:7310
export LC_ALL=C.UTF-8
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
modprobe ublk_drv
CS_PIDS=()
DEVS=()
cleanup() {
  for d in "${DEVS[@]}"; do  # only the devices this script mapped
    [ -e "$d" ] && $BIN/owfs-ublk --meta $META unmap "$d" >/dev/null 2>&1 || true
  done
  kill "${CS_PIDS[@]}" ${META_PID:-} 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf $W
}
trap cleanup EXIT
rm -rf $W && mkdir -p $W
truncate -s 256M $W/meta.img
CS=()
for i in 1 2 3 4 5; do
  $BIN/owfs-chunkserver --listen $IP:741$i --device $W/cs$i.img --create-size 8G --max-chunk 1M >$W/cs$i.log 2>&1 &
  CS_PIDS+=($!)
  CS+=(--chunkserver http://$IP:741$i)
done
$BIN/owfs-meta --listen 127.0.0.1:7310 --device $W/meta.img --format "${CS[@]}" --layout 3+2 --chunk-size 64K >$W/meta.log 2>&1 &
META_PID=$!
curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null $META/config
for i in $(seq "$N"); do $BIN/owfsctl --meta $META volume create "rdma-stress$i" --size 2G --layout segments >/dev/null; done

# Threads in D state that stay there for 10 s (brief D during I/O is normal).
stuck_threads() {
  local a b
  a=$(ps -eLo stat=,tid=,comm=,wchan:40= | awk '$1 ~ /^D/ {print $2}' | sort)
  [ -z "$a" ] && return 1
  sleep 10
  b=$(ps -eLo stat=,tid=,comm=,wchan:40= | awk '$1 ~ /^D/ {print $2}' | sort)
  local both
  both=$(comm -12 <(echo "$a") <(echo "$b"))
  [ -z "$both" ] && return 1
  ps -eLo stat=,pid=,tid=,comm=,wchan:40= | awk 'NR==FNR {s[$1]; next} ($3 in s)' <(echo "$both") -
  for t in $both; do echo "  stack of $t:"; sed 's/^/    /' /proc/$t/stack 2>/dev/null | head -12; done
  return 0
}

for r in $(seq "$ROUNDS"); do
  DEVS=()
  for i in $(seq "$N"); do DEVS+=("$($BIN/owfs-ublk --meta $META map "rdma-stress$i")"); done
  PIDS=()
  for d in "${DEVS[@]}"; do
    PIDS+=("$($BIN/owfs-ublk --meta $META list | awk -v d="$d" '$1==d {print $NF}')")
  done
  # Data first (reads of written blocks go to the chunk servers), then reads.
  spec=(); for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done
  fio --direct=1 --ioengine=io_uring --rw=write --bs=1M --iodepth=8 --size=256M "${spec[@]}" >/dev/null 2>&1 || true
  fio --direct=1 --ioengine=io_uring --rw=randread --bs=4k --iodepth=64 --size=256M --time_based --runtime=60 \
      "${spec[@]}" >/dev/null 2>&1 &
  FIO=$!
  sleep 4
  if [ $((r % 2)) = 1 ]; then how=unmap; else how=SIGTERM; fi
  t0=$(date +%s)
  UNMAPS=()
  for k in "${!DEVS[@]}"; do
    if [ $how = unmap ]; then
      timeout 300 $BIN/owfs-ublk --meta $META unmap "${DEVS[$k]}" >$W/unmap$k.log 2>&1 &
      UNMAPS+=($!)
    else
      kill -TERM "${PIDS[$k]}"
    fi
  done
  for u in "${UNMAPS[@]}"; do wait "$u" || echo "   unmap exit $? ($(cat $W/unmap*.log 2>/dev/null | tail -1))"; done
  # Servers must exit by themselves (write back, release, delete the device).
  for _ in $(seq 300); do
    left=0; for p in "${PIDS[@]}"; do kill -0 "$p" 2>/dev/null && left=$((left + 1)); done
    [ $left = 0 ] && break
    sleep 0.5
  done
  kill -TERM $FIO 2>/dev/null || true; wait $FIO 2>/dev/null || true
  bad=
  [ "$left" != 0 ] && bad="$left owfs-ublk servers still running"
  for d in "${DEVS[@]}"; do [ -e "$d" ] && bad="$bad; $d still exists"; done
  if stuck=$(stuck_threads); then bad="$bad; D-state threads:
$stuck"; fi
  if [ -n "$bad" ]; then
    echo "round $r ($how): FAILED: $bad"
    tail -n 5 /run/owfs/ublk-rdma-stress*.log 2>/dev/null | tail -n 40
    exit 1
  fi
  echo "round $r ($how, $N devices under randread qd64): clean in $(( $(date +%s) - t0 ))s"
done
echo "all $ROUNDS rounds clean: no D-state threads, no leftover devices or servers"
