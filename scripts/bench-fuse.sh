#!/usr/bin/env bash
# FUSE mount throughput (owfs-fuse over owfs-posix): a private cluster (6
# chunk servers on image files in /tmp, one metadata server, 4+2, default
# chunk size), one mount, fio: 1 MiB sequential write/read and 4 KiB random
# write/read, 20 s each, for each mount mode in MODES ("default writeback").
# JOBS picks cases (default all): seqwrite seqread randwrite randread, and
# randsync (4 KiB random writes into the 256 MiB file, fdatasync after
# each: the durable small-write-inside-a-big-file case of Track B).
# Chunk stores are tmpfs files: measures the client path, not drives.
#
#   scripts/remote.sh bench 'BIN=... scripts/bench-fuse.sh'
#
# Ports 1746x (OWFS_POSIX_PORT) and /tmp/owfs-bench-fuse-$USER only.
set -uo pipefail

BIN=${BIN:-./target/release}
W=/tmp/owfs-bench-fuse-$USER
MNT=$W/mnt
BASE=${OWFS_POSIX_PORT:-17460}
MODES=${MODES:-"default writeback"}
RUNTIME=${RUNTIME:-20}
JOBS=${JOBS:-"seqwrite seqread randwrite randread randsync"}
want() { [[ " $JOBS " == *" $1 "* ]]; }
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
PIDS=()
umount_it() {
  sudo fusermount3 -u "$MNT" 2>/dev/null || sudo umount -l "$MNT" 2>/dev/null || true
  [ -n "${FUSE_PID:-}" ] && sudo kill "$FUSE_PID" 2>/dev/null
  FUSE_PID=
}
cleanup() {
  umount_it
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$W"
}
trap cleanup EXIT
wait_http() { curl -sf -H "Authorization: Bearer $OWFS_TOKEN" --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }

for p in $(seq $BASE $((BASE + 6))); do
  if ss -ltn | grep -q ":$p "; then echo "port $p is in use: set OWFS_POSIX_PORT"; exit 1; fi
done
rm -rf "$W" && mkdir -p "$MNT"
CS=()
for i in 1 2 3 4 5 6; do
  port=$((BASE + i))
  $BIN/owfs-chunkserver --listen 127.0.0.1:$port --device $W/cs$i.img --create-size 4G >$W/cs$i.log 2>&1 &
  PIDS+=($!)
  CS+=(--chunkserver "http://127.0.0.1:$port")
done
for i in 1 2 3 4 5 6; do wait_http "http://127.0.0.1:$((BASE + i))/health" || { echo "chunk server $i did not start"; exit 1; }; done
truncate -s 1G $W/meta.img
$BIN/owfs-meta --listen 127.0.0.1:$BASE --device $W/meta.img --format "${CS[@]}" --layout 4+2 >$W/meta.log 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$BASE/config" || { echo "metadata server did not start"; exit 1; }
sleep 11 # the new leader's lease grace (file logs take a lease)

run_fio() { # name rw bs size time_based [extra fio args]
  sudo fio --name="$1" --directory="$MNT/$MODE" --rw="$2" --bs="$3" --size="$4" --numjobs=1 --iodepth=1 \
    --ioengine=psync --runtime="$RUNTIME" --time_based=$5 --end_fsync=1 --group_reporting --output-format=terse "${@:6}" 2>/dev/null |
    awk -F';' -v n="$1" -v m="$MODE" '{ printf "%-10s %-10s read %8.1f MB/s %7.0f IOPS | write %8.1f MB/s %7.0f IOPS\n", m, n, $7/1024, $8, $48/1024, $49 }'
}
for MODE in $MODES; do
  FLAGS=""; [ "$MODE" = writeback ] && FLAGS="--writeback-cache"
  sudo env OWFS_TOKEN="$OWFS_TOKEN" $BIN/owfs-fuse --meta http://127.0.0.1:$BASE --allow-other $FLAGS "$MNT" >$W/fuse-$MODE.log 2>&1 &
  FUSE_PID=$!
  for _ in $(seq 100); do mountpoint -q "$MNT" && break; sleep 0.1; done
  mountpoint -q "$MNT" || { echo "mount did not appear"; tail $W/fuse-$MODE.log; exit 1; }
  sudo mkdir -p "$MNT/$MODE"
  want seqwrite && run_fio seqwrite write 1M 1G 0
  sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'
  want seqread && run_fio seqread read 1M 1G 0
  want randwrite && run_fio randwrite randwrite 4k 256M 1
  # fio's file names are per job name: randsync lays out its own 256 MiB
  # file first (sequential, so today it is striped), then writes into it.
  want randsync && run_fio randsync randwrite 4k 256M 1 --fdatasync=1
  sudo sh -c 'echo 3 > /proc/sys/vm/drop_caches'
  want randread && run_fio randread randread 4k 256M 1
  umount_it
  sleep 1
done
