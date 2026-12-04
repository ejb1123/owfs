#!/usr/bin/env bash
# Small-file rates, packed (P3 file logs) vs striped, through owfs-posix
# (no FUSE): a private cluster (6 chunk servers on image files in /tmp, one
# metadata server, 4+2, default chunk size), then examples/smallfiles for
# each mode and file size. Chunk stores are tmpfs files, so this compares
# software paths (round trips, segments vs stripes), not drives.
#
#   scripts/remote.sh bench 'cargo build --release -q -p owfs-meta -p owfs-chunkserver --example smallfiles -p owfs-posix && scripts/bench-smallfiles.sh'
#
# Ports 1746x (OWFS_POSIX_PORT) and /tmp/owfs-smallfiles-$USER only.
set -uo pipefail

BIN=${BIN:-./target/release}
W=/tmp/owfs-smallfiles-$USER
BASE=${OWFS_POSIX_PORT:-17460}
FILES=${FILES:-4000}
THREADS=${THREADS:-16}
SIZES=${SIZES:-"4096 65536"}
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
PIDS=()
cleanup() {
  for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$W"
}
trap cleanup EXIT
wait_http() { curl -sf -H "Authorization: Bearer $OWFS_TOKEN" --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }

for p in $(seq $BASE $((BASE + 6))); do
  if ss -ltn | grep -q ":$p "; then echo "port $p is in use: set OWFS_POSIX_PORT"; exit 1; fi
done
rm -rf "$W" && mkdir -p "$W"
CS=()
for i in 1 2 3 4 5 6; do
  port=$((BASE + i))
  $BIN/owfs-chunkserver --listen 127.0.0.1:$port --device $W/cs$i.img --create-size 2G >$W/cs$i.log 2>&1 &
  PIDS+=($!)
  CS+=(--chunkserver "http://127.0.0.1:$port")
done
for i in 1 2 3 4 5 6; do wait_http "http://127.0.0.1:$((BASE + i))/health" || { echo "chunk server $i did not start"; tail $W/cs$i.log; exit 1; }; done
truncate -s 1G $W/meta.img
$BIN/owfs-meta --listen 127.0.0.1:$BASE --device $W/meta.img --format "${CS[@]}" --layout 4+2 >$W/meta.log 2>&1 &
PIDS+=($!)
wait_http "http://127.0.0.1:$BASE/config" || { echo "metadata server did not start"; tail $W/meta.log; exit 1; }

for size in $SIZES; do
  for mode in striped packed; do
    timeout 300 $BIN/examples/smallfiles "http://127.0.0.1:$BASE" "$FILES" "$size" "$THREADS" "$mode" || echo "$mode size=$size: FAILED"
  done
done
