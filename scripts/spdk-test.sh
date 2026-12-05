#!/usr/bin/env bash
# Every SPDK test, on throwaway NVMe/TCP targets (malloc bdevs on 127.0.0.1,
# no PCI device, no hugepages):
#   1. owfs-spdk's engine tests, incl. target loss (a second target is killed)
#   2. the whole chunk store suite (v2 + v3) on SpdkQueue
#   3. the chunk server binary on --device spdk:... (format, serve, inspect)
# Run on the dev server: scripts/remote.sh run scripts/spdk-test.sh
set -euo pipefail
cd "$(dirname "$0")/.."
T=scripts/spdk-target.sh
cleanup() { PORT=4520 $T stop || true; PORT=4521 $T stop || true; }
trap cleanup EXIT

export OWFS_TEST_SPDK; OWFS_TEST_SPDK=$(PORT=4520 MALLOC_MB=1024 $T start)
export OWFS_TEST_SPDK_DOOMED; OWFS_TEST_SPDK_DOOMED="spdk:$(PORT=4521 MALLOC_MB=64 $T start)"
export OWFS_TEST_SPDK_KILL="PORT=4521 $PWD/$T stop"

echo "== owfs-spdk"
cargo test -q -p owfs-spdk --features spdk
echo "== chunk store suite on SPDK"
# replay_scales is an in-memory timing test (no device I/O) whose 5 s debug
# bound trips under load: it says nothing about SPDK, the default run has it.
cargo test -q -p owfs-chunkserver --features spdk store:: -- --skip replay_scales

echo "== chunk server on --device spdk:"
cargo build -q -p owfs-chunkserver --features spdk --bin owfs-chunkserver
BIN=target/debug/owfs-chunkserver
DEV="spdk:$(PORT=4520 $T trid | tr ' ' ','),off=768M,len=256M"
LOG=$(mktemp)
OWFS_SPDK_MEM_MB=128 $BIN --device "$DEV" --format --listen 127.0.0.1:0 --rdma-listen off >"$LOG" 2>&1 &
pid=$!
for _ in $(seq 100); do grep -q "chunk server up" "$LOG" && break; sleep 0.1; done
grep -q "chunk server up" "$LOG" || { cat "$LOG"; exit 1; }
sed 's/\x1b\[[0-9;]*m//g' "$LOG" | grep -q 'engine started backend="spdk"' || { echo "engine isn't on spdk:"; cat "$LOG"; exit 1; }
kill -INT $pid; wait $pid || true
out=$(OWFS_SPDK_MEM_MB=128 $BIN --device "$DEV" --inspect 2>/dev/null)
echo "$out" | grep -q '"version": 3' || { echo "inspect: $out"; exit 1; }
echo "$out" | grep -q '"total_bytes"' || exit 1
# Drive health (D1) on an SPDK-owned drive: SMART through SPDK's admin queue.
out=$(OWFS_SPDK_MEM_MB=128 $BIN --device "$DEV" --drive-info 2>/dev/null)
echo "$out" | grep -q '"kind": "spdk"' || { echo "drive-info: $out"; exit 1; }
echo "$out" | grep -q '"smart": {' || { echo "no SMART on spdk: $out"; exit 1; }
if echo "$out" | grep -q '"smart_error"'; then echo "drive-info: $out"; exit 1; fi
rm -f "$LOG"
echo "== all SPDK tests passed"
