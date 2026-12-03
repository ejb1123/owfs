#!/usr/bin/env bash
# Drain/remove and offline fsck, end to end with real processes:
#   8 chunk servers on image files, metadata on an image, owfs-nbd, owfs-manager.
#   1. write a stripe volume and a segment volume through QEMU's NBD client
#   2. owfsctl node drain --wait --remove: everything moves off a live node
#   3. switch it off, kill two more: all data verifies
#   4. stop the cluster; owfs-fsck checks clean; damage a device; fsck
#      finds it, --repair fixes it; restart the cluster on the same devices
#      and verify the data again
#
# Own ports (OWFS_E2E_PORT, default 27400..27420) and work dir, NBD only (no
# ublk), so it can run under remote.sh's shared lock:
#   scripts/remote.sh run 'cargo build --release -q && scripts/e2e-drain-fsck.sh'
set -euo pipefail

export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
BIN=${BIN:-$PWD/target/release}
P=${OWFS_E2E_PORT:-27400}
W=$(mktemp -d /tmp/owfs-drain-e2e.XXXXXX)
SOCK=$W/nbd.sock
META=http://127.0.0.1:$P
declare -A PID

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mok\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; tail -20 $W/manager.log 2>/dev/null; exit 1; }
wait_http() { curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }
ctl() { $BIN/owfsctl --meta $META "$@"; }
qio() { qemu-io -f raw "$@" "nbd+unix:///$VOL?socket=$SOCK" 2>&1; }
csport() { echo $((P + 1 + $1)); }

cleanup() { for p in "${PID[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; rm -rf "$W"; }
trap cleanup EXIT

start_cs() {  # $1 = index
  $BIN/owfs-chunkserver --listen 127.0.0.1:$(csport $1) --device $W/cs$1.img --create-size 256M --slot-size 64K \
    --rdma-listen off >>$W/cs$1.log 2>&1 &
  PID[cs$1]=$!
  wait_http http://127.0.0.1:$(csport $1)/health
}
stop() {  # $1 = PID key
  kill "${PID[$1]}" 2>/dev/null || true; wait "${PID[$1]}" 2>/dev/null || true; unset "PID[$1]"
}
start_meta() {  # $@ = extra args
  $BIN/owfs-meta --listen 127.0.0.1:$P --device $W/meta.img "$@" >>$W/meta.log 2>&1 &
  PID[meta]=$!
  wait_http $META/config
}
start_front() {
  $BIN/owfs-nbd --meta $META --socket $SOCK >>$W/nbd.log 2>&1 &
  PID[nbd]=$!
  $BIN/owfs-manager --meta $META --interval-secs 1 --rebalance-secs 3600 --orphan-grace-secs 5 >>$W/manager.log 2>&1 &
  PID[mgr]=$!
  for _ in $(seq 40); do [ -S $SOCK ] && break; sleep 0.25; done
}
verify() {  # $1 = what
  for VOL in vm-1-disk-0 vm-2-disk-0; do
    OUT=$(qio -r -c 'read -P 0xaa 0 48M' -c 'read -P 0x55 200M 8M' -c 'read -P 0 100M 1M') || { echo "$OUT"; fail "$1: $VOL read"; }
    if echo "$OUT" | grep -q "Pattern verification failed\|error"; then echo "$OUT"; fail "$1: $VOL"; fi
  done
  pass "$1: both volumes verify"
}

say "start: 8 chunk servers, metadata, owfs-nbd, owfs-manager"
truncate -s 256M $W/meta.img
for i in $(seq 0 7); do start_cs $i; done
CS=(); for i in $(seq 0 7); do CS+=(--chunkserver "http://127.0.0.1:$(csport $i)"); done
start_meta --format "${CS[@]}" --layout 4+2 --chunk-size 64K
start_front
pass "$(ctl cluster level | head -1)"

say "write a stripe volume and a segment volume"
ctl volume create vm-1-disk-0 --size 256M >/dev/null
ctl volume create vm-2-disk-0 --size 256M --layout segments >/dev/null
for VOL in vm-1-disk-0 vm-2-disk-0; do
  qio -c 'write -P 0xaa 0 48M' -c 'write -P 0x55 200M 8M' -c flush | grep -q wrote || fail "write $VOL"
done
pass "wrote 56 MiB to each"

say "drain node 3 while the cluster runs; remove it"
ctl node refs | awk '$1==3' | grep -q . && pass "node 3 before: $(ctl node refs | awk '$1==3{print $2" stripe shards, "$3" epoch shards, "$4" logs"}')"
ctl node drain 3 --wait --remove --stall-secs 120 || fail "drain"
ctl node list | grep -qE '^ +3 ' && fail "node 3 still registered"
pass "node 3 drained and removed"
stop cs3
verify "node 3 gone"
stop cs5; stop cs6
verify "nodes 3, 5, 6 gone (needs the drained data elsewhere)"
start_cs 5; start_cs 6

say "stop the cluster; offline fsck"
stop nbd; stop mgr; stop meta
for i in 0 1 2 4 5 6 7; do stop cs$i; done
CH=(); for i in 0 1 2 4 5 6 7; do CH+=(--chunk "$i=$W/cs$i.img"); done
$BIN/owfs-fsck --journal $W/meta.img "${CH[@]}" >$W/fsck1.txt || { cat $W/fsck1.txt; fail "fsck of a healthy cluster"; }
pass "clean: $(tail -2 $W/fsck1.txt | head -1)"

# Damage: zero 2 MiB of node 0's chunk data, 1 MiB into its data area
# (the superblock says where that starts: data_off, u64 at byte 32).
OFF=$(python3 -c "import struct,sys; print(struct.unpack_from('<Q', open(sys.argv[1],'rb').read(64), 32)[0] // 1048576 + 1)" $W/cs0.img)
dd if=/dev/zero of=$W/cs0.img bs=1M seek=$OFF count=2 conv=notrunc status=none
rc=0; $BIN/owfs-fsck --journal $W/meta.img "${CH[@]}" >$W/fsck2.txt || rc=$?
[ $rc = 1 ] || { cat $W/fsck2.txt; fail "fsck should report damage (exit $rc)"; }
pass "damage found: $(tail -2 $W/fsck2.txt | head -1)"
$BIN/owfs-fsck --journal $W/meta.img "${CH[@]}" --repair >$W/fsck3.txt || { cat $W/fsck3.txt; fail "repair"; }
pass "repaired: $(tail -2 $W/fsck3.txt | head -1)"
$BIN/owfs-fsck --journal $W/meta.img "${CH[@]}" >$W/fsck4.txt || { cat $W/fsck4.txt; fail "clean after repair"; }
pass "clean after repair"

say "restart on the same devices; kill two nodes; data verifies"
for i in 0 1 2 4 5 6 7; do start_cs $i; done
start_meta
start_front
verify "after repair"
stop cs0; stop cs1
verify "after repair, nodes 0 and 1 gone"

say "all drain/fsck checks passed"
