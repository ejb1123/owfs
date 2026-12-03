#!/usr/bin/env bash
# Self-healing end-to-end test (run inside the VM), all real processes:
#   8 chunk servers, metadata on a raw device, owfs-nbd, owfs-manager.
#   1. write a VM disk through QEMU's NBD client
#   2. kill -9 a chunk server -> manager marks it down, then out, rebuilds
#   3. kill 2 more -> data still verifies (only possible because of step 2)
#   4. add a fresh chunk server -> manager rebalances onto it
#
#   scripts/e2e-heal.sh [META_DEVICE]   (default /dev/vdb; DESTROYS IT)
set -euo pipefail

# Every owfs process below inherits a random cluster token: all inter-process
# HTTP is authenticated, exactly as with /etc/owfs/token in production.
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)

META_DEV=${1:-/dev/vdb}
BIN=${BIN:-$PWD/target/release}
W=/tmp/owfs-heal-e2e
SOCK=$W/nbd.sock
declare -A PID

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mok\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; tail -20 $W/manager.log; exit 1; }
wait_http() { curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }
ctl() { $BIN/owfsctl --meta http://127.0.0.1:7000 "$@"; }
jget() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }
qio() { qemu-io -f raw "$@" "nbd+unix:///vm-400-disk-0?socket=$SOCK" 2>&1; }

cleanup() { for p in "${PID[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

start_cs() {  # $1 = index
  $BIN/owfs-chunkserver --listen 127.0.0.1:73$(printf %02d $1) --device $W/cs$1.img --create-size 512M --slot-size 64K \
    >$W/cs$1.log 2>&1 &
  PID[cs$1]=$!
  wait_http http://127.0.0.1:73$(printf %02d $1)/health
}
wait_for() {  # $1 = description, $2 = shell condition, $3 = timeout seconds
  for _ in $(seq $(( $3 * 4 ))); do eval "$2" && { pass "$1"; return; }; sleep 0.25; done
  fail "$1 (timed out after $3s)"
}

rm -rf $W && mkdir -p $W
say "start: 8 chunk servers, metadata, owfs-nbd, owfs-manager (down->out after 3s)"
for i in $(seq 0 7); do start_cs $i; done
CS=(); for i in $(seq 0 7); do CS+=(--chunkserver "http://127.0.0.1:73$(printf %02d $i)"); done
$BIN/owfs-meta --listen 127.0.0.1:7000 --device "$META_DEV" --format "${CS[@]}" --layout 4+2 --chunk-size 64K >$W/meta.log 2>&1 &
PID[meta]=$!
wait_http http://127.0.0.1:7000/config
$BIN/owfs-nbd --meta http://127.0.0.1:7000 --socket $SOCK >$W/nbd.log 2>&1 &
PID[nbd]=$!
$BIN/owfs-manager --meta http://127.0.0.1:7000 --down-out-secs 3 --interval-secs 1 --rebalance-secs 2 \
  --orphan-grace-secs 5 >$W/manager.log 2>&1 &
PID[mgr]=$!
for _ in $(seq 40); do [ -S $SOCK ] && break; sleep 0.25; done
pass "$(ctl health)"

say "write a VM disk through QEMU"
ctl volume create vm-400-disk-0 --size 1G >/dev/null
qio -c 'write -P 0xaa 0 96M' -c 'write -P 0x55 512M 16M' -c flush | grep -q "wrote" && pass "qemu-io wrote 112 MiB"
STRIPES=$(ctl --json health | jget "['stripes']")
pass "$STRIPES stripes, $(ctl --json health | jget "['degraded']") degraded"

say "kill -9 chunk server 3"
kill -9 ${PID[cs3]}; wait ${PID[cs3]} 2>/dev/null || true; unset 'PID[cs3]'
wait_for "manager marks node 3 out" "ctl node list | grep -qE '^ +3  out'" 20
wait_for "manager rebuilt every degraded stripe" "[ \$(ctl --json health | jget \"['degraded']\") = 0 ]" 120
grep -q "repaired stripe" $W/manager.log && pass "manager log: $(grep -c 'repaired stripe' $W/manager.log) stripes repaired"

say "kill -9 two more chunk servers (would be 3 lost shards without the rebuild)"
kill -9 ${PID[cs5]} ${PID[cs6]}; wait ${PID[cs5]} ${PID[cs6]} 2>/dev/null || true; unset 'PID[cs5]' 'PID[cs6]'
OUT=$(qio -r -c 'read -P 0xaa 0 96M' -c 'read -P 0x55 512M 16M' -c 'read -P 0 200M 1M')
if echo "$OUT" | grep -q "Pattern verification failed\|error"; then echo "$OUT"; fail "data verification"; fi
pass "all 112 MiB verify with 3 of 8 original nodes dead"

say "add a fresh chunk server; manager rebalances onto it"
start_cs 8
NEW=$(ctl --json node add http://127.0.0.1:7308 | jget "['id']")
pass "added node $NEW"
wait_for "rebalance moved shards onto node $NEW" \
  "[ \$(curl -s -H \"Authorization: Bearer \$OWFS_TOKEN\" http://127.0.0.1:7308/usage | jget \"['used_bytes']\") -gt 0 ]" 60
OUT=$(qio -r -c 'read -P 0xaa 0 96M' -c 'read -P 0x55 512M 16M')
if echo "$OUT" | grep -q "Pattern verification failed\|error"; then echo "$OUT"; fail "data after rebalance"; fi
pass "data verifies after rebalance"

say "failure domains: 6 live drives as 3 servers of 2; then a whole server dies"
wait_for "repairs after the earlier failures are done" "[ \$(ctl --json health | jget \"['degraded']\") = 0 ]" 120
ctl node domain 0 srv-a; ctl node domain 1 srv-a
ctl node domain 2 srv-b; ctl node domain 4 srv-b
ctl node domain 7 srv-c; ctl node domain $NEW srv-c
ctl node list | grep -q "srv-c" && pass "domains set: $(ctl node list | awk '$2=="up"{print $3}' | sort | uniq -c | tr -s ' ' | tr '\n' ',')"
wait_for "every stripe survives losing any one server" "[ \$(ctl --json health | jget \"['domain_exposed']\") = 0 ]" 120
pass "$(ctl health | tail -1)"
kill -9 ${PID[cs2]} ${PID[cs4]}; wait ${PID[cs2]} ${PID[cs4]} 2>/dev/null || true; unset 'PID[cs2]' 'PID[cs4]'
OUT=$(qio -r -c 'read -P 0xaa 0 96M' -c 'read -P 0x55 512M 16M') || { echo "$OUT"; fail "qemu-io after losing a server"; }
if echo "$OUT" | grep -q "Pattern verification failed\|error"; then echo "$OUT"; fail "data after losing a server"; fi
pass "all data verifies with server srv-b (2 drives) gone"

say "all self-healing checks passed"
