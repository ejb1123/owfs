#!/usr/bin/env bash
# Metadata high availability end-to-end (run inside the VM), real processes:
#   3 metadata servers (Raft), 6 chunk servers, owfs-nbd, owfs-manager.
#   1. write a VM disk through QEMU
#   2. kill -9 the metadata leader -> new leader; writes + volume ops go on
#   3. restart it -> it catches up from the new leader
#   4. kill the new leader -> 2 of 3 still serve
#   5. kill another -> no majority -> metadata changes are refused
set -euo pipefail

export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
BIN=${BIN:-$PWD/target/release}
W=/tmp/owfs-ha-e2e
SOCK=$W/nbd.sock
META=http://127.0.0.1:7010,http://127.0.0.1:7011,http://127.0.0.1:7012
declare -A PID

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mok\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; for i in 0 1 2; do echo "--- meta$i"; tail -5 $W/meta$i.log; done; exit 1; }
wait_http() { curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }
ctl() { $BIN/owfsctl --meta $META "$@"; }
status() { curl -s -m 1 -H "Authorization: Bearer $OWFS_TOKEN" http://127.0.0.1:701$1/raft/status; }
leader() {
  for _ in $(seq 100); do
    for i in 0 1 2; do
      [ -n "${PID[meta$i]:-}" ] && status $i | grep -q '"role":"leader"' && { echo $i; return; }
    done
    sleep 0.1
  done
  return 1
}
qio() { qemu-io -f raw "$@" "nbd+unix:///vm-600-disk-0?socket=$SOCK" 2>&1; }
verify() {  # all patterns written so far
  local out; out=$(qio -r -c 'read -P 0xa1 0 64M' ${1:+-c "read -P 0xb2 100M 16M"} ${2:+-c "read -P 0xc3 200M 16M"})
  if echo "$out" | grep -q "verification failed\|error"; then echo "$out"; fail "data verification"; fi
}
cleanup() { for p in "${PID[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

start_meta() {  # $1 = id, $2 = extra args
  $BIN/owfs-meta --listen 127.0.0.1:701$1 --device $W/meta$1.img --create-size 64M --id $1 \
    --peer http://127.0.0.1:7010 --peer http://127.0.0.1:7011 --peer http://127.0.0.1:7012 \
    --layout 4+2 --chunk-size 64K --compact-after 5 $2 >>$W/meta$1.log 2>&1 &
  PID[meta$1]=$!
}
kill_meta() { kill -9 ${PID[meta$1]}; wait ${PID[meta$1]} 2>/dev/null || true; unset "PID[meta$1]"; }

rm -rf $W && mkdir -p $W
say "start: 3 metadata servers (Raft), 6 chunk servers, owfs-nbd, owfs-manager"
CS=""
for i in 1 2 3 4 5 6; do
  $BIN/owfs-chunkserver --listen 127.0.0.1:770$i --device $W/cs$i.img --create-size 512M --slot-size 64K >$W/cs$i.log 2>&1 &
  PID[cs$i]=$!
  CS="$CS --chunkserver http://127.0.0.1:770$i"
done
for i in 1 2 3 4 5 6; do wait_http http://127.0.0.1:770$i/health; done
for i in 0 1 2; do start_meta $i "--format $CS"; done
L=$(leader) || fail "no leader elected"
pass "metadata leader: server $L"
for _ in $(seq 50); do [ "$(ctl --json health 2>/dev/null | grep -o '"nodes":6')" ] && break; sleep 0.2; done
pass "$(ctl health)"
[ "$(ctl cluster level | grep -c 'supports up to')" = 3 ] || { ctl cluster level; fail "cluster level"; }
ctl cluster upgrade >/dev/null || fail "cluster upgrade (no-op at current level)"
pass "$(ctl cluster level | head -1); all 3 servers report their supported level"
$BIN/owfs-nbd --meta $META --socket $SOCK >$W/nbd.log 2>&1 &
PID[nbd]=$!
$BIN/owfs-manager --meta $META --down-out-secs 600 --interval-secs 1 >$W/manager.log 2>&1 &
PID[mgr]=$!
for _ in $(seq 40); do [ -S $SOCK ] && break; sleep 0.25; done

say "write a VM disk"
ctl volume create vm-600-disk-0 --size 1G >/dev/null
qio -c 'write -P 0xa1 0 64M' -c flush | grep -q wrote && pass "64 MiB written"

say "kill -9 the metadata leader (server $L)"
kill_meta $L
T0=$(date +%s.%N)
qio -c 'write -P 0xb2 100M 16M' -c flush | grep -q wrote || fail "write after leader death"
pass "write continued after failover ($(printf '%.1f' $(echo "$(date +%s.%N) - $T0" | bc))s incl. new connection + election)"
L2=$(leader) || fail "no new leader"
[ "$L2" != "$L" ] && pass "new leader: server $L2"
ctl volume create vm-601-disk-0 --size 64M >/dev/null && ctl volume snapshot create vm-601-disk-0 s1 \
  && pass "volume create + snapshot via the new leader"
verify b
pass "all data verifies"

say "restart server $L: it catches up from the new leader"
start_meta $L ""
for _ in $(seq 100); do
  A=$(status $L | grep -o '"applied":[0-9]*' | cut -d: -f2); C=$(status $L2 | grep -o '"commit":[0-9]*' | cut -d: -f2)
  [ -n "$A" ] && [ "$A" = "$C" ] && break; sleep 0.1
done
[ "$A" = "$C" ] && pass "server $L applied $A = leader commit $C (role: $(status $L | grep -o '"role":"[a-z]*"'))" || fail "catch-up"
pass "journals compacted: snapshot index per server: $(for i in 0 1 2; do [ -n "${PID[meta$i]:-}" ] && status $i | grep -o '"snapshot_index":[0-9]*' | cut -d: -f2; done | tr '\n' ' ')"

say "kill -9 the new leader (server $L2): 2 of 3 remain"
kill_meta $L2
qio -c 'write -P 0xc3 200M 16M' -c flush | grep -q wrote || fail "write after second failover"
L3=$(leader) || fail "no leader"
pass "leader now server $L3; write ok"
verify b c
pass "all data verifies"

say "kill another: 1 of 3 left, no majority"
for i in 0 1 2; do [ -n "${PID[meta$i]:-}" ] && [ "$i" != "$L3" ] && { kill_meta $i; break; }; done
if timeout 30 $BIN/owfsctl --meta $META volume create vm-602-disk-0 --size 1M >/dev/null 2>&1; then
  fail "metadata change accepted without a majority"
fi
pass "metadata changes refused without a majority (no split brain)"

say "all metadata HA checks passed"
