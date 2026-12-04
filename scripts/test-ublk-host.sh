#!/usr/bin/env bash
# Integration test for `owfs-ublk host` (one process serving every volume
# mapped on a host) with real ublk devices: a private cluster (1 metadata
# server, 5 chunk servers on tmpfs images, 3+2), a host daemon on a private
# socket, three volumes mapped through it (one with --write-through).
# Checks: map goes through the daemon (no process per volume), `list` names
# the exports, data written with fio verifies, unmapping one device leaves
# the others serving, SIGTERM to the daemon unmaps the rest (write-back,
# lease release) and exits, and the data reads back the same through a
# process-per-volume map afterwards. A map with no daemon still works.
#   scripts/remote.sh bench 'cargo build --release -q -p owfs-volume -p owfs-chunkserver -p owfs-meta && sudo scripts/test-ublk-host.sh'
# Per-core mode: sudo OWFS_UBLK_HOST_CORES=4 scripts/test-ublk-host.sh (the daemon inherits the env).
set -euo pipefail
BIN=${BIN:-$PWD/target/release}
W=/dev/shm/owfs-test-ublk-host
META=http://127.0.0.1:7600
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)
export OWFS_UBLK_HOST_SOCK=$W/host.sock
fail() { echo "FAIL: $*" >&2; exit 1; }

CS_PIDS=(); META_PID=; HOST_PID=; DEVS=()
cleanup() {
  set +e
  pkill -TERM -f "fio --name=uh" 2>/dev/null
  for d in "${DEVS[@]}"; do [ -e "$d" ] && timeout 180 $BIN/owfs-ublk --meta $META unmap "$d"; done
  if [ -n "$HOST_PID" ] && kill -0 "$HOST_PID" 2>/dev/null; then
    kill -TERM "$HOST_PID"
    for _ in $(seq 180); do kill -0 "$HOST_PID" 2>/dev/null || break; sleep 1; done
  fi
  kill "${CS_PIDS[@]}" $META_PID 2>/dev/null
  wait 2>/dev/null
  mkdir -p /tmp/owfs-test-ublk-host-logs && cp $W/*.log /tmp/owfs-test-ublk-host-logs/ 2>/dev/null
  rm -rf $W
}
trap cleanup EXIT
modprobe ublk_drv

rm -rf $W && mkdir -p $W
truncate -s 256M $W/meta.img
cs=()
for i in 1 2 3 4 5; do
  $BIN/owfs-chunkserver --listen 127.0.0.1:76$((10 + i)) --device $W/cs$i.img --create-size 4G >$W/cs$i.log 2>&1 &
  CS_PIDS+=($!); cs+=(--chunkserver http://127.0.0.1:76$((10 + i)))
done
$BIN/owfs-meta --listen 127.0.0.1:7600 --device $W/meta.img --format "${cs[@]}" --layout 3+2 --chunk-size 64K >$W/meta.log 2>&1 &
META_PID=$!
curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null $META/config
sleep 1
for v in uh1 uh2 uh3; do $BIN/owfsctl --meta $META volume create $v --size 1G --layout segments >/dev/null; done

echo "== map without a daemon: a process of its own"
d=$($BIN/owfs-ublk --meta $META map uh1) || fail "map without daemon"
$BIN/owfs-ublk list | grep -q "^$d  uh1  pid" || fail "list: $($BIN/owfs-ublk list)"
$BIN/owfs-ublk --meta $META unmap $d || fail "unmap own-process device"

echo "== host daemon"
$BIN/owfs-ublk --meta $META host >$W/host.out 2>$W/host.log &
HOST_PID=$!
for _ in $(seq 100); do [ -S $OWFS_UBLK_HOST_SOCK ] && break; sleep 0.1; done
[ -S $OWFS_UBLK_HOST_SOCK ] || fail "daemon socket missing: $(tail -3 $W/host.log)"
[ "$(stat -c %a $OWFS_UBLK_HOST_SOCK)" = 600 ] || fail "socket mode $(stat -c %a $OWFS_UBLK_HOST_SOCK)"
$BIN/owfs-ublk --meta $META host 2>$W/host2.log && fail "a second daemon started"
grep -q "already serves" $W/host2.log || fail "second daemon: $(cat $W/host2.log)"

before=$(pgrep -fc "owfs-ublk --meta $META" || true)
for v in uh1 uh2; do DEVS+=("$($BIN/owfs-ublk --meta $META map $v)") || fail "map $v"; done
DEVS+=("$($BIN/owfs-ublk --meta $META map uh3 --write-through)") || fail "map uh3"
after=$(pgrep -fc "owfs-ublk --meta $META" || true)
[ "$before" = "$after" ] || fail "map started processes ($before -> $after)"
for i in 0 1 2; do [ -b "${DEVS[$i]}" ] || fail "no block device ${DEVS[$i]}"; done
$BIN/owfs-ublk list | tee $W/list.txt
for i in 1 2 3; do grep -q "^${DEVS[$((i - 1))]}  uh$i  pid $HOST_PID (host)" $W/list.txt || fail "list misses uh$i"; done
wc=$(basename ${DEVS[2]}); [ "$(cat /sys/block/$wc/queue/write_cache)" = "write through" ] || fail "uh3 not write-through"
wc=$(basename ${DEVS[0]}); [ "$(cat /sys/block/$wc/queue/write_cache)" = "write back" ] || fail "uh1 not write-back"

echo "== write and verify on all three at once"
fiov() {  # $1 dev, $2 rw (write|read), $3 seed
  fio --name=uh$3 --filename=$1 --direct=1 --ioengine=io_uring --bs=64k --iodepth=16 --size=256M --rw=$2 \
    --verify=crc32c --verify_pattern=0x$3 --randseed=$3 --do_verify=1 --output=$W/fio-$3-$2.txt >/dev/null 2>&1 \
    || fail "fio $2 on $1 (seed $3): $(grep -m3 -i "err\|verify" $W/fio-$3-$2.txt)"
}
fiov ${DEVS[0]} write 11 & a=$!; fiov ${DEVS[1]} write 22 & b=$!; fiov ${DEVS[2]} write 33 & c=$!
wait $a && wait $b && wait $c || fail "parallel writes"

echo "== unmap uh2 while uh1 and uh3 keep serving"
fiov ${DEVS[0]} read 11 & a=$!
$BIN/owfs-ublk --meta $META unmap ${DEVS[1]} || fail "unmap uh2 through host"
[ -e "${DEVS[1]}" ] && fail "${DEVS[1]} still exists after unmap"
kill -0 $HOST_PID || fail "daemon exited after one unmap"
wait $a || fail "uh1 read during uh2 unmap"
fiov ${DEVS[2]} read 33
$BIN/owfs-ublk list | grep -q " uh2 " && fail "uh2 still listed"
DEVS=("${DEVS[0]}" "${DEVS[2]}")

echo "== remap uh2 through the daemon (lease released by the unmap)"
d=$($BIN/owfs-ublk --meta $META map uh2) || fail "remap uh2"
fiov $d read 22
DEVS+=("$d")

echo "== SIGTERM: every device written back and unmapped, daemon exits"
kill -TERM $HOST_PID
for _ in $(seq 120); do kill -0 $HOST_PID 2>/dev/null || break; sleep 1; done
kill -0 $HOST_PID 2>/dev/null && fail "daemon still running 120 s after SIGTERM"
wait $HOST_PID || fail "daemon exit code $?"
HOST_PID=
for d in "${DEVS[@]}"; do [ -e "$d" ] && fail "$d survived the daemon"; done
[ -e $OWFS_UBLK_HOST_SOCK ] && fail "socket left behind"
grep -q "all devices unmapped" $W/host.log || fail "no clean shutdown in the log"
DEVS=()

echo "== data persisted: read back through processes of their own"
for i in 1 2 3; do
  d=$($BIN/owfs-ublk --meta $META map uh$i) || fail "map uh$i after daemon"
  DEVS+=("$d")
  fiov $d read $((11 * i))
done
echo "PASS"
