#!/usr/bin/env bash
# Power-loss test: an owfs cluster (3 metadata servers + 6 chunk servers,
# in-process) on dm-log-writes devices over loop devices; then many cut
# points: every device rebuilt from its log up to a random point between
# two acknowledged flushes (optionally dropping writes a volatile cache
# could still lose), the cluster reopened on the rebuilt devices, and every
# acknowledged write checked. See docs/design-chaos.md.
#
#   sudo scripts/chaos/powerloss.sh [layout] [secs] [cuts] [seed]
#
# Needs root (losetup, dmsetup), a release build of owfs-chaos
# (target/release/owfs-chaos). Everything lives under
# /var/lib/owfs-chaos/<pid> and on loop devices; never touches /dev/nvme*.
set -euo pipefail
LAYOUT=${1:-stripes}
SECS=${2:-15}
CUTS=${3:-12}
SEED=${4:-1}
BIN=${OWFS_CHAOS_BIN:-$(dirname "$0")/../../target/release/owfs-chaos}
BLOCKS=128
PORT_BASE=$((17100 + ($$ % 400) * 10))
RUN=/var/lib/owfs-chaos/$$
TAG=owfsc$$
mkdir -p "$RUN"
LOOPS=()
DMS=()
# Logs live on brd RAM disks: dm-log-writes fails to log write data to a
# loop-device log on this kernel ("Error writing log block, error=19").
if lsmod | grep -q '^brd '; then echo "brd is already loaded (someone else's RAM disks); not touching it" >&2; exit 1; fi
modprobe brd rd_nr=9 rd_size=$((2 << 20))   # 9 x 2 GiB, allocated as written
BRD=1
# Remove a dm device cleanly (the target finalizes its log on teardown).
rmdm() { blockdev --flushbufs "/dev/mapper/$1" 2>/dev/null || true; udevadm settle; for _ in 1 2 3 4 5 6 7 8 9 10; do dmsetup remove "$1" 2>/dev/null && return 0; sleep 0.5; done; dmsetup remove "$1"; }
cleanup() {
  for d in "${DMS[@]}"; do rmdm "$d" 2>/dev/null || true; done
  for l in "${LOOPS[@]}"; do losetup -d "$l" 2>/dev/null || true; done
  [ -n "${BRD:-}" ] && { udevadm settle; rmmod brd || true; }
  [ -n "${KEEP:-}" ] || rm -rf "$RUN"
}
trap cleanup EXIT

devs=()
for i in 0 1 2; do devs+=("meta$i:32"); done
for i in 0 1 2 3 4 5; do devs+=("cs$i:64"); done
META=(); CS=(); NAMES=()
ram=0
for spec in "${devs[@]}"; do
  n=${spec%%:*}; mb=${spec##*:}
  truncate -s "${mb}M" "$RUN/$n.base"
  base=$(losetup -f --show --direct-io=on "$RUN/$n.base"); LOOPS+=("$base")
  log=/dev/ram$ram; ram=$((ram + 1))
  # The log must start zeroed (its super block says 0 entries).
  dd if=/dev/zero of="$log" bs=1M count=1 oflag=direct status=none
  sectors=$(blockdev --getsz "$base")
  dmsetup create "$TAG-$n" --table "0 $sectors log-writes $base $log"
  DMS+=("$TAG-$n"); NAMES+=("$TAG-$n")
  echo "$log" > "$RUN/$n.logdev"
  case $n in meta*) META+=("/dev/mapper/$TAG-$n");; cs*) CS+=("/dev/mapper/$TAG-$n");; esac
done
join() { local IFS=,; echo "$*"; }

echo "== load: $LAYOUT, ${SECS}s"
"$BIN" powerload --meta "$(join "${META[@]}")" --cs "$(join "${CS[@]}")" --mark-devs "$(join "${NAMES[@]}")" \
  --layout "$LAYOUT" --secs "$SECS" --blocks $BLOCKS --ops "$RUN/ops.jsonl" --seed "$SEED" --port-base $PORT_BASE
# Power off: remove the dm devices (the logs keep everything they saw).
for d in "${DMS[@]}"; do rmdm "$d"; done
DMS=()
ACKS=$(grep -c '"t":"Ack"' "$RUN/ops.jsonl")
echo "== $ACKS acknowledged flushes; $CUTS cut points"
[ "$ACKS" -ge 2 ] || { echo "too few flushes"; exit 1; }

fails=0
rnd=$SEED
# Sets R (no subshell: $(...) would lose the state).
next_rand() { rnd=$(( (rnd * 1103515245 + 12345) % 2147483648 )); R=$(( rnd >> 8 )); }
for c in $(seq 1 "$CUTS"); do
  next_rand; k=$(( R % (ACKS - 1) + 1 ))
  # CONTROL=1: negative control. Devices are replayed only to an earlier
  # flush than the one verified, so the checker must report lost data.
  rk=$k; [ -n "${CONTROL:-}" ] && { [ "$k" -le 20 ] && k=$((k + 20)); rk=$((k - 20)); }
  drop=""
  next_rand; if [ $(( R % 2 )) -eq 0 ]; then next_rand; drop="--drop-unflushed $R"; fi
  RM=(); RC=()
  for spec in "${devs[@]}"; do
    n=${spec%%:*}; mb=${spec##*:}
    t="$RUN/$n.replay"; rm -f "$t"; truncate -s "${mb}M" "$t"
    log=$(cat "$RUN/$n.logdev")
    span=$("$BIN" replay --log "$log" --target "$t" --mark "ack-$rk" --count-to "ack-$((rk+1))")
    next_rand; extra=$(( span > 0 ? R % (span + 1) : 0 ))
    "$BIN" replay --log "$log" --target "$t" --mark "ack-$rk" --extra "$extra" --until "ack-$((rk+1))" $drop 2>/dev/null
    case $n in meta*) RM+=("$t");; cs*) RC+=("$t");; esac
  done
  echo "-- cut $c: through ack-$k + random extra per device ${drop:+(unflushed writes dropped)}"
  if ! "$BIN" powerverify --meta "$(join "${RM[@]}")" --cs "$(join "${RC[@]}")" --ops "$RUN/ops.jsonl" \
       --k "$k" --blocks $BLOCKS --port-base $PORT_BASE; then
    fails=$((fails + 1))
    mkdir -p "$RUN/fail-$c"; cp "$RUN"/*.replay "$RUN/fail-$c/" 2>/dev/null || true
    KEEP=1
  fi
done
echo "== powerloss $LAYOUT seed $SEED: $fails of $CUTS cut points lost acknowledged data${KEEP:+ (kept in $RUN)}"
[ "$fails" -eq 0 ]
