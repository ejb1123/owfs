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
cleanup() {
  for d in "${DMS[@]}"; do dmsetup remove --retry "$d" 2>/dev/null || true; done
  for l in "${LOOPS[@]}"; do losetup -d "$l" 2>/dev/null || true; done
  [ -n "${KEEP:-}" ] || rm -rf "$RUN"
}
trap cleanup EXIT

devs=()
for i in 0 1 2; do devs+=("meta$i:32"); done
for i in 0 1 2 3 4 5; do devs+=("cs$i:64"); done
META=(); CS=(); NAMES=()
for spec in "${devs[@]}"; do
  n=${spec%%:*}; mb=${spec##*:}
  truncate -s "${mb}M" "$RUN/$n.base"
  truncate -s 2G "$RUN/$n.log"
  base=$(losetup -f --show "$RUN/$n.base"); LOOPS+=("$base")
  log=$(losetup -f --show "$RUN/$n.log"); LOOPS+=("$log")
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
for d in "${DMS[@]}"; do dmsetup remove --retry "$d"; done
DMS=()
ACKS=$(grep -c '"t":"Ack"' "$RUN/ops.jsonl")
echo "== $ACKS acknowledged flushes; $CUTS cut points"
[ "$ACKS" -ge 2 ] || { echo "too few flushes"; exit 1; }

fails=0
rnd=$SEED
next_rand() { rnd=$(( (rnd * 1103515245 + 12345) % 2147483648 )); echo $rnd; }
for c in $(seq 1 "$CUTS"); do
  k=$(( $(next_rand) % (ACKS - 1) + 1 ))
  drop=""
  [ $(( $(next_rand) % 2 )) -eq 0 ] && drop="--drop-unflushed $(next_rand)"
  RM=(); RC=()
  for spec in "${devs[@]}"; do
    n=${spec%%:*}; mb=${spec##*:}
    t="$RUN/$n.replay"; rm -f "$t"; truncate -s "${mb}M" "$t"
    log=$(cat "$RUN/$n.logdev")
    span=$("$BIN" replay --log "$log" --target "$t" --mark "ack-$k" --count-to "ack-$((k+1))")
    extra=$(( span > 0 ? $(next_rand) % (span + 1) : 0 ))
    "$BIN" replay --log "$log" --target "$t" --mark "ack-$k" --extra "$extra" --until "ack-$((k+1))" $drop 2>/dev/null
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
