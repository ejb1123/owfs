#!/usr/bin/env bash
# Where the CPU goes: N segment volumes (one ublk device each) driven by fio
# while pidstat samples every process; prints CPU-seconds per GiB moved,
# storage side and client side apart. Run it alone:
#   scripts/remote.sh bench 'sudo scripts/bench-cpu.sh [N] [layout]'
# Clients elsewhere (another host, the offbox VM, pinned CPUs): see
# scripts/bench-clients.sh, e.g.
#   scripts/remote.sh bench 'sudo scripts/offbox-vm.sh up && sudo CLIENT_HOST=offbox-vm scripts/bench-cpu.sh 8; sudo scripts/offbox-vm.sh down'
# SIZE (default 6G) per volume, RUNTIME (default 15) for random jobs, JOBS
# (default "seqwrite seqread randwrite"; also randread). CLIENT_DRIVER=nbd: kernel NBD
# instead of ublk.
set -euo pipefail
N=${1:-8}
LAYOUT=${2:-segments}
SIZE=${SIZE:-6G}
RUNTIME=${RUNTIME:-15}
export LC_ALL=C.UTF-8
P=${VOL_PREFIX:-cpu}   # volume names: $P1..$PN
source "$(dirname "$0")/bench-clients.sh"
W=$(mktemp -d /tmp/bench-cpu.XXXX)
DEVS=()
cleanup() {
  for d in "${DEVS[@]}"; do client_unmap "$d"; done
  clients_done
  for i in $(seq "$N"); do owfsctl volume delete "$P$i" >/dev/null 2>&1 || true; done
  rm -rf "$W"
}
trap cleanup EXIT
# Leftovers of an interrupted run (same names; the EXIT trap would delete them anyway).
for i in $(seq "$N"); do
  owfsctl volume delete "$P$i" >/dev/null 2>&1 && echo "removed stale volume $P$i from an earlier run"
done
clients_init
for i in $(seq "$N"); do
  owfsctl volume create "$P$i" --size 8G --layout "$LAYOUT" >/dev/null
  DEVS+=("$(client_map "$P$i")")
done
spec=()
for d in "${DEVS[@]}"; do spec+=(--name="$(basename "$d")" --filename="$d"); done

measure() {  # $1 label, rest: fio args
  local label=$1; shift
  cpu_start "$W"
  client_fio "$W/fio.json" "$@" "${spec[@]}"
  cpu_stop "$W"
  cpu_report "$label" "$W"
}
echo "$N volumes ($LAYOUT):"
for job in ${JOBS:-seqwrite seqread randwrite}; do
  case $job in
    seqwrite) measure "seq write 1M qd32" --rw=write --bs=1M --iodepth=32 --size="$SIZE" ;;
    seqread) measure "seq read 1M qd32" --rw=read --bs=1M --iodepth=32 --size="$SIZE" ;;
    randwrite) measure "rand write 4k qd64" --rw=randwrite --bs=4k --iodepth=64 --size="$SIZE" --time_based --runtime="$RUNTIME" ;;
    randread) measure "rand read 4k qd64" --rw=randread --bs=4k --iodepth=64 --size="$SIZE" --time_based --runtime="$RUNTIME" ;;
    *) echo "unknown job $job" >&2; exit 2 ;;
  esac
done
