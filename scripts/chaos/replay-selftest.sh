#!/usr/bin/env bash
# Self-test of owfs-chaos's dm-log-writes replayer against the kernel:
# random direct writes through a log-writes device, a mark in the middle;
# replaying the whole log must reproduce the device, and replaying to the
# mark must reproduce a copy taken at the mark. Needs root.
set -euo pipefail
BIN=${OWFS_CHAOS_BIN:-$(dirname "$0")/../../target/release/owfs-chaos}
RUN=/var/lib/owfs-chaos/selftest-$$; TAG=owfsct$$
mkdir -p "$RUN"; LOOPS=(); DM=
rmdm() { blockdev --flushbufs "/dev/mapper/$1" 2>/dev/null || true; udevadm settle; for _ in 1 2 3 4 5 6 7 8 9 10; do dmsetup remove "$1" 2>/dev/null && return 0; sleep 0.5; done; dmsetup remove "$1"; }
cleanup() { [ -n "$DM" ] && rmdm "$DM"; for l in "${LOOPS[@]}"; do losetup -d "$l"; done; [ -n "${BRD:-}" ] && { udevadm settle; rmmod brd; }; rm -rf "$RUN"; }
trap cleanup EXIT
truncate -s 64M "$RUN/base"
base=$(losetup -f --show --direct-io=on "$RUN/base"); LOOPS+=("$base")
# Log on a brd RAM disk (a loop-device log loses write data on this kernel).
if lsmod | grep -q '^brd '; then echo "brd already loaded by someone else" >&2; exit 1; fi
modprobe brd rd_nr=1 rd_size=$((512 << 10)); BRD=1
log=/dev/ram0
dd if=/dev/zero of="$log" bs=1M count=1 oflag=direct status=none
dmsetup create "$TAG" --table "0 $(blockdev --getsz "$base") log-writes $base $log"; DM=$TAG
dev=/dev/mapper/$TAG
w() { for i in $(seq 1 200); do dd if=/dev/urandom of="$dev" bs=4096 count=$((RANDOM % 8 + 1)) seek=$((RANDOM % 16000)) oflag=direct$1 conv=notrunc status=none; done; }
w ""; w ",sync"; sync
dmsetup message "$TAG" 0 mark mid
cp --sparse=always "$RUN/base" "$RUN/at-mid"   # base == device state at the mark (all writes completed)
w ""; blockdev --flushbufs "$dev"
rmdm "$TAG"; DM=
truncate -s 64M "$RUN/full" "$RUN/mid"
"$BIN" replay --log "$log" --target "$RUN/full"
"$BIN" replay --log "$log" --target "$RUN/mid" --mark mid
cmp "$RUN/full" "$RUN/base" && echo "full replay == device"
cmp "$RUN/mid" "$RUN/at-mid" && echo "replay to mark == device at mark"
