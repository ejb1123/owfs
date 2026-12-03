#!/usr/bin/env bash
# End-to-end test of a whole owfs cluster on one Linux box (run inside the VM):
#   6 chunk servers (image files), metadata journal on a raw device,
#   FUSE mount, then ordinary Unix tools against it, plus crash/failure cases.
#
#   scripts/e2e-fuse.sh [META_DEVICE]   (default /dev/vdb; DESTROYS IT)
set -euo pipefail

# Every owfs process below inherits a random cluster token: all inter-process
# HTTP is authenticated, exactly as with /etc/owfs/token in production.
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)

META_DEV=${1:-/dev/vdb}
BIN=${BIN:-./target/release}
W=/tmp/owfs-e2e
MNT=$W/mnt
PIDS=()

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mok\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; exit 1; }
check() { local what=$1; shift; if "$@"; then pass "$what"; else fail "$what"; fi; }
eq() { if [ "$2" = "$3" ]; then pass "$1"; else fail "$1: got [$2], want [$3]"; fi; }
wait_http() { curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }

cleanup() {
  fusermount3 -u "$MNT" 2>/dev/null || true
  for p in "${PIDS[@]}" ${META_PID:-} ${FUSE_PID:-}; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT

start_meta() {   # $1 = extra flags
  CS=(); for i in 1 2 3 4 5 6; do CS+=(--chunkserver "http://127.0.0.1:710$i"); done
  $BIN/owfs-meta --listen 127.0.0.1:7000 --device "$META_DEV" "${CS[@]}" --layout 4+2 --chunk-size 64K $1 \
    >>$W/meta.log 2>&1 &
  META_PID=$!
  wait_http http://127.0.0.1:7000/config
}
mount_fs() {
  $BIN/owfs-fuse --meta http://127.0.0.1:7000 "$MNT" >>$W/fuse.log 2>&1 &
  FUSE_PID=$!
  for _ in $(seq 100); do mountpoint -q "$MNT" && return; sleep 0.1; done
  fail "mount did not appear"
}
umount_fs() { fusermount3 -u "$MNT"; wait "$FUSE_PID" 2>/dev/null || true; }

rm -rf $W && mkdir -p $MNT

say "start cluster: 6 chunk servers (4+2), metadata journal on $META_DEV"
for i in 1 2 3 4 5 6; do
  $BIN/owfs-chunkserver --listen 127.0.0.1:710$i --device $W/cs$i.img --create-size 512M --slot-size 64K \
    >$W/cs$i.log 2>&1 &
  PIDS+=($!)
done
for i in 1 2 3 4 5 6; do wait_http http://127.0.0.1:710$i/health; done
start_meta --format
mount_fs
pass "mounted at $MNT (chunk servers using $(grep -o 'io_uring\|threads' $W/cs1.log | head -1))"

say "basic POSIX"
head -c 20M /dev/urandom > $W/big.bin
mkdir -p $MNT/data/nested
cp $W/big.bin $MNT/data/big.bin
check "20 MiB copy is byte-identical" cmp -s $W/big.bin $MNT/data/big.bin
check "size reported correctly" test "$(stat -c %s $MNT/data/big.bin)" = 20971520
echo "hello" > $MNT/data/nested/a.txt; echo "world" >> $MNT/data/nested/a.txt
check "append" test "$(cat $MNT/data/nested/a.txt)" = $'hello\nworld'
mv $MNT/data/nested/a.txt $MNT/data/b.txt
check "rename" test -f $MNT/data/b.txt -a ! -e $MNT/data/nested/a.txt
eq "readdir" "$(ls $MNT/data | tr '\n' ' ')" "b.txt big.bin nested "
check "rmdir non-empty refused" bash -c "! rmdir $MNT/data 2>/dev/null"
dd if=/dev/urandom of=$MNT/data/sparse bs=4k count=1 seek=1000 status=none
check "sparse file: hole reads as zeros" test "$(head -c 4096 $MNT/data/sparse | tr -d '\0' | wc -c)" = 0
truncate -s 100000 $MNT/data/big.bin
check "truncate shrink" cmp -s <(head -c 100000 $W/big.bin) $MNT/data/big.bin
truncate -s 200000 $MNT/data/big.bin
check "truncate extend reads zeros" test "$(tail -c 100000 $MNT/data/big.bin | tr -d '\0' | wc -c)" = 0
cp $W/big.bin $MNT/data/big.bin
chmod 600 $MNT/data/b.txt
check "chmod" test "$(stat -c %a $MNT/data/b.txt)" = 600
(cd $MNT/data && for i in $(seq 1 200); do echo $i > f$i; done)
eq "200 small files" "$(ls $MNT/data | wc -l)" 204
rm $MNT/data/f*
eq "rm" "$(ls $MNT/data | tr '\n' ' ')" "b.txt big.bin nested sparse "

say "persistence: unmount + remount"
SUM=$(md5sum < $W/big.bin)
umount_fs; mount_fs
check "data survives remount" test "$(md5sum < $MNT/data/big.bin)" = "$SUM"

say "crash: kill -9 the metadata service, restart from journal on $META_DEV"
umount_fs
kill -9 $META_PID; wait $META_PID 2>/dev/null || true
start_meta ""
mount_fs
eq "namespace replayed" "$(ls $MNT/data | tr '\n' ' ')" "b.txt big.bin nested sparse "
check "file data intact after metadata crash" test "$(md5sum < $MNT/data/big.bin)" = "$SUM"

say "failure: kill 2 of 6 chunk servers (4+2 tolerates 2)"
kill -9 "${PIDS[0]}" "${PIDS[3]}"; wait "${PIDS[0]}" "${PIDS[3]}" 2>/dev/null || true
check "reads reconstruct from parity" test "$(md5sum < $MNT/data/big.bin)" = "$SUM"
check "write refused without full protection (quorum=all)" bash -c "! cp $W/big.bin $MNT/data/new.bin 2>/dev/null"

say "all end-to-end checks passed"
