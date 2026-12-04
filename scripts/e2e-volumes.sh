#!/usr/bin/env bash
# End-to-end test of owfs block volumes + the Proxmox plugin (run inside the VM):
#   6 chunk servers, metadata journal on a raw device, owfs-nbd, then
#   - the Proxmox plugin (with stand-in PVE modules) driving real volumes,
#     and QEMU's tools opening the exact path it returns
#   - a kernel /dev/nbd0 with ext4 on it, remounted after reconnect
#   - /dev/ublkbN (owfs-ublk) with ext4: remap, NBD cross-check, snapshot device
#   - reads with 2 of 6 chunk servers dead
#
#   scripts/e2e-volumes.sh [META_DEVICE]   (default /dev/vdb; DESTROYS IT)
set -euo pipefail

# Every owfs process below inherits a random cluster token: all inter-process
# HTTP is authenticated, exactly as with /etc/owfs/token in production.
export OWFS_TOKEN=$(head -c 24 /dev/urandom | base64)

META_DEV=${1:-/dev/vdb}
BIN=${BIN:-$PWD/target/release}
W=/tmp/owfs-vol-e2e
SOCK=$W/nbd.sock
PIDS=()
NBD=/dev/nbd0

say()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mok\033[0m  %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; exit 1; }
check() { local what=$1; shift; if "$@"; then pass "$what"; else fail "$what"; fi; }
eq() { if [ "$2" = "$3" ]; then pass "$1"; else fail "$1: got [$2], want [$3]"; fi; }
wait_http() { curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null "$1"; }
ctl() { $BIN/owfsctl --meta http://127.0.0.1:7000 "$@"; }

UBLK() { sudo env OWFS_TOKEN="$OWFS_TOKEN" $BIN/owfs-ublk --meta http://127.0.0.1:7000 "$@"; }
cleanup() {
  sudo umount $W/mnt 2>/dev/null || true
  for d in ${UB:-} ${UBS:-}; do UBLK unmap $d >/dev/null 2>&1 || true; done
  sudo nbd-client -d $NBD >/dev/null 2>&1 || true
  for p in "${PIDS[@]}" ${META_PID:-} ${NBD_PID:-}; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup EXIT

start_meta() {
  CS=(); for i in 1 2 3 4 5 6; do CS+=(--chunkserver "http://127.0.0.1:720$i"); done
  $BIN/owfs-meta --listen 127.0.0.1:7000 --device "$META_DEV" "${CS[@]}" --layout 4+2 --chunk-size 64K $1 >>$W/meta.log 2>&1 &
  META_PID=$!
  wait_http http://127.0.0.1:7000/config
}
start_nbd() {
  $BIN/owfs-nbd --meta http://127.0.0.1:7000 --socket $SOCK >>$W/nbd.log 2>&1 &
  NBD_PID=$!
  for _ in $(seq 100); do [ -S $SOCK ] && return; sleep 0.1; done
  fail "owfs-nbd socket did not appear"
}

rm -rf $W && mkdir -p $W/mnt
say "start cluster: 6 chunk servers (4+2), metadata on $META_DEV, owfs-nbd"
for i in 1 2 3 4 5 6; do
  $BIN/owfs-chunkserver --listen 127.0.0.1:720$i --device $W/cs$i.img --create-size 1G --slot-size 64K >$W/cs$i.log 2>&1 &
  PIDS+=($!)
done
for i in 1 2 3 4 5 6; do wait_http http://127.0.0.1:720$i/health; done
start_meta --format
start_nbd
pass "cluster up: $(ctl status)"
eq "metadata API rejects requests without the cluster token" "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:7000/config)" 401
eq "chunk server rejects a wrong token" "$(curl -s -o /dev/null -w '%{http_code}' -H 'Authorization: Bearer nope' http://127.0.0.1:7201/inventory)" 401
eq "accepted with the token" "$(curl -s -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $OWFS_TOKEN" http://127.0.0.1:7000/config)" 200

say "Proxmox plugin (stand-in PVE modules) + QEMU tools"
export PATH="$BIN:$PATH"
sudo ln -sf "$BIN/owfsctl" /usr/bin/owfsctl   # the plugin calls /usr/bin/owfsctl
(cd proxmox && OWFS_META=http://127.0.0.1:7000 OWFS_NBD_SOCKET=$SOCK prove -I t/lib -I . t/plugin.t) \
  && pass "plugin test suite" || fail "plugin test suite"
sudo modprobe ublk_drv
(cd proxmox && OWFS_META=http://127.0.0.1:7000 OWFS_UBLK="sudo env OWFS_TOKEN=$OWFS_TOKEN $BIN/owfs-ublk" \
  prove -I t/lib -I . t/plugin-ublk.t) && pass "plugin ublk mode (owfs-attach ublk)" || fail "plugin ublk mode"

say "kernel block device: /dev/nbd0 + ext4"
ctl volume create vm-300-disk-0 --size 2G >/dev/null
sudo modprobe nbd
sudo nbd-client -unix $SOCK -N vm-300-disk-0 $NBD >/dev/null
eq "device size" "$(sudo blockdev --getsize64 $NBD)" 2147483648
sudo mkfs.ext4 -q -E nodiscard $NBD
sudo mount $NBD $W/mnt
sudo chown "$(id -u)" $W/mnt
head -c 64M /dev/urandom > $W/blob
cp $W/blob $W/mnt/blob
mkdir -p $W/mnt/etc && cp -r /etc/ssh $W/mnt/etc/ 2>/dev/null || true
SUM=$(md5sum < $W/blob)
sync
sudo fstrim -v $W/mnt >/dev/null && pass "fstrim (NBD TRIM) accepted"
sudo umount $W/mnt
sudo nbd-client -d $NBD >/dev/null
pass "ext4 written, unmounted, disconnected"

say "ublk block device: /dev/ublkbN + ext4"
sudo modprobe ublk_drv
ctl volume create vm-301-disk-0 --size 1G >/dev/null
UB=$(UBLK map vm-301-disk-0) || fail "owfs-ublk map"
pass "mapped vm-301-disk-0 at $UB"
eq "ublk device size" "$(sudo blockdev --getsize64 $UB)" 1073741824
sudo mkfs.ext4 -q $UB   # with discard: exercises DISCARD/WRITE_ZEROES
sudo mount $UB $W/mnt
sudo cp $W/blob $W/mnt/blob
sudo dd if=/dev/urandom of=$W/mnt/small bs=4k count=2000 oflag=direct status=none
sudo dd if=$W/mnt/small of=$W/small.copy bs=4k iflag=direct status=none
SMALL=$(md5sum < $W/small.copy)
sync
sudo fstrim $W/mnt && pass "fstrim (ublk DISCARD) accepted"
sudo umount $W/mnt
UBLK unmap $UB && pass "unmapped (written back, lease released)"
UB=$(UBLK map vm-301-disk-0) || fail "owfs-ublk remap"
check "fsck clean after remap" sudo fsck.ext4 -n -f $UB
sudo mount $UB $W/mnt
eq "64 MiB file intact through ublk" "$(md5sum < $W/mnt/blob)" "$SUM"
eq "4k direct writes intact" "$(sudo md5sum < $W/mnt/small)" "$SMALL"
sudo umount $W/mnt
UBLK unmap $UB; UB=
# Same volume through NBD: identical bytes.
sudo nbd-client -unix $SOCK -N vm-301-disk-0 $NBD >/dev/null
sudo mount -o ro $NBD $W/mnt
eq "same data seen through NBD" "$(md5sum < $W/mnt/blob)" "$SUM"
sudo umount $W/mnt
sudo nbd-client -d $NBD >/dev/null
# Snapshot as a read-only ublk device.
ctl volume snapshot create vm-301-disk-0 s1
UBS=$(UBLK map vm-301-disk-0@s1) || fail "map snapshot"
eq "snapshot device is read-only" "$(sudo blockdev --getro $UBS)" 1
sudo mount -o ro,noload $UBS $W/mnt
eq "snapshot contents" "$(md5sum < $W/mnt/blob)" "$SUM"
sudo umount $W/mnt
UBLK unmap $UBS; UBS=
pass "$(echo "ublk: map/unmap/remap, ext4, discard, snapshot device")"

# Write-through: no volatile cache, and a write is in the cluster when it
# completes. Write without any flush, then read it back through a second
# mapping opened afterwards (its own session: it sees only what is durable),
# while the writer is still mapped and holds its buffer.
for lay in segments stripes; do
  ctl volume create wt-$lay --size 256M --layout $lay >/dev/null
  UB=$(UBLK map wt-$lay --write-through) || fail "map --write-through ($lay)"
  eq "write-through device: no volatile cache ($lay)" \
     "$(cat /sys/block/$(basename $UB)/queue/write_cache)" "write through"
  sudo dd if=/dev/urandom of=$W/wt.bin bs=64k count=64 status=none
  sudo dd if=$W/wt.bin of=$UB bs=64k oflag=direct status=none   # no fsync, no FLUSH
  UBS=$(UBLK map wt-$lay) || fail "second mapping ($lay)"
  eq "write-through data durable before any flush ($lay)" \
     "$(sudo dd if=$UBS bs=64k count=64 iflag=direct status=none | md5sum)" "$(md5sum < $W/wt.bin)"
  UBLK unmap $UBS; UBS=
  UBLK unmap $UB; UB=
done
pass "ublk write-through: sysfs write_cache, durable without flush (segments, stripes)"

say "crash: kill -9 owfs-nbd and the metadata service, restart"
kill -9 $NBD_PID $META_PID; wait $NBD_PID $META_PID 2>/dev/null || true
start_meta ""
start_nbd
sudo nbd-client -unix $SOCK -N vm-300-disk-0 $NBD >/dev/null
check "fsck clean after restart" sudo fsck.ext4 -n -f $NBD
sudo mount $NBD $W/mnt
eq "64 MiB file intact" "$(md5sum < $W/mnt/blob)" "$SUM"

say "failure: kill 2 of 6 chunk servers"
sudo umount $W/mnt
sudo nbd-client -d $NBD >/dev/null
echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
kill -9 "${PIDS[1]}" "${PIDS[4]}"; wait "${PIDS[1]}" "${PIDS[4]}" 2>/dev/null || true
sudo nbd-client -unix $SOCK -N vm-300-disk-0 $NBD >/dev/null
sudo mount -o ro $NBD $W/mnt
eq "file reconstructed from parity" "$(md5sum < $W/mnt/blob)" "$SUM"

say "all volume end-to-end checks passed"
