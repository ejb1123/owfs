#!/usr/bin/env bash
# Offline resize on a ublk storage: does a fresh mapping see the new size?
# Runs ON A PVE NODE (copied there by validate.sh / by hand):
#   resize-repro.sh [storage] [vmid] [write]
# With 'write', the guest-less VM's disk gets 64 MiB written (through the ublk
# device while the VM is stopped) before the resize.
set -uo pipefail
S=${1:-owfs-seg} ID=${2:-9290} WRITE=${3:-}
VOL=vm-$ID-disk-0
META=$(grep -o 'http[^ ]*' /etc/owfs/owfs.env | head -1)
info() { echo "--- $*"; owfsctl --meta "$META" --json volume info "$VOL"; echo; owfs-ublk list; }
x() { echo "\$ $*"; "$@"; }
qm destroy "$ID" --purge 1 >/dev/null 2>&1
x qm create "$ID" --name resize-repro --memory 256 --scsi0 "$S:1" >/dev/null
if [ "$WRITE" = write ]; then
  dev=$(owfs-ublk map "$VOL"); echo "mapped $dev to write"
  x dd if=/dev/urandom of="$dev" bs=1M count=64 oflag=direct status=none
  x owfs-ublk unmap "$dev"
fi
x qm start "$ID"; sleep 2; info "after first start"
x qm stop "$ID"; sleep 2; info "after stop"
x qm resize "$ID" scsi0 +1G
info "after offline resize, right before qm start"
x qm start "$ID"; sleep 2
d=$(readlink /dev/owfs/$VOL); echo "blockdev $d: $(blockdev --getsize64 "$d") (want $((2*1024*1024*1024)))"
sed -e 's/\x1b\[[0-9;]*m//g' /run/owfs/ublk-$VOL.log | grep 'device ready'
x qm stop "$ID"; sleep 1
x qm destroy "$ID" --purge 1
