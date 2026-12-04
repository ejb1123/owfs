#!/usr/bin/env bash
# Hand one NVMe drive from the kernel to SPDK (vfio-pci) and back.
#
#   scripts/spdk-drive.sh check  /dev/disk/by-id/nvme-<model>_<serial>   # read-only
#   scripts/spdk-drive.sh bind   /dev/disk/by-id/nvme-...  [HUGE_MB]     # -> vfio-pci
#   scripts/spdk-drive.sh unbind /dev/disk/by-id/nvme-...                # -> nvme
#   scripts/spdk-drive.sh status
#   scripts/spdk-drive.sh run    /dev/disk/by-id/nvme-... HUGE_MB -- CMD...  # bind, run, always unbind
#
# `run` is the way to benchmark: CMD sees the spdk: spec in $SPDK_DEV, and
# the drive goes back to nvme on every exit path (CMD failing or crashing,
# Ctrl-C, SIGTERM), so a broken bench never leaves it on vfio-pci.
#
# ONLY for a drive that was drained and removed from the cluster first
# (owfsctl node drain ID --wait --remove), with an explicit OK. The drive is
# selected by its /dev/disk/by-id name, never by index. `bind` refuses when:
# the name isn't a by-id nvme path, the model is a Micron (the boot RAID),
# any namespace of the controller is mounted, has holders (md/dm/LVM), is
# open by a process, or is named by a running owfs-chunkserver or a file in
# /etc/owfs, or the PCI device shares its IOMMU group with other devices.
#
# bind: records the drive (serial, BDF, driver, hugepages) in
# /var/lib/spdk/drives/<serial>, reserves HUGE_MB (default 1024) of 2 MiB
# hugepages on top of what's reserved, unbinds nvme, binds vfio-pci, and
# prints the spdk: spec. unbind: vfio-pci -> nvme, waits for the by-id link
# to come back, gives the hugepages back. Both are idempotent.
set -euo pipefail
STATE=/var/lib/spdk/drives
die() { echo "spdk-drive: $*" >&2; exit 1; }

resolve() { # by-id path -> globals NS CTRL BDF MODEL SERIAL
  local id=$1
  [[ $id == /dev/disk/by-id/nvme-* ]] || die "$id: give a /dev/disk/by-id/nvme-* path, never /dev/nvmeX"
  [[ $id == *-part* ]] && die "$id is a partition"
  [[ $id == */nvme-eui.* || $id == */nvme-nvme.* ]] && die "$id: use the model_serial by-id name"
  NAME=$(basename "$id")
  [ -e "$id" ] || return 1
  NS=$(basename "$(readlink -f "$id")")            # nvme3n1
  [[ $NS =~ ^nvme[0-9]+n[0-9]+$ ]] || die "$id resolves to $NS, not an NVMe namespace"
  CTRL=$(basename "$(readlink -f "/sys/block/$NS/device")")   # nvme3
  BDF=$(basename "$(readlink -f "/sys/class/nvme/$CTRL/device")")
  [[ $BDF =~ ^[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]$ ]] || die "$CTRL is not a PCIe controller ($BDF)"
  MODEL=$(tr -s ' ' <"/sys/class/nvme/$CTRL/model" | sed 's/ *$//')
  SERIAL=$(tr -d ' ' <"/sys/class/nvme/$CTRL/serial")
  return 0
}

safety() {
  [[ ${MODEL,,} == *micron* ]] && die "$NAME: Micron drives are the boot RAID: refusing"
  local ns n
  for ns in /sys/class/nvme/$CTRL/nvme*n*; do
    [ -e "$ns" ] || continue
    n=$(basename "$ns")
    [[ $n =~ ^nvme[0-9]+c?[0-9]*n[0-9]+$ ]] || continue
    for dev in /dev/$n /dev/$n*; do
      [ -b "$dev" ] || continue
      grep -q "^$dev " /proc/mounts && die "$dev is mounted"
      sudo fuser -s "$dev" 2>/dev/null && die "$dev is open by a process: $(sudo fuser "$dev" 2>&1)"
    done
    [ -n "$(ls -A "$ns/holders" 2>/dev/null)" ] && die "$n has holders (md/dm/LVM): $(ls "$ns/holders")"
    for p in "$ns"/"$n"p*; do [ -n "$(ls -A "$p/holders" 2>/dev/null)" ] && die "$(basename "$p") has holders"; done
    # A running chunk server or the cluster config naming this drive.
    if pgrep -af owfs-chunkserver | grep -qE "(/dev/$n\b|$SERIAL|$NAME)"; then
      die "a running owfs-chunkserver uses $n"
    fi
    if sudo grep -rqsE "(/dev/$n\b|$SERIAL|$NAME)" /etc/owfs 2>/dev/null; then
      die "/etc/owfs still names $n ($NAME): remove it from the cluster config first"
    fi
  done
  local grp; grp=$(readlink -f "/sys/bus/pci/devices/$BDF/iommu_group" 2>/dev/null) || die "no IOMMU group for $BDF (IOMMU off?)"
  local members; members=$(ls "$grp/devices")
  [ "$members" = "$BDF" ] || die "IOMMU group of $BDF also holds: $(echo "$members" | grep -v "$BDF" | tr '\n' ' ')"
}

driver_of() { basename "$(readlink -f "/sys/bus/pci/devices/$1/driver" 2>/dev/null)" 2>/dev/null || echo none; }
hp_file=/sys/kernel/mm/hugepages/hugepages-2048kB/nr_hugepages

spec() { echo "spdk:trtype=PCIe,traddr=$1"; }

cmd=${1:-}; id=${2:-}
case "$cmd" in
  check)
    resolve "$id" || die "$id doesn't exist (already bound to vfio-pci? see status)"
    safety
    echo "ok: $NAME = $NS ($CTRL, $BDF, $MODEL, serial $SERIAL, driver $(driver_of "$BDF")) can be bound"
    ;;
  bind)
    sudo mkdir -p "$STATE"
    if resolve "$id"; then
      safety
    else
      # Already bound? Find it in the state dir.
      f=$(sudo grep -ls "^NAME=$(basename "$id")$" "$STATE"/* 2>/dev/null | head -1) || true
      [ -n "$f" ] || die "$id doesn't exist"
      # shellcheck disable=SC1090
      . <(sudo cat "$f"); [ "$(driver_of "$BDF")" = vfio-pci ] && { spec "$BDF"; exit 0; }
      die "$id missing and $BDF is on $(driver_of "$BDF")"
    fi
    huge=${3:-1024}
    prev=$(cat $hp_file)
    printf 'NAME=%s\nSERIAL=%s\nBDF=%s\nMODEL=%q\nDRIVER=%s\nHUGE_PREV=%s\nHUGE_ADD=%s\n' \
      "$NAME" "$SERIAL" "$BDF" "$MODEL" "$(driver_of "$BDF")" "$prev" "$((huge / 2))" | sudo tee "$STATE/$SERIAL" >/dev/null
    echo $((prev + huge / 2)) | sudo tee $hp_file >/dev/null
    got=$(cat $hp_file); [ "$got" -ge $((prev + huge / 2)) ] || echo "warning: only $got hugepages (wanted $((prev + huge / 2)))" >&2
    sudo modprobe vfio-pci
    [ "$(driver_of "$BDF")" = none ] || echo "$BDF" | sudo tee "/sys/bus/pci/devices/$BDF/driver/unbind" >/dev/null
    echo vfio-pci | sudo tee "/sys/bus/pci/devices/$BDF/driver_override" >/dev/null
    echo "$BDF" | sudo tee /sys/bus/pci/drivers_probe >/dev/null
    [ "$(driver_of "$BDF")" = vfio-pci ] || die "$BDF didn't bind to vfio-pci (driver: $(driver_of "$BDF")); run unbind to restore"
    group=$(basename "$(readlink -f "/sys/bus/pci/devices/$BDF/iommu_group")")
    sudo chown "$(id -u)" "/dev/vfio/$group" 2>/dev/null || true
    echo "bound $NAME ($BDF) to vfio-pci; hugepages $prev -> $(cat $hp_file)" >&2
    spec "$BDF"
    ;;
  unbind)
    name=$(basename "$id")
    f=$(sudo grep -ls "^NAME=$name$" "$STATE"/* 2>/dev/null | head -1) || true
    [ -n "$f" ] || { resolve "$id" && { echo "$name is on the kernel driver already"; exit 0; }; die "no record of $name"; }
    # shellcheck disable=SC1090
    . <(sudo cat "$f")
    if [ "$(driver_of "$BDF")" = vfio-pci ]; then
      echo "$BDF" | sudo tee /sys/bus/pci/drivers/vfio-pci/unbind >/dev/null
    fi
    echo | sudo tee "/sys/bus/pci/devices/$BDF/driver_override" >/dev/null
    echo "$BDF" | sudo tee /sys/bus/pci/drivers_probe >/dev/null
    for _ in $(seq 100); do [ -e "/dev/disk/by-id/$name" ] && break; sleep 0.1; done
    [ -e "/dev/disk/by-id/$name" ] || die "$BDF is on $(driver_of "$BDF") but /dev/disk/by-id/$name didn't come back"
    cur=$(cat $hp_file)
    echo $((cur > HUGE_ADD ? cur - HUGE_ADD : 0)) | sudo tee $hp_file >/dev/null
    sudo rm -f "$f"
    echo "$name back on $(driver_of "$BDF") as $(readlink -f "/dev/disk/by-id/$name"); hugepages $cur -> $(cat $hp_file)"
    ;;
  status)
    for f in "$STATE"/*; do
      [ -e "$f" ] || { echo "no drives handed to SPDK"; break; }
      # shellcheck disable=SC1090
      (. <(sudo cat "$f"); echo "$NAME $BDF driver=$(driver_of "$BDF") hugepages_added=$HUGE_ADD")
    done
    echo "hugepages: $(cat $hp_file) x 2 MiB reserved, $(grep HugePages_Free /proc/meminfo | awk '{print $2}') free"
    ;;
  run)
    huge=${3:-1024}
    [ "${4:-}" = -- ] || die "usage: run BY-ID HUGE_MB -- CMD..."
    shift 4; [ $# -gt 0 ] || die "run: no command"
    # Unbind whenever bind got as far as recording the drive (even if it
    # died after that); nothing to undo otherwise.
    restore() {
      rc=$?; trap - EXIT INT TERM
      sudo grep -qs "^NAME=$(basename "$id")$" "$STATE"/* || exit "$rc"
      "$0" unbind "$id" || echo "spdk-drive: UNBIND FAILED for $id: fix by hand" >&2
      exit "$rc"
    }
    trap restore EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    SPDK_DEV=$("$0" bind "$id" "$huge"); export SPDK_DEV
    "$@"
    ;;
  *) sed -n '2,8p' "$0"; exit 2 ;;
esac
