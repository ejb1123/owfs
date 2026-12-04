#!/bin/bash
# Run on a PVE node: container snapshot/rollback on an owfs storage, step by step.
# usage: ct-snap-repro.sh [storage] [ctid]
S=${1:-owfs}; id=${2:-9391}
t=$(pveam list local | awk '/amd64/ && /debian/ {sub("local:vztmpl/","",$1); print $1; exit}')
v() { echo "== $*"; }
c() { pct exec $id -- sh -c "$1"; }
pct destroy $id --purge 1 >/dev/null 2>&1
v create on $S; pct create $id local:vztmpl/$t --rootfs $S:4 --hostname repro$id --memory 512 --unprivileged 1 >/dev/null || exit 1
pct config $id | grep rootfs
pct start $id; sleep 3
v "1: write a, sync, stop, start, read (no snapshot)"
c 'echo a > /root/m; sync'; pct stop $id; pct start $id; sleep 2; echo "m=$(c 'cat /root/m 2>&1')"
v "2: write a2, sync, snapshot c1 (running), write b, sync"
c 'echo a2 > /root/m; sync'; pct snapshot $id c1 >/dev/null; c 'echo b > /root/m; sync'
v "   attached device while running"; ls /sys/block | grep -E '^nbd[0-9]+$' | while read d; do [ "$(cat /sys/block/$d/size)" != 0 ] && echo "/dev/$d size=$(cat /sys/block/$d/size)"; done
v "3: stop, read the volume directly before rollback"
pct stop $id
pct mount $id >/dev/null && echo "on disk before rollback: m=$(cat /var/lib/lxc/$id/rootfs/root/m 2>&1)"; pct unmount $id
v "4: rollback c1, start, read (want a2)"
pct rollback $id c1 >/dev/null; pct start $id; sleep 2; echo "m=$(c 'cat /root/m 2>&1')"
v "5: snapshot while stopped: stop, write via mount, snapshot c2, change, rollback c2"
pct stop $id; pct mount $id >/dev/null; echo s > /var/lib/lxc/$id/rootfs/root/m; sync; pct unmount $id
pct snapshot $id c2 >/dev/null; pct mount $id >/dev/null; echo t > /var/lib/lxc/$id/rootfs/root/m; sync; pct unmount $id
pct rollback $id c2 >/dev/null; pct mount $id >/dev/null; echo "after rollback c2 (want s): m=$(cat /var/lib/lxc/$id/rootfs/root/m 2>&1)"; pct unmount $id
v volume info; pvesm list $S --vmid $id
journalctl -u owfs-nbd --since "-5min" --no-pager | tail -15
pct destroy $id --purge 1 >/dev/null 2>&1; echo destroyed
