#!/bin/bash
# Run on a PVE node: is data written through a mapped owfs volume (pct mount) and
# flushed there visible after unmap, to a re-map and to a snapshot, with/without a delay?
S=${1:-owfs}; id=${2:-9392}
t=$(pveam list local | awk '/amd64/ && /debian/ {sub("local:vztmpl/","",$1); print $1; exit}')
R=/var/lib/lxc/$id/rootfs
put() { pct mount $id >/dev/null && echo "$1" > $R/root/m && sync && pct unmount $id; }
get() { pct mount $id >/dev/null && cat $R/root/m 2>&1; pct unmount $id; }
pct destroy $id --purge 1 >/dev/null 2>&1
pct create $id local:vztmpl/$t --rootfs $S:4 --hostname repro$id --memory 512 --unprivileged 1 >/dev/null || exit 1
echo "A: put x; get (re-map, no snapshot)      -> $(put x; get)"
echo "B: put y; get after 10 s                 -> $(put y; sleep 10; get)"
put z1; pct snapshot $id s1 >/dev/null; put z2; pct rollback $id s1 >/dev/null
echo "C: put z1; snapshot at once; put z2; rollback -> $(get) (want z1)"
put w1; sleep 10; pct snapshot $id s2 >/dev/null; put w2; pct rollback $id s2 >/dev/null
echo "D: put w1; 10 s; snapshot; put w2; rollback -> $(get) (want w1)"
put v1; pct snapshot $id s3 >/dev/null; sleep 10; put v2; pct rollback $id s3 >/dev/null
echo "E: put v1; snapshot at once; 10 s; put v2; rollback -> $(get) (want v1)"
journalctl -u owfs-nbd --since "-3min" --no-pager | grep -vc "write-ahead log append failed" | sed 's/^/other owfs-nbd log lines: /'
journalctl -u owfs-nbd --since "-3min" --no-pager | grep -v "write-ahead log append failed\|export opened\|export closed" | tail -5
pct destroy $id --purge 1 >/dev/null 2>&1; echo destroyed
