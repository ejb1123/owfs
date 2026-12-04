#!/bin/bash
# Run on a PVE node: validate.sh's container snapshot sequence N times, then the
# "stopped snapshot after a rollback" sequence; prints PASS/FAIL per iteration.
S=${1:-owfs}; N=${2:-5}; id=9393
t=$(pveam list local | awk '/amd64/ && /debian/ {sub("local:vztmpl/","",$1); print $1; exit}')
R=/var/lib/lxc/$id/rootfs
c() { pct exec $id -- sh -c "$1"; }
q() { "$@" >/dev/null 2>&1; }
for i in $(seq $N); do
  q pct destroy $id --purge 1
  q pct create $id local:vztmpl/$t --rootfs $S:4 --hostname loop$id --memory 512 --unprivileged 1 || { echo "create failed"; exit 1; }
  since=$(date '+%F %T')
  q pct start $id; sleep 3
  c 'dd if=/dev/urandom of=/root/t bs=1M count=32 conv=fsync status=none; sync'
  c 'echo a > /root/m; sync'; q pct snapshot $id c1; c 'echo b > /root/m; sync'
  q pct stop $id; q pct rollback $id c1; q pct start $id; sleep 3
  r1=$(c 'cat /root/m 2>&1')
  q pct stop $id
  pct mount $id >/dev/null; echo s > $R/root/m; sync; pct unmount $id
  q pct snapshot $id c2
  pct mount $id >/dev/null; echo t > $R/root/m; sync; pct unmount $id
  q pct rollback $id c2
  pct mount $id >/dev/null; r2=$(cat $R/root/m 2>&1); pct unmount $id
  [ "$r1" = a ] && s1=PASS || s1=FAIL; [ "$r2" = s ] && s2=PASS || s2=FAIL
  echo "iter $i: running-snapshot rollback $s1 (got '$r1', want a); stopped-snapshot-after-rollback $s2 (got '$r2', want s)"
  if [ $s1 = FAIL ] || [ $s2 = FAIL ]; then
    echo "--- owfs-nbd since $since (WAL warnings counted, not shown)"
    journalctl -u owfs-nbd --since "$since" --no-pager -o short-precise | grep -c "write-ahead log append failed" | sed 's/^/WAL fallback warnings: /'
    journalctl -u owfs-nbd --since "$since" --no-pager -o short-precise | grep -v "write-ahead log append failed" | cut -c1-220 | tail -25
    echo "--- plugin/pct tasks"; ls -t /var/log/pve/tasks/*/*:$id:* 2>/dev/null | head -6 | while read f; do echo "# $(basename $f | cut -d: -f6)"; grep -v "^$" $f | tail -4; done
  fi
done
q pct destroy $id --purge 1; echo destroyed
