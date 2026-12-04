#!/bin/bash
# Run on a PVE node with owfs-nbd running: the container snapshot/rollback bug
# without Proxmox: owfsctl volume ops + nbd-client against owfs-nbd only.
# usage: nbd-rollback-repro.sh [restart|live]
#   restart: restart owfs-nbd before each map
#   live: like a running container: c1 is taken while mapped, after 32 MiB of writes,
#         and b is written on that same map before the unmap + rollback
set -u
META=$(grep ^OWFS_META= /etc/owfs/owfs.env | cut -d= -f2-)
V=repro-rb-$$; DEV=/dev/nbd15; SOCK=/run/owfs/nbd.sock; MODE=${1:-}; RESTART=; [ "$MODE" = restart ] && RESTART=1
ctl() { owfsctl --meta "$META" "$@"; }
map() {
  if [ -n "$RESTART" ]; then systemctl restart owfs-nbd; for i in $(seq 40); do [ -S $SOCK ] && break; sleep 0.25; done; fi
  for i in $(seq 40); do  # the socket can exist before owfs-nbd has its metadata session
    nbd-client -unix $SOCK -N $V $DEV >/dev/null 2>&1 && [ "$(cat /sys/block/${DEV#/dev/}/size)" != 0 ] && return 0
    nbd-client -d $DEV >/dev/null 2>&1; sleep 0.5
  done
  echo "map of $V failed" >&2; ctl volume delete $V >/dev/null 2>&1; exit 1
}
unmap() { nbd-client -d $DEV >/dev/null; for i in $(seq 40); do [ -e /sys/block/${DEV#/dev/}/pid ] || return 0; sleep 0.25; done; }
put() { map; printf '%-4096s' "$1" | dd of=$DEV bs=4096 count=1 oflag=direct conv=fsync status=none || echo "write $1 failed" >&2; unmap; }
get() { map; dd if=$DEV bs=4096 count=1 iflag=direct status=none | tr -d ' \0'; unmap; }
modprobe nbd
ctl volume create $V --size $((256<<20)) >/dev/null || exit 1
ctl volume info $V | head -5
if [ "$MODE" = live ]; then
  map
  dd if=/dev/urandom of=$DEV bs=1M seek=8 count=32 oflag=direct conv=fsync status=none
  printf '%-4096s' a | dd of=$DEV bs=4096 count=1 oflag=direct conv=fsync status=none
  ctl volume snapshot create $V c1 >/dev/null          # snapshot while mapped
  dd if=/dev/urandom of=$DEV bs=1M seek=8 count=32 oflag=direct status=none
  printf '%-4096s' b | dd of=$DEV bs=4096 count=1 oflag=direct conv=fsync status=none
  unmap
else
  put a; ctl volume snapshot create $V c1 >/dev/null
  put b
fi
ctl volume snapshot rollback $V c1 >/dev/null
echo "after rollback c1 (want a): $(get)"
put s; echo "after write s, re-map (want s): $(get)"
ctl volume snapshot create $V c2 >/dev/null
put t; ctl volume snapshot rollback $V c2 >/dev/null
echo "after rollback c2 (want s): $(get)"
echo "-- snapshots"; ctl volume snapshot list $V
ctl volume delete $V >/dev/null 2>&1 || { ctl volume snapshot delete $V c1; ctl volume snapshot delete $V c2; ctl volume delete $V; }
echo "deleted $V"
