#!/usr/bin/env bash
# Two-node cluster with one node down: show what breaks and the workaround.
# Shuts pve2 down, checks that pve1 loses quorum (/etc/pve read-only, so no
# VM can be created or started), runs `pvecm expected 1` on pve1, then checks
# that a VM with a disk on each owfs storage can be created, started, stopped
# and destroyed. Starts pve2 again and waits until the cluster has 2 votes.
#   sudo scripts/pvelab/one-node.sh
# Uses VM id 9395. Holds the deploy lock (shared) like validate.sh.
set -euo pipefail
export LC_ALL=C.UTF-8
cd "$(dirname "$0")"
source ./lab.env
[ "$(id -u)" = 0 ] || { echo "run as root (sudo)" >&2; exit 1; }
exec 7</tmp/owfs-deploy.lock; flock -s 7
VM=9395
fail=0
check() { local what=$1; shift; if "$@"; then log "PASS $what"; else log "FAIL $what"; fail=1; fi; }
quorate() { nssh pve1 pvecm status 2>/dev/null | grep -q '^Quorate:.*Yes'; }
votes() { nssh pve1 pvecm status 2>/dev/null | awk '/^Expected votes:/ {print $3}'; }
mkvm() {  # create + start + stop + destroy a VM with a 1 GiB disk on each owfs storage
  nssh pve1 "set -e; qm create $VM --name onenode --memory 256 --scsi0 owfs:1 --scsi1 owfs-seg:1 >/dev/null
    qm start $VM; sleep 3; qm status $VM | grep -q running; qm stop $VM; qm destroy $VM --purge >/dev/null"
}
not() { ! "$@" >/dev/null 2>&1; }
leaked() { nssh pve1 'pvesm list owfs; pvesm list owfs-seg' | grep -q "vm-$VM-"; }
two_votes() { [ "$(votes)" = 2 ] && quorate; }
pve2_storages() {
  for _ in $(seq 60); do
    [ "$(nssh pve2 pvesm status 2>/dev/null | awk '$1 ~ /^owfs(-seg)?$/ && $3 == "active"' | wc -l)" = 2 ] && return 0
    sleep 2
  done
  return 1
}
cleanup() {
  nssh pve1 "qm stop $VM >/dev/null 2>&1; qm destroy $VM --purge >/dev/null 2>&1" || true
  virsh domstate pve2 2>/dev/null | grep -q running || virsh start pve2 >/dev/null
}
trap cleanup EXIT

check "both nodes up, quorate" quorate
log "shutting pve2 down"
virsh shutdown pve2 >/dev/null
for _ in $(seq 120); do virsh domstate pve2 | grep -q 'shut off' && break; sleep 1; done
virsh domstate pve2 | grep -q 'shut off' || { log "pve2 didn't shut down in 120 s; destroying it"; virsh destroy pve2 >/dev/null; }
for _ in $(seq 30); do quorate || break; sleep 1; done
check "pve1 alone is not quorate" not quorate
check "pve1 alone: qm create refused (/etc/pve read-only)" not nssh pve1 qm create $VM --memory 256
log "pvecm expected 1 on pve1"
nssh pve1 pvecm expected 1
check "pve1 quorate after expected 1" quorate
check "pve1 alone: VM with disks on owfs and owfs-seg created, started, destroyed" mkvm
check "no leaks after destroy" not leaked
log "starting pve2"
virsh start pve2 >/dev/null
for _ in $(seq 300); do [ "$(votes)" = 2 ] && quorate && break; sleep 2; done
check "pve2 back, expected votes 2, quorate" two_votes
check "pve2 sees both storages active" pve2_storages
exit $fail
