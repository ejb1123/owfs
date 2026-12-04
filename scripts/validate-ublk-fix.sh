#!/usr/bin/env bash
# Validation of the ublk unmap fix, meant to run DETACHED on the server so a
# lost ssh session can't kill it halfway through its ublk steps:
#   ssh host 'cd dev/open-weka-rdma && setsid nohup scripts/validate-ublk-fix.sh >/tmp/rdma-validate.log 2>&1 &'
# Takes the dev lock exclusively itself (bounded wait), runs e2e volumes,
# then the unmap-under-load stress test; each step under a hard timeout; stops
# at the first D-state thread or leftover device. Result: last lines of the log.
set -uo pipefail
cd "$(dirname "$0")/.."
source ~/.cargo/env
export LC_ALL=C.UTF-8
dstate() { ps -eLo stat=,pid=,tid=,comm=,wchan:32= | awk '$1 ~ /^D/'; }
check() {  # $1 step name
  local d; sleep 5; d=$(dstate)
  if [ -n "$d" ]; then echo "STOP after $1: D-state threads:"; echo "$d"; exit 2; fi
  echo "after $1: no D-state threads; ublk devices: $(ls /dev/ublkb* 2>/dev/null | tr '\n' ' ')"
}
echo "$(date -u +%T) waiting for the dev lock (exclusive, max ${LOCK_WAIT:-14400} s)"
exec 9>/tmp/owfs-dev.lock
# Register an exclusive intent like server-lock.sh does, so new shared runs
# queue behind us instead of starving the exclusive request.
want=/tmp/owfs-dev.excl
mkdir -p $want 2>/dev/null; : > $want/$$
trap 'rm -f $want/$$' EXIT
flock -w "${LOCK_WAIT:-14400}" -x 9 || { echo "lock wait timed out: nothing run"; exit 1; }
rm -f $want/$$
run() { ( exec 9>&-; "$@" ); }
echo "$(date -u +%T) lock taken"
run cargo build --release -q || { echo "build failed"; exit 1; }
img=/tmp/owfs-e2e-meta-$$.img
truncate -s 256M $img
echo "$(date -u +%T) e2e volumes"
run timeout 1500 scripts/e2e-volumes.sh $img; rc=$?
rm -f $img
echo "$(date -u +%T) e2e volumes exit $rc"
check "e2e volumes"
[ $rc = 0 ] || { echo "e2e failed: not running the stress test"; exit 1; }
echo "$(date -u +%T) stress-ublk-unmap 8 devices x 20 rounds"
run sudo timeout 1500 scripts/stress-ublk-unmap.sh 8 20; rc=$?
echo "$(date -u +%T) stress exit $rc"
check "stress"
[ $rc = 0 ] && echo "VALIDATION PASSED" || echo "VALIDATION FAILED (stress exit $rc)"
