#!/usr/bin/env bash
# qd-1 latency of a volume session against the running (shared) cluster,
# no block device in front (examples/latbench.rs), RDMA and TCP, with the
# per-stage breakdown of the client and every chunk server (owfs_core::lat:
# all owfs processes on the host record while /run/owfs/latency/enable
# exists). Needs a release build of the example first. Run it alone:
#   scripts/remote.sh cargo build --release -p owfs-volume --example latbench
#   scripts/remote.sh bench 'sudo scripts/bench-latency-session.sh'
# Env: TRANSPORTS ("rdma tcp"), LAT (1; empty = no breakdown), and
# latbench's LAYOUTS, JOBS, SECS, REGION_MB.
# The breakdown needs chunk servers built with owfs_core::lat (deploy this
# tree first); older ones just don't show up in it.
set -euo pipefail
BIN=${BIN:-$PWD/target/release/examples/latbench}
LATDIR=/run/owfs/latency
export LC_ALL=C.UTF-8 LAT=${LAT-1} LAT_REPORT=${LAT_REPORT:-$PWD/scripts/lat-report.py}
[ -n "$LAT" ] && { mkdir -p $LATDIR; touch $LATDIR/enable; }
trap 'rm -f $LATDIR/enable' EXIT
echo "deployed: $(cat /var/lib/owfs-deployed 2>/dev/null || echo unknown)"
for t in ${TRANSPORTS:-rdma tcp}; do
  rdma=on; [ "$t" = tcp ] && rdma=off
  echo "#### transport $t"
  OWFS_RDMA=$rdma NAME=latency-sess-$t "$BIN"
done
