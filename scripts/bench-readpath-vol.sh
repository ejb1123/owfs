#!/usr/bin/env bash
# Read path A/B without ublk: the in-process volbench (one segment volume,
# Session driven like the ublk front end, 5 in-process chunk servers on
# tmpfs images over TCP, 3+2). For each queue depth, every build runs back
# to back on a fresh cluster: fill (seq write), then reads. Client runtime
# 4 workers, like one owfs-ublk daemon.
#
#   scripts/remote.sh bench 'BUILDS="base=$HOME/dev/readpath-base-src/target/release/examples/volbench new=$PWD/target/release/examples/volbench" scripts/bench-readpath-vol.sh'
#
# Env: BUILDS ("label=volbench-binary ..."), QDS ("1 16 64"), SECS (6),
# VOL_MB (2048), CLIENT_THREADS (4), plus anything volbench reads.
set -euo pipefail
export LAYOUT=segments NODES=5 K=3 M=2
export VOL_MB=${VOL_MB:-2048} DRIVE_MB=${DRIVE_MB:-4096} SECS=${SECS:-6} CLIENT_THREADS=${CLIENT_THREADS:-4}
D=/dev/shm/owfs-readpath-vol
trap 'rm -rf $D' EXIT
for qd in ${QDS:-1 16 64}; do
  jobs=seqwrite,randread
  [ "$qd" = "${SEQ_AT:-64}" ] && jobs=seqwrite,seqread,randread,randread64k
  for b in ${BUILDS:?}; do
    label=${b%%=*}; bin=${b#*=}
    rm -rf $D && mkdir -p $D
    DIR=$D JOBS=$jobs QD_RAND=$qd "$bin" 2>/dev/null | grep -v "seq write" | sed "s/^segments /$label /"
  done
done
