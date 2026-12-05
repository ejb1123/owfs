#!/usr/bin/env bash
# Run one owfs-volume test N times under CPU pressure (as
# scripts/chaos/loop-test.sh does for owfs-chaos): the test and the hogs
# share a few pinned cores, so the load hits the test without spreading
# over the shared server. Failing runs' output stays in target/stripes-loop/.
#
#   scripts/stripes/loop-test.sh <test-file> <test-name> [runs=50] [cores=0-3] [hogs=4]
set -uo pipefail
file=$1 name=$2 runs=${3:-50} cores=${4:-0-3} hogs=${5:-4}
source ~/.cargo/env
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
bin=$(cargo test -p owfs-volume --test "$file" --no-run --message-format=json 2>/dev/null | grep "\"kind\":\[\"test\"\]" | sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -1)
[ -x "$bin" ] || { echo "no bin"; exit 1; }
out=target/stripes-loop; rm -rf $out; mkdir -p $out
pids=(); for _ in $(seq $hogs); do taskset -c $cores sh -c 'while :; do :; done' & pids+=($!); done
trap 'kill ${pids[@]} 2>/dev/null' EXIT
fail=0
for i in $(seq $runs); do
  log=$out/$name.$i.log
  if RUST_LOG=${RUST_LOG:-warn} taskset -c $cores timeout 300 "$bin" --exact "$name" --nocapture >$log 2>&1; then rm -f $log; else fail=$((fail+1)); echo "run $i FAILED"; grep -a panicked -A2 $log | head -4; fi
done
echo "$name: $fail of $runs failed (cores $cores, $hogs hogs)"
[ "$fail" -eq 0 ]
