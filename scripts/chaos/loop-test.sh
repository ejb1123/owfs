#!/usr/bin/env bash
# Run one owfs-chaos test N times under CPU pressure, to shake out timing
# flakes. The test and the CPU hogs share a few pinned cores, so the load
# hits the test without spreading over a shared server.
#
#   scripts/chaos/loop-test.sh <test-file> <test-name> [runs=20] [cores=0-3] [hogs=4]
#
# Ignored tests run too (reproducing a known bug). Failing runs' output is kept in target/chaos-loop/<test-name>.<run>.log.
set -euo pipefail
file=$1 name=$2 runs=${3:-20} cores=${4:-0-3} hogs=${5:-4}
cd "$(dirname "$0")/../.."
out=target/chaos-loop
mkdir -p "$out"

# The test target's artifact only: the crate's own binary is listed too.
bin=$(cargo test -p owfs-chaos --test "$file" --no-run --message-format=json 2>/dev/null |
  grep '"test":true' | grep "\"name\":\"$file\"" |
  sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -1)
[ -x "$bin" ] || { echo "no test binary for $file" >&2; exit 1; }

pids=()
cleanup() { for p in "${pids[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT INT TERM HUP
for _ in $(seq "$hogs"); do
  taskset -c "$cores" sh -c 'while :; do :; done' &
  pids+=($!)
done

fail=0
for i in $(seq "$runs"); do
  log="$out/$name.$i.log"
  if taskset -c "$cores" "$bin" --exact "$name" --include-ignored --nocapture >"$log" 2>&1; then
    echo "run $i: ok"
    rm -f "$log"
  else
    fail=$((fail + 1))
    echo "run $i: FAILED ($log)"
    grep -E "panicked|^(Stripes|Segments)" "$log" | sed 's/\x1b\[[0-9;]*m//g' | cut -c1-300 || true
  fi
done
echo "$name: $fail of $runs failed (cores $cores, $hogs hogs)"
[ "$fail" -eq 0 ]
