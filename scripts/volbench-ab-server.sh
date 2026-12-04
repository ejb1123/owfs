#!/usr/bin/env bash
# volbench A/B on the dev server: BASE commit vs HEAD, built separately,
# then run back to back (alternating) in ONE exclusive-lock session, so
# drift between runs can't masquerade as a change.
#   scripts/volbench-ab-server.sh <base-commit>     (same env as volbench-server.sh)
set -euo pipefail
cd "$(dirname "$0")/.."
BASE=${1:?base commit}
[ -z "$(git status --porcelain --untracked-files=no)" ] || { echo "commit (or set aside) your changes first" >&2; exit 1; }
fwd="VOL_MB=${VOL_MB:-4096} DRIVE_MB=${DRIVE_MB:-12288} SECS=${SECS:-10}"
for v in JOBS NODES K M CS QD_RAND QD_SEQ BS_SEQ MAX_DIRTY CLIENT_THREADS SERVER_THREADS MIMALLOC RUST_LOG; do
  [ -n "${!v:-}" ] && fwd="$fwd $v=${!v}"
done
build() {  # $1 name
  scripts/remote.sh run "cargo build -q --release -p owfs-volume --example volbench && mkdir -p /dev/shm/owfs-ab && cp target/release/examples/volbench /dev/shm/owfs-ab/volbench-$1"
}
trap 'git checkout -q HEAD -- crates Cargo.lock' EXIT
git checkout -q "$BASE" -- crates Cargo.lock
build base
git checkout -q HEAD -- crates Cargo.lock
build head
exec scripts/remote.sh bench "for l in ${LAYOUTS:-segments stripes}; do for b in base head; do \
  mkdir -p /dev/shm/owfs-perf && DIR=/dev/shm/owfs-perf LAYOUT=\$l $fwd /dev/shm/owfs-ab/volbench-\$b | sed \"s/^/\$b /\"; rm -rf /dev/shm/owfs-perf; done; done"
