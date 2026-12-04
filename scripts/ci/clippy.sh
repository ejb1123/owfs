#!/usr/bin/env bash
# The clippy gate CI runs: warnings are errors, except the lints listed in
# scripts/ci/clippy-allow.txt (flake.nix's clippy check reads the same list).
# Run it the same way CI does: scripts/remote.sh run scripts/ci/clippy.sh
# Extra arguments go to cargo (e.g. --message-format=short; not --keep-going,
# which is already on and cargo rejects twice).
set -euo pipefail
cd "$(dirname "$0")/../.."
allow=()
while read -r lint _; do
  case "$lint" in ''|'#'*) continue ;; esac
  allow+=(-A "clippy::$lint")
done < scripts/ci/clippy-allow.txt
cargo clippy --workspace --all-targets --locked --keep-going "$@" -- -D warnings "${allow[@]}"
# Optional features off by default that still need linting: owfs-wire's
# AF_XDP transport (build.rs compiles its BPF program with clang -target bpf).
# (owfs-volume's taskdump needs RUSTFLAGS="--cfg tokio_unstable": not here.)
if [ "$(uname -s)" = Linux ]; then
  cargo clippy -p owfs-wire --features xdp --all-targets --locked --keep-going "$@" -- -D warnings "${allow[@]}"
fi
