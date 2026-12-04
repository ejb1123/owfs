#!/usr/bin/env bash
# The clippy gate CI runs (GitHub Actions and `nix flake check` both call
# this). Warnings are errors, except for the lints allowed below on purpose.
# Run it locally the same way: scripts/remote.sh run scripts/ci/clippy.sh
#
# Allowed, with the reason. Keep this list short; fix new findings instead.
#   type_complexity          nested Arc<Mutex<HashMap<..>>> in tests/handles reads fine
#   too_many_arguments       segment/shard fetch helpers take k, m, epoch, seg, ...
#   unnecessary_cast         libc mode_t/S_IF* are u32 on Linux but u16 on macOS:
#                            the casts are needed for the macOS dev build
#   len_without_is_empty     block devices and I/O queues: "empty" means nothing
#   needless_range_loop      index loops over parallel shard/tag arrays in hot paths
#   manual_is_multiple_of    `x % BLOCK != 0` alignment checks are the house idiom
#   chunks_exact_to_as_chunks  same; as_chunks would churn crypto/seglog hot paths
#   assertions_on_constants  compile-time layout facts asserted in tests on purpose
#   map_entry                contains_key/insert across an .await (entry() can't)
set -euo pipefail
cd "$(dirname "$0")/../.."
exec cargo clippy --workspace --all-targets --locked "$@" -- -D warnings \
  -A clippy::type_complexity \
  -A clippy::too_many_arguments \
  -A clippy::unnecessary_cast \
  -A clippy::len_without_is_empty \
  -A clippy::needless_range_loop \
  -A clippy::manual_is_multiple_of \
  -A clippy::chunks_exact_to_as_chunks \
  -A clippy::assertions_on_constants \
  -A clippy::map_entry
