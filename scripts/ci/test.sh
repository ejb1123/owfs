#!/usr/bin/env bash
# The workspace tests as CI runs them (GitHub Actions' test job). Tests that
# need root, ublk, RDMA, a raw device (OWFS_TEST_DEVICE), Vault or the dev
# server skip themselves when those are missing; see docs/testing.md.
# On the dev server: scripts/remote.sh run scripts/ci/test.sh
# Extra arguments go to cargo test (e.g. -p owfs-client).
set -euo pipefail
cd "$(dirname "$0")/../.."
exec cargo test --workspace --locked --no-fail-fast "$@"
