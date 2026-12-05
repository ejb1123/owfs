# Contributing to owfs

## Reporting bugs

Open a GitHub issue with:
- the owfs version or commit (`owfsctl --version`, or `git rev-parse HEAD`);
- the cluster layout (servers, drives, erasure-coding layout, feature level
  from `owfsctl status`);
- what you ran, what you expected and what happened;
- logs from the affected daemons (`journalctl -u 'owfs-*'`) and, for data
  problems, the output of `owfsctl health` and `owfsctl node list --drives`.

Anything that loses or corrupts acknowledged data is the highest priority.
If you can reproduce it, say how; a failing test is the most useful report.

## Building and testing

```sh
cargo build --workspace
cargo test --workspace --exclude owfs-chaos   # the main suite (Linux for the I/O backends)
cargo test -p owfs-chaos                      # fault-injection suites, slower
scripts/ci/clippy.sh                          # what CI enforces (warnings are errors)
```

`nix develop` gives the pinned toolchain and every tool the tests use.
[docs/testing.md](docs/testing.md) lists the end-to-end scripts (`scripts/e2e-*.sh`)
and what each one proves. Some tests need root, real NVMe drives, ublk or RDMA;
they skip cleanly when those aren't available.

## Pull requests

- One topic per pull request, with tests. A bug fix includes a test that
  fails without the fix.
- `cargo test --workspace` and `scripts/ci/clippy.sh` pass, and `Cargo.lock`
  is committed when dependencies change (CI builds with `--locked`).
- Changes to an on-disk or wire format, or a new metadata operation, need a
  format version or a cluster feature level, and an entry in
  [docs/on-disk-formats.md](docs/on-disk-formats.md). Old data must stay readable.
- Update the matching document in the same change: the design doc for the
  subsystem, a line in [docs/decisions.md](docs/decisions.md) for a design
  choice, and [docs/benchmarks.md](docs/benchmarks.md) for performance claims
  (with how the numbers were taken).
- owfs is dual-licensed under MIT or Apache-2.0, at your option. Unless you
  say otherwise, any contribution you submit for inclusion is dual-licensed
  the same way, without additional terms or conditions.
