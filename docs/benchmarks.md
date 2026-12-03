# Benchmarks

**Caveat for everything below:** measured in a Lima VM on a MacBook, with
image files as drives. Until 2026-12-03 those files sat in the VM's `/tmp`,
which is RAM. Numbers are only useful for before/after comparison of the same
change. Real numbers come from the NVMe server ([hardware.md](hardware.md)).

Setup: 6 chunk servers, 4+2, 64 KiB chunks, 1 metadata server, `owfs-nbd`,
`qemu-img bench` / `qemu-io` against the NBD export.
Script: `scripts/bench-single-node.sh`.

## Large I/O

| Test | HTTP data path | Binary protocol + fixes |
|---|---|---|
| Sequential write, 1 MiB | 222–277 MiB/s | ~300 MiB/s |
| Sequential read, 1 MiB | 341 MiB/s | 586–603 MiB/s |
| Read, queue depth 16, 1 MiB | — | 1023 MiB/s |
| Random read, 64 KiB | 1255 ops/s | — |

## Small writes (4 KiB)

| Test | Before WAL | With WAL |
|---|---|---|
| Every write synced | 148 IOPS | 246–323 IOPS |
| Flush every 64 writes | 7633 IOPS | 11.5–12.4k IOPS |
| No flush | 60.6k IOPS | 68–75k IOPS |

Synced writes are bound by the VM's virtual disk flush latency.

## Other

- First write right after a fresh cluster's leader election: 43 MiB/s before
  the lease-grace fix, 210 MiB/s after (the grace window was being applied to
  clusters that never had an earlier leader).
