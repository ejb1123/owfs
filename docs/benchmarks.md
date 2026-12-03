# Benchmarks

## Real hardware: dev-server (2026-12-03)

Single server, 5 × KIOXIA CD6 7.68 TB (PCIe links at Gen3 x4), 32 cores,
247 GB RAM, Ubuntu 26.04, kernel 7.0. Installed from the `.deb` with
`owfs-setup-single-node`, 3+2, 64 KiB chunks, chunk store v3, 3 Raft
metadata servers. Client on the same host. `scripts/bench-raw-nvme.sh`,
`scripts/bench-cluster.sh` (64 GiB volume, stripe layout).

| Job | Raw, 1 drive | Raw, 5 drives | owfs via ublk | owfs via NBD |
|---|---|---|---|---|
| Sequential write 1M | 3.4 GB/s | 16.9 GB/s | 379 MiB/s | 299 MiB/s |
| Sequential read 1M | 2.8 GB/s | 14.6 GB/s | 2.17 GB/s | 1.95 GB/s |
| Random read 4k | 735k IOPS | 3.42M IOPS | 81k IOPS (p50 1.5 ms) | 95k IOPS |
| Random write 4k | 724k IOPS | 3.27M IOPS | 1.2k IOPS | 1.2k IOPS |
| 4k write + fsync, qd1 | 38k IOPS (p99 15 µs) | | 886 IOPS (p50 494 µs) | 891 IOPS |
| Random read 64k qd16×2 | | | 966 MiB/s | 882 MiB/s |

Segment layout (phase 2, `--layout segments`, after the server bug fixes):

| Job | stripes via ublk | segments via ublk | segments via NBD |
|---|---|---|---|
| Sequential write 1M | 379 MiB/s | 318 MiB/s | 151 MiB/s |
| Sequential read 1M | 2.17 GB/s | 2.43 GB/s | 2.17 GB/s |
| Random read 4k | 81k IOPS | 79k IOPS | 93k IOPS |
| **Random write 4k** | **1.1k IOPS** | **54k IOPS** | **48k IOPS** |
| 4k write + fsync, qd1 | 886 IOPS | 2.7k IOPS | 2.8k IOPS |

Aggregate, 8 segment volumes at once (each its own ublk device; clients on
the same host; `scripts/remote.sh bench 'sudo scripts/bench-aggregate.sh 8
segments'`, nothing else running):

| Job (qd per volume) | Aggregate | vs raw 5 drives |
|---|---|---|
| Sequential write 1M qd32 | 1.26 GiB/s | 16.9 GB/s |
| Sequential read 1M qd32 | 4.29 GiB/s | 14.6 GB/s |
| Random read 4k qd64 | 254k IOPS | 3.42M |
| Random write 4k qd64 | 225k IOPS | 3.27M |

Where the CPU goes (`scripts/bench-cpu.sh`, pidstat per process, same 8
volumes):

| Job | GiB/s | CPU-s per GiB | ublk clients | chunk servers | fio |
|---|---|---|---|---|---|
| Sequential write 1M | 1.25 | 11.2 | 5.5 | 5.4 | 0.16 |
| Sequential read 1M | 4.26 | 6.5 | 3.7 | 2.6 | 0.16 |
| Random write 4k | 0.87 | 19.5 | 11.0 | 6.4 | 1.9 |

Reads use ~28 cores (saturated). One 100G port (~11 GiB/s) on ~24 cores
needs ≤ 2 CPU-s/GiB end to end: 3–5× better. Writes use only ~14 cores, so
they're also limited by latency/serialization, not just CPU.

Load average 36 on 32 cores during the run: **CPU-bound** (clients, ublk
daemons and chunk servers share the box). The next limit is CPU per byte,
not the drives or the layout.

Degraded: stopping one of the five chunk servers in the middle of a random
4k write run (segments, ublk): 57.7k IOPS, no errors; everything read back.

Reading: the drives are idle; owfs software is the limit everywhere. Random
writes are the stripe read-modify-write problem (phase 2 of the 4 KiB design).
The rest (one volume session, per-volume locks, client CPU per request) needs
profiling.

The sixth drive (nvme0n1, model KCD61LUL7T68, fw 8001) does 3.3k IOPS / 13
MB/s raw with 2383 error-log entries: excluded. See hardware.md.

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

## ublk vs NBD (2026-12-03)

`scripts/vm.sh bench-ublk`: one 1 GiB volume, 6 chunk servers on files in
`~/fake-nvme` (VM virtual disk, not RAM), 4+2, fio with `direct=1`,
`ioengine=io_uring`.

| Job | kernel NBD (`/dev/nbd0`) | ublk (`/dev/ublkbN`) |
|---|---|---|
| Sequential write 1M qd16 | 57.5 MiB/s | **316 MiB/s** |
| Sequential read 1M qd16 | 694 MiB/s | **1367 MiB/s** |
| Random read 4k qd32 | 6.5k IOPS | 6.3k IOPS |
| Random write 4k qd32 | 859 IOPS | 869 IOPS |
| 4k write + fsync qd1 | 485 IOPS | 488 IOPS |

What a VM sees (`qemu-img bench`):

| Job | QEMU's NBD client | QEMU on `/dev/ublkbN` (io_uring, no cache) |
|---|---|---|
| Sequential write 1M qd16 | 291 MiB/s | 344 MiB/s |
| Sequential read 1M qd16 | 974 MiB/s | 1448 MiB/s |
| 4k writes qd16 | 3.3 MiB/s | 3.7 MiB/s |

Reading: the transport matters for large I/O. Small random I/O is the same
on every path, so the limit there is owfs itself: a 4 KiB read fetches whole
64 KiB chunks, and random 4 KiB writes rewrite whole stripes. Fixes: partial
chunk reads, then 4 KiB redirect-on-write placement (roadmap #7).
