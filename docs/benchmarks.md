# Benchmarks

## Real hardware: the dev server (2026-12-03)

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

## Erasure coding, narrow and wide layouts (2026-12-03)

Per core on the dev server (AMD EPYC 73F3), `reed-solomon-erasure` with
SIMD, 256 MiB of data per case:
`cargo test --release -p owfs-ec ec_throughput -- --ignored --nocapture`.
Encode and decode are MiB/s of user data. Decode loses `m` data shards (the
worst case). Rebuild is MiB/s of *rebuilt* shard bytes (one lost shard).
Numbers with glibc's heap trimming disabled (see the note below):

| layout | chunk | encode | decode, m data lost | rebuild 1 shard |
|---|---|---|---|---|
| 3+2  | 64 KiB | 10106 | 12544 | 9665 |
| 4+2  | 64 KiB | 10124 | 12223 | 8565 |
| 8+2  | 64 KiB | 10789 | 13446 | 4089 |
| 16+2 | 64 KiB | 10313 | 12220 | 2592 |
| 16+3 | 64 KiB | 8162 | 9236 | 2137 |
| 16+4 | 64 KiB | 6771 | 8087 | 2152 |
| 4+2  | 4 KiB | 12083 | 12630 | 5601 |
| 16+2 | 4 KiB | 13257 | 14926 | 2110 |
| 16+4 | 4 KiB | 8367 | 8934 | 2056 |

- Encode and decode cost grows with parity, not width: 16+2 is as cheap per
  byte as 4+2, and 16+4 costs about 1.5x. No faster codec is needed for wide
  layouts.
- Rebuilding one shard reads `k` others: 16+x rebuilds ~2.1-2.6 GiB/s of
  shard per core (4+2: ~8.5). CPU still outruns a drive; the wide-stripe cost
  is network and read volume (16 shards read per rebuilt shard, against 4).
- **glibc allocator note:** with default malloc settings, 64 KiB encode
  fell to ~3.2 GiB/s for 3+2, 8+2 and 16+2 (4+2 and 16+3 didn't), because
  freed shard buffers were trimmed back to the kernel and page-faulted in
  again on the next stripe. `MALLOC_TRIM_THRESHOLD_` / `MALLOC_TOP_PAD_` /
  `MALLOC_MMAP_THRESHOLD_` set high removed it (the table above). The
  daemons use glibc malloc too, so the write path likely pays this.

## RDMA vs TCP (2026-12-03)

Data-path transport (roadmap #5, [design](design-rdma.md)). Same host:
client and server talk through 172.16.1.12 (`mlx5_0`), so RDMA runs through
the NIC's loopback and TCP through the kernel's; no second machine yet.
CPU-seconds per GiB from each process's utime + stime over the timed phase.

**Transport alone** (`scripts/bench-rdma.sh`: one `wirebench` server with an
in-memory backend, one client process, 8 s per run, default settings):

| Job | TCP GiB/s | RDMA GiB/s | TCP CPU-s/GiB client / server | RDMA CPU-s/GiB client / server |
|---|---|---|---|---|
| PUT 1M qd32 | 5.79 | **11.67** | 0.69 / 0.49 | 0.36 / 0.26 |
| GET 1M qd32 | 7.44 | **11.72** | 0.41 / 0.71 | 0.09 / 0.28 |
| PUT 64K qd64 | 4.55 | **12.14** | 1.06 / 0.57 | 0.48 / 0.38 |
| GET 64K qd64 | 4.58 | **12.60** | 0.85 / 0.94 | 0.27 / 0.45 |
| GET_RANGE 4K qd64 | 172k IOPS | **456k IOPS** | 5.89 / 5.46 | 2.30 / 5.68 |

RDMA runs at the port's line rate (~100 Gb/s) where TCP tops out at
4.6–7.4 GiB/s. The client's CPU per GiB includes the benchmark's own buffer
copies (same for both). With a real chunk store on a file in /var/tmp
behind the server, PUTs are store-bound (~1.2 GiB/s either way); GET 64K
goes 2.90 → 4.82 GiB/s and its client CPU 0.91 → 0.30 CPU-s/GiB.

Completion-thread spin (`OWFS_RDMA_SPIN`), RDMA PUT 64K qd64, store-bound:
client CPU-s/GiB 0.70 (no spin, the default), 0.80 (5 µs), 1.09 (20 µs),
1.65 (always), throughput unchanged at ~0.9 GiB/s. Latency is the other
side of it, queue depth 1:

| qd 1, 64K | TCP | RDMA, no spin | RDMA, spin always |
|---|---|---|---|
| GET_RANGE 4K | 29.8k IOPS | 20.9k | **33.7k** |
| GET | 18.9k IOPS | 18.7k | **27.0k** |
| PUT | 18.6k IOPS | 12.9k | **20.4k** |

Without spinning, each request crosses the completion thread's sleep/wake
and a hand-off to tokio (twice on the server for PUT), which costs more than
TCP's syscalls at qd 1. Spinning costs ~1.5 cores per process.

**Full stack** (`scripts/bench-cpu-rdma.sh 4`: this tree's binaries, a
throwaway cluster with 5 chunk servers on tmpfs images, 3+2, 64 KiB chunks,
4 segment volumes through ublk, a fresh cluster per transport, pidstat per
process type):

| Job | TCP | RDMA | TCP CPU-s/GiB (ublk / chunk servers) | RDMA CPU-s/GiB (ublk / chunk servers) |
|---|---|---|---|---|
| Seq write 1M qd32 | 0.55 GiB/s | **0.74** | 12.60 (5.14 / 7.46) | **8.62** (2.49 / 6.14) |
| Seq read 1M qd32 | 3.58 GiB/s | **4.34** | 5.99 (3.31 / 2.69) | **5.60** (2.98 / 2.62) |
| Rand read 4k qd64 | 0.76 GiB/s | **1.11** | 28.43 (14.02 / 14.41) | **18.60** (8.42 / 10.18) |
| Rand write 4k qd64 | 0.58 GiB/s | **0.80** | 18.30 (10.04 / 8.26) | **13.13** (6.24 / 6.88) |

RDMA takes 7–35% off the CPU per GiB and adds 20–46% throughput, but the
total stays far from the ≤ 2 CPU-s/GiB target: most of the cost is owfs
itself (session, segment log, EC, chunk store), not the transport. The
transport's share is visible in the first table: ~0.4–0.7 CPU-s/GiB both
sides together on RDMA for large I/O.

**After merging `perf`, with completions on tokio** (same scripts, same
day; `perf` brings the store/EC/framing CPU work, so TCP improved too):

| Job | TCP | RDMA | TCP CPU-s/GiB (ublk / chunk servers) | RDMA CPU-s/GiB (ublk / chunk servers) |
|---|---|---|---|---|
| Seq write 1M qd32 | 0.95 GiB/s | **1.05** | 8.81 (3.46 / 5.35) | **5.71** (2.09 / 3.62) |
| Seq read 1M qd32 | 4.19 GiB/s | **5.20** | 5.74 (2.85 / 2.89) | **4.10** (2.12 / 1.99) |
| Rand read 4k qd64 | 0.78 GiB/s | **1.22** | 28.06 (13.63 / 14.43) | **16.46** (7.68 / 8.77) |
| Rand write 4k qd64 | 1.36 GiB/s | **1.74** | 13.22 (7.47 / 5.74) | **9.12** (5.28 / 3.84) |

qd 1, 64K, default settings: TCP GET_RANGE 29.5k / GET 19.7k / PUT 20.1k
IOPS; RDMA 34.4k / 27.3k / 22.1k at ~0.3 cores per process (was 20.9k /
18.7k / 12.9k before completions moved onto tokio). Spinning always no
longer helps (33.9k / 26.8k / 20.2k) and costs ~1.5 cores.

**ublk user copy + multi-queue (live cluster, 2026-12-03).** `owfs-ublk`
now uses `UBLK_F_USER_COPY` (data moved with pread/pwrite on /dev/ublkcN
straight into / out of the session's buffers: one userspace copy fewer per
read and per write) and min(4, cores) queues by default. Same cluster and
scripts, same afternoon, 8 segment volumes, clients on RDMA:

| Job | phase2 `8319bdb` | rdma `13209f7` | CPU-s/GiB (ublk / chunk servers), before → after |
|---|---|---|---|
| Seq write 1M qd32 (bench-cpu) | 3.86 GiB/s | **4.25 GiB/s** | 5.07 (2.54 / 2.24) → **4.09** (1.86 / 1.97) |
| Seq read 1M qd32 (bench-cpu) | 5.24 GiB/s | **6.08 GiB/s** | 5.17 (2.74 / 2.20) → **4.43** (2.13 / 2.09) |
| Rand write 4k qd64 (bench-cpu) | 2.33 GiB/s | **2.48 GiB/s** | 9.19 (4.78 / 2.45) → **8.50** (4.59 / 2.40) |
| Rand read 4k qd64 (aggregate) | 349k IOPS | 353k IOPS | |
| Rand write 4k qd64 (aggregate) | 559k IOPS | 576k IOPS | |

On a throwaway cluster (`bench-cpu-rdma.sh 4`, fio CRC verification in every
mode) user copy is what moves reads (5.1 → 6.3 GiB/s); 4 queues instead of 1
changes little with 4+ volumes (it's for one busy volume).

**Shared receive queue + shared pools, many volumes** (2026-12-03,
throwaway cluster `bench-cpu-rdma.sh N`, tmpfs images, RDMA; baseline
phase2 `8bfa36b` and rdma `9bbe442` back to back in one locked session):

| | 16 volumes: base → SRQ + shared | 32 volumes: base → SRQ + shared |
|---|---|---|
| Pinned memory, ublk clients | 5148 → **1052 MiB** | 10296 → **2104 MiB** |
| Pinned memory, chunk servers | 5148 → **1315 MiB** | 10296 → **1340 MiB** |
| Seq write 1M | 1.63 → 1.70 GiB/s (6.34 → 5.93 CPU-s/GiB) | 1.77 → 1.85 (6.69 → 6.68) |
| Seq read 1M | 5.67 → 5.76 GiB/s (4.21 → 4.36) | 5.66 → 5.44 (4.57 → 4.64) |
| Rand read 4k qd64 | 449k → 436k IOPS | 396k → 396k |
| Rand write 4k qd64 | 572k → 569k IOPS | 548k → 520k |

Pinned memory drops 5–8× and no longer grows with connections on the
servers; throughput and CPU are unchanged within run-to-run noise.

**qd-1 latency, one 4k random read, split** (throwaway cluster, RDMA):
ublk + session alone (reading never-written blocks) ~26 µs; RDMA GET_RANGE
round trip ~28 µs; the chunk store behind it ~20 µs more; whole stack
~87 µs. The remaining ublk cost is two cross-thread wakeups (queue thread →
tokio → queue thread); the store's share is its I/O-engine thread hop.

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

## Queue-depth-1 latency (latency branch, 2026-12-03)

`scripts/bench-latency.sh` (fio, qd 1, through ublk, one 8 GiB volume per
layout on the shared cluster, 1 GiB region written first), deployed
phase2@3ea2680, client = installed `owfs-ublk`. Mean completion latency in
µs (p99 in brackets):

| Job | segments RDMA | segments TCP | stripes RDMA | stripes TCP |
|---|---|---|---|---|
| 4k random read | 172 (228) | 194 (235) | 166 (216) | 192 (218) |
| 4k random write, no sync | 29 (58) | 30 (57) | 331 (2507) | 530 (3326) |
| 4k write + fsync, per pair | **218** (4.6k/s) | 305 (3.3k/s) | 538 (1.9k/s) | 836 (1.2k/s) |
| 4k O_DSYNC write (FUA) | 158 (237) | 259 (313) | 470 (5079) | 773 (9372) |
| 64k random read | 245 (350) | 387 (457) | 240 (313) | 357 (457) |
| 64k random write | 60 (123) | 88 (208) | 336 (2507) | 546 (3424) |
| 4k read of never-written blocks | 27 (34) | 28 (35) | 28 (36) | 26 (33) |

The last row is ublk + session alone (no network, no drive). Synced 4k
writes on segment volumes went from 494 µs (stripes, before the segment
log, RDMA and perf work) to 218 µs per write+fsync. Stripe volumes' unsynced
writes have millisecond tails: write-back of a 64-stripe cache under random
writes. Per-stage breakdown: `owfs_core::lat` (see testing.md); the live
breakdown is in LATENCY_REPORT of the latency branch until it lands here.

## Data path, in-process cluster on the server (perf branch, 2026-12-03)

**Not end-to-end numbers.** `crates/owfs-volume/examples/volbench.rs`: five
v3 chunk servers + one metadata server + a volume `Session`, all in one
process on the dev server, drive images in `/dev/shm` (tmpfs, buffered: no
NVMe, so io_uring falls back to kernel worker threads), 3+2, 64 KiB chunks,
4 GiB volume, no ublk/NBD. Driven like ublk drives a session (512 KiB
sequential = ublk's max_io, qd32; random 4k qd128; 10 s per random job).
Run alone on the box (`scripts/volbench-server.sh`, exclusive lock). CPU is
the whole process (client + servers + I/O threads) per GiB moved or per
I/O, from `/proc/self/task/*/stat`. "Before" = the branch start (commit
dd1cd29) with today's benchmark; "after" = perf branch at 9239749.

Workers per runtime: 32+32 (one per core, what every daemon used) and 4
client + 8 server (closest to the new daemon defaults, `OWFS_THREADS`).

| Job | before, 32+32 | after, 32+32 | before, 4+8 | after, 4+8 |
|---|---|---|---|---|
| segments seq write | 350 MiB/s, 9.4 s/GiB | 1178 MiB/s, 8.2 s/GiB | 332 MiB/s, 9.3 s/GiB | **1265 MiB/s, 6.8 s/GiB** |
| segments seq read | 3573 MiB/s, 5.9 s/GiB | 3482 MiB/s, 4.4 s/GiB | 2780 MiB/s, 3.9 s/GiB | **3278 MiB/s, 3.5 s/GiB** |
| segments rand write 4k | 66k IOPS, 43 µs/IO | 133k IOPS, 90 µs/IO | 70k IOPS, 40 µs/IO | **167k IOPS, 34 µs/IO** |
| segments 4k write+FUA qd32 | 5.1k IOPS | **23.3k IOPS** | 5.3k IOPS | 17.2k IOPS |
| segments rand read 4k | 202k IOPS, 86 µs/IO | 193k IOPS, 90 µs/IO | 166k IOPS, 81 µs/IO | 173k IOPS, 84 µs/IO |
| stripes seq write | 421 MiB/s, 10.5 s/GiB | 733 MiB/s, 9.4 s/GiB | 423 MiB/s, 10.3 s/GiB | **1383 MiB/s, 6.8 s/GiB** |
| stripes rand write 4k | 1.4k IOPS | 2.6k IOPS | 1.4k IOPS | 2.3k IOPS |

Reading:
- Writes: the segment log writes 16 segments at once (was one at a time),
  stripe write-back runs in the background, chunk stores group their index
  writes, erasure coding is SIMD. Throughput 2.5–3.8x.
- CPU per byte: copies, zero-fills and the I/O driver's busy-wait are gone
  from the write path (about 30% of samples were memcpy/memset/page faults).
  What's left is mostly kernel: loopback TCP (with nftables evaluated on
  every packet), syscalls with SRSO mitigation, futex wakeups.
- **Worker threads matter as much as code**: with 32 workers the pipelined
  segment writer costs 90 µs CPU per random write (2x the old sequential
  one); with 4 it costs 34 µs at higher IOPS. Hence the new defaults.
- Random reads are unchanged at ~85 CPU-µs per I/O: ~8 syscalls and ~7
  cross-thread wakeups per request (client task -> wire writer -> server
  reader -> handler -> I/O driver x2 -> reply writer -> client reader).
  That is the next structural target (see PERF notes in worklog).

### Live cluster, perf round 2 vs phase2 (same day, 2026-12-03)

`scripts/bench-cpu.sh 8 segments` (8 segment volumes, one ublk device each,
fio, pidstat), deployed with `scripts/deploy-server.sh`, run alone, one
right after the other. phase2 = 8319bdb; perf = f71e765 (phase2 + frames
written by the requesting task, segment reads into place, one slab per
write, v3 block-CRC cache).

| Job | phase2 | perf | |
|---|---|---|---|
| seq write 1M qd32 | 2.36 GiB/s, 5.21 CPU-s/GiB | 2.68 GiB/s, 4.31 CPU-s/GiB | +14%, -17% CPU |
| seq read 1M qd32 | 5.20 GiB/s, 5.10 CPU-s/GiB | 6.14 GiB/s, 4.48 CPU-s/GiB | +18%, -12% CPU |
| rand write 4k qd64 | 2.20 GiB/s, 9.58 CPU-s/GiB | 2.48 GiB/s, 8.57 CPU-s/GiB | +13%, -11% CPU |

CPU split (perf): seq write: chunk servers 2.08, ublk clients 1.93; seq
read: ublk 2.16, chunk servers 2.12; random write: ublk 4.66, chunk
servers 2.40, fio 1.37 CPU-s/GiB.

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

## Failure detection and rerouting (W4, 2026-12-03, branch resil)

`crates/owfs-manager/examples/failbench.rs`: in-process cluster (6 chunk
servers on tmpfs, 3+2, one metadata server), every chunk server behind a
TCP proxy; one segment volume, qd 16; after 2 s the node holding the most
shards fails; manager health passes every 2 s (the daemon default).
`refuse` = the process died (connection refused); `blackhole` = the host
died or left the network (nothing answers, no RST). Shared server, so the
throughput numbers are rough; the stall times are the point.

| Fault | Job | Worst single op after the fault | Throughput before → after | Manager marks Down |
|---|---|---|---|---|
| refuse | random 4k read | 0.06 s | 216k → 103k IOPS (degraded) | 0.02 s |
| refuse | synced 4k write | 0.55 s | 3.1k → 2.2k IOPS | 0.02 s |
| blackhole | random 4k read | 20 s | 191k → 8 IOPS for the next 25 s | 2.0 s |
| blackhole | synced 4k write | 80 s | 2.3k → 0 for ~80 s, then 1.8k | 2.0 s |

A dead host costs a 10 s wire timeout per request; a degraded segment read
pays it twice (range read, then a whole-segment read that asks the dead
node again), and segment sessions never learn that the manager marked the
node Down. Proposed fixes (wire circuit breaker, skip the failed shard,
refresh node states in sessions) are on the coordination board; the
manager's health probes now run in parallel (a dead 12-drive server took
24 s to mark Down, now one probe timeout).

**After perf's wire timeouts + circuit breaker** (phase2 31fbb1c, resil
5cf6ab2, same bench, 4 GiB drives, exclusive, 2026-12-04):

| Fault | Job | Worst op (W4 → now) | Errors | Throughput 25 s after |
|---|---|---|---|---|
| blackhole | random 4k read | 20 s → **3.0 s** | 0 | 443k of 768k IOPS (degraded) |
| blackhole | synced 4k write | 80 s → **10.0 s** | 0 | 3.1k of 13.6k IOPS |
| refuse | random 4k read | 0.06 s → 0.01 s | 0 | 191k of 683k (degraded) |
| refuse | synced 4k write | 0.55 s → 0.19 s | 0 | 11.6k of 13.6k |

Reads meet the 5 s target. Writes to a dead host still wait one request
timeout (10 s): a segment write waits for every shard, not just the
k + 1 quorum. And 25 s after the fault the writer runs at a quarter of
its rate: every 15 s its avoid entry for the dead node expires and new
epochs try it again, because sessions don't learn the manager's Down
state. Both are on the seglog write path (proposals to @reduce).

An earlier run with 1 GiB chunk-server drives showed synced writes
hanging 60 s and failing (16 errors) even for `refuse`: synced 4k writes
are whole segments, at 13k/s the drives live on the cleaner, and with a
node gone the survivors ran out of space (4 GiB drives: 0.17–0.32 s, 0
errors, three runs). The writer then retries for the full write patience
instead of failing fast with ENOSPC.

## Rebuild, degraded reads, metadata op rate (2026-12-03, branch resil)

In-process cluster on the dev server, drives in /dev/shm, release build,
exclusive lock, baseline (phase2 cce400c) and resil back to back.
`examples/rebuildbench.rs`: 9 chunk servers, 3+2 segment volume of 2 GiB,
64 KiB chunks; nodes killed by aborting their listener (connection refused).

| Phase | phase2 cce400c | resil |
|---|---|---|
| healthy seq read 512k qd32 | 3653 MiB/s | 3600 MiB/s |
| healthy rand read 4k qd64 | 156k IOPS, p99 1.1 ms | 149k IOPS, p99 1.2 ms |
| 1 node down: seq read 512k qd32 | 757 MiB/s | 696 MiB/s |
| 1 node down: rand read 4k qd64 | 18.9k IOPS, p99 19 ms | 18.0k IOPS, p99 20 ms |
| 1 node down: rand write 4k qd64 | 158k IOPS | 165k IOPS |
| rebuild of 1 node, idle (30 epochs, ~470 MiB) | 9.50 s, 51 MiB/s | 6.77 s, 69 MiB/s |
| second node rebuilt under rand-read load | **aborts** (`NotFound`: epoch freed by the cleaner mid-pass) | 16.9 s, 58 MiB/s, readers 32.6k IOPS |

- Rebuild is 1.4× faster with the defaults (4 groups, 8 segments in
  flight, k-survivor reads, load-spread targets). The data here is small
  (one 2 GiB volume, RAM drives), so per-epoch overhead dominates: the gain
  on real drives with more data per node should be larger. Not yet
  measured there.
- The old repair pass aborted on the first epoch the cleaner had freed;
  resil treats it like ESTALE (94ffe85).
- **Degraded reads are the weak spot, not rebuild:** one node down cuts
  4k random reads 8× (156k → 19k IOPS, p99 1 ms → 20 ms) and sequential
  reads 5×, on both trees and still on phase2 a717a62 (17k). phase2 cce400c reads a whole segment to recover
  a missing block; readpath e755ca2 (not yet on phase2) range-reads only
  the needed rows of k other shards. Rerun against it once merged.
- Two more nodes at once (4 of 9 down at 3+2, 50 groups 2-lost, rerun
  on resil fa6e6bc): 92 epochs (~1.4 GiB) rebuilt in 21.4 s, 65 MiB/s.
  The first try reported 88 groups stuck: the bench's drives were sized
  for 9 nodes and the 5 survivors ran out of space (fixed in the bench).
  One group was reported stuck once; a rerun with logging had none and no
  warnings (not reproduced).
- **Gap found: the newest epoch of a volume is never repaired** (the
  writer may still append to it). Every phase leaves one group behind;
  after the two-node failure it is 2-lost, and on an idle volume nothing
  opens a newer epoch, so it stays one failure from loss indefinitely.
  Proposal to @reduce on the board (fence the writer by starting a new
  empty epoch, then repair the old newest like any sealed epoch).

`examples/metabench.rs` (metadata service alone, journals in /dev/shm,
64 concurrent clients, then 1; ops/s):

| Op | 1 replica qd64 | 3 replicas qd64 | 1 replica qd1 (p50) | 3 replicas qd1 (p50) |
|---|---|---|---|---|
| create | 17.7k | 17.5k | 6.6k (140 µs) | 3.2k (301 µs) |
| lookup | 45.7k | 46.0k | 16.8k (58 µs) | 16.4k (59 µs) |
| getattr | 48.4k | 48.5k | 16.5k (59 µs) | 16.6k (59 µs) |
| lease acquire | 52.5k | 54.0k | 13.6k (70 µs) | 13.4k (72 µs) |
| epoch start | 10.3k | 7.8k | 1.3k (763 µs) | 1.1k (899 µs) |
| commit (1 stripe) | 17.7k | 18.2k | 7.3k (136 µs) | 3.3k (305 µs) |

The Raft commit (3 replicas, qd1) adds ~160 µs to a create. With 64
clients, batching hides the replication cost (17.5k vs 17.7k). Epoch start
is the slowest mutation (~0.8 ms alone, 7.8k/s with 3 replicas); at 256
segments per epoch that is far above any write rate. Reads (lookup,
getattr) don't go through the log.

## Clients on their own CPUs (offbox, 2026-12-03)

`scripts/bench-cpu.sh 8` on the live shared cluster (5 chunk servers, 3+2,
8 segment volumes, ublk clients, RDMA through the NIC's loopback, 15 s per
job). Two runs back to back in one exclusive session: shared CPUs, then
split CPUs (`CLIENT_CPUS=8-15,24-31` for owfs-ublk and fio,
`STORAGE_CPUS=0-7,16-23` for every owfs-* unit). CPU-s/GiB comes from
pidstat, split by `bench_cpu_report.py`.

| Job | shared GiB/s | split GiB/s | shared CPU-s/GiB (storage / clients) | split CPU-s/GiB (storage / clients) |
|---|---|---|---|---|
| seq write 1M qd32 | 3.99 | 4.18 | 4.35 (2.10 / 2.22) | 4.24 (2.07 / 2.15) |
| seq read 1M qd32 | 5.84 | 6.31 | 4.12 (1.96 / 2.15) | 4.16 (1.93 / 2.22) |
| rand write 4k qd64 | 2.09 (549k IOPS) | 2.11 (554k IOPS) | 9.26 (2.86 / 6.37) | 8.40 (2.80 / 5.56) |

What the numbers say:
- Clients cost as much CPU as storage, or more. For large I/O, about half of
  each GiB's CPU is the client (owfs-ublk is about 2 CPU-s/GiB). For 4 KiB
  random writes the client is two thirds (owfs-ublk 4.2–5.0 plus fio 1.4).
  The same-host totals therefore overstate the storage cost per GiB about 2×
  for large I/O and 3× for 4 KiB writes.
- The storage side barely moves when clients get their own cores
  (2.07–2.10, 1.93–1.96 and 2.80–2.86 CPU-s/GiB). Storage CPU per GiB is
  therefore a property of the storage code, not of contention.
- Splitting CPUs helps throughput a little (+5% seq write, +8% seq read, +1%
  rand write) and cuts the client's 4 KiB cost by 13%. That fits less SMT
  and cache sharing with the chunk servers; one run each, so treat ±5% as
  noise (the second pair below repeats it).
Second pair, 2026-12-04 (phase2 ebc931a deployed, kernel 7.0.0-44, NVMe
polled queues on; same commands plus 4 KiB random reads):

| Job | shared GiB/s | split GiB/s | shared CPU-s/GiB (storage / clients) | split CPU-s/GiB (storage / clients) |
|---|---|---|---|---|
| seq write 1M qd32 | 4.05 | 4.37 | 4.41 (2.09 / 2.30) | 4.11 (1.94 / 2.14) |
| seq read 1M qd32 | 5.72 | 6.25 | 4.54 (2.11 / 2.41) | 4.20 (1.91 / 2.28) |
| rand write 4k qd64 | 2.02 (530k IOPS) | 1.96 (515k IOPS) | 9.79 (2.68 / 7.07) | 9.17 (2.86 / 6.26) |
| rand read 4k qd64 | 0.67 (175k IOPS) | 0.52 (137k IOPS) | 24.32 (10.67 / 13.51) | 27.18 (12.73 / 14.30) |

What the two pairs say together:
- Large I/O: split CPUs give +5–9% throughput in both pairs, and the storage
  side stays at about 1.9–2.1 CPU-s/GiB. The client side is half of all CPU.
- 4 KiB writes: throughput is flat (+1%, −3%); the clients are two thirds
  of the CPU (owfs-ublk 4.2–5.7 plus fio 1.4 CPU-s/GiB).
- **4 KiB random reads are the expensive path:** the storage side costs about
  41 µs of CPU per read (10.67 CPU-s/GiB ÷ 262,144 reads/GiB), four times a 4
  KiB write (about 10 µs), and owfs-ublk about 45 µs. On 8 storage cores
  this workload loses 21% of its IOPS while CPU per read rises 19%, so
  storage needs more than half of this box for small reads. Likely causes to
  check: whole 64 KiB chunk reads for a 4 KiB request (see "ublk vs NBD"
  above) and the polled NVMe queues spinning on fewer cores.
- Not yet measured: a separate kernel or a real wire (both need the SR-IOV
  firmware step or the netns plan, docs/hardware.md). Here the client kernel
  work for io_uring/ublk counts with the client because it runs on the
  client's CPUs, and the NIC still loops back.
