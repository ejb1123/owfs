# Benchmarks

## Metrics overhead per I/O (observe, 2026-12-05)

`cargo run --release -p owfs-metrics --example overhead`, exclusive
(`remote.sh bench`), AMD EPYC 73F3 (16 cores, 32 threads). 20 M updates
split over N threads, all updating the same statics back to back: a worst
case, since real threads do an I/O between updates. ns per update per thread.

"Per-I/O record" is exactly what a chunk server records per shard op
(`ChunkMetrics::start` + `Started::done`; nbd/ublk volumes do the same):
in-flight +1/-1, two clock reads, ops and bytes counters, one latency
histogram observation.

| update | 1 thread | 8 threads | 32 threads |
|---|---|---|---|
| plain shared `AtomicU64` (reference) | 1.9 | 72 | 576 |
| `Counter::inc` | 1.9 | 2.1 | 25 |
| `Histogram::observe` | 4.1 | 4.2 | 172 |
| `Timer::start` + `observe_since` | 56 | 56 | 295 |
| **per-I/O record, `UpDown` in-flight, 16 shards** | **64** | **65** | **351** |
| per-I/O record, shared `Gauge` in-flight, 8 shards (before) | 63 | 457-625 | 1376-1449 |

- Uncontended, one I/O costs 64 ns of metrics, almost all of it the two
  `Instant::now()` reads. Against a 4 KiB shard op (tens of µs on this
  server's NVMe or RDMA path) that is 0.1-0.3%.
- The in-flight count was one shared `AtomicI64` bumped twice per I/O. With
  8 busy threads its cache line bounced between cores and the record cost
  0.5-0.6 µs; with 32, 1.4 µs (up to a few % of a fast shard op). The
  new sharded `UpDown` keeps 8 threads at the single-thread cost (65 ns);
  SHARDS went from 8 to 16 so that 32 threads put two, not four, on a
  shard (1449 → 351 ns in this saturating loop).
- Before/after rows are from the same run. Code: crates/owfs-metrics
  (`UpDown`, `SHARDS`), crates/owfs-chunkserver/src/metrics.rs,
  crates/owfs-volume/src/metrics.rs.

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

## TLS on the data path, and volume encryption (2026-12-04)

Security, roadmap #9 ([design](design-security.md)). `scripts/bench-tls.sh`:
`wirebench` server (chunk store on tmpfs) and client on the same host over
127.0.0.1, `OWFS_TLS=off` vs `on` (TLS 1.3, kernel TLS after a rustls
handshake), 8 s per job, 256 keys. AMD EPYC 73F3 (16 cores, 32 threads,
AES-NI + VAES), kernel 7.0.0-44. CPU-seconds per GiB from each process's
utime + stime.

| Job | Plain | kTLS | Change | CPU-s/GiB client (plain → TLS) | CPU-s/GiB server (plain → TLS) |
|---|---|---|---|---|---|
| PUT 1 MiB, qd 16 | 2.38 GiB/s | 1.72 GiB/s | −28% | 0.70 → 1.68 | 1.44 → 2.23 |
| GET 1 MiB, qd 16 | 4.94 GiB/s | 2.27 GiB/s | −54% | 0.45 → 1.02 | 1.36 → 2.39 |
| GET_RANGE 4 KiB, qd 64 | 156k IOPS | 139k IOPS | −11% | 5.87 → 7.63 | 9.80 → 11.82 |

TLS adds about 0.6–1.0 CPU-s per GiB on each end for large I/O, roughly
doubling the client's cost per byte. Small I/O pays less in relative terms,
because per-request overhead already dominates. On loopback both ends share
one host's CPUs. With client and server on separate machines each side
pays only its own share, so the throughput loss should be smaller (not yet
measured: there's no second host).

Volume encryption (`xtsbench`, one core): XTS-AES-256 encrypt 3.44 GiB/s,
decrypt 3.46 GiB/s (0.29 CPU-s per GiB, client only, no server cost); WAL
sealing (AES-256-GCM) 6.51 GiB/s.

Conclusion: `OWFS_TLS_DATA` stays `on` by default. Turning TLS on should
encrypt everything, with no plaintext surprises. On a dedicated storage
network that's trusted, `OWFS_TLS_DATA=off` gets the throughput back.
Encrypted volumes keep their contents confidential even then, for about a
third of TLS's client CPU and nothing on the server. See
design-security.md for what that combination leaves exposed.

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

### In-process, perf round 3 vs phase2 (2026-12-04)
Server, in-process cluster (`scripts/volbench-ab-server.sh 9ebdf01`,
CLIENT_THREADS=4 SERVER_THREADS=8, 4 GiB volume, tmpfs drive images, 10 s
per job, base and head alternating in one exclusive-lock session). Base =
phase2 9ebdf01; head = the same plus perf round 3 (reads submitted on the
caller's own io_uring, range bodies from the store buffer). CPU-s/GiB, or
µs per I/O for 4k:

| Job | segments base | segments head | stripes base | stripes head |
|---|---|---|---|---|
| seq read 512k qd32 | 3072 MiB/s, 3.53 | 3084 MiB/s, **3.32** | 2216 MiB/s, 5.24 | 2312 MiB/s, **4.71** |
| rand read 64k qd32 | 2113 MiB/s, 6.15 | 2042 MiB/s, 5.98 | 943 MiB/s, 12.60 | 1019 MiB/s, **11.47** |
| rand read 4k qd128 | 127k IOPS, 83.6 µs | 132k IOPS, 84.3 µs | 148k IOPS, 79.7 µs | 141k IOPS, 81.4 µs |
| seq write 512k qd32 | 1458 MiB/s, 7.10 | 1498 MiB/s, 6.87 | 1435 MiB/s, 7.31 | 1256 MiB/s, 7.23 |
| rand write 4k qd128 | 179k IOPS, 34.3 µs | 184k IOPS, 33.2 µs | (stripe RMW, ~2.3k IOPS both) | |

The io-thread CPU drops to 0 on every read job (reads no longer pass through
the driver thread), but most of it reappears in the chunk-server runtime.
Large reads save 6–10% CPU. 4k random reads are unchanged within noise: the
per-request cost is in loopback TCP and wakeups, not the drive hand-off.
Writes are unchanged, as expected; the stripes seq-write dip is one run, and
CPU per GiB is flat. On tmpfs, io_uring reads complete inline. On NVMe with
O_DIRECT, each read waits for the device, so the saved driver hop is one
cross-thread wakeup per read; that needs the live-cluster run to measure.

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
- **Rerun on phase2 d9527ba (2026-12-04)**, with readpath's row-wise
  degraded reads and hedge budget, same bench and settings (healthy and
  degraded phases only):

  | Phase | phase2 cce400c | phase2 d9527ba |
  |---|---|---|
  | healthy seq read 512k qd32 | 3653 MiB/s | 3623 MiB/s |
  | healthy rand read 4k qd64 | 156k IOPS, p99 1.1 ms | 151k IOPS, p99 1.3 ms |
  | 1 node down: seq read 512k qd32 | 757 MiB/s | 1920 MiB/s, p99 34 ms |
  | 1 node down: rand read 4k qd64 | 18.9k IOPS, p99 19 ms | **115k IOPS, p99 1.6 ms** |
  | 1 node down: rand write 4k qd64 | 158k IOPS | 173k IOPS |

  One node down now costs 24% of 4k random reads instead of 88%, and
  sequential reads 47% instead of 79%: a degraded 4k read touches k rows
  instead of a whole segment.
- **Rebuild vs readers (W3), phase2 aee91b7:** one node rebuilt, then a
  second under 4k random reads (qd64):

  | | rebuild | readers before | readers during |
  |---|---|---|---|
  | unthrottled | 31 epochs in 7.4 s, 64 MiB/s | 96.0k IOPS | 96.3k IOPS |
  | `--rebuild-mib-s 15` | 30 epochs in 31.6 s, 15 MiB/s | 103.9k IOPS | 100.5k IOPS |

  Rebuild costs readers nothing measurable here (RAM drives, rebuild bound
  by per-epoch round trips, not bandwidth), so an adaptive throttle isn't
  worth adding yet; the fixed cap holds its rate exactly. Real drives may
  differ. **Bench caveat:** before WRITE_SPAN_MB (default 64), the degraded
  phase's random writes covered the whole volume, so every epoch fell under
  half live and the cleaner relocated and freed the degraded epochs while
  "rebuild alone" ran (0–13 of 31 epochs repaired, the rest gone, nothing
  lost). Rebuild times measured that way timed the race, not the rebuild.
- **Two nodes lost at once (3+2), phase2 d62529e + resil f324cad**, 3 runs:
  17–20 groups 2-lost, 41–43 epochs (~650–690 MiB) rebuilt in 11.0–12.1 s
  (54–59 MiB/s); **no 2-lost group left after 4.4–5.6 s**. Before f324cad
  one run in two reported "never": the volume's newest epoch, 2-lost,
  waited out `newest_idle` (20 s). Below the write quorum no writer can
  append to it, so it's now repaired at once. A 1-lost newest epoch (still
  writable) keeps the wait.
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

## Data reduction codec (reduce branch, 2026-12-04)

`ALGS=lz4,zstd1,zstd3 UNITS=4,8,16 MAX_MB=1024 reducebench vm.raw db.sqlite logs.txt`
on the dev server (one core, tmpfs; data sets from `scripts/reduce-datasets.sh`).
Ratio = non-zero logical / stored; the next column adds zero blocks and in-file dedup;
throughput in MiB/s of logical data. Discussion in docs/design-reduce.md, "Measurements".

```text
file	logical_MiB	zero%	dup%(nonzero)	hash_MiB/s
	alg	unit	stored_MiB	ratio	ratio+zero+dedup	compress_MiB/s	decompress_MiB/s
/dev/shm/reduce/vm.raw	1024	91.4	5.7	2558
	lz4	4	59.7	1.48	18.12	1491	1823
	lz4	8	59.4	1.49	18.19	1544	1833
	lz4	16	58.7	1.51	18.46	1795	2151
	zstd1	4	55.5	1.59	19.31	748	1342
	zstd1	8	55.4	1.60	19.34	899	1530
	zstd1	16	54.8	1.61	19.54	1047	1800
	zstd3	4	54.9	1.61	19.42	574	1257
	zstd3	8	55.2	1.60	19.40	667	1510
	zstd3	16	54.5	1.62	19.62	772	1803
/dev/shm/reduce/db.sqlite	661	0.0	0.0	2576
	lz4	4	164.6	4.02	4.02	1173	6409
	lz4	8	158.3	4.18	4.18	1170	3811
	lz4	16	149.4	4.42	4.42	1120	4029
	zstd1	4	112.9	5.86	5.86	576	4115
	zstd1	8	107.0	6.18	6.18	688	1927
	zstd1	16	102.8	6.43	6.43	742	2108
	zstd3	4	109.2	6.05	6.05	491	3902
	zstd3	8	103.5	6.39	6.39	549	1978
	zstd3	16	99.0	6.68	6.68	587	2192
/dev/shm/reduce/logs.txt	22	0.0	0.0	2656
	lz4	4	3.0	7.56	7.56	1924	4705
	lz4	8	2.7	8.40	8.40	2021	4716
	lz4	16	2.5	8.91	8.91	2089	4938
	zstd1	4	1.9	11.87	11.87	1049	2762
	zstd1	8	1.6	13.66	13.66	1338	3405
	zstd1	16	1.5	14.83	14.83	1480	3800
	zstd3	4	1.9	11.85	11.85	863	2613
	zstd3	8	1.6	13.63	13.63	997	3288
	zstd3	16	1.5	14.67	14.67	1094	3684
```

## Data reduction at volume level (reduce branch, 2026-12-04)

`LAYOUT=segments DATA=db.sqlite VOL_MB=4096 DRIVE_MB=12288 SECS=5 volbench`, REDUCE as
labelled, in-process cluster on the dev server (exclusive). Discussion in
docs/design-reduce.md, "Measurements".

```text
=== REDUCE=none
segments  seq write 512k qd32             1311 MiB/s      2623 IOPS   p50    8179 us  p99   45760 us   cpu   8.78 s/GiB 4289.6 us/IO (client 13.8 server 12.7 io 2.2 other 6.5 s)
segments  seq read 512k qd32              3565 MiB/s      7130 IOPS   p50    4364 us  p99    7769 us   cpu   4.78 s/GiB 2334.0 us/IO (client 8.4 server 8.2 io 0.9 other 1.6 s)
segments  rand read 4k qd128               785 MiB/s    201034 IOPS   p50     558 us  p99    1764 us   cpu  23.42 s/GiB   89.3 us/IO (client 39.9 server 37.5 io 7.2 other 5.2 s)
segments  rand read 64k qd32              2223 MiB/s     35575 IOPS   p50     852 us  p99    1878 us   cpu   7.10 s/GiB  433.4 us/IO (client 31.6 server 33.6 io 6.0 other 5.9 s)
segments  rand write 4k qd128              709 MiB/s    181460 IOPS   p50      58 us  p99   19191 us   cpu  22.31 s/GiB   85.1 us/IO (client 59.6 server 10.6 io 2.2 other 4.8 s)
segments  rand write 4k fua qd1             15 MiB/s      3750 IOPS   p50     206 us  p99     316 us   cpu 211.01 s/GiB  804.9 us/IO (client 3.8 server 6.1 io 3.0 other 2.1 s)
segments  rand write 4k fua qd32            77 MiB/s     19728 IOPS   p50    1329 us  p99    2936 us   cpu 122.35 s/GiB  466.7 us/IO (client 16.7 server 18.2 io 5.9 other 5.2 s)
=== REDUCE=lz4
segments  data reduction Reduce { compress: Lz4, unit: 8, zeros: false, dedup: false }, data from /dev/shm/reduce/db.sqlite
segments  seq write 512k qd32             1726 MiB/s      3452 IOPS   p50    5924 us  p99   36926 us   cpu   6.23 s/GiB 3044.4 us/IO (client 13.1 server 6.5 io 2.0 other 3.3 s)
segments  seq read 512k qd32              1585 MiB/s      3171 IOPS   p50    7885 us  p99   24674 us   cpu   6.95 s/GiB 3392.3 us/IO (client 13.0 server 11.2 io 2.1 other 1.5 s)
segments  rand read 4k qd128               348 MiB/s     89158 IOPS   p50    1332 us  p99    3214 us   cpu  49.09 s/GiB  187.3 us/IO (client 38.9 server 33.4 io 6.4 other 4.7 s)
segments  rand read 64k qd32              2039 MiB/s     32620 IOPS   p50     820 us  p99    2005 us   cpu   6.92 s/GiB  422.5 us/IO (client 31.8 server 27.4 io 5.7 other 3.9 s)
segments  rand write 4k qd128              683 MiB/s    174755 IOPS   p50      56 us  p99   17451 us   cpu  20.90 s/GiB   79.7 us/IO (client 58.9 server 6.4 io 2.1 other 2.3 s)
segments  rand write 4k fua qd1             11 MiB/s      2923 IOPS   p50     245 us  p99     375 us   cpu 240.03 s/GiB  915.6 us/IO (client 4.0 server 5.1 io 2.5 other 1.9 s)
segments  rand write 4k fua qd32            73 MiB/s     18733 IOPS   p50    1400 us  p99    3110 us   cpu 130.16 s/GiB  496.5 us/IO (client 18.1 server 17.6 io 5.7 other 5.1 s)
=== REDUCE=zstd:1
segments  data reduction Reduce { compress: Zstd { level: 1 }, unit: 8, zeros: false, dedup: false }, data from /dev/shm/reduce/db.sqlite
segments  seq write 512k qd32             1605 MiB/s      3210 IOPS   p50    6195 us  p99   42472 us   cpu   6.75 s/GiB 3295.9 us/IO (client 15.7 server 6.2 io 2.0 other 3.1 s)
segments  seq read 512k qd32              1733 MiB/s      3466 IOPS   p50    6096 us  p99   21951 us   cpu   6.36 s/GiB 3106.7 us/IO (client 12.7 server 9.6 io 1.8 other 1.3 s)
segments  rand read 4k qd128               386 MiB/s     98837 IOPS   p50    1146 us  p99    3140 us   cpu  44.92 s/GiB  171.4 us/IO (client 42.6 server 31.7 io 6.2 other 4.3 s)
segments  rand read 64k qd32              2205 MiB/s     35283 IOPS   p50     758 us  p99    1931 us   cpu   6.44 s/GiB  393.3 us/IO (client 34.4 server 25.8 io 5.5 other 3.7 s)
segments  rand write 4k qd128              645 MiB/s    165212 IOPS   p50      53 us  p99   18460 us   cpu  22.04 s/GiB   84.1 us/IO (client 59.4 server 5.9 io 2.1 other 2.2 s)
segments  rand write 4k fua qd1             11 MiB/s      2859 IOPS   p50     257 us  p99     415 us   cpu 242.66 s/GiB  925.7 us/IO (client 4.0 server 5.0 io 2.4 other 1.8 s)
segments  rand write 4k fua qd32            71 MiB/s     18212 IOPS   p50    1466 us  p99    3146 us   cpu 135.42 s/GiB  516.6 us/IO (client 18.5 server 17.7 io 5.8 other 5.1 s)
=== REDUCE=lz4+zeros+dedup
segments  data reduction Reduce { compress: Lz4, unit: 8, zeros: true, dedup: true }, data from /dev/shm/reduce/db.sqlite
segments  seq write 512k qd32             1675 MiB/s      3350 IOPS   p50    6528 us  p99   33728 us   cpu   5.75 s/GiB 2806.4 us/IO (client 11.6 server 6.1 io 2.4 other 2.8 s)
segments  seq read 512k qd32              1715 MiB/s      3430 IOPS   p50    8191 us  p99   24640 us   cpu   7.08 s/GiB 3454.6 us/IO (client 13.1 server 11.5 io 2.1 other 1.6 s)
segments  rand read 4k qd128               365 MiB/s     93335 IOPS   p50    1356 us  p99    3084 us   cpu  48.79 s/GiB  186.1 us/IO (client 40.8 server 34.6 io 6.8 other 4.7 s)
segments  rand read 64k qd32              1713 MiB/s     27405 IOPS   p50    1090 us  p99    2455 us   cpu   9.23 s/GiB  563.5 us/IO (client 32.5 server 31.2 io 6.2 other 7.3 s)
segments  rand write 4k qd128              643 MiB/s    164611 IOPS   p50      54 us  p99   19654 us   cpu  18.86 s/GiB   71.9 us/IO (client 49.7 server 5.3 io 2.2 other 2.0 s)
segments  rand write 4k fua qd1             14 MiB/s      3575 IOPS   p50     240 us  p99     380 us   cpu 211.06 s/GiB  805.1 us/IO (client 3.9 server 5.6 io 2.9 other 2.0 s)
segments  rand write 4k fua qd32            79 MiB/s     20267 IOPS   p50    1374 us  p99    2880 us   cpu 127.81 s/GiB  487.6 us/IO (client 19.4 server 18.7 io 6.1 other 5.2 s)
```

After grouped unit reads (reduce 543f599), read jobs only (`JOBS=seqwrite,seqread,randread,randread64k`):

```text
=== REDUCE=none
segments  seq write 512k qd32             1196 MiB/s      2392 IOPS   p50    8767 us  p99   53519 us   cpu   8.69 s/GiB 4243.2 us/IO (client 14.3 server 11.3 io 2.3 other 6.8 s)
segments  seq read 512k qd32              3921 MiB/s      7842 IOPS   p50    3968 us  p99    6824 us   cpu   4.63 s/GiB 2260.7 us/IO (client 8.0 server 8.9 io 0.0 other 1.7 s)
segments  rand read 4k qd128               730 MiB/s    186955 IOPS   p50     571 us  p99    2109 us   cpu  26.58 s/GiB  101.4 us/IO (client 41.2 server 45.8 io 0.0 other 7.8 s)
segments  rand read 64k qd32              2140 MiB/s     34247 IOPS   p50     854 us  p99    2223 us   cpu   7.57 s/GiB  461.8 us/IO (client 32.7 server 38.8 io 0.0 other 7.6 s)
=== REDUCE=lz4
segments  data reduction Reduce { compress: Lz4, unit: 8, zeros: false, dedup: false }, data from /dev/shm/reduce/db.sqlite
segments  seq write 512k qd32             1714 MiB/s      3428 IOPS   p50    5688 us  p99   38136 us   cpu   6.39 s/GiB 3122.6 us/IO (client 13.7 server 6.6 io 2.1 other 3.2 s)
segments  seq read 512k qd32              5030 MiB/s     10060 IOPS   p50    2976 us  p99    6886 us   cpu   3.22 s/GiB 1573.5 us/IO (client 7.0 server 5.1 io 0.0 other 0.8 s)
segments  rand read 4k qd128               319 MiB/s     81563 IOPS   p50    1398 us  p99    3295 us   cpu  56.52 s/GiB  215.6 us/IO (client 40.5 server 40.4 io 0.1 other 6.9 s)
segments  rand read 64k qd32              2750 MiB/s     43997 IOPS   p50     624 us  p99    1752 us   cpu   5.61 s/GiB  342.3 us/IO (client 36.6 server 32.8 io 0.0 other 5.8 s)
```

## ublk write-back vs write-through (W11, 2026-12-04)

`owfs-ublk map --write-through` vs the default (volatile write cache, the
kernel sends FLUSH/FUA). Throwaway cluster on the dev server
(`scripts/bench-cpu-rdma.sh 4`: 5 chunk servers on tmpfs images, 3+2, 64 KiB
chunks, RDMA on rocep65s0f0), 4 volumes, fio direct io_uring, SIZE=2G; QD1 rows
on one volume. CPU-s/GiB covers the ublk servers plus the chunk servers.
Branch rdma at a090318 (phase2 9ebdf01 + W11). Stripes' Session-side W11 is not
merged yet, so write-through here is the ublk side: every write goes to the
session as FUA.

| Segment volumes | write-back | write-through |
|---|---|---|
| seq write 1M qd32 | 0.68 GiB/s, 5.6 CPU-s/GiB | 0.66 GiB/s, 5.6 |
| seq read 1M qd32 | 6.23 GiB/s | 5.71 GiB/s |
| rand write 4k qd1 | 29.5k IOPS, 30 µs, 13.7 CPU-s/GiB | 5.8k IOPS, 166 µs, 146 |
| rand write 4k qd64 | 455k IOPS (1.74 GiB/s), 9.1 CPU-s/GiB | 76k IOPS (0.29 GiB/s), 49.6 |
| rand read 4k qd1 / qd64 | 93 µs / 348k IOPS | 90 µs / 360k IOPS |

| Stripe volumes | write-back | write-through |
|---|---|---|
| seq write 1M qd32 | 0.67 GiB/s, 6.3 CPU-s/GiB | 0.42 GiB/s, 10.7 |
| seq read 1M qd32 | 3.68 GiB/s | 3.44 GiB/s |
| rand write 4k qd1 | 3.8k IOPS, 259 µs | 2.4k IOPS, 416 µs |
| rand write 4k qd64 | 9.8k IOPS, 436 CPU-s/GiB | 5.6k IOPS, 558 CPU-s/GiB |
| rand read 4k qd1 / qd64 | 85 µs / 372k IOPS | 87 µs / 376k IOPS |

Reading:
- Reads don't change. Large sequential writes cost little on segments
  (1 MiB writes fill segments anyway) and about 40% on stripes.
- Small writes pay one durable round trip each: segment write-through at qd1
  is 166 µs (vs 30 µs buffered), and at qd64 a sixth of write-back's IOPS. The
  chunk servers' CPU per GiB rises 10× because every 4 KiB FUA write becomes
  its own small segment write. Group commit of concurrent FUA writes (stripes'
  WAL group commit, the same idea for the segment log) is where this improves.
- Stripe random writes are slow in both modes (read-modify-write of whole
  stripes, about 440 CPU-s/GiB even buffered). That's the stripe layout, not
  write-through.
- Sequential writes at 0.68 GiB/s are the tmpfs/64 KiB-chunk throwaway
  cluster's limit with 4 volumes, the same in both modes; compare with the
  live cluster's rows above, not with this table.
- Run with chunk server images ≥ 24G (the script's default). With 12G the
  write-back qd64 run filled the cluster (26 GiB in 15 s). Segment write-back
  then retried forever ("only 0 of 4 required shards were written",
  new epoch, repeat) instead of failing the writes, and its ublk servers
  couldn't finish their write-back to unmap.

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

## Node failure as seen by a client (W4, failbench, 2026-12-04)

`cargo run --release -p owfs-volume --example failbench` (in-process: 6
chunk servers on tmpfs behind fault proxies, 3+2, manager health loop every
2 s, one session at qd 1; node 2 fails 3 s in; each case in its own
process). `kill` = process gone, `blackhole` = host silent. Branch latency
on phase2 d5173ff (perf's wire timeouts + circuit breaker); before = phase2
2df2436. 0 errors in every case now.

| case | longest request, before | now | the remaining wait |
|---|---|---|---|
| segments read, blackhole | 20 s | 3.0 s | 3 s read timeout, then parity |
| segments write (FUA), blackhole | hung (5 of 6 runs) | 10.1 s | `put_segment` waits for the 5th shard's 10 s put timeout after quorum |
| stripes read, blackhole | 10 s | 3.0 s | 3 s read timeout |
| stripes write (FUA), blackhole | 20 s | 10.1 s | idle write-back in the session tick, under the cache write lock |
| all `kill` cases | ≤ 0.11 s | ≤ 0.12 s | reconnects |

Rerun of the write cases on phase2 7fa7f2a (reduce's quorum + grace in
`put_segment`, resil's parallel manager probes), `OPS=write OBSERVE_SECS=40`,
one exclusive session, 0 errors:

| case | longest, d5173ff | 7fa7f2a | stages of the slow requests now |
|---|---|---|---|
| segments write, blackhole | 10.1 s | 11.0 s | `session.write` max 10.7 s with `wire.delete` max 9.7 s; `seglog.flush` no longer among them |
| stripes write, blackhole | 10.1 s | 10.1 s | `session.write` and `wire.put` (9.7 s); `session.tick_locked` no longer among them |
| segments write, kill | 0.12 s | 0.08 s | |
| stripes write, kill | 0.10 s | 0.02 s | |

The straggler wait is gone, but the worst write didn't get shorter: the
segment write now waits behind the session's `purge` deleting freed chunks
on the silent node under the cache read lock (reduce's diagnosis, @cleaner),
and the stripe write waits out a 10 s put timeout itself. Healthy stripes
FUA writes got faster in the meantime: p50 3.0 ms → 0.57 ms.

A request pending 20 s can dump every task's async backtrace: build with
`RUSTFLAGS="--cfg tokio_unstable"` and `--features taskdump` (Linux; use a
`CARGO_TARGET_DIR` outside the tree, remote.sh's rsync deletes others).

## Small files: packed vs striped (posixfs P3, 2026-12-04)

`scripts/bench-smallfiles.sh` (owfs-posix, no FUSE): a private cluster of
6 chunk servers on image files in /tmp (tmpfs), 4+2, default 64 KiB
chunks; 4000 files, 16 concurrent writers; then a fresh client reads them
all. Exclusive run, kernel 7.0.0-44, 32 cores. Chunk stores on tmpfs, so
this compares software paths, not drives.

| per file | striped | packed (file logs) |
|---|---|---|
| 4 KiB create+write+close | 3411 files/s | 3881 files/s (+14%) |
| 4 KiB open+read+close | 6775 files/s | 8011 files/s (+18%) |
| 64 KiB create+write+close | 3726 files/s | 3040 files/s (−18%) |
| 64 KiB open+read+close | 7172 files/s | 5768 files/s (−20%) |

- Both are bound by metadata round trips (~4 ms per file per writer for
  create, commit, close), not by data.
- At 64 KiB chunks a file-log segment holds 63 data blocks (one shard is
  one chunk, as for volumes), so group commit has little room: about 3
  files of 64 KiB per segment, and each file's run is read as k range
  reads. Larger segments for file logs (shards of several chunks' size)
  are the next lever; then fewer round trips per file (create+open,
  commit-on-close in one call).
- The first packed write after a metadata leader change waits out the
  leader's lease grace (10 s) to take its file log's lease; the bench
  warms up untimed.

Rerun after reusing the inode a create/open just fetched (no second
`inode` call, no `file_map` for an empty packed file; 3 of ~9 round trips
per small file): 4 KiB create 3686 striped / 4183 packed files/s, read
7649 / 8758; 64 KiB create 3963 / 3473, read 7858 / 5284. About +8% on
creates for both layouts; the rest of the ~4 ms per file is the commit
(Raft) and the data puts.

## Segment volumes in steady state: the cleaner (2026-12-04)

`crates/owfs-volume/examples/steadybench.rs`: in-process cluster, 5 v3 chunk
servers on 4 GiB /dev/shm images (19.7 GiB raw), 3+2, 64 KiB chunks. The
volume is sized so a sequential fill takes the given share of the drives
(everything counted: parity, summaries, chunk headers), then random
overwrites at qd 64 for 30 s. "Steady" = mean of the second half. Write amp
= bytes to the drives / guest bytes (3+2 alone is 1.81). Space× = sealed
capacity / live data. `OWFS_CLEAN_GRACE_MS=1000` (v1 ignores it: fixed
30 s). Exclusive, back to back: v1 = cleaner as of 0129be9, v2 = branch
cleaner 7c7ff87, same bench code.

| Fill | Overwrites | v1 | v2 guest MiB/s | v2 write amp | v2 cleaner moved MiB/s | v2 space× | v2 CPU-s per guest GiB |
|---|---|---|---|---|---|---|---|
| 50% | 4k | wedged at 6 s (drives 94%, writes hang) | **107.5** (27.5k IOPS) | 4.1 | 78 | 1.88 | 34 |
| 70% | 4k | wedged at 3 s (94%) | **51.1** (13.1k IOPS) | 6.8 | 118 | 1.36 | 60 |
| 85% | 4k | wedged at 3 s (100%) | **17.8** (4.6k IOPS) | 24.0 | 210 | 1.12 | 203 |
| 50% | 64k | not run | **440** | 2.6 | 188 | 1.80 | 16 |
| 70% | 64k | not run | **204** | 4.7 | 317 | 1.35 | 32 |
| 85% | 64k | wedged at 3 s (100%) | **60** | 15.1 | 440 | 1.11 | 108 |

Over time (MiB/s guest / raw used %, 3 s intervals):
- v2 50% 4k: 707/71 614/90 179/94 116/93 127/98 80/94 69/97 128/97 131/93
- v2 85% 4k: 351/98, then 0 for ~15 s while the cleaner digs out of the
  post-fill overshoot, then 12/96 26/95 17/95 33/94
- v2 85% 64k: 366/97, 0 for ~9 s, then 18/95 83/95 77/95 82/95 32/95 25/95
- v1 (4k at 50/70/85%, 64k at 85%): full speed until the drives fill
  (3–6 s), then nothing until the 110 s timeout.

Reading:
- v1 can't sustain random overwrites at any fill: it reclaims one 48 MiB
  epoch per lease tick inside the tick, so the drives fill and writes hang.
- v2's steady state follows the LFS curve: cleaning cost grows as
  u/(1−u) of the victims (≈ 0.4 at 50% fill, ≈ 0.87 at 85%), so the
  cleaner moves 0.7× to 12× the guest data. At 85% the cluster is near its
  limit with a 5% reserve; real deployments over-provision more.
- Space came from two non-obvious costs: (1) a map checkpoint per freed
  batch cost as much as cleaning won back at 85% (a randomly overwritten
  map is ~40 B per 4k block: 500k–1.3M extents, 20–50 MB per dump) — victims
  older than the latest checkpoint are now freed without one; (2) passes
  sized by count either starved writes (seven 87%-live victims = ~500 MB
  moved before anything is freed) or cleaned too slowly at 50% — they're now
  sized by what they move (a quarter of the room).
- Max latency stays high at 85% (seconds, while a pass's relocations hold
  the write budget at zero); the catch-up stall after a sequential fill is
  inherent to starting with no garbage.
- Hot/cold separation: see the skewed runs below.

**Skewed overwrites (2026-12-05).** `HOT=0.9/0.1`: 90% of overwrites hit
the first 10% of the volume. Same setup, 4k, cleaner 79e6365, exclusive,
back to back with uniform:

| Fill | Workload | guest MiB/s | write amp | cleaner share (÷ 1.81) | CPU-s per guest GiB | max ms |
|---|---|---|---|---|---|---|
| 70% | uniform | 50.3 | 6.65 | 3.7 | 59 | 1470 |
| 70% | 90/10 | **239.7** | 2.69 | 1.5 | 21 | 1429 |
| 85% | uniform | 19.9 | 21.6 | 12 | 182 | 18604 |
| 85% | 90/10 | **86.6** | 6.19 | 3.4 | 48 | 2737 |

Skew already gives 4.4–4.8× the uniform throughput: cost-benefit picks the
hot epochs that empty fast, and relocated (cold) blocks go to cleaner-only
segments, so they don't mix with hot guest writes again. That's most of
what LFS's hot/cold separation buys. At 70% the cleaner adds half the
3+2 cost on top. At 85% a guest-write temperature split could maybe take
the 3.4 toward 2. That would need per-block heat state (on maps of 0.5–1.3M
extents) and a second open guest stream per writer. Not worth it now
(decisions.md).

## Small I/O: placement and polling (poll, 2026-12-04)

`scripts/bench-poll.sh 8`: 5 chunk servers each on a 16 GiB polled null_blk
RAM device (`CS_DEV=nullb`; no drive in the way), 1 meta, 3+2, 64K chunks,
8 segment volumes, RDMA, 4 KiB random I/O at qd per volume. `FRONT=direct`:
8 polldrive clients (same Session and runtime as owfs-ublk, no ublk).
CPU = utime+stime of every owfs thread, per I/O ("owfs"), plus the whole box.
Writes ack from the client buffer (7–9 µs at qd1), so read numbers are the
cleaner signal; write IOPS vary ±15% run to run.

**Per-CCD chunk servers** (EPYC 73F3, CCD k = CPUs 2k,2k+1,2k+16,2k+17;
chunk server k on CCD k, clients on CCDs 5–7), two alternating runs, mean:

| randread 4k ×8 | default IOPS / owfs µs/IO | per-CCD | change |
|---|---|---|---|
| qd1 | 108k / 74.6 | 110k / 72.2 | −3% CPU |
| qd16 | 312k / 54.5 | 376k / 46.5 | +21% IOPS, −15% CPU |
| qd64 | 434k / 47.7 | 655k / 32.3 | +51% IOPS, −32% CPU |

randwrite owfs µs/IO −15% / −17% / −10% (qd1/16/64). Use
`OWFS_CPUS=l3:<k>` for chunk server k.

**Polling modes** (default placement, one run, Run A):

| randread 4k ×8 | default | spin 50 µs | SQPOLL |
|---|---|---|---|
| qd1 IOPS / µs / box CPU-µs/IO | 111.5k / 71 / 112 | 118.8k / 67 / 123 | 97.4k / 82 / 149 |
| qd16 | 310k / 412 / 63 | 348k / 367 / 70 | 323k / 396 / 75 |
| qd64 | 496k / 1029 / 47 | 489k / 1047 / 54 | 350k / 1458 / 69 |

IOPOLL (`OWFS_IO_IOPOLL=1`) on null_blk: within noise of default.
Pinning every thread (`OWFS_PIN=1`, 3 workers) on top of per-CCD: a few µs
less CPU at low qd, −35% write IOPS at qd64.

**ublk front end** (busy box), per-CCD chunk servers + 8 ublk servers on
CCDs 5–7: randread qd64 331k → 347k, owfs 56 → 50 µs/IO; randwrite qd16
581k → 410k (the ublk servers are short of CPU). Per read at qd1 the ublk
server costs 67 µs of CPU and the chunk servers 35.

**Client (ublk) threads, round 2** (null_blk chunk stores, no CPU sets,
fresh cluster per config, alternating repeats; `UBLK_THREADS` = tokio
workers per owfs-ublk process, default 4; `UBLK_ENV=OWFS_RDMA_CONNS=1`
= one RDMA connection per chunk server instead of 2). Profile at qd1 read:
63% of owfs-ublk CPU is in the kernel (`schedule` 29%, `io_uring_enter`
20%, `epoll_wait` 16%, futex 8%, eventfd `write` 7%); each read sleeps and
wakes about three times in the client.

8 volumes (box saturated), client CPU µs per 4k read (IOPS):

| randread 4k ×8 | 4 workers (default) | 2 workers | 1 worker | 1 worker + 1 conn |
|---|---|---|---|---|
| qd1 | 68.7 (78k) | 66.4 (80k) | 52.1 (84k) | 51.9 (84k) |
| qd16 | 40.0 (293k) | 37.1 (306k) | 34.6 (298k) | 33.5 (310k) |
| qd64 | 37.3 (325k) | 34.9 (329k) | 30.4 (321k) | 28.7 (335k) |

1 MiB, qd32 ×8: read 5.6 → 6.4–6.6 GiB/s and write 3.1–3.6 → 3.4–3.9
GiB/s with 1 worker, client CPU per I/O −37–40% (all from the worker
count; one connection changes nothing at 1 MiB). Client RDMA completion
spinning (`OWFS_RDMA_SPIN=20`: 86 µs per qd1 read) and a polling thread
(`OWFS_RDMA_SPIN=1`: 65 µs) are worse than completions on the worker.

1 volume alone, the opposite: 1 worker caps it (1 MiB read 4.6 → 2.0
GiB/s, 4k randread qd128 133k → 85k IOPS) though each read costs 23 µs of
client CPU instead of 40. Busy threads are cheap per I/O, idle ones are
not: the default stays 4 workers; a host that maps many volumes should set
`OWFS_THREADS=1` (or 2) for owfs-ublk.

**One owfs-ublk process for the host, round 3** (`owfs-ublk host`, opt-in;
bench-poll `UBLK_HOST=1`; null_blk stores; hedged reads off
(`OWFS_READ_HEDGE_MS=0`) in every config, see below). A shared multi-thread
runtime is slower than a process per volume (8 volumes, 4k randread qd16:
136k with 4 workers, 217k with 8, vs 278k; writes 198k / 296k vs 526k),
because every volume's tasks now steal from one another. The first profile
also showed 14% of the daemon's CPU in `memmove`: tokio copying the whole
request future on every spawn from a queue thread; `run_req` now boxes it
on the worker (applies to volume processes too). Per-core runtimes
(`OWFS_UBLK_HOST_CORES=16`, a device's requests stay on its queue's core
unless that core has 8 more in flight than the next), per-device clients:

| | process per volume | per-core daemon |
|---|---|---|
| 8 volumes, 4k randread qd1: IOPS / client µs per I/O | 70k / 69 | 68k / 60 |
| qd16 | 286k / 42 | 221–265k / 44–46 |
| qd64 (reads-only run) | 339k / 35 | 335k / 39 |
| 8 volumes, 4k randwrite qd16 | 521k / 26 | 484k / 27 |
| 1 volume, 4k randread qd128 | 153k / 36 | 174k / 30 |
| 1 volume, 1 MiB read qd32 | 4.0 GiB/s / 1017 | 4.5 GiB/s / 720 |
| 1 volume, 1 MiB write qd32 | 2.2 GiB/s | 1.3 GiB/s |

Sharing the data clients across devices (`OWFS_UBLK_HOST_SHARE=1`) cost
another 9–10% of 4k read IOPS; more RDMA connections per chunk server
(8) cost 20%. Default stays a process per volume.

The lone-volume 1 MiB write loss is not the segment build. With reduce's
`OWFS_SEG_BUILD_OFFLOAD_KB=512` (full segments built on the blocking pool,
15a5474, phase2 d62529e), per-core daemon, on / off alternated twice: 1
volume 1 MiB write qd16 1538 / 1615 vs 1559 / 1551 IOPS (≈1.5 GiB/s either
way), 8 volumes 4k randwrite qd16 447k / 464k vs 442k / 455k. The chunk
servers spend ~3.1 ms CPU per 1 MiB write against ~1.1 ms in owfs-ublk, so
the cap is elsewhere; plain builds stay inline (reduce's default).

**Read IOPS at qd64 right after random writes.** With randwrite jobs just
before, 4k randread qd64 (process per volume) gave 171–223k at 83–114 µs of
owfs CPU instead of 339k at 55 µs in a reads-only run. Hedged reads
(`OWFS_READ_HEDGE_MS`, default on) account for about half of the gap at
qd64 (177k → 223k when off): queueing pushes most shard reads past the
hedge threshold, and each hedge adds k shard reads.

Reruns as readpath's hedging fixes landed (8 volumes, writes before reads,
on / off alternated twice): with the hedge budget (3135a4a) qd64 on 216–223k
vs off 244k (−10%); hedging only nodes above 1.5× their peers' median
(a7a045b) 221–228k vs 237–239k (−5%); slow = 4× peers' median in two
100 ms windows running, budget in shard reads (2cac114, phase2 22bcffa)
**289k / 284k vs 298k / 276k: no difference**, qd16 209k / 217k vs
210k / 213k, owfs CPU per read within 2%. The rest of the after-writes
drop is fragmentation (readpath). Box load 21–36 during the last run, so
compare on/off pairs, not the absolute numbers with earlier runs.

**Request future size (`lat::timed`, 2026-12-05).** A perf profile of
owfs-ublk (8 volumes, 4k randread qd16) had `memmove` at 9.6% self (12.5%
with children). `-Zprint-type-sizes` showed why: `lat::timed` was an
`async fn`, which keeps its argument's slot after moving it into a local,
so each timing layer doubled what it wrapped (`put_inner` 2,472 B →
`guarded` 4,984 → `timed` 10,008; `SegVolume::read` 11,136 → `Data::read`
22,400 → `Session::read` 45,024), and every ublk request copies that state
into its box. As a plain `Timed<F>` future, ublk's `handle` future is
6,528 B instead of 45,096. Old/new binaries alternated twice (8 volumes,
null_blk stores, box load 18–25):

| owfs-ublk µs CPU per I/O (IOPS) | old | new |
|---|---|---|
| randwrite qd1 | 45.7 / 44.2 (158k / 174k) | 41.0 / 41.5 (192k / 189k) |
| randread qd1 | 77.5 / 78.9 (69k / 68k) | 74.7 / 72.1 (70k / 71k) |
| randwrite qd16 | 28.2 / 26.0 (198k / 427k) | 23.6 / 22.2 (450k / 542k) |
| randwrite qd64 | 28.5 / 23.6 (197k / 508k) | 23.4 / 21.1 (497k / 600k) |
| randread qd16, reads only | 37.9 / 37.2 (295k / 266k) | 36.6 / 35.8 (301k / 305k) |
| randread qd64, reads only | 35.4 / 35.4 (316k / 316k) | 29.9 / 33.8 (316k / 328k) |

(In the run with writes first, qd64 reads were lower for the new build
because it had written more, the after-writes effect above; reads-only is
the clean comparison.) `WireClient::guarded` still doubles `put_inner`
(owfs-wire, perf's).

## FUSE mount, with and without the kernel writeback cache (posixfs, 2026-12-04)

`scripts/bench-fuse.sh`: private cluster as above (tmpfs chunk stores,
4+2, 64 KiB chunks), one owfs-fuse mount, fio psync at queue depth 1, one
job, 20 s each, page cache dropped before reads, `end_fsync`. Exclusive run.
The files are big, so they're striped (the first 8 MiB buffer switches a
new file to stripes).

| fio | default | `--writeback-cache` |
|---|---|---|
| 1 MiB seq write | 477 MB/s | 610 MB/s |
| 1 MiB seq read | 507 MB/s | 525 MB/s |
| 4 KiB rand write | 1574 IOPS (6.1 MB/s) | 8580 IOPS (33.5 MB/s) |
| 4 KiB rand read | 10482 IOPS | 10281 IOPS |

- Without writeback every write(2) is a FUSE round trip into the daemon
  (~0.64 ms per 4 KiB write at qd 1; not yet broken down); with it the kernel collects pages and sends big
  writes: 5.5× on small random writes.
- Writeback cache is single-client only (design-posixfs.md §5.1: Linux
  ignores the server's size for cached files), so it stays opt-in.
- Reads are the same either way: qd-1 4 KiB reads at ~95 µs each are the
  daemon plus one range read.

## qd-1 latency breakdown: where the time goes (live cluster, phase2 ebc931a, RDMA, 2026-12-04)

`sudo LAT=1 TRANSPORTS=rdma scripts/bench-latency.sh` (6 s per job, one
exclusive session) against the shared cluster (5 chunk servers on the
KIOXIA drives, 3+2, ublk client /usr/bin/owfs-ublk). Every owfs process
recorded `owfs_core::lat` stages while the run lasted. Instrumentation
overhead, LAT off vs on in the same session: read4k 179.7 vs 180.9 µs mean
(+0.7 %), dsync4k 186.8 vs 178.3 µs: within run-to-run noise.

### Segments, random 4k read: 180.9 µs mean (p99 235)

| layer | µs | share | stage arithmetic |
|---|---|---|---|
| fio + kernel (io_uring, ublk driver) | 11.4 | 6 % | fio − ublk.total |
| ublk: ublk thread → tokio handoff | 9.5 | 5 % | ublk.queue_to_tokio |
| ublk: user copy + rest | 7.4 | 4 % | ublk.total − handoff − task |
| session + seglog lookup | 7.0 | 4 % | ublk.task − wire.get_range |
| wire client + RDMA network | 18.7 | 10 % | wire.get_range − srv.rdma.total |
| chunk server request handling | 17.4 | 10 % | srv.rdma.total − store.get_range (dispatch 2.0) |
| store + io engine (queue 5.8, reap) | 15.8 | 9 % | store.get_range − io.dev.read |
| **drive read** | **93.7** | **52 %** | io.dev.read |

### Segments, random 4k O_DSYNC write (FUA): 178.3 µs mean (p99 257, p99.9 963)

| layer | µs | share | stage arithmetic |
|---|---|---|---|
| fio + kernel | 10.9 | 6 % | fio − ublk.total |
| ublk (handoff 9.4, copy 1.8, rest) | 20.2 | 11 % | ublk.total − session.write |
| session + seglog append | 6.0 | 3 % | session.write − seglog.flush |
| **waiting for the slowest of 5 shard puts + log-writer handoff** | **31.6** | **18 %** | seglog.flush − mean wire.put |
| wire client + RDMA network (put) | 34.1 | 19 % | wire.put − srv.rdma.total |
| chunk server request handling | 15.5 | 9 % | srv.rdma.total − store.put |
| store.put: data ‖ index write, *then* flush | 60.0 | 34 % | io.write 32.4 (dev 22.2) + io.flush 22.5 (dev 10.9) |

Drive time is 52 % of a read but only ~19 % of a synced write (dev.write
22 + dev.flush 11 µs); the rest of the write is software and waiting.

### Tails and stripes

- **Segments: the session tick stalls all I/O for up to 0.4 s, healthy.**
  `session.tick_locked` under write4k/fsync4k: mean 200 ms, max 403 ms;
  `session.maintain` (the cleaner) is 92 % of it. It runs with the cache
  *write* lock held, so every read/write waits (fsync4k session.read
  p99.9 = 218 ms). Once per tick (3.3 s) while the cleaner has work.
- **Stripes 4k write: 332 µs mean, p99 2.5 ms.** Per 4k write: 5 puts,
  2.8 gets, 4.9 deletes. store.put 553 µs mean (segments: 60), deletes
  263 µs mean / p99 1.3 ms on the critical path. dsync4k p99 5.3 ms and
  the fsync p99 5.1 ms both come from `stripes.flush` p99 4.7 ms.
- Stripes 4k read: 173 µs, same shape as segments (drive 94 µs).
- ublk + session floor (unwritten blocks): 25.8 µs mean; 7.8 µs of it is
  the ublk → tokio handoff.

### Proposed fixes, by owner (estimated saving per request)

1. **@reduce: ack a segment at write quorum.** `put_segment` waits for all
   5 shards; k+1 = 4 make it durable. The wait for the slowest is 31.6 µs
   mean (and the p99.9 of 963 µs); also W4 (10 s → ms with a silent node).
   Estimate −10 to −20 µs mean, most of the p99.9.
2. **@perf: one device op per store put.** store.put writes data ‖ index,
   then issues a flush (22.5 µs, dev 10.9). Write with FUA (RWF_DSYNC /
   NVMe FUA on the io_uring write) and drop the separate flush, or let
   group commit cover it. Estimate −15 to −20 µs on every synced write.
3. **@rdma / @perf: wire round trip.** 18.7 µs (read) and 34.1 µs (4k
   put) between client and server stages, beyond server time; an RDMA
   round trip is ~5 µs. Check client completion handling (event wake vs
   busy poll), payload copies on put. Estimate −10 to −25 µs.
4. **@perf: server overhead.** 15–17 µs between srv.rdma dispatch and
   store, and the io engine adds 13 µs over the drive (queue 5.8 µs,
   reap). Polled NVMe queues are on; poll completions in the driver
   thread. Estimate −5 to −10 µs.
5. **@rdma: ublk → tokio handoff 9.5 µs** per I/O (5 % of a read, 30 % of
   the unwritten-block floor). Serve on the ublk queue thread (per-queue
   current-thread runtime) or spin briefly before parking. Estimate −5 to −8 µs.
6. **@cleaner: no cleaning under the cache write lock.** Up to 403 ms
   stalls of all I/O on a healthy cluster. Move blocks through the `&self`
   write path with a conditional map update; take exclusivity only for
   the final swap.
7. **@stripes: deletes off the write path; stripes.flush tail.** 4.9
   deletes per 4k write at 263 µs mean / 1.3 ms p99; flush p99 4.7 ms.
   Batch superseded-chunk deletes in the background; find the flush tail
   (idle write-back under the cache write lock, 2–6 ms, is part of it).

Together 1–5 are roughly 45–80 µs of a 178 µs synced write, and 20–40 µs
of a 181 µs read (whose floor is the drive's ~94 µs).

## Stripe volumes, before/after the stripes branch (2026-12-04)

`scripts/bench-stripes.sh 8`: throwaway cluster per run (1 meta, 5 chunk
servers on tmpfs at 172.16.1.12, 3+2, 64 KiB chunks), 8 stripe volumes,
one fio job per volume (seq 1M qd32, rand 4k qd64 and qd1), SIZE=1G,
RUNTIME=8, exclusive, release builds back to back. **base** = phase2
5ef899e; **this** = stripes 5737714 (copies cut, RMW prefetch, concurrent
NBD writes, WAL group commit, W11, W1; phase2 9ebdf01 merged, so rdma
87e7215's shared RDMA pool is in). CPU-s/GiB covers every process of the
cluster plus fio and kernel time.

| front end | job | base GiB/s or IOPS | CPU-s/GiB | this | CPU-s/GiB |
|---|---|---|---|---|---|
| ublk | seq write 1M qd32 | 0.68 GiB/s | 7.19 | 0.70 GiB/s | 7.56 |
| ublk | seq read 1M qd32 | 3.57 GiB/s | 4.13 | 3.76 GiB/s | 4.38 |
| ublk | rand read 4k qd64 | 424k | 12.6 | 425k | 13.8 |
| ublk | rand write 4k qd64 | 10.1k | 412 | 11.6k | 434 |
| ublk | seq rewrite 1M qd32 | 2.29 GiB/s | 7.76 | 2.10 GiB/s | 8.91 |
| ublk | rand write 4k qd1 | 9.5k (829 µs) | 413 | 11.1k (706 µs) | 423 |
| nbd | seq write 1M qd32 | 0.68–0.76 GiB/s | 7.5 | 0.70 GiB/s | 6.1–7.7 |
| nbd | seq read 1M qd32 | 0.25–0.37 GiB/s | 4.7–5.3 | 0.06–0.08 GiB/s (shared RDMA pool); **1.88 GiB/s with OWFS_RDMA_SHARED=0** | 5.1 |
| nbd | rand write 4k qd64 | 3.5–5.0k | 421–449 | 1.2–2.5k | 420–448 |
| nbd | rand write 4k qd1 | 7.2k (1096 µs) | 415 | 9.9k (793 µs) | 432 |
| nbd write-through | rand write 4k qd1 | – | – | 6.1k (1301 µs) | 563 |
| nbd write-through | rand write 4k qd64 | – | – | 3.8k | 392 |

Reading:
- qd1 4k writes: 17% (ublk) to 38% (NBD) more IOPS and lower latency on both front ends
  (writes take only the cache lock; group commit).
- Large sequential writes sit at ~0.7 GiB/s in both builds on this setup
  (8 volumes, 64-stripe dirty limit, 2 batches in flight): the next target.
- A 4k random write costs ~420 CPU-s/GiB in both builds (~1.7 ms CPU per
  write): each one rewrites its whole 192 KiB stripe (read 3 shards, write
  5), ~2.3 CPU-s per GiB moved through the chunk servers. Only partial-stripe
  updates would change that order of magnitude.
- NBD seq read: the shared RDMA client pool (rdma 87e7215) starves one NBD
  server carrying 8 volumes (perf: extent-allocator Mutex + Notify). With
  per-connection pools it is 5–7× the base. Reported to rdma;
  bench-stripes.sh now defaults to OWFS_RDMA_SHARED=0.
- NBD 4k qd64 random writes, follow-up run (same setup, both builds):

  | transport | base | this |
  |---|---|---|
  | TCP (`OWFS_RDMA=off`) | 6.7k IOPS, seq read 2.29 GiB/s | **7.7k IOPS**, seq read 2.48 GiB/s |
  | RDMA, per-connection pools | 3.6k IOPS, seq read 0.31 GiB/s | 2.1k IOPS, seq read **4.13 GiB/s** |

  Over TCP the branch beats base. Over RDMA, small writes from one process
  carrying 8 volumes are slower than over TCP *in both builds*: 2 RDMA
  connections per chunk server shared by 8 × 64 concurrent requests.
  Concurrent NBD writes push harder on it. That is the RDMA client's
  concurrency, reported to rdma. RDMA uses about 40% less CPU per GiB
  (400 vs 645 CPU-s/GiB).
- Write-through (W11) costs 39% of qd1 write IOPS over NBD (one log append
  per write) and nothing at qd64 (group commit shares appends).

### Write-back knobs (stripes, 2026-12-04, ublk, 8 volumes, same setup)

| setting | seq write 1M qd32 | seq rewrite 1M qd32 |
|---|---|---|
| default (2 batches, 32 parallel, 64 dirty stripes) | 0.73 GiB/s | 2.08 GiB/s |
| `OWFS_WRITEBACK_BATCHES=4` | 0.67 | 2.14 |
| `OWFS_WRITEBACK_PARALLEL=64` | 0.66 | 2.04 |
| `MAX_DIRTY=256` | 0.68 | 2.26 |
| 4 batches + 256 dirty | 0.69 | 2.30 |

The pipeline depth isn't the limit: none of them moves the first write, and
rewrite gains at most ~10%. The 3× gap between the first write and a
rewrite of the same data (both write new stripe versions) isn't CPU: the
two profiles are nearly identical (`kernel_init_pages` 1.3%, so not tmpfs
page zeroing), and per-write latency is 3× higher. Rewrite frees the old
versions, so the store reuses space; the first write allocates fresh space.
Looks like waiting on the chunk store side (reported to perf). **Rewrite is
this setup's steady-state write number**
(2.1–2.3 GiB/s on ublk at ~9 CPU-s/GiB), and that is where the remaining
CPU work is.

### EC encode without zero-filling data shards (stripes, 2026-12-04)
ublk, 8 volumes, same setup, two rounds, `prev` = before the owfs-ec change:
front-end (owfs-ublk) CPU on seq rewrite 3.21 / 3.26 → 3.10 / 3.07 CPU-s/GiB
(~4–5%), on first write 3.36 / 3.03 → 3.12 / 3.10; throughput unchanged
(rewrite 2.07–2.14 GiB/s). The rest of the front end's ~3.1 CPU-s/GiB is
mostly copies: ublk buffer → stripe slot, slot → shards, shards → wire/RDMA
pool. Removing the latter two needs a wire PUT that sends from borrowed
shards (owfs-wire's API).

## Segment read path, before/after the readpath branch (2026-12-04)

In-process volbench (`scripts/bench-readpath-vol.sh`): one segment volume
(3+2, 64 KiB chunks, so 192 KiB segments) on 5 in-process chunk servers on
/dev/shm images, over TCP; client runtime 4 workers; filled by a 6 s
sequential write, then read. Base = phase2 f55270a (the last phase2
without readpath); new = readpath 78b1097. Builds ran back to back per
queue depth under the exclusive lock, in both orders; ranges are over
3–5 runs.

| workload | base | readpath | change |
|---|---|---|---|
| rand read 4k qd1 | 16.1–17.1k IOPS, p50 56–59 µs, 72–76 µs CPU/IO | 15.5–16.2k, p50 60–64 µs, 69–72 µs CPU/IO | −2…−7% (wait, not work) |
| rand read 4k qd16 | 82.0k | 86.5k | +5% |
| rand read 4k qd64, 2 GiB vol | 111–113k, p99 1.46–1.53 ms | 120–126k, p99 1.23–1.33 ms | **+8…+12%, p99 −13…−20%** |
| rand read 4k qd64, 8 GiB vol | 108.9k, p99 1.51 ms | 118.4k, p99 1.31 ms | **+9%** |
| seq read 512k qd32 | 2974–3127 MiB/s, 3.5–3.7 CPU-s/GiB | 2675–2767 MiB/s, 3.7–3.8 | −10…−12% |
| rand read 64k qd32 | 1684–1731 MiB/s | 1554–1610 MiB/s | −6…−8% |

- Wins: a random 4k read of a durable block is one range read into one
  buffer (no zero-fill, futures set or copy), and slow shards are hedged
  with a row rebuild. Both help most at depth, and in the tail.
- Costs: W1 checks every block against its integrity tag. With
  verification switched off (diagnostic build, not committed) seq read was
  +5% and 64k +4%; that is about half of the multi-block gap and is the
  price of the check (CRC32C of every byte read, ~0.2 CPU-s/GiB). The rest
  was per-shard-read overhead in the client, which these workloads are
  bound by (4 workers ~94–98% busy): `FuturesUnordered` tasks freed under
  glibc's arena locks, a mutex plus a sorted Vec per shard read for the
  slow-node signal, and a new tokio timer per completed shard for the hedge
  deadline (found by sampling stacks with gdb). Fixed in the commit after
  readpath c33b361 (table below); what's left of the gap is the CRC.

  | workload (in-process; ranges over 2–6 runs, both orders) | base f55270a | readpath c33b361 | with the fix |
  |---|---|---|---|
  | seq read 512k qd32 | 2976–3089 MiB/s | 2614–2719 | 2756–2897 (+6%) |
  | rand read 64k qd32 | 1698–1744 MiB/s | 1540–1593 | 1646–1651 (+5%) |
  | rand read 4k qd64 | 113k | 122–124k | 124k |
  | rand read 4k qd1 / qd16 | — | 15.8–15.9k / 82–84k | 15.7–15.8k / 82–84k |
- Fixed on the way, both W1: (1) the writer didn't know the tags of the
  segments it wrote and loaded each summary on first read (seq −32%,
  8ce7ebf); (2) the tag cache cleared itself at 16384 segments, so on an
  8 GiB volume most reads paid a serial summary read (qd64 −46%, 78b1097;
  now a 64 MiB per-volume budget with eviction, and misses load alongside
  the data).
- Open design question (posted for main): a random read of a segment
  whose tags aren't cached costs one extra parallel read. Volumes larger
  than the cache's ~16 GiB of tags see that on cold reads. Options: tags in
  the block map (~0.1% of data in RAM), a bigger budget, or verify only
  when cached.
- The ublk numbers: next section.

### 8 segment volumes through ublk over RDMA (2026-12-04)

`scripts/bench-readpath.sh` (throwaway cluster on tmpfs, 5 chunk servers,
3+2, 8 volumes of 2 GiB, fio io_uring, 8 s per job; `OPS=1` counts the
chunk servers' requests). Base = phase2 f55270a. Runs in both orders.

| workload | base | readpath a80effd | readpath, final |
|---|---|---|---|
| seq read 1M qd32 | 5.70–5.74 GiB/s, 4.07–4.13 CPU-s/GiB | 5.35–5.40, 4.42–4.47 | 5.56, 4.20 |
| rand 4k qd1 | 65.2–66.5k, 116–118 CPU-µs/IO | 65.2–65.8k | 65.5k, 117 |
| rand 4k qd16 | 265–278k | 256–257k (−4%) | 271k (=) |
| rand 4k qd64 | 335–368k, p99 7.4–9.1 ms | 314–330k (−6%), p99 6.5–7.0 | 335k, p99 8.6–8.8 |
| chunk-server requests per 4k read, qd64 | 1.00 | 1.18–1.21 | 1.05 |

- The first readpath build cost chunk servers ~4 µs more per read: not
  the server (base client + readpath chunk server = base), but the client
  sending 18–21% more requests. Swapping builds and counting requests
  split it: hedges 0.06 (a budget of 5% of reads, each hedge k = 3 shard
  reads) and reads around "slow" nodes 0.15 (a per-sample moving mean
  followed microsecond bursts, so some node always looked 4x slow). With
  both off: 349k, 1.00 requests, base's p99.
- Now: the hedge budget counts shard reads (≤5% extra), and a node is slow
  only after two 100 ms windows at 4x its peers' median. qd1/qd16 match
  base. qd64 keeps 0.05 extra requests for hedges (the budget, spent under
  saturation without a p99 gain there; `OWFS_READ_HEDGE_MS=0` turns it
  off). Seq is −3%: the integrity-tag CRC, as in-process.
- The script used to start its throwaway metadata server on 7300, where
  the installed cluster's listens: it failed to bind and the benchmark's
  requests went to the installed cluster (refused only by the token). It
  now uses 7590+ and refuses ports in use.

### Reconciling with poll's qd64 −45% (8 volumes, ublk, RDMA; 2026-12-04)

poll measured 4k random reads at qd64 on 8 volumes (512 outstanding)
falling from 320k to 177k IOPS on phase2 9d4cd6b/262c4bd, which carries
readpath 7b39071 but neither W1 cache fix. That loss has two causes, and
both are fixed:

| cause | where it shows | in-process evidence | fix |
|---|---|---|---|
| W1 tag cache cleared itself at 16k segments: every miss a *serial* summary read | volumes with more segments than that (poll's) | 8 GiB volume, qd64: 58k vs base 109k, CPU/IO 167 vs 92 µs (poll: 106 vs 57 µs) | 78b1097: byte budget with eviction, misses load alongside the data |
| hedge storm under load: late reads hedged, each adding k shard reads | many reads outstanding | qd512: hedging costs 14% on 7b39071 (120k vs 137k off) | 3135a4a budget (≤5% of shard reads), then hedge only a node above 1.5x its peers' median |

In-process now (2 GiB volume, 3+2, base phase2 f55270a):

| | base | readpath | readpath, hedging off |
|---|---|---|---|
| rand 4k qd64 | 108.9k | 114.9k (+6%) | 116.5k |
| rand 4k qd512 | 113.6k | 125.7k (+11%) | 129.4k |
| rand 4k qd64, 8 GiB volume | 108.9k | 118.4k (+9%) | — |

Hedging now costs 1–3% under uniform load (was 6–14%); it still pays off
against a genuinely slow node (test `slow_node_reads_are_hedged`). poll's
8-volume ublk rerun on the fixed tree is pending.

## Metadata groups: one vs. three on the same servers (metashard, W6, 2026-12-04)

`scripts/remote.sh bench 'cargo test --release -p owfs-client --test metashard bench_groups -- --ignored --nocapture'`
on dev-server (phase2 d9527ba + metashard 0401100), exclusive. 3 metadata
servers in one test process on 127.0.0.1, journals on sparse 1 GiB image
files in a tempdir. 64 clients in parallel, each doing 200 × (create +
setattr to 4 KiB) in its own directory of filesystem 0 = 25 600 metadata
ops per round. Round 1: everything in the root group. Round 2: buckets
spread over the root and two more groups (1/3 each; the 64 directories
hash across them), same servers.

| run | 1 group (ops/s) | 3 groups (ops/s) | gain |
|---|---|---|---|
| 1 | 17 926 | 23 050 | 1.29× |
| 2 | 18 517 | 25 220 | 1.36× |
| 3 | 18 984 | 23 509 | 1.24× |
| 4 | 18 599 | 25 541 | 1.37× |

Three groups give 1.24–1.37×: three journals and three apply loops in
parallel instead of one. The servers, clients and all groups share one
process and one 16-worker runtime, so this is a floor: on real servers
each group's leader can sit on a different machine. Each round is under
a second (run-to-run spread is about ±5 %). Decision W6 (keep a Raft log
per group, docs/design-metashard.md) stands; the gain from sharding comes
from adding groups and servers, not from a cheaper log.

### Reads right after a burst of random writes (2026-12-04)

poll saw qd64 reads right after random writes at 244k against 339k
reads-only (8 volumes, ublk). In-process (volbench `randread2`: random
reads again after `randwrite`; 2 GiB volume, 3+2, qd64):

| | before the writes | after the writes | CPU/IO client / server |
|---|---|---|---|
| base phase2 f55270a | 110.1k | 88.0k (−20%) | |
| readpath | 121–122k | 92.7–95.2k (−23%) | 31 → 36 µs / 50 → 55 µs |

The drop is not readpath's: base shows it too, and readpath stays +5%
ahead after the writes. Hedging is not it either (same drop with it off).

**Update 2026-12-05: it's mostly the background cleaner.** The note above
said no cleaning ran; that was wrong. With ≥30 % of the cluster free,
`clean_policy` cleans epochs under half live, a pass a second, up to 8
victim epochs a pass. 6 s of qd64 random writes rewrite the 2 GiB volume
about 2.3×, so half the sealed space is dead and the cleaner relocates
tens of thousands of blocks while the reads run. Rounds of 6 s (volbench
`RR2_ROUNDS=3`; the cleaner switch was a temporary diagnostic, not
committed):

| reads after the writes | round 1 | round 2 | round 3 |
|---|---|---|---|
| cleaner on (as shipped) | 90.8k | 87.9k | 72.3k |
| cleaner off | 103.2k | 109.2k | 111.1k |

Reads before the writes: 121k. With the cleaner on, it moved 45k, 61k and
83k blocks in rounds 1–3 (a rerun: 109.7k before, 86.4k / 79.2k / 76.0k
after), and reads fall further each round as it speeds up. With it off,
the loss is 15 % in round 1 and 8 % by round 3, still closing.

What it isn't:
- The tag cache (`OWFS_TAG_CACHE_MB=1024`): 91.6k.
- The chunk servers' CRC cache, made unbounded: 91.3k.
- The client map: it does go from 11k extents to 517k, one per block.
  But a lookup (`ExtentMap::runs(lba, 1)`, microbenchmark) costs 0.53 µs
  there against 0.22 µs, so +0.3 µs a read.

The cleaner's relocation reads are efficient: whole 64 KiB data shards,
not block by block. What costs is the amount it moves when space is
plentiful. Pacing it (a relocation budget in relaxed mode, or yielding to
guest I/O) is the cleaner's call; handed over on the board.


## Daemon allocator: glibc, tuned glibc, mimalloc (widestripe, 2026-12-05)

The question from "Erasure coding, narrow and wide layouts": glibc trims
freed 64 KiB shard buffers and faults them back in (16+2 encode 3.2 →
10.3 GiB/s per core with `MALLOC_TRIM_THRESHOLD_`/`MALLOC_TOP_PAD_`/
`MALLOC_MMAP_THRESHOLD_`), so should the daemons tune glibc (`mallopt`) or
switch to mimalloc? Measured end to end on the dev server, phase2 22bcffa:
- **Stripe volumes**, `scripts/bench-stripes.sh` (5 chunk servers on tmpfs,
  3+2, 8 volumes, ublk). "mimalloc" = `#[global_allocator]` mimalloc in
  owfs-chunkserver, owfs-meta, owfs-ublk and owfs-nbd (a measurement build,
  not committed); "tuned" = the three variables above for every process.
  Two runs each, in opposite orders.
- **Segment volumes**, volbench in-process (`MIMALLOC=1` switches its
  allocator; client and servers share it), 4 client workers, 3+2 on 5 nodes
  and 16+2 on 18 nodes. glibc and mimalloc twice each.

| Stripes, 8 volumes, ublk | glibc | tuned glibc | mimalloc |
|---|---|---|---|
| seq write 1M qd32 | 0.67 GiB/s, 7.2–7.6 CPU-s/GiB | 0.67–0.68, 7.3–7.6 | 0.70, 7.2–7.3 |
| seq read 1M qd32 | 3.55–3.68, 4.2–4.4 | 3.72, 4.1–4.2 | 3.73–3.77, 4.2–4.3 |
| rand read 4k qd64 | 388–391k IOPS, 15.6 | 379–384k, 15.6–15.8 | **405–409k, 14.7–14.8** |
| rand write 4k qd64 | 11.5k IOPS, 443 (first run 9.3k, cold) | 11.5k, 439–441 | 11.7–11.9k, 433–434 |
| seq rewrite 1M qd32 | 1.83–2.08 GiB/s, 8.8–9.9 | 1.79–2.12, 8.7–9.8 | 2.03–2.11, 8.3–8.5 |

| Segments, volbench | glibc | tuned glibc | mimalloc |
|---|---|---|---|
| 3+2 seq write 512k | 1443–1464 MiB/s | 1466 | 1422–1441 |
| 3+2 seq read 512k | 2713–2873 MiB/s | 2887 | 2982–3008 |
| 3+2 rand read 4k qd128 | 126.9–127.0k IOPS, 88.7–88.9 µs CPU/IO | 127.7k, 88.5 | 123.6–125.2k, 85.4–86.5 |
| 3+2 rand read 64k qd32 | 25.9–26.1k | 26.2k | 26.6–26.9k |
| 3+2 rand write 4k qd128 | 54.8–55.6k | 55.6k | 55.3–56.0k |
| 16+2 seq write 512k | 2559–2587 MiB/s | 2592 | 2536–2601 |
| 16+2 seq read 512k | 2113–2132 MiB/s | 2079 | 2200–2261 |
| 16+2 rand read 4k qd128 | 127.3–129.3k | 131.9k | 125.1–125.3k |
| 16+2 rand read 64k qd32 | 9.5–9.8k | 9.8k | 9.9–10.0k |
| 16+2 rand write 4k qd128 | **240–246k IOPS, 28.9–29.4 µs CPU/IO** | 244k | **78–79k, 38.4 µs** |

- **Tuned glibc** changes nothing measurable end to end: the trimming seen
  in the encode micro-benchmark doesn't show at system level (other costs
  dominate, and steady traffic keeps the heap warm).
- **mimalloc** gives a few percent where reads allocate per request (stripe
  4k reads +4–5% IOPS at −5% CPU; segment sequential and 64k reads +3–7%)
  but loses 2–3% on segment 4k reads and **68% on 16+2 segment 4k writes**
  (reproducible: five runs, 78–80k against 240–246k; CPU per I/O 28.9 →
  38.4 µs, +33%, in client and server threads alike). Not mimalloc's purging: `MIMALLOC_PURGE_DELAY=-1`
  gives 80k. Root cause not chased further.
- Decision: keep glibc defaults in the daemons (decisions.md, 2026-12-05).
