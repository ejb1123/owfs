# Plan: toward line rate

Scoreboard for "how close to the hardware are we", updated as work lands.
All numbers from the dev server (docs/hardware.md), measured alone under the
server lock (`scripts/remote.sh bench`).

## Ceilings

| | Value |
|---|---|
| One 100G port | ~11.6 GiB/s |
| One ConnectX-5 card (PCIe Gen3 x16) | ~126 Gb/s (~14.7 GiB/s) for both ports together |
| Both cards (card 2 currently has no cable detected) | ~250 Gb/s |
| Raw drives (5 × KIOXIA CD6, PCIe Gen3) | 14.6 GB/s read, 16.9 GB/s write |
| Usable writes at 3+2 | ~10 GB/s (data × 5/3 on the drives) |
| Raw 4k random | 3.4M read / 3.3M write IOPS |
| RDMA between the two 100G ports | 111 Gb/s (`ib_write_bw`) |

## Where we are (2026-12-03, phase2 build, 8 segment volumes via ublk)

| | Throughput | CPU-s per GiB | % of target |
|---|---|---|---|
| Sequential read | 4.26 GiB/s | 6.5 | 37% of one port |
| Sequential write | 1.25 GiB/s | 11.2 | 13% of usable writes |
| Random 4k read | 254k IOPS | — | 7% |
| Random 4k write | 225k IOPS | 19.5 | 7% |

Clients (ublk daemons) and chunk servers each burn about half the CPU. Reads
saturate the box; writes don't (latency/serialization too).

### After integrating perf + RDMA (phase2 46e9425, same test)

| | Throughput | CPU-s per GiB | % of target | vs before |
|---|---|---|---|---|
| Sequential read | 4.76–5.07 GiB/s | 5.6 | ~43% of one port | +15% |
| Sequential write | **3.71 GiB/s** | **5.1** | ~37% of usable writes | **2.9×**, half the CPU |
| Random 4k read | 325k IOPS | — | 10% | +28% |
| Random 4k write | **503k IOPS** | 9.1 | 15% | **2.2×**, half the CPU |

Where it came from: pipelined segment writer, group-append index log,
SIMD erasure coding, far fewer copies, 4 workers per daemon instead of one per
core, RDMA between ublk clients and chunk servers (same host, NIC loopback).
Reads are now the laggard: one ublk queue per device and several thread
hand-offs per request (perf report: next steps).

### Full volumes: random overwrites in steady state (cleaner, 2026-12-04)

In-process, 5 × 4 GiB /dev/shm drives, 3+2 (docs/benchmarks.md "Segment
volumes in steady state"). Before (v1 cleaner): the drives fill within
3–6 s of random overwrites at 50–85% fill and writes hang. After (v2):

| Fill | 4k random, steady | 64k random, steady | Write amp 4k / 64k |
|---|---|---|---|
| 50% | 107.5 MiB/s (27.5k IOPS) | 440 MiB/s | 4.1 / 2.6 |
| 70% | 51.1 MiB/s | 204 MiB/s | 6.8 / 4.7 |
| 85% | 17.8 MiB/s | 60 MiB/s | 24 / 15 |

Bounded by cleaning cost (u/(1−u) of the victims) and, for 4k, the
map checkpoint (~40 B per block).

## Target

≤ 2 CPU-seconds per GiB end to end (client + server), with writes not
limited by serialization. That puts one port (~11 GiB/s) within reach of
~24 cores, leaving the rest for the system.

## Work, in order

| # | Work | Owner | Expected effect |
|---|---|---|---|
| 1 | CPU per byte in client, segment writer, chunk server: fewer copies and allocations, SIMD EC, hardware CRC, batching (group append, pipelined segments) | `perf` agent | the biggest step; most of the 3–5× |
| 2 | RDMA transport: no kernel TCP copies/syscalls on the data path | `rdma` agent | lower CPU on both sides; required for line rate off-box |
| 3 | Clients off the storage server (as in production) | `offbox` agent; a real second machine still needed | measured on split CPUs (two pairs): storage side 1.9–2.1 CPU-s/GiB for large I/O, 2.8 for 4k writes, about the same as on shared CPUs; clients are the other half (two thirds for 4k). Throughput +5–9% for large I/O, flat for 4k writes, −21% for 4k random reads (storage ≈41 µs CPU per 4k read, 4× a write; benchmarks.md) |
| 4 | Dedicated polling cores (io_uring SQPOLL / spin) and core pinning | `poll` agent | measured (benchmarks.md "Small I/O"): per-CCD chunk servers (`OWFS_CPUS=l3:<k>`) −15–32% CPU per 4k read, +21–51% IOPS at qd16–64; spin budget trades +10–20% CPU for −4 µs (dedicated core only); SQPOLL slower; IOPOLL neutral on null_blk (NVMe: K1). Client side (round 2): 1 tokio worker per owfs-ublk −18–40% client CPU per I/O with 8 volumes but caps a lone volume (set `OWFS_THREADS` per host); client RDMA spin worse. Round 3: `owfs-ublk host` (one process per host, per-core runtimes) built, opt-in: −10–15% client CPU at qd1 and better lone-volume reads, but −10–20% 4k read IOPS at qd16 with 8 volumes and −40% lone-volume 1 MiB writes. Segment builds off the async thread (reduce, 2026-12-05): measured, no gain in volbench (−12% 512k writes with one worker), so plain builds stay inline; `OWFS_SEG_BUILD_OFFLOAD_KB=512` in host mode: no change either (poll A/B), knob stays unset. `lat::timed` as a plain future (no async-fn doubling): ublk request future 45 → 6.5 KB, owfs-ublk CPU per I/O −4…−15%. Hedge budget |
| 1b | Stripe volumes: fewer cache copies, RMW prefetch outside the exclusive lock, concurrent NBD writes, WAL group commit, EC encode without zero-fill | `stripes` agent | done (benchmarks.md "Stripe volumes, before/after"): 4k qd1 writes +17% (ublk) / +38% (NBD), front-end CPU −4–5% on large writes. Remaining per-byte cost: ~3.1 CPU-s/GiB front end, ~5.4 chunk servers on rewrite; a 4k random write rewrites its whole stripe (~420 CPU-s/GiB): partial-stripe (parity-delta) updates would be the next order of magnitude. Large first writes are store-latency-bound (0.7 vs 2.1 GiB/s rewrite) |
| 5 | Registered/zero-copy buffers end to end (ublk → segment → RDMA) | later | removes the remaining copies |
| 6 | SPDK userspace NVMe | later | the last stretch on the drive side |
| 7 | qd-1 latency (gap 6): per-stage breakdown done (benchmarks.md "qd-1 latency breakdown"): segments 4k read 181 µs (drive 94), 4k FUA write 178 µs (drive ~33) | `latency` agent → reduce (quorum ack), perf (FUA store put, server/io overhead), rdma (wire RTT, ublk handoff), cleaner (tick-lock stalls up to 0.4 s), stripes (deletes, flush tail) | −45–80 µs per synced write, −20–40 µs per read |
| 8 | Background cleaning vs guest reads: right after a random-write burst, 4k random reads lose 20–25 % (to 37 % by the third round) because the relaxed-mode cleaner (≥30 % free) relocates 45–83k blocks per 6 s while they run. With it held off, the loss is 15 %, falling to 8 % (benchmarks.md "Reads right after a burst of random writes") | `readpath` measured → `cleaner` (pacing: relocation budget or yield to guest I/O when space is plentiful) | up to +25–40 % reads during cleaning |

## How to measure

```sh
scripts/remote.sh bench 'sudo scripts/bench-aggregate.sh 8 segments'   # throughput
scripts/remote.sh bench 'sudo scripts/bench-cpu.sh 8 segments'         # CPU-s/GiB per process type
```

Deploy the build under test first: `scripts/deploy-server.sh`.
