# Design: SPDK userspace NVMe backend

Status: **implemented, NVMe/TCP-tested** (2026-12-03, K2, agent spdk);
design by resil. Steps 1–3 below are built (crate `owfs-spdk`, feature
`spdk`); see [Implementation](#implementation-k2) for what differs from the
proposal. Real-drive measurements (step 5) wait for a drained drive.
Includes how to test it on the dev server without unbinding the cluster's
drives.

## Summary

The chunk store already talks to its drive through a submission/completion
queue (`owfs-blockio::ioq::IoQueue`) driven by one dedicated thread
(`IoEngine`), the same model as io_uring and SPDK. An SPDK backend is one
more `IoQueue`: `submit` becomes `spdk_nvme_ns_cmd_{read,write,flush}` on an
I/O queue pair, `poll` becomes `spdk_nvme_qpair_process_completions`. The
chunk store, wire protocol and everything above stay as they are.

What changes is underneath: the drive is unbound from the kernel's `nvme`
driver and bound to `vfio-pci`; I/O buffers must be DMA-able memory SPDK
knows about (hugepages); the driver thread polls instead of sleeping.

**Expected gain today is small** (a few percent of total CPU, see
[Expected gains](#expected-gains)): owfs spends ~35–85 CPU-µs per 4 KiB I/O
above the drive, the kernel's block path ~2–4. SPDK is worth building after
the per-request hand-offs are gone (perf plan #1, #4, #5), not before.

## Where it fits

```
chunk store v3 ──▶ IoEngine (async read/write/flush, one driver thread)
                      └── Box<dyn IoQueue>
                            ├── ThreadPoolQueue   (portable)
                            ├── UringQueue        (Linux, today's default)
                            └── SpdkQueue         (new, feature "spdk")
```

`IoQueue` (crates/owfs-blockio/src/ioq.rs) has exactly the shape SPDK needs:
`submit(tag, op)` queues without blocking, `poll(out, min)` reaps
completions, ops own their buffers until completion. The driver loop
(`drive`) already batches and does group commit for flushes.

### Changes, by crate

| Where | Change |
|---|---|
| `owfs-blockio` (perf owns it) | `SpdkQueue` behind a cargo feature `spdk` (off by default: needs SPDK/DPDK libraries and headers). `IoEngine::start` takes a device *spec* instead of only a `FileDevice`: `Path(..)` as today, or `Spdk { trid, nsid }`. `len()` comes from the namespace size. |
| `owfs-blockio::blockdev` | `AlignedBuf` gets a pluggable allocator: with SPDK active, buffers come from SPDK's DMA-able pool (`spdk_dma_malloc`, hugepage backed). Until then, `SpdkQueue` copies through bounce buffers. |
| `owfs-chunkserver` main | `--device spdk:trtype=PCIe,traddr=0000:5e:00.0` (or `trtype=TCP,...`, see testing). `--inspect` and `--format` work the same. |
| `owfs-setup-single-node`, packaging | Optional SPDK mode: reserve hugepages, bind the chosen drives to `vfio-pci` (by PCI address resolved from `/dev/disk/by-id`, never by index), systemd ordering. |
| Everything else | Nothing. |

### SpdkQueue

- **Init**, once per process: `spdk_env_init` (DPDK EAL; hugepages, no
  PCI auto-probe), then `spdk_nvme_connect(trid)` for the one controller
  this chunk server owns. Every chunk server is its own process today, so
  each would init its own env: give each a distinct `--file-prefix` /
  shared-memory id and a hugepage budget (`mem_size`).
- **Queue pair** per driver thread (`spdk_nvme_ctrlr_alloc_io_qpair`;
  qpairs are not thread-safe, and the engine already has exactly one
  driver thread). Depth: the controller's max (CD6: 1023+); capacity()
  reports it so the driver keeps the queue full.
- **submit**: `Read`/`Write` → `spdk_nvme_ns_cmd_read/write(ns, qp, buf,
  lba, count, cb, tag)`; `Flush` → `spdk_nvme_ns_cmd_flush`. `-ENOMEM`
  (queue full) → hold the op in a local backlog, resubmit after completions.
- **poll(min)**: `spdk_nvme_qpair_process_completions(qp, 0)` until `min`
  completions arrived; the callback pushes `Completion { tag, buf, result }`
  (status from `spdk_nvme_cpl_is_error`).
- **wait_or_bell**: SPDK has no interrupts here (an interrupt mode exists
  but defeats the point), so the driver loop polls. Adaptive mode: spin
  for a short while after the last completion, then sleep on the bell
  eventfd with a short timeout (completions sit unreaped meanwhile; bounded
  extra latency, no wasted core when idle). Spin mode: never sleep.
- **Durability**: FLUSH as today. Drives with power-loss protection and no
  volatile write cache (enterprise NVMe like the CD6, check `VWC` in
  identify-controller) make FLUSH free, so group commit stays correct and
  cheap. Writes could use FUA instead of write+flush when VWC is present.
- **Errors**: a controller failure (`spdk_nvme_ctrlr_is_failed`, or a qpair
  disconnect) fails every in-flight op with EIO; the chunk server exits
  and systemd restarts it (the manager sees it Down meanwhile), the same
  as a dead device today.

### Buffers (where the copies are)

SPDK DMA needs memory that is pinned and registered with its memory map:
hugepages from `spdk_dma_malloc`, or other memory registered with
`spdk_mem_register` (2 MiB aligned). The store's `AlignedBuf`s are plain
heap allocations today.

1. First cut: `SpdkQueue` keeps a pool of DMA buffers and copies in/out
   (one memcpy per op; ~0.1 CPU-s/GiB at memcpy speeds).
2. Then: `AlignedBuf::zeroed` allocates from a hugepage arena when the
   process runs the SPDK backend (a global allocator hook in owfs-blockio).
   The wire layer's receive buffers (TCP and the RDMA pool) can come from
   the same arena, so a PUT goes NIC → arena → drive with no copy (perf
   plan #5).

## Expected gains

What the kernel costs per I/O on the io_uring path today, roughly: syscall
entry (amortized over a batch), blk-mq tag allocation and request setup,
the nvme driver, an interrupt and its completion work: about 2–4 µs of CPU
per I/O, less with batching and polling. SPDK's own path is a few hundred
ns per I/O (published SPDK NVMe perf reports put a single core at several
million 4 KiB IOPS). So SPDK saves ~2–3 µs per drive I/O.

Against owfs today (docs/benchmarks.md, perf-plan.md):

| Workload | Drive I/Os/s (all drives) | Kernel CPU on the I/O path | owfs total CPU | SPDK would save |
|---|---|---|---|---|
| Random 4k read, ~350k IOPS | ~350k | ~1 core | ~28 cores (≈85 µs/IO) | ~3% |
| Random 4k write, ~600k IOPS (segments: one 64 KiB shard write per 16 blocks per shard) | ~70k + index writes | well under 1 core | ~20 cores | ~2% |
| Sequential read 6 GiB/s (64 KiB chunks) | ~100k | ~0.3 core | ~27 cores | ~1% |

Latency is the bigger effect: an io_uring round trip through the I/O
driver thread (queue hand-off + kernel + interrupt + wakeup) is ~10–20 µs
above the drive, SPDK polling makes that ~1–2 µs above the drive. The
measured qd-1 split (benchmarks.md: ublk+session 26 µs, RDMA round trip
28 µs, store ~20 µs) means that's worth ~15 µs of an ~87 µs read.

**When it pays:** when owfs's own per-I/O cost is down to ~10 µs (target
≤ 2 CPU-s/GiB means ~8 µs per 4 KiB I/O end to end), the kernel's 2–4 µs is
a third of it, and the drives (3.4M IOPS raw) become reachable. Until then
the hand-offs between threads (client task → wire → server reader →
handler → I/O driver → back) cost far more. Order: perf plan #1, #4
(polling cores), #5 (registered buffers end to end, which SPDK needs
anyway), then SPDK.

How to check the kernel share before building anything (no drive access
needed beyond what the running cluster does): `perf record -g -p <chunk
server pid>` during `bench-cpu.sh 8 segments` random read, sum samples
under `io_uring_enter`, `blk_mq_*`, `nvme_*` and the NVMe IRQ handler.

## Costs and risks

- **Operational**: the drive disappears from the kernel (no `/dev/nvmeX`,
  no `nvme smart-log`; D1's `/drive/health` reads the same SMART and
  error-log pages through SPDK's admin queue instead, see below), hugepages must be reserved at boot, and a crashed chunk
  server can leave the device bound to vfio (harmless; the next start
  reattaches).
- **One core per drive when spinning.** Five drives = five polling cores
  on a 32-core box, unless several drives share one poller, which with
  one process per drive means merging chunk servers into one process per
  host (one poller thread per N drives). Adaptive polling avoids the waste
  at some latency cost. Coordinate with the `poll` work (core placement).
- **Build**: SPDK + DPDK as system libraries (or vendored, built with
  `make`), bindgen for the C headers, a `spdk` cargo feature so default
  builds and macOS are unaffected. No maintained Rust crate covers the
  NVMe driver API we need; a small `-sys` module with the ~20 functions
  used is enough.
- **Security**: vfio needs an IOMMU group the process can open (root or a
  udev rule); the chunk server already runs as root to open raw devices.

## Testing without unbinding the cluster's drives

The dev server's five KIOXIA drives belong to the shared cluster and the
rest are the boot RAID: none may be unbound. Three ways to exercise the
same `SpdkQueue` code anyway:

1. **NVMe over TCP to an SPDK target (recommended, works today).** Run
   SPDK's `nvmf_tgt` on the dev server with a *malloc* bdev (RAM) or an
   *AIO/uring* bdev on an image file, exporting a namespace over NVMe/TCP
   on 127.0.0.1. `SpdkQueue` connects with
   `trtype=TCP,adrfam=IPv4,traddr=127.0.0.1,trsvcid=4420,subnqn=...`.
   This is the same `spdk_nvme_*` API (`spdk_nvme_connect`, qpairs,
   `ns_cmd_*`, `process_completions`) as PCIe: only the transport ID
   differs. No PCI device is touched; only hugepages are needed. It tests
   the queue, the backlog on a full queue, completion handling, flush,
   error paths (kill the target mid-run), the buffer pool, and the whole
   chunk store on top (`cargo test` with `OWFS_TEST_SPDK=<trid>`, same as
   `OWFS_TEST_DEVICE`). With an RDMA-capable target it can also run
   NVMe/RDMA over the ConnectX-5.
2. **A VM with emulated NVMe drives.** QEMU `-device nvme` (several, with
   image files on the host): inside the guest, bind them to `vfio-pci`
   (vIOMMU) or `uio_pci_generic` and run the chunk server with
   `trtype=PCIe`. That is the real PCIe probe/attach path. Not for
   performance. (Use a fresh VM, not the Proxmox lab VMs.)
3. **Real hardware**, later: a drained d0–d4 (the user's call via @main),
   or a second storage server. Not the sixth KIOXIA: it is faulty (3.3k
   IOPS raw, docs/benchmarks.md) and reserved for read-only health tests. Only this measures
   the gains above: chunk server CPU per I/O and qd-1 latency, SPDK vs
   io_uring (with and without `--spin`), same drive, back to back.

Acceptance: the existing chunk store tests pass on `SpdkQueue` (option 1),
the e2e suites pass with SPDK chunk servers, and on real hardware the
chunk servers' CPU-s/GiB and the qd-1 store latency drop by the amounts
above without throughput loss.

## Steps

1. `IoEngine::start` takes a device spec; `len()` from the queue.
   (Small, no behavior change; coordinate with perf.)
2. `spdk` feature: `-sys` bindings, env init, `SpdkQueue` with bounce
   buffers; tests against an NVMe/TCP target (option 1).
3. `--device spdk:...` in the chunk server (done); setup script support;
   drive health (SMART, error log) for SPDK-owned drives (done).
4. DMA arena for `AlignedBuf` and the wire receive buffers (zero copy).
5. Measure on real hardware; decide spin vs adaptive defaults with the
   `poll` work.

## Implementation (K2)

What was built, and where it departs from the proposal above.

**Crate `owfs-spdk`** (pure Rust without its feature, so it is a normal
workspace member and default builds/CI/macOS need no SPDK):

- `Spec`: `spdk:` device specs (`trtype=PCIe,traddr=…` or NVMe-oF keys,
  plus owfs keys `ns=`, `off=`/`len=` byte window, `qd=`).
- `SpdkQueue` (feature `spdk`): the `IoQueue` above, one NVMe I/O qpair per
  engine driver thread, pooled DMA bounce buffers by power-of-two class
  (`OWFS_SPDK_POOL_MB`, 32 MiB cached), local backlog for `-ENOMEM` (no
  request objects or DMA memory), sector/window checks, NVMe status mapped
  to `io::Error`. A failed qpair (`-ENXIO`: transport or controller lost)
  fails every op on it, in flight or later, with an error: nothing hangs
  (tested by killing the target mid-run).
- `SpdkDevice`: one attached controller per (trid, nsid), shared by every
  queue on it, with an admin-queue poller thread (NVMe-oF keep-alive,
  async events, failure detection). PCIe probing is restricted to the one
  allowed BDF (`pci_allowed`), so the process can't touch other drives.
- `testing`: maps the image paths file-based tests use to zeroed windows of
  one SPDK namespace (`OWFS_TEST_SPDK`), so existing suites run unchanged.

**Not a device-spec change in owfs-blockio** (the proposal's step 1): the
only blockio change is `IoEngine::start_queue(Box<dyn IoQueue>, len,
opts)`, which `start` now calls. The chunk server picks the backend from
`--device`: `spdk:…` goes to `owfs_spdk::engine`, anything else is a path.

**Bindings: a C shim, not a `-sys` module.** `src/shim.c` is compiled
against the installed SPDK headers and exposes ~15 functions taking only
opaque pointers and integers; SPDK's option structs (`spdk_env_opts`,
`spdk_nvme_ctrlr_opts`, `spdk_nvme_transport_id`) never cross into Rust, so
their layouts can change between SPDK releases without breaking us. No
bindgen/libclang needed.

**Linking: static, whole-archive.** SPDK transports and DPDK drivers
register from constructors nothing references; `rustc`'s `as-needed`
modifier is nightly-only, so SPDK/DPDK archives are linked
`static:+whole-archive` (SPDK's documented way). Binaries need no SPDK at
run time. `SPDK_DIR` (default `/var/lib/spdk/src`) is an SPDK build tree;
on the dev server it is v26.09, configured `--with-shared
--without-{vhost,virtio,crypto,isal-crypto,nvme-cuse,idxd} --disable-tests
--disable-unit-tests` (static archives are built too).

**Process-level details:**
- Environment once per process: `OWFS_SPDK_MEM_MB` (256), private file
  prefix (`shm_id = -1`), `no_pci` for NVMe-oF. `OWFS_SPDK_NO_HUGE`
  defaults to on when not enough hugepages are free and no PCIe drive is
  used: NVMe/TCP needs no device DMA, so tests reserve no hugepages and
  need no root. PCIe drives require hugepages.
- DPDK pins the thread that initializes it to its main lcore; init saves and
  restores the calling thread's affinity (it may be a tokio worker).
- Exit barrier: DPDK's destructor (`rte_eal_cleanup`) unmaps SPDK memory at
  exit while admin pollers/driver threads may still be inside SPDK (it
  segfaulted the test binaries at exit). An `atexit` hook, which runs before
  library destructors, refuses new SPDK calls and waits for running ones.

**Polling:** no engine changes. With I/O in flight the driver busy-polls
the qpair (no interrupts exist on this path); with nothing in flight it
sleeps on its request channel, so an idle SPDK device costs no CPU.
`--spin` keeps polling while idle too. The proposal's eventfd/bell
adaptive mode isn't needed for that.

**Tests** (`scripts/spdk-test.sh` on the dev server; targets from
`scripts/spdk-target.sh`: `nvmf_tgt` in interrupt mode, `--no-huge`,
malloc bdev, NVMe/TCP on 127.0.0.1, no PCI):
owfs-spdk engine tests (round trip in each poll mode, refused unaligned and
out-of-window I/O, reopen keeps data, window isolation, 4 MiB ops split by
SPDK at the 128 KiB max transfer, 2000 concurrent ops on a 128-entry queue,
group commit, spec windows, target loss → errors not hangs); the whole
chunk store suite (v2 + v3, 23 tests) on `SpdkQueue`; the chunk server
binary formatting, serving and `--inspect`ing an `spdk:` device.

**Benchmark and drive tools:**
- `cargo run --release -p owfs-spdk --features spdk --example iobench --
  <device> [--rw randread|randwrite|read|write] [--bs 4K] [--qd 1,32,128]
  [--spin] [--json]`: the same IoEngine workload on `spdk:` devices, block
  devices (io_uring/threads) or image files; IOPS, latency percentiles,
  CPU-µs per I/O for the process and for the driver thread alone.
- `scripts/spdk-drive.sh check|bind|unbind|status <by-id path>`: hands one
  drained drive to vfio-pci (with hugepages) and back. `run <by-id> MB --
  CMD` binds, runs CMD with `$SPDK_DEV` set, and unbinds on every exit
  path (failure, crash, Ctrl-C, SIGTERM): use it for benchmarks. Refuses non-by-id
  names, Micron (boot RAID) drives, and drives that are mounted, held,
  open, named by a running chunk server or /etc/owfs, or that share an
  IOMMU group.

**First observation (NVMe/TCP loopback, not a drive):** with an op in
flight, the driver thread polls continuously, so at qd 1 it spends about
the whole I/O latency in CPU (~60 µs per I/O against the TCP target). On a
real drive at ~80 µs that is ~80 CPU-µs per qd-1 read, against io_uring's
sleep-in-the-kernel. Whether to nap between polls at low depth (timer
slack ~1 µs) is decided on the real drive.

**Drive health on SPDK-owned drives.** With the drive on vfio-pci there is
no `/dev/nvmeX` for D1's admin-passthrough ioctl, so `owfs_spdk::Admin`
sends the same NVMe Get Log Page (0x02 SMART, 0x01 error log) on SPDK's
admin queue, on the controller the I/O engine attached (one attach per
process). The chunk server's `HealthPoller` uses it for drives of kind
`spdk` (`drive.rs`, `SpdkAdmin`), so parsing, error-log classification,
`/drive/health`, metrics and the eject policy are unchanged. A build
without the feature reports "not an NVMe drive" as before. Tested on the
NVMe/TCP target (`log_pages_on_the_admin_queue`, and `--drive-info` in
`scripts/spdk-test.sh`).
