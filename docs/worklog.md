# Worklog

## 2026-12-05

**Daemon allocator measured, glibc stays (widestripe).** The open
"mallopt vs mimalloc" question (from the EC measurements: glibc trims 64 KiB
shard buffers in a micro-benchmark) measured end to end: stripe volumes
(bench-stripes.sh, 8 volumes, ublk, two runs) and segment volumes
(volbench, 3+2 and 16+2). Tuned glibc changes nothing; mimalloc is +4–5% on
stripe 4k reads but −68% on 16+2 segment 4k random writes. So no allocator
change (decisions.md); numbers in benchmarks.md "Daemon allocator".

**observe: metrics overhead measured and cut under contention.** The
`overhead` example now times exactly what a chunk server records per shard
op. Uncontended 64 ns per I/O (two clock reads); but the in-flight count was
one shared atomic, so at 8 threads the record cost 0.5-0.6 µs and at 32,
1.4 µs. New sharded `owfs_metrics::UpDown` for in-flight counts (chunk
server, nbd/ublk volumes) and 16 shards instead of 8: 65 ns at 8 threads,
351 ns at 32 in a saturating loop. benchmarks.md "Metrics overhead".

**observe: metadata /metrics across Raft groups.** A metadata server's
`/metrics` showed only its root group; the groups metashard hosts next to
it were invisible (no leader, lag or proposal latency per group). Each
scrape now adds every hosted group's Raft, proposal, lease, halted and
inode series with `group="N"`; root series stay unlabeled, so dashboards
and alerts written before sharding keep working. Leader alerts count per
group. Tested in metashard's in-process 3-server, 2-group test.

**reduce: segment build placement by size.** The log writer now builds a
cut under 64 KiB inline whatever the reduce mode (before: every reduced
cut went through spawn_blocking), and plain cuts stay inline unless
`OWFS_SEG_BUILD_OFFLOAD_KB` is set. volbench, segments 3+2, lz4, against
phase2 22bcffa, alternating, 2 runs each: 4k FUA qd1 2542/2574 → 2805/2828
IOPS with one client worker, 3107/3167 → 3471/3507 with one per core (p50
−25 µs, −7% client CPU per I/O); FUA qd32 +9% with one worker, equal with
one per core; 512k writes equal. poll's ask (full segments off the async
thread) measured worse in volbench: −12% 512k writes with one worker
(801/796 vs 707/694 MiB/s), noise with one per core, so it is an opt-in
knob for an A/B in `owfs-ublk host` mode. Full suite 3× on 22bcffa (for
stripes' rollback fix; runs 2-3 with this change): 552/0 each.

## 2026-12-04

**readpath: 8 volumes over ublk/RDMA, and reads that cost more requests
than they should.** First run against phase2 f55270a: qd16/qd64 −4…−6%,
chunk servers ~4 µs more CPU per read. Mixed builds showed the server
blameless; per-op request counts from the chunk servers' /metrics (new
`OPS=1` in `scripts/bench-readpath.sh`) showed 1.18–1.21 shard reads per
4k read: hedges (budget counted in hedges, each k shard reads) and reads
around nodes a per-sample moving mean flagged as 4x slow during
microsecond bursts. Now the budget counts shard reads (≤5%), slow nodes
are judged on 100 ms windows (two in a row), the hot path reads a flag
instead of computing a median per read. qd1/16 = base, qd64 1.05 requests
(the hedge budget). Also: the script's throwaway cluster used port 7300,
where the installed cluster's metadata server listens; its requests went
there (401) until moved to 7590+ with a port check.

**readpath: the unexplained half of the multi-block read gap.** Seq 512k
and random 64k reads in volbench are bound by the client's 4 workers (base
keeps them ~94% busy, readpath ~98%), so any client CPU per byte shows up as
throughput. With verification and the per-node latency tracking both
switched off (diagnostic build), readpath was still −7% (seq) and −5% (64k)
behind phase2 f55270a. Stacks sampled with gdb (perf is blocked; the
diagnostic build allowed ptrace) showed client workers waiting on glibc's
arena locks freeing `FuturesUnordered` tasks in `read_slots_with`, on the
per-node latency mutex (`note_node_latency`, plus a Vec allocated and sorted
by `node_vs_peers` on every shard read), and on tokio's timer lock (the
hedge deadline was a new `timeout_at` per completed shard). Now: the k shard
reads of a run are polled from one allocation (`Batch`), one hedge timer per
read, and the latency map is atomics under a read lock with an allocation-free
median. Seq 512k +6%, 64k +5%, 4k unchanged (qd1/16/64); what's left of
the gap to base (−4…−9% seq, −4…−5% 64k) is about the CRC32C of W1.
Layout ruled out: 3.7 runs and 10.6 shard reads per 512k read, as 46-slot
segments give.

**Degraded small reads move only their rows (widestripe, with stripes' file
ownership per main).** `StripeCache::load_part` used to give up when a data
shard in the range was down or its range read failed, so a 4 KiB read on a
degraded 16+2 stripe (64 KiB chunks) fetched the whole stripe, 1 MiB. It
now rebuilds just the needed blocks with `Client::read_range_degraded`
(the same rows of `k` other shards) and falls back to the whole stripe only
if fewer than `k` answer. Encrypted volumes: parity covers the data shards'
ciphertext, so rebuilt rows decrypt like stored ones (this was the open
merge-checklist item with security). The plain fast path is unchanged (no
extra copy). Tests: wide.rs `degraded_small_reads_through_the_cache_fetch_only_their_rows`
(chunk server down, ≤ 17 × 4 KiB, was 1 MiB), encryption.rs
`degraded_small_reads_decrypt_rebuilt_rows` (4+2 encrypted, server down) and
`degraded_small_reads_of_a_shard_with_no_node` (a stripe written with one
shard pending repair); all three fetch the whole stripe on the old code.

**`owfs-ublk host` (poll agent, round 3, with rdma's agreement):** one
process serving every volume on a host (`crates/owfs-volume/src/ublk_host.rs`;
ublk.rs split into `serve` + `run_device`). `map` hands volumes to it over a
root-only socket and falls back to a process of its own without one;
`unmap` waits for the device's write-back; `list` names hosted exports;
SIGTERM unmaps all. Per-core runtimes (`OWFS_UBLK_HOST_CORES`), per-device
clients by default. `run_req` now boxes the session's request future (the
spawn copied all of it: 14% of the daemon's CPU). Measured against a process
per volume (benchmarks.md): not better overall, so opt-in. Found on the way:
hedged reads cost about half of 4k qd64 read IOPS right after random writes
(posted to readpath). Tests: unit tests for protocol, socket, list/wait,
placement, future size; `scripts/test-ublk-host.sh` with real ublk devices
in both runtime modes.

**Client-side small I/O (poll agent, round 2):** profiled owfs-ublk at
qd1 (63% kernel: sleeps and wakeups, three per read) and measured the
client's thread counts, RDMA completion modes and connections
(benchmarks.md "Small I/O", decisions.md). One tokio worker per owfs-ublk
cuts client CPU per I/O 18–40% with 8 volumes but caps a lone volume, so it
is a per-host setting (`OWFS_THREADS`), not a new default; client RDMA
spinning is worse; one RDMA connection per chunk server helps 4k reads a
little (+4% IOPS). bench-poll.sh gained `UBLK_THREADS`, `UBLK_ENV`, `BS`,
`PERF_QD`/`PERF_TARGET=ublk` and keeps perf.data.

**CSI: NBD volumes grow live.** With stripes' owfs-nbd change (it picks up
a grown volume on the first request past its old end), the node plugin now
connects NBD devices through the ioctl interface (`owfs-csi nbd-connect`,
a host unit per volume; the kernel refuses NBD_SET_SIZE on netlink
devices) and grows them in NodeExpand. k3s e2e on NBD: 26/26, including
online expansion and a plugin restart under mounted volumes; ublk 26/26;
csi-sanity 76/76 on both.

**reduce, segment writes stop waiting for a silent node (failbench
proposal):** `put_segment` returns once the write quorum is durable plus a
grace period (`max(2 × time to quorum, 5 ms)`); the remaining puts keep
running, and only one that fails or is still out after 500 ms gets its node
avoided and the epoch closed (first version: every put missing the grace
counted as failed, which closed epochs for healthy nodes under test-suite
load). failbench `LAYOUTS=segments OPS=write FAULTS=blackhole`, first
version on phase2 f55270a: longest request **10.1 s → 0.06 s**, 0 errors.
On phase2 262c4bd, same session, phase2's put_segment vs this one: longest
10.05 s (held in `seglog.flush`, the straggler wait) vs 9.53 s with
`seglog.flush` no longer among the slow stages, and 28k vs 43k requests in
the 40 s after the fault. What remains is in `session.write` alongside
9.7 s `wire.delete`s, in both: the session cleaner's `purge` deletes freed
epochs' chunks under the cache read lock, 64 at a time, and against the
silent node each batch waits out the put timeout (likely; to @cleaner).
FUA volbench in that pair: qd1 4333-4404 vs 4182-4250 IOPS (p50 +8 µs,
-3%), qd32 21.1-21.2k vs 20.6-20.9k. Earlier, on f55270a, 2 runs each:
seq write, 4k qd128, FUA qd1/qd32 all within run-to-run noise. 0 epoch
closes from late puts in healthy volbench runs. volbench now logs when
`RUST_LOG` is set (off by default).

**Cleaner v2 in steady state (cleaner agent):** before/after with
`examples/steadybench` (docs/benchmarks.md): the v1 cleaner wedges within
3–6 s of random overwrites at every fill; v2 sustains 107.5 / 51.1 / 17.8
MiB/s of 4k (440 / 204 / 60 MiB/s of 64k) at 50 / 70 / 85% fill. Getting
85% to hold took: a stripe view of free space (fullest node), a reserve for
two map checkpoints, the gate opening only when there's no garbage (not
when no victim qualifies yet), freeing victims an existing checkpoint
covers without a new one (the checkpoint per batch ate the whole gain),
budget-paced writes instead of a hysteresis gate, and passes sized by what
they move. Tests: concurrent cleaner model tests (one frees only
checkpoint-covered victims, zeroes included, replay every round),
`stripe_usage`, session gate tests. Also found the D1 eject data loss's
likely cause in drain (board post).

**CI (ci agent):** GitHub Actions (`ci.yml`: clippy `-D warnings` with a
curated allow list, build + workspace tests on ubuntu-24.04, Proxmox plugin
compile + prove, cargo-deny licenses/advisories, `nix flake check`, rustfmt
report-only; `release.yml`: .debs on Debian 12 for amd64/arm64, static musl
binaries on Alpine, GitHub release with SHA256SUMS). `flake.nix`: dev shell
on Linux and macOS, `nix build .#owfs` (crane, rust-overlay from
rust-toolchain.toml), checks (clippy, unit tests, license policy, plugin,
package). Toolchain pinned at 1.100.1. phase2 fixes found on the way: a
stale Cargo.lock (`--locked` refused), clippy's deny-level never_loop in
raft.rs.

**reduce, codec measurements:** `reducebench` on the dev server, first GiB
of a VM image / a pgbench-shaped SQLite DB / logs. The VM image is 91 %
zero blocks (zeros alone ~11×, compression of the rest 1.5-1.6×). The DB
compresses 4.0-4.4× with lz4 and 6.2-6.7× with zstd, logs 8-9× and 12-15×.
lz4 compresses at 1.1-2 GB/s per core, zstd:1 at 0.7-1.5 GB/s; zstd:3
gains 0-4 % for 20-35 % more CPU. Volume level (volbench,
DB data): sequential writes +22-32 % with 23-35 % less CPU per GiB; reads of
compressed data pay: sequential read about half, random 4k reads 89-99k vs
201k IOPS (each fetches and decompresses its whole 32 KiB unit), FUA qd1
+40 µs. Then grouped unit reads (one ranged read for neighbouring units of a segment): seq read
with lz4 1585 → 5030 MiB/s (plain: 3921), 64k random 44k vs 34k IOPS plain; random
4k reads remain the cost. Numbers in
design-reduce.md "Measurements" and benchmarks.md.

**Small-I/O placement and polling modes measured (poll).** A ublk-free
client (`crates/owfs-volume/examples/polldrive.rs`, `FRONT=direct` in
`scripts/bench-poll.sh`) and polled null_blk RAM devices as chunk stores
(`CS_DEV=nullb`) isolate owfs's own CPU per 4 KiB I/O. Findings
(benchmarks.md "Small I/O: placement and polling"):
- per-CCD CPU sets for chunk servers: −15% / −32% owfs CPU per read and
  +21% / +51% IOPS at qd16 / qd64, −10–17% CPU per write (two alternating
  runs agree). New `OWFS_CPUS=l3:<n>` / `l3:<a>-<b>` picks L3 domains from
  sysfs, so a unit needs no hand-written cpulist.
- spin budget (`--spin-us`): −4 µs at qd1, +12% IOPS at qd16, +10–20% CPU per
  I/O. Only for a dedicated core. SQPOLL: slower everywhere (−30% qd64 read).
  IOPOLL: neutral on null_blk; real NVMe is K1 (perf).
- on ublk the client side costs 2× the chunk side per read (67 vs 35 µs at
  qd1); placing 8 ublk servers on 3 CCDs costs write throughput.
Fixed on the way: chunk store v3 `--format` replayed the old index
(old chunks back, no free space) and IOPOLL rings failed flushes (EINVAL).

**observe, D1 part (drive health visible):** fsck's `owfs_drive_*`
collector gains failing/temperature-warning flags, store I/O/checksum
counters and the latency window (store counters read at scrape time);
the manager turns each eject pass into events on changes only
(suspect/slow/faulty/healthy, eject start/blocked, "replace drive in slot
… (model serial)" on removal, swapped drive), verdict/ejecting/hold
gauges, Drain and Eject pass timings, health reasons and two UI columns.
11 alert rules (group owfs-drives). Tested end to end with fsck's
injected-fault drive: suspect → faulty → eject → drained → removed.
Also fixed: the manager's node-latency gauges were hidden until the first
cluster status sample. The manager observe test no longer expects one
repair pass to rebuild everything: under load (CI's 4 vCPUs) a shard
timeout leaves a stripe stuck for the next pass, as in the daemon loop.

**posixfs P3: owfs-posix writes new files packed:** small files flushed
together share segments of the client's file log (group commit), partial
blocks read-modify-written, truncate zeroes the tail, striped and
encrypted files unchanged. First runs caught two bugs: segments sized at
256 rows regardless of chunk size (shards bigger than a chunk failed on
16 KiB-chunk clusters), and a revoked reader kept a stale extent map.
`LEVEL_FILE_SEGS` = 18. Workspace 409 passed (1 timing flake elsewhere).

**Kubernetes CSI driver done (csi, design-csi.md).** `owfs-csi` passes
csi-sanity v5.3.1: 76 of 76 run specs. The 16 not run are optional
features: group snapshots, ModifyVolume, the attach-limit test, and one
spec pending in the suite. On two-node k3s (`scripts/csi-vm.sh`, VMs under
/var/lib/csi on the dev server) the e2e passes on ublk:
- an ext4 volume written on one node and read on the other
- online expansion in a running pod
- snapshot and restore
- clone of an in-use volume
- raw block
- a segment volume on xfs
- node plugin restart under mounted volumes
- clean teardown (no PVs, attachments, owfs volumes or devices left)

Found on the way:
- owfs caps snapshot names at 64 bytes and CSI allows 128, so longer names
  use the hash form.
- needrestart restarted a device-server unit after apt, so the units now
  refuse manual stop.
- A clean SIGTERM to the node's NBD server wasn't restarted (on-failure).
  It is now Restart=always, and every stage checks the socket first.
- Test pods pinned with nodeName skip the scheduler, so
  WaitForFirstConsumer PVCs never bind.

NBD passes too, except online expansion. The kernel can grow a connected
NBD device (`nbd-client -L`, then `NBD_SET_SIZE`), but owfs-nbd keeps the
volume's old size, so NodeExpand on NBD refuses for now (asked @stripes).

## 2026-12-03

**readpath: hedge only slower-than-peer nodes; reads wait out a brief loss
of shards:** a late read now hedges only if its node's mean latency is
above 1.5x its peers' median (with the 5% budget as a backstop). Under
uniform load hedging cost 6–14% of IOPS and now costs 1–3%. GitHub CI
failed `integrity_tags_catch_misdirected_writes` with "Unreadable got 0"
on a 4-vCPU runner. It didn't reproduce here (2 and 4 pinned cores with
busy loops, 5/5 green). The class is real, though: request timeouts (3 s)
and open circuit breakers (1–10 s) made degraded reads give up while every
shard existed. `SegVolume::read` now retries `Unreadable` with backoff for
up to 15 s. W1's "no rebuild matches the tag with every shard read" is a
distinct, immediate error (data lost); only "couldn't read enough" is
retried. Test `reads_wait_out_a_brief_loss_of_shards` (three of six holders
down for 1.2 s during a read). Reconciled with poll's qd64 −45% in
docs/benchmarks.md.

**readpath: snap_rollback stack overflow (phase2 8446fa1):** size, not
recursion (passes with an 8 MiB stack). gdb frame sizes in the debug
build: Session::write_inner 116 KB, its lat::timed wrapper 115 KB,
Session::write 69 KB, stripes_mutate 69 KB, Mutation::apply 68 KB. A
write's future embedded the lease's reload (segment replay, takeover
rewrite) and the read path (read-modify-write of partial blocks). Now
boxed: `Data::reload`, the partial-block read in `SegVolume::write`, the
takeover `rewrite` read and the cleaner's relocation read. snap_rollback
passes at 2 MiB and at 1.5 MiB (fails at 1 MiB, where the test's own
`run` future is ~1.2 MB of one frame).

**readpath: W2 hedge budget and slow-node signal; tag cache knob:** poll
measured qd64 x 8 volumes (512 reads outstanding) fall from 320k to 177k
IOPS with hedging on. Queueing pushed most shard reads past the hedge
delay, and each hedge added k shard reads. Now hedges are capped at 5% of
primary shard reads (token bucket, burst 32). A node counts as slow only
when its mean shard-read latency is 4x the median of its peers' (and at
least 1 ms); reads to it are rebuilt up front, and 1 in 16 still probes
it. Reads abandoned to a hedge count as latency samples. Load that slows
every node no longer hedges. `OWFS_TAG_CACHE_MB` (default 64) sizes the
W1 tag cache (main's decision: option (a) now; tags in the block map
only as a later, level-gated design note).

**readpath: read-path A/B and two W1 performance fixes:** in-process
volbench, phase2 f55270a vs readpath. Random 4k at qd64 is +8…+12% (p99
−13…−20%); seq 512k is −10…−12% and 64k −6…−8% (docs/benchmarks.md has the
table and what is and isn't explained). Two W1 costs found and fixed on
the way. The writer now caches the tags of the segments it writes (seq
was −32%). The tag cache has a 64 MiB byte budget with eviction, and cold
tags load alongside the data read (an 8 GiB volume was −46% at qd64: the
old cache cleared itself at 16384 segments, and every miss was a serial
summary read). About half of the remaining multi-block gap is the CRC
check itself. Open question for main: tags in the block map vs a bigger
cache vs verify only when cached.

**readpath: chaos 1d, writer side (degraded epochs end when the node is back):**
a node that failed a shard write stayed in the writer's `avoid` set for
15 s, so the log kept opening degraded epochs (a position without a node)
long after the node was back. Degraded epochs are what repair must fix
and what a second failure turns into loss. Now, while the epoch is
degraded, the writer probes avoided nodes (avoided at least 2 s, at most
one probe round per 2 s per volume) with a write+delete of an epoch-0
chunk. A node that takes it leaves `avoid`, and the next segment opens a
full epoch. A node that still fails writes (a failing drive) stays out.
The probe runs before the log writer's in-flight check, so an epoch is
still only left with nothing in flight. Test
`degraded_epochs_end_soon_after_the_node_returns`: full epoch 2.3 s after
the restart (was ≥ 15 s).

**resil: repair, small clusters.** Manager repair rewritten: one work list
of degraded stripes and sealed epochs, most shards lost first, 4 at once,
an epoch's lost shards rebuilt together from k survivors with 8 segments
in flight, targets spread by load (it used to send every rebuilt epoch
shard to the lowest-numbered spare node), `--rebuild-mib-s`. New
benchmarks: `examples/rebuildbench` (degraded I/O, rebuild alone / under
load, time out of the 2-lost window) and `examples/metabench` (metadata op
rate). Small clusters (2 servers + witness, user task): tests kill whole
servers under synced writes for 1+1 .. 4+4 and stripes; they found a
writer placing 5 of 8 shards on one server (fixed: per-domain cap on new
epochs + leave a skewed epoch), the manager aborting a pass when the
cleaner freed an epoch mid-repair (fixed), and `owfsctl health` ignoring
segment epochs (fixed). docs/small-clusters.md, docs/design-spdk.md.
W4: `examples/failbench` (dead host vs crashed process behind a proxy):
a dead host stalls segment reads 20 s and synced writes 80 s (10 s wire
timeouts; sessions don't learn Down nodes); fixes proposed to the owners.
Manager health probes now run in parallel.

**readpath: reader staleness bound counts from the refresh's start:**
Jepsen `segments_under_nemesis` under full-suite load (mine and security's
runs) showed live readers serving views 6.6 s old right after the writer
crash. The cause was that the bound was stamped when a refresh *finished*.
A refresh that started just before an acknowledged write and took
seconds under load let the reader serve that view for READER_STALE_MAX
past its end. Now the bound counts from when the last successful refresh
(or the open) *started*. Test `a_slow_refresh_does_not_extend_the_bound`
(both layouts). Also hardened segment replay: summaries are applied to
the map in one go at the end, under the state lock, instead of the map
being taken out while replay runs, and all replays serialize on one
mutex (the blocked-replay retry runs on the read path).

**readpath: D1 eject data loss, repair/rebalance side:** the drain side
is phase2's 2124366 (copy `1..=last`, abort on a transient failure; it
replaced readpath's own drain change in the merge). The same flaw was in
seglog's `rebuild_shard` (repair, rebalance): it stopped at the first
segment that wouldn't decode, after which repair switched a sealed epoch
to a shard missing its tail and rebalance deleted the source's copies
past it. New `seglog::rebuild_segment_shard`: an epoch ends only at a
segment that certainly wasn't written (more than k+m−quorum "no such
chunk"); otherwise rebuild from the other shards, or fail and keep the old
placement. Test `rebuild_shard_never_stops_short`.

**readpath: merging phase2 (encryption, grouped packed reads) and stack size:**
- Encrypted segment volumes (security dd2379b): readpath's single-shard
  fast path now decrypts (`read_slots_owned` raw, then `open_slots`), the
  summary load reads raw (summaries are plaintext), verification skips
  encrypted volumes (no tags there yet), and rebuilds decrypt before
  checking a tag. Fix to the grouped packed read (reduce 543f599): the
  one ranged read is decrypted before decompressing. It decompressed
  ciphertext, which usually failed over to the per-unit path but could
  in principle return wrong data. Grouped runs are verified like the rest.
- observe's reader-staleness counters are now driven by the session
  (refresh ok / failed, stale reads refused).
- Debug builds overflowed the 2 MiB tokio stack (nbd, wide,
  reader_staleness, csi controller) once perf's bigger wire futures met
  readpath's read future, which embedded the whole replay and degraded
  read machinery. Cold paths are boxed now (replay, segment fetch,
  degraded read, summary load on a miss, rebuild and repair).

**readpath: W1 read-side verification:**
- **W1 (checksums apart from the data):** every block a segment read
  returns (decompressed for packed units) is checked against its integrity
  tag in the segment summary (reduce's v2 tags: CRC32C of the logical
  4 KiB, erasure-coded across the other shards' drives). Tags come from
  replay, else from the summary on a segment's first read (cached per
  segment). A mismatch is rebuilt from the other shards (without the
  suspect shard, then without it and each other shard: two bad shards are
  still corrected at m = 2), counted (`integrity_counts`), logged, and
  repaired by the writer (one bad shard: reduce's `repair_shard` rewrites
  it in place; else the block is rewritten if nothing newer for it is
  pending); if
  nothing matches, the read fails. Test: shards replaced through normal
  puts (valid server CRCs): 1 and 2 bad shards read back right, the writer's
  rewrite leaves nothing to find, 3 bad shards fail. A bad shard that
  holds the segment summary no longer blocks replay or switches
  verification off: segment decode retries without up to `present - k`
  shards until the summary (it has its own CRC) checks out.

**readpath: reader staleness bound:**
- **Reader staleness bound** (main's decision on chaos's jepsen reader
  violations): a passive reader serves its view at most
  `READER_STALE_MAX` (5 s) past its last successful refresh, then reads fail
  with EIO until a refresh succeeds; refresh failures are counted and
  logged (they were silently dropped). Writer and snapshot sessions exempt.

**readpath round 1 (segment read path, W2 hedged reads, replay data-loss fix):**
- Replay **data loss** (found by chaos, durability.md 1a/1c): in an open
  epoch, replay took "segment won't decode" as the end of the log. With
  segments acknowledged at k+1, an acknowledged segment whose holders are
  unreachable looked the same: a fresh reader served the older version (or
  zeros), and a new writer sealed the epoch before it, losing it for good.
  Now the end of the log is a segment that *can't* have reached the write
  quorum (more than k+m-quorum positions answer "no such chunk"); anything
  else blocks the replay: the volume opens, reads fail and retry (≤ 1/s),
  a takeover is refused, and it recovers by itself when the nodes return.
  A segment write that lands below the quorum now deletes the shards that
  did land, so readers can tell it from an acknowledged one (otherwise the
  "no epoch storm" case, a writer retrying dead nodes, blocked readers).
  chaos's kplus1 reproducers pass.
- Single-run fast path: a read that is one durable run (every random 4 KiB
  read) returns the range read's own buffer: no zero-filled output, no
  futures set/HashMap, no copy; unwritten ranges return calloc'd zeros; a
  clone range that is all base goes straight to the base.
- Degraded reads rebuild just the rows needed (range reads of those rows
  from the first k other shards; a trimmed data shard of a short segment
  answers BadRequest and counts as zeros), instead of fetching every shard
  of the whole segment (up to k+m MiB for one 4 KiB block).
- **Hedged reads (W2)**: a shard read slower than max(2 ms, 4 × the moving
  mean) races a row rebuild without that shard; first answer wins
  (`OWFS_READ_HEDGE_MS`, 0 = off). One node made 3 s slow: every block still
  reads back, the test suite takes 9 s.
- seglog tests lift the open-files soft limit: with every test running a
  whole in-process cluster in one process, 1024 fds made them fail at
  random (EMFILE).
- No numbers yet: ublk benchmarks are banned until rdma's unmap fix; the
  in-process A/B (`scripts/bench-readpath-vol.sh`) waits for exclusive runs
  to resume. `scripts/bench-readpath.sh` is the ublk version.

**Segment cleaner v2 + steady-state benchmark (cleaner agent):** new
`examples/steadybench` (fill a segment volume to 50/70/85% of raw, overwrite
at random, report throughput, write amplification, cleaner rate, space and
CPU per interval) and counters (`SegVolume::stats`, `Session::seg_stats`).
The v1 cleaner ran in the lease tick under the exclusive cache lock, one
48 MiB epoch per 3.3 s, a full map checkpoint per pass, and read live
blocks one run at a time: it can't keep up with random writes and stalls
I/O. v2: background task, relocation under the shared lock with a
per-block staleness check, cost-benefit victims, whole-shard victim reads,
cleaner-only segments, frees batched behind (map-size-paced) checkpoints,
pacing from cluster free space, a write gate under 2% free. Reading the
code found that freeing without a checkpoint would resurrect TRIMmed data
on replay (holes live only in the map). New test: cleaner steps
interleaved with writes/zeroes against a model, replay checked every round
(10 seeds). Numbers: docs/benchmarks.md once exclusive runs are allowed.

**Proxmox VE lab + plugin validation on real PVE 9 (pvelab):** two nested
PVE 9.3 nodes on the dev server (`scripts/pvelab/`: unattended install from
the official ISO, libvirt NAT network, 2-node cluster, owfs packages, two
storage entries `owfs` stripes/NBD and `owfs-seg` segments/ublk) and a
52-check matrix (`validate.sh`: create/import, boot + guest fsync I/O,
snapshots with/without RAM, rollbacks, live migration under fsync load,
offline migration, resize, move-disk, vzdump/restore, clones, templates,
containers, storage add/remove, leak checks). Real Proxmox found what the
stand-in modules couldn't: `PVE::Tools::mkdir_p` doesn't exist, `pct` runs
under `perl -T`, `qm resize` maps a stopped volume at the old size, NBD
rollback with the device attached, NBD lease/write-back across chunk-server
restarts. All fixed on phase2; round 4 (3ea2680) was 52/52 green, stripes/NBD
again 27/27 on 5ef899e. Lab VMs stop within 60 s at host shutdown
(`pvelab-stop.service`). Details: docs/proxmox-validation.md.

**posixfs P3, first slice (files on segment logs):** level placeholder
`LEVEL_FILE_SEGS` (level 18). Metadata keeps packed files' extents (`FlogCreate`,
`FileWrite`, `FilePunch`, `FileRelocate`, live counts per file-log epoch, a
reverse index for the cleaner, EpochFree refused while live). Client
`FileLog`: one segment holds blocks of many files, summary v2 with
`FEAT_FILE_ENTRIES`, lease-fenced appends, adoption of an idle log seals
the previous writer's epoch. Range and degraded reads, shard rebuild of a
file-log epoch tested on a 7-node cluster. owfs-posix doesn't write through
it yet (next).

**SPDK backend (K2, spdk agent, round 1):** new crate `owfs-spdk`: a
polled user-space NVMe `IoQueue` (one qpair per engine driver thread, DMA
bounce pool, -ENOMEM backlog, failed-qpair handling) behind feature `spdk`
on the chunk server (`--device spdk:trtype=PCIe,traddr=…` or NVMe/TCP).
SPDK v26.09 built on the dev server under /var/lib/spdk; bindings are a C
shim, linked statically. The whole chunk store suite passes on it against
an `nvmf_tgt` malloc bdev over NVMe/TCP (`scripts/spdk-test.sh`), as do new
engine tests incl. target loss. Two bugs found on the way: a DPDK duplicate
`--no-telemetry` argument kills the process at init, and DPDK's exit
destructor unmapped memory under a running admin poller (exit barrier
added). Next: benchmarks vs io_uring, then a drained real drive.

**Latency, round 1 (gap 6):** qd-1 latency benchmark through ublk
(`scripts/bench-latency.sh`) and without a block device (`latbench`);
baseline on the shared cluster: segments + RDMA 172 µs per 4k read, 218 µs
per 4k write+fsync (was 494 µs), ublk + session floor 27 µs. Per-stage
timing `owfs_core::lat` with hooks from ublk down to the I/O engine's
device time, switchable on running daemons. `failbench` (W4) shows a
silent (blackholed) chunk server stalls reads 10–20 s each and stripe
writes 20 s: the wire client's 10 s timeout, a GET retry after a failed
GET_RANGE, and clients not using the manager's Down state (same as resil's
measurement; fixes proposed to perf/readpath/reduce). Two harness bugs on
the way: the session's lease must be renewed by whoever drives it (the
front ends' tick), and each synced 4k write is a whole segment, so small
test drives fill up fast.

**posixfs W7 (reader caching, revoke on first write):** cache grants in
the leader (read shared, write exclusive), revokes delivered by long poll,
FUSE keep_cache while granted + inval_inode on revoke, cached after close
up to 4096 files, write grants wait out a new leader's grace. First FUSE
run caught a real bug: the grant was given back at close, so a later write
revoked nobody and the next open reused stale kernel pages; grants now
outlive the open. pjdfstest still 8798/8798, two-mount checks pass, 254
workspace tests green.
**Tenancy, round 4 (data path) + integration:** chunk servers accept
tenant capabilities on TCP and RDMA as limited connections (own
filesystems only, read-only honoured, closed at expiry); clients retire
capability connections early and reconnect with refreshed ones. POSIX and
lock routes authorize like the rest (a tenant token could reach other
tenants' files through them), MkNode/Link/Rename2/SetAttrs/Reap follow
filesystems and quotas, fsck understands filesystems and checks tenancy
state.
**Metadata at scale (metashard):** Raft membership changes (stable member
ids, learners, single-voter changes, leader self-removal, leadership
transfer; `owfs-meta --join --url`, `owfsctl meta members|add|remove|transfer`,
level 16). Sharded metadata (level 17): `MetaNode` hosts many groups per
process (`/g/<g>/`, journals in `--group-dir`), the root group holds the
routing table and global state (synced into every group through its log),
buckets of 4096 per filesystem move between groups under live traffic
(freeze, export, import, commit, activate, drop; clone families kept
whole), `MetaClient` routes by key and fans scans out. Cross-group rename,
unlink, rmdir, mkdir and clone run as 2PC with the root as coordinator
(replicated locks, presumed abort, recovery by the next root leader).
Found: serde can't read integer map keys inside an internally tagged
enum (every `GlobalSync` was rejected, groups churned elections at term
587); axum leaks outer path params into nested routers' extractors. Also
the meta side of write-lease fencing (level 13), merged first.

**Drive add/remove online, offline fsck (fsck agent, round 1):** chunk
servers can be drained (`owfsctl node drain ID --wait --remove`): new data
avoids them at once, the manager's drain pass copies stripe shards and
segment epochs off while the node still serves reads (newest epochs and
write-ahead logs under the volume's write lease), then `RemoveNode`
unregisters it once metadata references nothing there; ids are never
reused. `node add` probes the server first. New crate `owfs-fsck`: replays
every metadata journal read-only, verifies every chunk's CRC on every
device, cross-checks (missing, corrupt, misplaced, lost, orphans, segment
decodability, map checkpoints, WAL replicas) and with `--repair` rebuilds in
place and deletes orphans; lost stripes become holes online with `owfsctl
fsck mark-lost`. Level 5 (placeholder `LEVEL_DRAIN`). Design:
design-drain-fsck.md.
**posixfs, rounds 1–2 (POSIX metadata, locks, owfs-posix):** design in
design-posixfs.md (P3 files on segment logs, locks, the shared file API) and
design-kernel-client.md. Metadata (`LEVEL_POSIX`): owners, atime, change
counter, generation, symlinks and special files, hard links, xattrs, POSIX
ACLs (chmod keeps the mask, default-ACL inheritance, setgid directories),
renameat2 flags, readdir cookies stable under change, orphans for files
unlinked while open. Leader soft state: client sessions, POSIX/flock locks
(split/merge, blocking waits, EDEADLK, reclaim during a grace period after a
leader change), open references. New crate `owfs-posix` (the file API FUSE
and the gateways share; Linux permission rules); `owfs-fuse` rewritten over
it: requests run concurrently (was one at a time on the FUSE thread), FUSE
ABI 7.31 (was 7.8), every op incl. locks. Tests: 48 owfs-meta unit tests,
7 multi-client integration tests. Found: the server's root fs at 100% made
unrelated tests fail with ENOSPC (cleaned incremental dirs).
**Tenancy, rounds 1–3 (roadmap #17):** filesystems as first-class objects
(own root, inode range `fs<<40`, default EC and volume layout, quota),
quotas on provisioned bytes and inodes per filesystem and tenant (EDQUOT in
`check`), tenants with tokens `owfs1.<id>.<secret>` (admin/user/readonly),
every metadata route authorized (foreign inodes ENOENT, cluster routes
EACCES), volumes in a filesystem (`fs/vol`, `$OWFS_FS`), `owfsctl
fs|tenant|token|whoami`. One new level (LEVEL_TENANCY). Design agreed with
metashard ([design-tenancy.md](design-tenancy.md)).

**RDMA, round 4:** one shared receive queue per device on the server and
one registered payload pool per device and role (was a ring and a 32 MiB
pool per connection on each side): pinned memory at 32 volumes 10.3 GiB →
2.1 GiB (clients) and 10.3 GiB → 1.3 GiB (chunk servers), same throughput.
ublk zero-copy into RDMA memory checked against the kernel 7.0 UAPI and
ruled out (the server never gets the request pages; see design-rdma.md).
Mistake: my benchmark script took the deploy lock inside `remote.sh bench`;
stopping it left its `flock` child holding the dev lock while waiting for
the deploy lock, deadlocking the server with the Proxmox lab. The MTU
script now runs on its own and takes deploy lock, then dev lock, with
bounded waits (remote.sh itself no longer leaks the lock fd: phase2
5568c27).

**RDMA, round 3 (ublk + metrics):** `owfs-ublk` uses ublk user copy
(pread/pwrite on the char device into the session's own buffers; tag-buffer
mode stays as fallback / `OWFS_UBLK_COPY=kernel`), min(4, cores) queues by
default, requests spawned straight onto tokio (a dropped request still wakes
its tag). RDMA counters: `GET /rdma` on chunk servers, per-node transport
lines in `owfsctl health`, a once-a-minute line in ublk logs. Live, 8
volumes: seq read 5.24 → 6.08 GiB/s at 5.17 → 4.43 CPU-s/GiB, seq write
3.86 → 4.25 GiB/s at 5.07 → 4.09. Kernel zero-copy (auto buffer
registration) doesn't fit: data must be erasure coded in userspace and the
NIC needs user addresses. Found on the way: my `e2e volumes` run's `sync`
inherited the server lock and hung behind ublk devices orphaned by an
earlier test, blocking every agent until a reboot.

**RDMA, round 2:** completions handled on tokio per connection (no
thread hand-off; qd-1 RDMA now beats TCP without spinning), server requests
spawned from the completion path, PUT stored straight from the registered
buffer (`Backend::put_ref`), GET_RANGE assembled in / verified in the
registered buffer. Profiled the full stack first (`PERF=1
scripts/bench-cpu-rdma.sh`, frame-pointer build): on sequential read,
memmove + memset were ~45% of all CPU, ~15 points of it in owfs-wire. Merged
`perf` (its store/framing copy work overlapped) and `phase2`. Full stack on
RDMA: seq write 5.7, seq read 4.1 CPU-s/GiB (TCP 8.8 / 5.7).

**RDMA transport (roadmap #5):** `owfs-wire::rdma` (rdma_cm + RC queue
pairs, handshake in private data, inline SEND/RECV control messages,
payloads by RDMA READ/WRITE between per-connection registered pools, one
completion thread per device), wire v3 advertises the endpoint, chunk
server `--rdma-listen` (default auto), transparent choice and TCP fallback
in `WireClient`. Tests on Soft-RoCE and mlx5. Transport: ~12 GiB/s vs
4.6–7.4 on TCP at 1.5–4.5× less CPU per GiB for large I/O; full stack: +20–46% throughput,
7–35% less CPU per GiB (benchmarks.md). Found on the way:
- A 20 µs completion spin raised client CPU per GiB ~55% at store-bound
  rates for nothing; default is now no spin. At qd 1 that makes RDMA slower
  than TCP unless the poller spins (documented trade-off).
- Every request SEND was signaled: two completion-thread wakeups per
  request. Now every 16th.
- The first full-stack RDMA run failed all shard writes: the TCP phase had
  filled the throwaway cluster. The script now builds a fresh cluster per
  transport.


**Built (initial commit `d61f3cc`):** EC + placement, raw-device chunk store,
io_uring engine, metadata state machine + journal, client, FUSE, copy-on-write
stripes, cluster map, manager (repair/rebalance/scrub), NBD volumes, Proxmox
plugin, snapshots/clones, write leases, `.deb` packaging, token auth, Raft
metadata HA, binary data protocol, Raft log compaction, volume write-ahead log.

**Bugs found and fixed:**
- A new Raft leader could serve stale reads (~50% of failover runs). Reads now
  require an applied entry of the leader's own term. 20/20 runs pass after.
- Read lease counted vote responses as contact. Now only contact since the
  leader took over counts.
- Journal truncation could replay stale records. Added hash chaining + epoch.
- Two chunk servers could open the same device. Added an exclusive flock.
- `owfs-nbd` crashed when metadata wasn't up at boot. Retry loop + systemd
  `StartLimitIntervalSec=0`.
- Lease grace window slowed the first write on fresh clusters (43 vs 210 MiB/s).
- Manager `missing.retain` kept dead stripe versions.
- WAL: a partial append could leave stale records; scrub could delete live
  WAL chunks; dead WAL nodes were reused. All fixed with tests.
- Benchmarks were running on RAM (VM `/tmp` is tmpfs). Moved to `~/fake-nvme`.
- Journal format change (v3 → v4) broke an existing test cluster: no migration
  path existed. Started format versioning because of this.

**Docs:** `docs/` folder with roadmap, gap analysis, architecture, formats,
decisions, benchmarks, testing, hardware, research (commit `cbb14a4`).

**Format versioning (done):**
- `owfs-core::format`: version + compat/ro_compat/incompat masks, shared rules.
- Chunk store superblock: feature masks, `created_by`; unknown ro_compat
  serves reads only. `owfs-chunkserver --inspect`, `GET /format`.
- Journal superblock: version field (0 = legacy v4), masks, `created_by`.
- Metadata: cluster feature level in replicated state, `Op::SetLevel`,
  `owfsctl cluster level` / `cluster upgrade`; raised only when every server
  supports it.
- WAL records: `OWWL` header with version and flags; legacy records still read.
- `OWD1` handshake negotiates a protocol version range.
- Bug caught by the new test: a restarted old server passed the startup
  level check (its commit hint lagged) and would have applied the raise at
  runtime. It now halts at that entry: no applying, serving or leading.

**Failure domains (done):** `NodeInfo.domain`, `Op::SetNodeDomain` (level 2),
domain-spread candidates in the client, domain-aware repair targets, a
rebalance pass that re-spreads old stripes, `owfsctl node domain`,
`node add --domain`, `health` reports stripes exposed to a domain failure.
New clusters auto-raise to the highest feature level at `--format`.
Tests: placement spread, manager test (9 drives as 3 servers, whole server
killed), heal e2e kills a 2-drive "server".
- Bug caught by the heal e2e: `owfsctl health` counted shards on dead nodes
  as if they sat in separate safe domains, so it said "survives losing a
  domain" for stripes that were already degraded. Exposure now counts shards
  on non-Up nodes as lost.

**ublk (done):** `owfs-ublk map|unmap|list`; NBD and ublk share `Session`.
e2e: ext4 on ublk, discard, remap, NBD cross-check, read-only snapshot device.
Benchmark (`vm.sh bench-ublk`): 2× sequential read, 5.5× sequential write vs
kernel NBD; QEMU on ublk beats QEMU's NBD client by 18% (write) / 49% (read).
Small random I/O identical on every path: the limit is owfs's own read/write
amplification, which sets the next priorities.

**Proxmox ublk mode (done):** storage option `owfs-attach ublk`: activate maps
via `owfs-ublk` and links `/dev/owfs/<export>`, `path` returns the link,
deactivate unmaps (write-back + lease release, so live migration hands over).
`proxmox/t/plugin-ublk.t` runs it against the real cluster in the volumes e2e.

**Design doc:** `docs/design-4k-placement.md` (4 KiB redirect-on-write, three phases).

**P1 of 4 KiB placement (done):** chunk store v3 (extents in 4 KiB blocks,
per-block CRCs, index log with chained records and compaction; v2 still
opens), wire protocol v2 `GET_RANGE` with end-to-end CRC checks, client reads
small pieces through it. Test: 45 small reads fetched 352 KiB instead of
11.25 MiB (whole stripes), with correct bytes at shard/stripe/size edges and
with a node down.

**P2 steps 4–5 (branch, opt-in):** segment-log volumes. Metadata: `SegInit`,
`EpochStart`, `MapCheckpoint` (level 3), `Inode.seg`, `/seglogs` for scrub.
Client: `seglog::SegVolume` (row-wise EC segments with an in-segment
summary, extent block map, range reads with degraded fallback, holes,
checkpoints, replay; new epoch on failure). Volumes: `owfsctl volume create
--layout segments`; `Session` serves stripes or segments. Randomized
crash/replay model test passes 8 seeds; mutation (replay skipping epochs) is
caught. Not yet: cleaner, snapshots/clones, manager repair of segments.

**Segment volume repair:** `Op::UpdateEpochPlacement` (level 3, conditional),
`seglog::rebuild_shard`, manager `repair_segment_volumes`. Test: a drive of
a sealed epoch goes out, the manager moves it, then two more of the epoch's
original drives die and the volume still reads back exactly.

**Bugs found on the NVMe server (2026-12-03):**
- Chunk store v3 replay had a quadratic overlap check: a 7 TB drive with
  ~10^5 chunks took minutes to open (100% CPU). Now O(log n) per record;
  `replay_scales` test (450k records).
- Segment writer, all nodes refusing (during that startup window): it
  re-tried them at once in a new epoch per attempt, 850 epochs (Raft ops) in
  seconds. Now: recently failed nodes stay out, backoff, no epoch without
  k+1 usable nodes.
- Segment volumes stopped writing when one node of a 5-node 3+2 cluster was
  down (needed all k+m). Now: k+1 write quorum and degraded epochs.
- First real benchmark of segment volumes: random 4 KiB write 58k IOPS vs 1.1k
  for stripes (53x).
- Lost segments read as zeros (found while writing the degraded test):
  epochs are now sealed at their last segment when the writer moves on, and
  replay reports an undecodable segment inside a sealed epoch as data loss.
- Confirmed on the server: chunk servers with ~370k chunks start in 0.9 s
  (were 80+ s).

**Segment cleaner (v1):** `EpochFree` op, `SegVolume::clean` (relocate live
blocks in LBA order, checkpoint, free, delete chunks after a grace),
`epoch_usage`, readers re-replay when an epoch they mapped is freed, run
from the session tick. The randomized crash/replay model test now
interleaves cleaner passes (20–60 epochs cleaned per run). Bug caught by it
in the test's own assumptions: `clean` returned without flushing when there
was nothing to clean; now it always flushes first.

**Segment snapshots + rollback:** `SegSnapshot`/`SegSnapshotDelete` (level 3),
snapshot = pinned map checkpoint taken by briefly becoming the writer via
lease handover; `vol@snap` exports; cleaner pins snapshot epochs; rollback.
Tests: snapshot survives overwrite + cleaning, rollback, delete then reclaim;
NBD: snapshot taken while a client is writing.

**Proxmox segment volumes:** storage option `owfs-layout segments`; linked
clones and templates not offered for segment volumes (full clones instead);
`t/plugin-segments.t`. `scripts/deploy-server.sh` (rolling deploy to the dev
cluster). All 51 plugin checks pass against the live server cluster.

**Segment epoch rebalance + placement-aware scrub:** manager moves sealed
epochs' shards for failure domains and load; scrub keeps segment chunks only
on their placement node. Test: epochs written on 6 nodes spread over 9 nodes
in 3 domains, a planted stale copy is collected, a whole server can die.

**Data-path performance (perf branch).** Measured with a new in-process
benchmark (`volbench`, run on the NVMe server under the exclusive lock,
CPU-seconds per GiB by thread group); numbers in benchmarks.md.
- Segment log writer pipelined: 16 segments in flight, positions handed out
  in cut order, applied to the map in order (flush still means every
  earlier segment is durable); a failed segment is rewritten with everything
  after it in a new epoch, and the epoch is sealed at its last durable
  segment (the writer drains in-flight segments before switching epochs).
  Session writes on segment volumes run concurrently (shared lock).
- Crash/replay test found two takeover holes the pipeline widened: a dead
  writer's in-flight shards landing after the next writer's replay (fixed:
  takeover seals the old epoch right away), and tail segments left with
  only k shards (fixed: the new writer rewrites their blocks).
- Stripe cache: background, pipelined write-back (2 batches in flight,
  commits in order; flush waits; a failure restores everything to dirty).
- Chunk store v3: group append of index records. Review then found a batch
  could run past a tiny index region after compaction: fixed + test.
- SIMD Reed-Solomon (7x per core), codecs cached, encode in place.
- I/O driver blocks in io_uring with an eventfd doorbell instead of
  spinning; copies/zero-fills cut on the write path and range reads.
- Daemons: OWFS_THREADS, defaults 4 (chunk server, metadata, ublk per
  volume), 8 (nbd), 2 (manager), instead of one worker per core.
- Review fixes: lease fencing (no flush/FUA ack after the lease could have
  passed to another writer), log-writer panic fails flushes cleanly and
  recovers.
- Not fixed yet: random 4k reads still cost ~85 CPU-µs per I/O (per-message
  syscalls and wakeups; see PERF_REPORT notes); `owfs-ublk map` defaults to
  one queue.

**Proxmox plugin completed (API 10–17):** volume_snapshot_info,
volume_qemu_snapshot_method, rename_snapshot (refused), check_connection,
`raw+size` export/import (`owfsctl volume export/import`), rootdir content,
guest_volume_vtype for API 17, volume_resize with $snapname/$running: online
resize via ublk UPDATE_SIZE (owfs-ublk grows the device when the volume
grows; Session::refresh_size). Tests against the live dev cluster: plugin.t,
plugin-api.t, plugin-segments.t, plugin-ublk.t (107 checks). Real-Proxmox
validation lab in progress (pvelab agent).

**Bugs found by real Proxmox (pvelab):** the plugin called
`PVE::Tools::mkdir_p`, which doesn't exist on real Proxmox (our stand-in
defined it, so tests hid it): every ublk activation and every container
mapping failed. Fixed with File::Path; the stand-in no longer defines it.
Failures after connecting leaked a ublk mapping or a kernel NBD device:
`ublk_map`/`map_volume` now undo the device on any later failure, reuse an
existing mapping, and `free_image` disconnects NBD/ublk devices still
serving the volume. Regression tests in plugin-ublk.t / plugin-api.t.
Stripes + NBD storage passed the whole real-PVE VM matrix (live migration
under fsync load, snapshots with RAM, vzdump/restore, move-disk, clones).

**Integration:** perf + rdma + Proxmox fixes merged into phase2 (131 tests).
**Proxmox round 2 fixes:** taint mode (`pct` runs `perl -T`): everything from
command output, files, readlink or glob is validated before exec/unlink;
owfs-meta validated; plugin tests now run with `prove -T`. Rollback detaches
this node's NBD/ublk mapping first (stale page cache) or refuses if in use.
Two storage entries on one cluster: each lists only its layout's volumes;
disk names are chosen cluster-wide. owfs-ublk: kill_dev ran on a tokio
worker; with today's 4-worker default an unmap right after map could hang in
del_gendisk (1 in 8); now spawn_blocking (0 in 56).

**Rolling restarts, resize, ublk teardown (from pvelab round 2):**
- Segment writes ride out unavailable nodes for up to 60 s
  (`OWFS_WRITE_PATIENCE`), retrying failed nodes after 2 s when short of a
  quorum, instead of four attempts in about a second. A guest booting during a
  rolling chunk-server restart got I/O errors and never came up. Test:
  `writes_ride_out_chunk_servers_restarting` (2 of 6 nodes down for 3 s).
- Offline resize on ublk storage: `qm resize` activates the disk first, so a
  mapping existed at the old size and `qm start` reused it. volume_resize now
  sends SIGHUP to any local owfs-ublk server (it re-checks the size at once)
  and waits for the kernel device to grow, running or not.
- ublk teardown: unmap deletes the device itself when its server is dead or
  doesn't stop within 60 s, and devices are created with
  UBLK_F_NO_AUTO_PART_SCAN. Orphaned devices (servers killed by hand) hung in
  del_gendisk during a partition scan, then blocked udev, every sync() and
  finally host shutdown; the server needed a forced reboot.
- Log writer restart race: a log writer that panicked set the error before
  its task finished unwinding, so a flush right after it saw no dead task to
  restart and waited forever (`log_writer_panic_fails_flush_then_recovers`
  hung in a full run). Now a dead flag forces the restart (30/30 runs).
- Retrying failed nodes when short of a quorum is limited to once per 2 s per
  volume, so a node that's really dead costs one epoch per 2 s, not one per
  retry.

**Rolling restarts for stripe/NBD volumes too (pvelab matrix on 8319bdb):**
segment/ublk was fully green, stripes/NBD failed while the cluster was being
redeployed: buffered writes dropped on close, leases expiring, a container's
NBD device left connected (ext4 MMP then refused it on the other node).
- `write_patience()` (60 s, `OWFS_WRITE_PATIENCE`) now covers stripe
  write-back (`write_stripe` retries below quorum with backoff) and metadata
  failover (was 20 s). Test: `stripe_writeback_rides_out_chunk_servers_restarting`.
- Lease fencing waits (outside the cache/lease locks) for a late renewal
  instead of failing the I/O; renewal itself no longer holds the cache lock,
  so a slow metadata service doesn't stall reads.
- Plugin: deactivate_volume also disconnects a kernel NBD device; disconnects
  retry until the kernel lets go; never disconnect a device that's in use
  (O_EXCL open: catches mounts in a container's namespace too).
- WriteQuorum stays ENOSPC on purpose (QEMU pauses the VM), now only after 60 s.
- Missing RDMA hardware is logged once per process at info.
- deploy-server.sh: restarts each metadata server only after the previous
  one has a leader and has caught up (it restarted all three within 4 s,
  dropping the Raft majority), pauses between chunk servers, waits for
  `/tmp/owfs-deploy.lock` (the lab holds it shared during a run), records
  the deployed branch@commit in /var/lib/owfs-deployed. Five deploys from
  three agents' branches hit the shared cluster within 13 minutes today.
**Perf round 2:** frames written by the requesting task (FrameSink, flat
combining; no writer-task wakeup per message on either side), segment reads
fill the output in place, one slab per write for pending blocks (encoder
takes block slices), v3 block-CRC cache (range reads: one device read).
Live cluster, same day vs phase2: seq write +14% at -17% CPU/GiB, seq read
+18% at -12%, random writes +13% at -11% (benchmarks.md). Bugs caught on
the way: a server's connections outlived it (writer task kept the socket),
and the in-process benchmark's tmpfs drives filled on fast write runs
(default drive size now 12 GiB).

**Observability (observe).** New crate `owfs-metrics` (std only: sharded
atomic counters, log2 histograms, registries, Prometheus text, tiny HTTP
server, node_exporter textfile). `/metrics` on the metadata service (Raft
state, proposal latency by op, HTTP by route), chunk servers (shard ops,
bytes, latency, errors by op and transport; RDMA counters), the manager
(passes, repairs, cluster status incl. rebuild progress) and nbd/ublk
(per-volume I/O, stripe cache hits). Cluster event log in the replicated
metadata (`Op::Event`, level `LEVEL_EVENTS`, newest 10 000; `owfsctl
events`). 21 Prometheus alert rules in packaging/prometheus. Web UI on
`owfs-manager --http` (default 127.0.0.1:7300). Docs: monitoring.md.
**Protocol gateways, round 1 (agent gateway):** design in
[design-gateways.md](design-gateways.md). New crates: `owfs-vfs`
(protocol-neutral inode API + in-memory `MemFs` with POSIX permissions,
sticky/setgid rules, links, xattrs, byte-range locks, open-unlinked files),
`owfs-nfs` (`owfs-nfsd`: own ONC RPC/XDR; MOUNT v3; all NFSv3 procedures;
NFSv4.1/4.2 with sessions and an exactly-once reply cache, open/lock state,
share reservations, a pseudo filesystem over the exports, grace period with
`--state-dir`), `owfs-s3gw` (`owfs-s3d` on the `s3s` crate: buckets =
directories, objects = files, metadata in `user.s3.*` xattrs, multipart
uploads in a hidden directory, listing that walks directories in key
order), `owfs-capi` (`libowfs_gw.so`, C ABI) and `samba/vfs_owfs.c`.
Real clients on the dev server, in-memory backend:
`scripts/gateway/nfs-client-test.sh` (Linux kernel client, NFS v3, v4.1,
v4.2: random I/O vs a reference file, links, symlinks, fifos, 600-entry
readdir, unprivileged/sticky permission checks, fcntl locks between
processes, v3 writes seen by v4.2) and `scripts/gateway/s3-client-test.sh`
(boto3: SigV4, 40 MiB multipart + parallel ranged download, delimiter
listing, pagination, copy, tagging, bad signatures, per-user permissions):
all pass. A gateway-created S3 root is mode 1777 so any S3 user can create
buckets.
**Wide stripes, round 1 (widestripe):** per-file erasure coding. The inode's
layout now drives every reader, writer and the stripe/segment open paths;
`owfsctl volume create --ec 16+2 [--chunk-size 16K]`, gated by cluster
level `LEVEL_FILE_LAYOUT`. `Client::read_range_degraded` rebuilds just the
needed 4 KiB rows of a lost shard from k others (16+2, 64 KiB chunks: a
degraded 4 KiB read moves ~68 KiB, not 1 MiB). owfsctl health judges each
stripe by its own parity. Tests on 18-24 in-process chunk servers.
Design: design-wide-stripes.md.
## 2026-12-03 — Data reduction for segment volumes (reduce)
Per-volume compression (lz4/zstd on aligned units of 1–16 blocks, kept when
they save ≥ 1/8, byte-packed after the plain slots), zero blocks as holes,
and dedup (BLAKE3-128, a bounded per-volume index checked against the map;
references are ordinary map entries, so no reference counts). Built in the
log writer's per-segment task off the async workers. Segment summary v2
(packed units, references, per-block integrity tags from the WEKA notes)
and map checkpoint v2, both versioned; `Op::SetReduce` at `LEVEL_REDUCE`.
`owfsctl volume create ... --compress lz4 --dedup`, `volume reduce`.
Design: design-reduce.md. Tests: tests/reduce.rs (6 settings, degraded
reads, randomized model with cleaner/snapshots/clone). Found on the way:
after the server reboot the 1024 fd limit makes the in-process cluster
tests flaky (EMFILE), on phase2 too.

**Security round 1 (branch security, in progress):** docs/design-security.md;
new crates owfs-tls (TLS 1.3 mTLS, cluster CA via `owfsctl tls`, certificates
reloaded on change, kernel TLS) and owfs-crypt (XTS-AES-256, WAL AES-GCM,
file and Vault-transit key providers). TLS in http_builder / meta listener /
chunk server / wire connect (`OWFS_TLS=off|on|mixed`, `OWFS_TLS_DATA`);
encrypted stripe volumes (`owfsctl volume create --encrypt`, `volume rekey
[--kek]`), `Op::SetVolumeKeys` at `LEVEL_ENCRYPTION`. Untested: server
rebooted before the first run.
**W5, placement by free space and load (widestripe):** new stripes and
segment epochs go preferentially to emptier and less busy nodes (weighted
rendezvous over `GET /usage` free fractions and in-flight writes, domain
spreading unchanged; identical to before on an even cluster). Test: 12
nodes, 4 of them 75% full, take well under half the shards each of the
empty ones. Also: filesystem default layouts follow the per-file layout
rules (finishing widestripe x tenancy).


**Chaos testing (chaos).** New crates: `owfs-fault` (failpoints, compiled
out of release builds) and `owfs-chaos` (fault proxies, an in-process
cluster whose nodes can be killed, restarted and partitioned, client
"processes" that can be frozen or crashed, a history checker, a nemesis,
and dm-log-writes power-loss tools). docs/durability.md lists every "when is
a write done" assumption with its test. First findings: a writer frozen
past its lease TTL could still commit an old stripe write-back over the
new writer's flushed data (open; fencing proposal in design-fencing.md), and
`Session::close()` wrote a stale cache back after the lease was lost (fixed).
Later rounds: fencing landed (client side by chaos); power loss holds (40
cuts); k+1 replay bugs 1a/1c fixed on readpath; Jepsen green with readpath's
READER_STALE_MAX; open: owfs-wire handshake without timeout (4a, perf) and
stripe write-back deleting the versions of a commit that was applied but
whose reply was lost (6a, stripes). `owfs-chaos check <history>` re-checks a
saved Jepsen history. By 2026-12-04 every reported violation is fixed and
its reproducer enabled (1a, 1c, 1d, 2b, 2c, 4a, 4b, 5b, 6a; D1 eject under
load). Leases, round 3: a leader change during a renewal holds (2d); a
renewal held up past a takeover was re-granted with a new generation that
`WriteLease::renew` ignored, so a segment writer acknowledged into an epoch
the takeover had sealed (2e, fixed in session.rs: a renewal with a new
generation drops the lease). Under CPU load (`scripts/chaos/loop-test.sh`)
2d also showed handover starvation: a busy writer re-took the lease it had just
handed over before the asker polled again (fixed server-side by metashard's
handover reservation). W1 media lies: chunk-store failpoints
(`chunk.io.error`/`chunk.io.delay`/`chunk.write.lost`/`chunk.read.stale`/
`chunk.read.misdirect`) and tests/media.rs: segments catch lying shards
(summary tags), lost writes are repaired on both layouts; stripe range reads
serve a lying node's data (7a, open, stripes).
**Tiering and snapshot-to-object (branch tiering, design-tiering.md):**
new crates `owfs-s3` (SigV4 S3 client, multipart streaming, retries; an
in-process S3 server for tests) and `owfs-tier` (the mover: heat polled from
chunk servers' new `/heat`, age state file, copy of sealed epochs and stripe
groups into one object each, release = empty node list, compaction of
mostly-dead stripe-group objects, GC of unreferenced objects, rehydrate;
`owfs-tier` daemon; backups: content-addressed 4 MiB chunks, manifests,
incremental from metadata diffs, restore, verify, prune). Cluster level 12
ops `TierTargetSet/PolicySet/Copied/Release/Rehydrate`.
Clients read released data straight from S3 (`owfs_client::tier`, LRU
cache, de-duplicated misses). `owfsctl tier ...`, `owfsctl backup ...`.
**Protocol gateways, round 2 (agent gateway):** NFSv3 locking (NLM v4 with
blocked-lock GRANTED callbacks, FREE_ALL, NSM SM_NOTIFY in and out, grace
for reclaims with `--state-dir`) and a portmapper/rpcbind responder
(`--portmap`, `--register`). SMB: Samba 4.23.6 built with `vfs_owfs`
(`scripts/gateway/build-samba.sh`, under /var/lib/gateway, smbd on
127.0.0.1); smbclient and the kernel CIFS client pass. `owfs-posixvfs`
adapts posixfs's `PosixFs` (per-inode I/O handles revalidated against the
change counter, so S3 sees other gateways' writes at once; protocol opens
are real opens; lock owners encode (client, owner)). `--backend
owfs:<meta>[#fs]` in owfs-nfsd, owfs-s3d and libowfs_gw.
`scripts/gateway/cluster-e2e.sh` runs the NFS (v3, v4.1, v4.2), S3 (boto3)
and SMB (smbclient, cifs) client suites on a private 4+2 cluster: all pass.
Workspace: 260 tests green.

**Protocol gateways, round 3 (agent gateway):** packaging. `owfs-nfsd.service`
and `owfs-s3d.service` (disabled by default; `OWFS_GW_BACKEND`,
`OWFS_NFSD_ARGS`, `OWFS_S3D_ARGS` in owfs.env; exports in
/etc/owfs/nfs-exports, S3 users in /etc/owfs/s3d-users), `--exports-file`
for owfs-nfsd, clean shutdown on SIGTERM (and rpcbind unregistration) for
both daemons. The owfs deb carries owfs-nfsd, owfs-s3d, libowfs_gw.so and
owfs_gw.h; vfs_owfs (GPLv3) stays a separate build against the site's
Samba (`packaging/etc/smb.conf.owfs.example`). `scripts/gateway/packaging-check.sh`.

**Offbox round 1 (clients off the storage server):** the benchmark scripts
can put clients elsewhere: `scripts/bench-clients.sh` (sourced by
bench-cpu.sh and bench-aggregate.sh, defaults unchanged) runs ublk + fio on
another host over ssh (`CLIENT_HOST`), on pinned CPUs (`CLIENT_CPUS`), in a
network namespace (`CLIENT_NETNS`), and pins the cluster's services for the
run (`STORAGE_CPUS`, runtime only). `bench_cpu_report.py` splits CPU-s/GiB
into the storage side and the client side (a VM's whole cost = its qemu
process). Stand-ins for a second machine: `offbox-vm.sh` (KVM VM, pinned
cores, an SR-IOV VF), `offbox-netns.sh` (macvlan on port 2, so traffic
crosses the switch). Learned: card 1 has SR-IOV off in firmware, and both
card-1 PFs carry the default routes that remote access depends on, so whole
port passthrough is out (docs/hardware.md).
First numbers (ublk ban lifted): clients pinned to 8 cores and storage to
the other 8 give the same storage CPU-s/GiB as shared CPUs (about 2.0 for
large I/O, 2.8 for 4 KiB writes), and throughput rises 1–8%. The client
side is half the CPU for large I/O and two thirds for 4 KiB writes
(docs/benchmarks.md, "Clients on their own CPUs").
A second pair on 2026-12-04 (phase2 ebc931a, with 4 KiB random reads)
repeats it for large I/O (+8–9%) and finds the costly path: a 4 KiB random
read costs about 41 µs of storage CPU (4× a write), and on 8 storage cores
it loses 21% of its IOPS. The bench scripts now delete leftover volumes of
their own names first (a run cut off by the reboot left 8 behind).


**Wire client timeouts and circuit breaker (perf; W4 / chaos 4a).** A chunk
server that accepts TCP but never answers (blackholed host, wedged process)
hung clients forever: the 2 s connect timeout covered TCP+TLS but not the
OWD1 handshake reads. Now the whole handshake is inside `CONNECT_TIMEOUT`
(2 s). Reads (GET, GET_RANGE) time out after 3 s (`OWFS_WIRE_READ_TIMEOUT_MS`;
writes keep 10 s), since a reader can go to other shards. Each `WireClient`
has a circuit breaker: a timeout opens it, requests then fail at once with
`TimedOut` for a back-off (1 s doubling to 10 s), then one probe goes
through and its answer closes the breaker. Requests queued behind a dial
that timed out give up instead of dialing in turn. Refused connections
(restarting server) never trip it. Counters: `owfs_wire::CLIENT_COUNTERS`
(breaker_trips, breaker_rejects). Tests in owfs-wire: silent host fails the
handshake in time, breaker fails fast/probes/closes, refused connections
don't trip it.

## 2026-12-04 latency: W4 rerun after the wire circuit breaker
- failbench: each case in its own process (leftover servers/proxies of a
  case had healthy nodes marked Down in the next one); the lease ticker
  starts before the fill; opt-in task dump of a hung request (`taskdump`
  feature).
- The indefinite segments FUA-write hang under a blackholed node is gone
  since perf's 31fbb1c; blackhole costs are now 3 s (reads) and 10.1 s
  (writes). Where the 10 s go and the proposals (quorum-and-grace segment
  puts, no write-back under the cache write lock, hedged reads):
  benchmarks.md "Node failure as seen by a client".

**Drive health gets the store's counters (perf, D1).** The chunk server
now feeds `DriveState::set_io_source` from `store::IoWindow`: device read
and write op counts and p50/p99 over the last minute (diffed from the
store's cumulative log2-µs histograms, a snapshot every 10 s), plus device
I/O errors and checksum mismatches since start. So `owfs_drive_io_errors_total`,
`owfs_drive_checksum_errors_total` and the `owfs_drive_window_*` series, and
the eject policy's store triggers, now have data outside tests. Test:
`io_window_reports_only_the_last_window`. Also: `v3::replay_scales` checks
its 5 s bound only in optimized builds (a debug build on the loaded server
took 7-8 s).

## 2026-12-04 latency: qd-1 breakdown on the live cluster
- `LAT=1 scripts/bench-latency.sh` against phase2 ebc931a (which carries
  owfs_core::lat; nothing deployed). Segments 4k read 181 µs: drive 94,
  software 87 (wire+network 19, server 17, io engine 16, ublk 17, kernel
  11, session 7). 4k FUA write 178 µs: store put 60 (write then flush),
  wire 34, waiting for the 5th shard 32, ublk 20, server 16.
- Instrumentation overhead within noise (+0.7 % on read4k).
- Seven proposals routed to owners; benchmarks.md "qd-1 latency breakdown",
  perf-plan row 7.

**Direct reads no longer deregister someone else's socket (widestripe).**
`degraded_range_reads_fetch_only_their_rows` failed in most runs
after the perf merge: a fresh connection to a live chunk server timed out
after 2 s right after another in-process chunk server was stopped. Cause:
`DirectReads::shut_down` closes the ring fd at once, while the reaper task
is still registered with tokio under that fd number; when the reaper
exits later, its deregistration hits whatever socket got the number in
between, and that socket never sees readiness again. The reaper now
registers a `dup` of the ring fd that it owns and closes only after
deregistering. Affects any process that drops an `IoEngine` and keeps
running (in-process test clusters for sure). 0 failures in 24
runs after the fix, against 6 of 8 failed at d5173ff. Also a clippy
fix in `owfs_core::layout` (`is_multiple_of`).

**Stripes round 1 (stripes agent):** stripe/NBD volumes, the default layout.
- Stripe cache copies: the clean cache shares buffers with readers (`load`
  returns `Arc<Vec<u8>>`: one copy fewer per stripe read from the cluster),
  committed batches move their buffers into the clean cache instead of
  cloning every written stripe, full-stripe writes skip the zero-fill.
- Read-modify-write without the exclusive lock: `Session::write` on stripe
  volumes first calls `StripeCache::prefetch_for_write` under the shared
  lock, so concurrent partial writes fetch their stripes in parallel instead
  of one at a time while holding the cache exclusively. Test:
  `prefetched_read_modify_write_stays_exact`.
- NBD: WRITEs run as concurrent tasks (64 per connection) instead of one at
  a time in the command loop; FLUSH and TRIM/WRITE_ZEROES wait for writes in
  flight first (a flush covers every write already replied to).
- `scripts/bench-stripes.sh`: 8 stripe volumes on a throwaway tmpfs cluster
  per build, ublk and/or NBD, CPU-s/GiB by process type, builds back to back.
**Stripes: write-ahead-log group commit.** FUA writes and flushes on stripe
volumes no longer append one log record each under the exclusive cache
lock: `StripeCache::flush_begin` takes everything pending into one append,
the session runs it without the lock (`WalJob::run`) and records it
(`flush_end`); flushes arriving meanwhile share the next append. Writes
carry tickets (durable once a covering batch commits or append completes).
Stripe writes by the lease holder take only the cache lock. Groundwork for
W11 (write-through volumes: every write FUA). Test:
`group_commit::concurrent_fua_writes_share_log_appends_and_survive_a_crash`
(128 concurrent durable writes, fewer records than writes, all read back
from the log after a crash). Decision in decisions.md.
**W11: write-through volumes.** Per-volume flag (xattr
`trusted.owfs.write_through=1`, needs `LEVEL_POSIX`; `owfsctl volume create
--write-through`, `owfsctl volume write-through NAME on|off`; env
`OWFS_WRITE_THROUGH=1` per nbd/ublk process): the session makes every write
and zeroing FUA, so it is acknowledged only once durable. Group commit keeps
concurrent ones to one log append per round trip. Test:
`group_commit::write_through_volume_survives_a_crash_without_flushes`.
**W1 (stripes): shard checksums apart from the data.** Each committed
stripe version records the CRC32C of every shard in metadata
(`LEVEL_STRIPE_CRC`); whole-shard reads drop a shard that doesn't match
(decoded from parity, logged, counted in `Client::integrity_mismatches`),
and repair (`reconstruct`) never rebuilds from one. Catches a chunk server
returning other bytes under a valid id (misdirected or lost writes), which
the store's own block CRCs can't. Cost: one hardware CRC pass over the
shards on write and over the shards read. Test:
`writeback::shard_crcs_in_metadata_catch_misdirected_and_lost_writes`.

**Stripes: an applied commit whose reply was lost no longer loses data
(durability.md 6a, found by chaos).** `commit_oldest` deleted the batch's
stripe versions on any commit error; if the commit had been applied (the
reply lost, or a retried request refused after the first one applied), the
inode pointed at deleted versions and the log mark had released the log
records. It now never deletes on a commit error: the versions are orphans
for the manager unless metadata references them, and the batch is rewritten.
Failpoint `meta.commit.reply` (applied, then an error); test
`writeback::applied_commit_with_lost_reply_keeps_its_versions`.

**NBD picks up a grown volume.** A request past the size the server knew
(the kernel grew the device after `owfsctl volume resize`) refreshes the
size once before it's served (csi online expansion on NBD). Test
`nbd::grown_volume_is_served_past_its_old_end`.

**Breaker fix, durability 4b (perf).** A half-open probe whose future was
dropped (caller timeout, hedged read, `select!`) left the breaker's
`probing` flag set, so the node was refused for the client's lifetime even
after it answered again (chaos found it; likely what kept the D1 segment
eject drain stuck). The admission is now an RAII guard that frees the probe
slot on drop. Tests: owfs-wire `breaker_recovers_after_a_dropped_probe`, and
owfs-chaos `wire::breaker_recovers_after_a_dropped_probe` un-ignored.

## 2026-12-04 latency: W4 write cases rerun on phase2 7fa7f2a

failbench `OPS=write` after reduce's quorum + grace and resil's parallel
probes (docs/benchmarks.md, W4 section). The segment write no longer waits
for the fifth shard's put timeout, but a silent node still stalls one write
for about 11 s, now behind the session's `purge` (deletes of freed chunks
under the cache read lock; with @cleaner). The stripe write waits out a 10 s
put timeout inside `session.write` instead of in the session tick. Kill
cases stay under 0.1 s; 0 errors.

**Stripes: snapshots and rollbacks see what's only in the write-ahead log
(pvelab's ct-snap-loop, stop-the-line).** A flush can make writes durable in
the volume's log without writing them back; a stripe snapshot copied only
the committed map, so it missed them (pvelab: `pct unmount` returns before
owfs-nbd's close has written back, then `pct snapshot`). Rollback didn't
touch the log either, so records from before it could be replayed onto the
restored contents. Both now run as the writer, like segment volumes: take
the lease (a running writer hands over, writing back), fold any log left
behind into stripes (`reload(true)`), then snapshot / roll back. Test
`snap_rollback::snapshot_after_rollback_attached_small_writes` (fails
without the fix: the snapshot reads the pre-write contents).

**Stripes: a reader opening during the writer's log commit saw neither copy
(metashard's snapshot-after-rollback reproducer, "read after reconnect").**
`StripeCache::open`/`reload` read the stripe map, then the inode again for
the log state. The previous writer's close could commit in between: old map,
plus a log whose `applied` mark already covers the records, so nothing was
replayed and the write was invisible. Usually the reader then failed over to
a fresh map when the old version's shards were deleted, but after a rollback
(or with any snapshot) the old versions stay referenced and readable, so the
stale read stuck. Now `consistent_view` reads the log state on both sides of
the map and retries until they match. Failpoint `cache.view.after_map`; test
`writeback::reader_opening_during_a_log_commit_sees_the_write` (fails
without the check).

**Stripes: the same reader race, second half (reduce: nbd
`snapshot_after_rollback_keeps_later_writes` failed 1 of 2 full-suite runs).**
`consistent_view` makes the map and the log's `applied` mark agree, but the
log records were read afterwards. The previous writer's close commits and
then deletes the applied records in the background, so under load a reader
could take the old map plus the old mark, find the records already gone,
and end its replay at the hole as if the log were empty: the write vanished
for that reader. Records are deleted only after the mark has passed them, so
`StripeCache::install_view` (open and reload) reads the mark again after
replaying. If it is still in the same epoch and not past the last record
found, the view stands; otherwise it takes a fresh one (16 tries, then
`EBUSY` and the caller keeps its old view or fails to open). A writer holds
the lease, so its log can't move under it. Failpoint
`cache.view.before_replay`; test
`writeback::reader_whose_log_records_vanish_before_replay_sees_the_write`
(fails with the recheck disabled). `scripts/stripes/loop-test.sh` loops an
owfs-volume test under CPU hogs pinned to the test's cores.

**Package rename (agent gateway, main's ask):** the deb is `owfs-storage`
(`Conflicts`/`Replaces: owfs`), after Ubuntu's 1-Wire `owfs` replaced ours
through unattended-upgrade. deploy-server.sh, the release workflow, pvelab's
install/validate scripts, README and the single-node setup use the new name.
On the transition from the old package the postinst restarts the enabled
owfs units (the old prerm stops them). `scripts/gateway/package-upgrade-test.sh`
installs the old then the new deb into a throwaway dpkg root (maintainer
scripts stripped, so the host's services are never touched): old package
removed, files taken over, an edited owfs.env kept.


**Cleaner: purge deletes no longer hold the session cache lock (W4;
reduce and latency's failbench).** With a silent node, guest writes stalled
for ~9.7 s next to `wire.delete`. The cleaner task called `purge` through
`with_vol!`, so the cache *read* lock was held while the freed epochs'
chunks were deleted 64 at a time, and against the silent node each batch
waited out the request timeout. The session's writer queued behind that
read lock (tokio's RwLock is fair), and guest writes queued behind the
writer. `SegVolume::take_purge(grace)` now takes the due list off the doomed
list (synchronous, under the lock) and returns a `Purge` that holds a
cloned `Client`. Its `run()` does the deletes with no volume or lock, so
the cleaner task runs it after dropping the lock. What gets deleted and
when is unchanged. Test `seglog::purge_runs_without_the_volume`: each due
epoch is handed out once, I/O continues on the volume while the deletes
run on another task, the space comes back, and live and replayed data
match.

**Stripes: stripe writes return at k + 1 (W4: a silent node held every
stripe write for the 10 s put timeout).** `write_stripe_once` joined every
shard put. Now, as seglog's `put_segment` does: once k + 1 shards are
durable the rest get `straggler_grace` (2× the time to k + 1, 5 ms floor).
A put that fails fast is still re-placed on another candidate before
returning. One still out after the grace is recorded at its node and
finishes in the background; if it fails, the shard is missing and scrub
(node Up) or repair (node Down) rebuilds it from the k + 1 or more that
landed. Puts own their wire client now (`put_owned`), so a straggler can
outlive the write. A node that fails a put, or is still out 500 ms after the
write started, goes to the back of `candidates()` for 30 s (still used when
needed), so later stripes go around it. Never returns with fewer than k + 1
durable, nor below the write quorum counting the stragglers. Tests
`straggler::stripe_write_does_not_wait_out_a_silent_node` (7 nodes, one
behind a proxy that goes silent: the write returns in < 2 s with the
straggler recorded, reads back without waiting, later writes skip the node;
took 10.0 s with the old wait) and `healthy_stripe_writes_land_every_shard`.

**Cleaner: skewed overwrites measured (2026-12-05).** steadybench with
HOT=0.9/0.1 against uniform, 4k, 70/85% full (benchmarks.md "Skewed
overwrites"): 239.7 vs 50.3 MiB/s at 70%, 86.6 vs 19.9 MiB/s at 85%; the
cleaner's own amplification is 1.5 and 3.4 on top of 3+2. Cost-benefit
plus cleaner-only segments already capture most of hot/cold separation;
splitting guest writes by temperature isn't worth it yet (decisions.md).
Open: max write latency at 85% uniform (18.6 s).

**Stripes: write-ahead-log appends return at their quorum too (W4).** A
synced write's log append (`WalJob::run`) joined all 3 copy puts, and a copy
that failed only avoided its node for the *next* epoch: the current epoch
kept appending to a silent node, so each synced write could wait out the
put timeout. Now, once every record has 2 copies, the third gets
`straggler_grace`, then finishes in the background. If it fails, or is
still out 500 ms after the append started, the node is reported
(`AppendState::suspect`). The next flush avoids that node and closes the
epoch the way a failed append does: retire, write back, and a new epoch on
other nodes. Test `straggler::log_appends_do_not_wait_out_a_silent_node`
(the log's epoch includes the proxied node, which goes silent: every flush
under 2 s, the epoch moves off the node, a fresh reader sees every write).

## 2026-12-05 readpath: reads after random writes: the cleaner, not the read path
- The 20–25 % drop in random reads right after a random-write burst (volbench `randread2`, 2 GiB volume, qd64) is mostly the background cleaner relocating blocks while the reads run. With the cleaner held off, reads after writes run 103k → 111k over three 6 s rounds (121k before the writes). With it on they run 91k → 72k, and the cleaner moves 45–83k blocks per round. The earlier note ("no cleaning ran") was wrong. benchmarks.md "Reads right after a burst of random writes" has the table.
- Ruled out: the client tag cache (1 GiB: no change), the chunk-server CRC cache (unbounded: no change), and the client map. The map grows to 517k extents, but a lookup costs only +0.3 µs (microbenchmark).
- volbench: `RR2_ROUNDS` repeats `randread2` and reports the blocks the cleaner moved during each round, plus the map size.
- Cleaner pacing in relaxed mode (≥30 % free: <50 % live victims, a pass a second, up to 8 epochs) is @cleaner's; handed over with the numbers.

## 2026-12-04 posixfs: no packing in filesystems that encrypt new files
owfs-posix packed new files in a filesystem with `encrypt_new`, and
metadata refuses `FileWrite` there (file logs are plaintext), so the first
write-back failed with EINVAL. The `Packer` now asks the filesystem
(`GET /fs/{id}`, cached 30 s) before packing an empty file. A first flush
that is refused anyway (encryption turned on after the check) converts
the file to stripes. Test `posix::encrypting_filesystem_keeps_new_files_striped`
(panics on the old code). No metadata change. Encrypted file logs
(security's proposal, tweak (b)) need a new level: parked for the user.

## 2026-12-05 posixfs: encrypted POSIX files and file logs (LEVEL_FILE_CRYPT = 21)
User decision (via main): POSIX/FUSE files in an `encrypt_new` filesystem
are ciphertext like volumes. Built with security's design input
(design-posixfs §3.4b, on-disk-formats level 21 row).
- **Derived keys.** Wrapped volume keys are bound to the inode number,
  which metadata allocates at create, so a create can't carry one. Files
  and file logs get `VolKey { provider: "fs-derived", kek: "<fs>/<gen>" }`,
  with key = `kms::file_key(fs_key, ino)`. This rides atomically on the new
  `MkNode.crypt` / `FlogCreate.crypt` and needs no KMS call per file
  (owfs-client crypt.rs `DERIVED`, `derived_crypt`, `derived_rotate`;
  owfs-crypt `FsKeyring::derive`).
- **Meta (level 21):**
  - In an encrypting filesystem, a regular file created without keys is
    refused (EINVAL).
  - `FileWrite` of a file with keys, or of any file there, needs a log with
    keys.
  - A `crypt` below the level is refused (ENOTSUP).
- **flog:** epochs carry `key_gen`; data slots are XTS-sealed with family
  (log, `SEG_STRIPE|epoch`, seg), block = slot; `read_run` decrypts. A
  writer's next epoch picks up a rotated filesystem key (SetVolumeKeys adds
  a derived generation). The cleaner rekeys as it moves.
- **owfs-posix:** `FsModes` caches each filesystem's keys. Creates there
  carry derived keys, so striped files are ciphertext through the existing
  stripe path. The Packer keeps logs per (fs, encrypted). A client mounted
  before the raise re-reads the level on a refused create.
- **Tests:**
  - `posix::encrypted_filesystem_files_are_ciphertext`: the new packed and
    striped files' plaintext is on no chunk-server image; the old files'
    plaintext is, which shows the scan works. Old and new files read from
    another client. An old packed file rewritten goes to an encrypted log.
    After fs-key rotation the adopted log has gens [(1,"0/1"),(2,"0/2")],
    new epochs are on gen 2, and old data reads.
  - `flog::encrypted_log_rekeys_through_the_cleaner`.
  - owfs-meta `encrypting_filesystem_needs_keys_and_encrypted_logs`,
    `file_crypt_needs_its_level`.
- Replaces ae7fb3c's test (fake keys no longer work at 21). The fallback to
  stripes on a refused first flush stays.

## 2026-12-05 poll: hedged reads rerun on 2cac114

bench-poll 8 volumes (null_blk stores, writes before reads), hedging on /
off alternated twice on phase2 22bcffa: 4k randread qd64 289k / 284k on vs
298k / 276k off, qd16 equal. Hedging no longer costs anything at depth (it
was −21%, then −10%, then −5% across readpath's three fixes). Numbers in
benchmarks.md.

## 2026-12-05 poll: segment build offload in host mode

reduce's `OWFS_SEG_BUILD_OFFLOAD_KB=512` (15a5474) A/B in the per-core
`owfs-ublk host`, on / off twice: lone volume 1 MiB write qd16 ≈1.5 GiB/s
either way, 8 volumes 4k randwrite qd16 within noise. The host-mode 1 MiB
write loss isn't the segment build (chunk servers ~3.1 ms CPU per 1 MiB
write vs ~1.1 ms in owfs-ublk); benchmarks.md corrected, knob stays unset.

## 2026-12-05 poll: lat::timed doubled every future it wrapped

owfs-ublk spent ~10% of its CPU in memmove at qd16. `-Zprint-type-sizes`
(stable, `RUSTC_BOOTSTRAP=1`) traced it to `lat::timed`: as an `async fn`
it kept both its argument and the moved-to local, so each layer was twice
its inner future, and ublk's per-request future reached 45 KB (copied into
its box every request). `Timed<F>` is a hand-written future holding `f`
once, with the same semantics; 17 call sites unchanged. ublk `handle`
future 45,096 → 6,528 B; owfs-ublk CPU per I/O −4…−15% (benchmarks.md
"Request future size"). Tests: `lat` timed_adds_almost_nothing_and_passes_through,
ublk `spawned_request_future_is_small` caps the boxed future at 16 KB.
Announced to latency (lat.rs owner); `WireClient::guarded` has the same
doubling (perf's).
