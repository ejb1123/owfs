# Design: fault injection, Jepsen-style tests, power-loss tests

Owner: chaos. Status: in progress (branch `chaos`).

Goal: find the bugs that lose acknowledged data. Three tools, one checker.

## 1. Failpoints: `owfs-fault`

A tiny crate with no dependencies. Code under test marks points:

```rust
owfs_fault::point("raft.append.synced")?;            // sync code
owfs_fault::point_async("chunk.put.before").await?;  // async code
```

`point*` return `Result<(), owfs_fault::Fault>`; `Fault` converts into
`std::io::Error` (kind `Other`, message `failpoint <name>`), so a site in code
that already returns an io-ish error needs only `?` or one `map_err`.

**Zero cost by default.** Without the crate feature `enabled`, both functions
are `#[inline(always)]` and return `Ok(())`: nothing is compiled in.
`owfs-chaos` turns the feature on through its dev-dependency, so failpoints
exist only in test builds that include `owfs-chaos` (cargo feature
unification also turns them on for the rest of a `cargo test --workspace`
build, where nothing configures them; an unconfigured point is one relaxed
atomic load). Release binaries never have them.

**Per-node targeting without plumbing.** In-process test clusters run each
node (metadata server, chunk server) on its own tokio runtime whose threads
are named after the node (`meta1`, `cs3`, ...). A failpoint rule may carry a
thread-name prefix filter, so `chunk.put.before` can fire on `cs3` only. No
site needs to know which node it belongs to.

Actions: `Error` (return `Err`), `Delay(d)`, `Hang` (never returns, until the
rule is removed), `Panic`, `Call(f)` (runs `f`, then hangs: the harness uses
it as "crash this node here": `f` cuts the node's network at once and asks
the controller to shut down its runtime). Each rule has an optional count
(fire the first n hits, or skip n then fire) and probability (seeded RNG).
API:

```rust
owfs_fault::cfg("raft.append.synced", Rule::new(Action::Error).node("meta1").times(1));
owfs_fault::remove("raft.append.synced");
owfs_fault::clear();                      // all rules
owfs_fault::hits("raft.append.synced")    // how often it was reached
```

The registry is process-global, so tests that configure failpoints hold
`owfs_fault::serial()` (a global mutex guard) for their duration.

### Sites (one line each, in other owners' code, announced on the board)

| name | where | owner |
|---|---|---|
| `chunk.put.before`, `chunk.put.after` | `ChunkStore::put` (before the write; after it is durable, before the ack) | perf |
| `store.index.append` | v3 index log append | perf |
| `raft.propose.appended` | leader: entry in its journal and synced, before replication | metashard |
| `raft.append.synced` | follower: entries synced, before replying | metashard |
| `raft.apply.before`, `raft.apply.after` | state machine apply of a committed entry | metashard |
| `raft.compact` | journal compaction | metashard |
| `seg.write.before`, `seg.write.after` | segment shards written, before metadata learns of them | reduce / readpath |
| `seg.checkpoint.before`, `seg.checkpoint.after` | block-map checkpoint | reduce / readpath |
| `wal.append.after` | stripe-volume WAL record durable on its nodes, before the ack | stripes |
| `lease.renew` | `Session` lease renewal | (unowned: chaos) |

## 2. Network faults: proxies

Every node in a chaos cluster is reached only through `FaultProxy`, a TCP
forwarder (127.0.0.1:0 -> node) with a mode: `Up`, `Down` (refuse new
connections and reset open ones: a crashed or unreachable host), `Blackhole`
(accept and hold, forward nothing: a silent partition, the worst case for
timeouts), `Delay(d)` (each forwarded chunk waits `d`). The data protocol
(OWD1) and HTTP share a port, so one proxy covers both.

- Chunk servers are registered in metadata under their proxy URL, so the
  client, the metadata service and the manager all go through it.
- Raft: metadata server `i` gets peer list `peers_i[j] = proxy(i -> j)`: one
  proxy per directed link, so partitions can be asymmetric (`i` hears `j`
  but not the reverse). Clients get their own proxy per metadata server.
- `partition(groups)` sets each cross-group link to `Down`/`Blackhole`;
  `heal()` restores all.

No code outside `owfs-chaos` changes for network faults.

## 3. `owfs-chaos`: cluster, workload, nemesis, checker

`ChaosCluster` (in-process): 3 Raft metadata servers + N chunk servers on
image files (or given block devices), each on its own runtime; plus an
optional in-process `owfs-manager` running health/repair/scrub passes.
Operations: `kill_meta(i)`, `restart_meta(i)`, `kill_cs(i)`, `restart_cs(i)`
(reopens the same device: data on it survives, like a process crash),
`leader()`, `partition(..)`, `heal()`, link delays.

**Workload.** Volumes (both layouts) opened through
`owfs_volume::session::Session` (what NBD and ublk use). W workers per
volume; worker `w` owns blocks `b ≡ w (mod W)` and writes them one at a time,
so each block's versions are totally ordered without coordination. A block's
content is self-describing: `(volume, block, version, writer)` plus a CRC of
the whole 4 KiB, so torn or misplaced data is detected, not just stale data.
Mix: writes (some FUA), flushes, reads (own blocks and others'), occasional
zeroes. Writer "process" crash: the session is dropped without `close()` and
a new one takes over (after the lease TTL). Reader sessions on the same
volume read concurrently.

**History.** Every op logs invoke/complete with a timestamp and result
(`Ok`, `Fail` = definitely not done, `Info` = unknown: timeout, error after
sending). Kept in memory, dumped as JSON lines on failure for the report.

**Checker** (per block register, versions totally ordered):
- Integrity: every block read must carry a valid CRC and its own
  `(volume, block)`; version `0` means never written (all zero).
- No phantom: a read returns a version whose write was invoked before the
  read completed.
- Durability: the *floor* of a block is the highest version acknowledged
  before the invocation of a flush (or the FUA write itself) that succeeded.
  Every later read, by any session, after any fault, returns >= floor.
- Linearizable writer: a read through the writer session that holds the
  lease returns >= the last version acknowledged before the read began.
- Monotonic reads: per session, a block never goes backwards.
- Readers: a reader session opened after a flush completed sees >= floor;
  a long-lived reader may lag by at most its refresh interval (1 s + slack).
- Final: after the nemesis stops and the cluster heals, a fresh session reads
  every block and the volume's final state must satisfy all of the above.

**Nemesis.** A seeded schedule (`OWFS_SEED` reproduces a run) of: kill/restart
chunk servers (never more than parity at once unless the test expects
unavailability), kill the metadata leader, restart, partition the leader
away (both `Down` and `Blackhole`), delay links, crash the writer session,
failpoint crashes at the sites above. Each fault holds for a random interval,
then heals; the workload keeps running throughout. Unavailability is fine;
lost or corrupt acknowledged data is not.

## 4. Power loss: dm-log-writes on loop devices

`scripts/chaos/powerloss.sh` (run on the server through `remote.sh run`,
needs sudo): loop devices under `/var/lib/owfs-chaos/`, each behind a
`dm-log-writes` target with its own log device. Real binaries
(`owfs-meta` x3, `owfs-chunkserver` x6) run on the `/dev/mapper/` devices.
A load generator (`owfs-chaos-load`, a binary in `owfs-chaos`) writes with
flushes and, after each acknowledged flush `k`, inserts mark `ack-k` into
every log (`dmsetup message ... mark ack-k`) and records what flush `k`
covered.

Then for many cut points: `owfs-chaos replay` (our own replayer for the
documented dm-log-writes format; no xfstests dependency) rebuilds each device
from its log up to a cut: all of them at mark `ack-k`, then each device
independently some random number of entries further (power fails at one
instant, but devices are at different points of their queues). Optionally it
also drops random writes that came after the device's last FLUSH/FUA (what
an unsynced volatile cache loses). The cluster is started on the replayed
devices and every write covered by flushes `<= k` must read back.

`dm-flakey` (`drop_writes`, then reboot) covers the simpler "device silently
loses writes after time T" case for single chunk servers and must be caught
by checksums and repair, never served as good data.

Nothing here touches `/dev/nvme*`; everything lives on loop devices and is
torn down by the script (trap on exit).

## Reporting

Each bug: a board post routed to the owner with the seed/command that
reproduces it, and a regression test in `owfs-chaos/tests/` (`#[ignore]`d
until the owner's fix lands, then enabled).
