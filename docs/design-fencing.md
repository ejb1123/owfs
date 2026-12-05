# Design: fencing stale writers (lease generations)

Status: **implemented** (`LEVEL_FENCING` 13): metadata checks lease generations on every writer op; clients carry the fence.
Motivated by durability.md 2b.

## The bug

A volume has one writer, enforced only by a time-based lease (10 s TTL in
the metadata leader's memory; the writer acknowledges only while its own
clock says the lease is valid). Nothing that *applies* a writer's work
checks that it still holds the lease. Reproducer
(`owfs-chaos/tests/lease.rs::stripes_stale_commit_after_takeover`):

1. Writer A writes block 0 (version 2) and starts its write-back: the new
   stripe version's shards are on the chunk servers, the `CommitStripes`
   request is about to be sent.
2. A freezes (SIGSTOP, a VM pause, a long GC or swap storm) for longer than
   the TTL.
3. B acquires the lease, replays A's log, writes version 3, flushes (it is
   acknowledged), closes.
4. A resumes and sends its `CommitStripes`. Metadata applies it: the stripe
   now points at A's version, and B's acknowledged write is gone.

Clock checks on A can't close this. A checked its lease before sending, then
stopped for an unbounded time between the check and the send. Only the
receiver can refuse a stale request.

## Proposal

**A lease generation per inode, in the replicated state.**

- `Inode.lease_gen: u64` (serde default 0).
- New op `Op::LeaseFence { ino }`: `lease_gen += 1`. The leader proposes it
  when it grants the lease to a *different* holder than the last one it
  granted (a takeover), and replies to the acquire only after it is
  committed. `LeaseResp.gen` (serde default) carries the value. Renewals
  and re-grants to the same holder don't touch Raft, so the steady state
  costs nothing. A new leader doesn't know the last holder, so its first
  grant per inode always fences (one Raft write per volume per election).
- Per inode (metashard's op classes): `LeaseFence` is a per-inode op.

**Writers carry the generation; metadata refuses older ones.** Add
`fence: Option<u64>` (serde default) to the requests a writer sends on the
volume's behalf: `CommitReq`, `WalStartReq`, `EpochStartReq`,
`CheckpointReq`, `SegSnapshotReq` (and the ops built from them). In
`Fs::check`: `Some(g) if g != inode.lease_gen => Err(FsError::Stale)`.
`None` (old clients, owfsctl, the manager) stays accepted. The manager's
repair ops (`UpdatePlacement`, `UpdateEpochPlacement`) are already
conditional on the current state and need no fence.

**Client.** `WriteLease` keeps the generation it was granted.
`StripeCache` / `SegVolume` get it in `reload(as_writer)` (`set_fence(gen)`)
and put it in every request above. On `ESTALE` from a fenced op, the
session drops its lease (`set_holding(false)`): unacknowledged work is
discarded; acknowledged work is in the log, which the new holder replayed.

**Level.** `LEVEL_FENCING` (placeholder, LEVELS.md): `LeaseFence` and the
new fields' meaning. Below it, leaders don't propose `LeaseFence` and
clients send no fence (today's behaviour).

**Chunk servers: no check needed.** A stale writer's data puts can't
overwrite live data. Stripe shards go to new, never-reused
`(inode, stripe, version)` chunk ids (a fenced commit then never references
them; scrub collects them as orphans). WAL records go to the stale writer's
own WAL epoch, which the takeover retired. Segments go to the stale
writer's epoch, which the takeover sealed. If a future write path rewrites
a chunk id in place, it needs a chunk-server-side check (the generation in
the put header); none does today.

## Tests

`lease::stripes_stale_commit_after_takeover` (enabled once this lands),
`lease::segments_stale_checkpoint_after_takeover`, plus a variant where A
freezes before `WalStart` and before `EpochStart`; the Jepsen runs' writer
crash and pause faults.
