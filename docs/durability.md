# Durability assumptions

When owfs says a write is done, what has to be true for it to stay done?
Each assumption below has a test in `crates/owfs-chaos/tests/` that attacks
it directly, and a status: **holds** (test passes), **violated** (test
fails; owner and reproducer named), **fixed** (was violated; fix landed),
or **untested** (no test yet).

Run them on the dev server: `scripts/remote.sh test -p owfs-chaos`
(failpoints are compiled in only for these tests; see design-chaos.md).

## 1. The k+1 acknowledgement

| Assumption | Test | Status |
|---|---|---|
| 1a. A segment acknowledged at k+1 of k+m shards, then m more nodes lost before repair (including the node that never got its shard): reads fail, never return wrong or zeroed data; with the nodes back the data reads correctly | `kplus1::segments_ack_at_k_plus_1_then_lose_m` | **fixed** (readpath f193d9e, on phase2 9d4cd6b; test enabled 2026-12-04); was **violated**: a fresh reader gets **zeros** for the acknowledged block instead of an error. Replay (`replay_forward`) treats a segment of an unsealed epoch that it can't fetch from k shards as the end of the log, whether the shards are absent or their nodes just unreachable. The module docs still say a write returns once all k+m shards are durable; it returns at k+1 now. → readpath (replay), cc reduce |
| The k+1 ack doesn't wait for the slowest shard: `put_segment` joins *all* k+m puts, so every segment waits for the slowest node (up to the 10 s request timeout) | | open question → reduce/readpath (seglog write side): acknowledge at k+1 and let the rest finish in the background? |
| 1b. Ack at k+1, the writer crashes, one more node is lost: k shards are left and the acknowledged write reads back | `kplus1::segments_ack_at_k_plus_1_kill_writer_lose_one` | holds |
| 1c. Same, but two shard holders down while a new writer takes over (a spare node lets it open an epoch): the takeover must not seal the old epoch before the acknowledged segment | `kplus1::segments_takeover_with_unreadable_acked_segment` | **fixed** (readpath f193d9e; test enabled); was **violated, permanent loss**: the new writer replays up to the unreadable segment, seals the old epoch there and writes on; once the nodes return, the acknowledged write reads back as the older version for good. Same cause as 1a. → readpath |
| 1d. A segment acknowledged at k+1 (one node briefly down) gets its missing shard back once the node returns and the manager runs; m more losses after that lose nothing | `repair::segments_degraded_ack_is_repaired_after_the_node_returns`; `eject` step 2 | **fixed** (resil e73d843/756d450: repair fills holes, also in an idle newest epoch under the write lease; on phase2 7fa7f2a; tests enabled 2026-12-04, eject segments 4/4). Was **violated, permanent loss**: health/repair/scrub passes rebuild nothing (all report 0). `repair_segment_volumes` only rebuilds epochs with a shard on an *Out* node; a node that came back *Up* never gets the shard it missed. Worse, the writer keeps avoiding that node and opens its next epoch degraded ("opening a degraded segment epoch up=5 width=6"), so later segments and the close's map checkpoint are one shard short from the start. Losing m = 2 nodes afterwards: "map checkpoint segment 2/2 unreadable", and the volume won't open. Also the cause of main's D1 eject failure "epoch 30 segment 256 unreadable". → resil (repair), cc readpath/perf (seglog writer) |
| Stripe volumes: a synced write acknowledged with 2 of 3 WAL copies, writer crashes before write-back, one of the 2 copies lost: unavailable or correct, never the old data served as current; with the copy back, the write is recovered | `kplus1::stripes_wal_ack_at_2_of_3_then_lose_one` | holds |

## 2. Time-based write leases

The lease (10 s TTL, held in the metadata leader's memory) is the only thing
that stops two writers. A writer acknowledges only while its own clock says
the lease is valid, with a 1 s margin. Since `LEVEL_FENCING`, metadata also
refuses commits, WAL starts, epochs, checkpoints and snapshots carrying an
older lease generation (design-fencing.md); chunk servers need no check.

| Assumption | Test | Status |
|---|---|---|
| 2b. A writer frozen (SIGSTOP, frozen VM) right before its stripe write-back commit, resumed after another writer took over and flushed: the old commit must not replace the new writer's data | `lease::stripes_stale_commit_after_takeover` | **fixed**: was violated (the stale `CommitStripes` was applied; the new writer's flushed block read back as the old one). Lease fencing ([design-fencing.md](design-fencing.md), `LEVEL_FENCING`): metashard's `Inode.lease_gen` + ESTALE check, chaos's client side (stripe commits and WAL starts, segment epochs/checkpoints/snapshots carry the generation; ESTALE drops the lease) |
| Same for a segment volume's map checkpoint | `lease::segments_stale_checkpoint_after_takeover` | holds (the takeover seals the old epoch; the stale checkpoint is refused) |
| 2c. A writer frozen right before a lease renewal: after takeover, its renewal is refused, it acknowledges nothing, and its buffered writes never land | `lease::renewal_after_takeover_is_refused` | **fixed** (chaos): the flush was correctly refused, but `Session::close()` then wrote the stale cache back over the new writer's FUA-acknowledged data. `close()` now writes back only under a valid (or freshly renewed) lease |
| 2d. A metadata leader change mid-renewal (the writer's renewal held at the client while the leader is killed, so it lands in the new leader's grace): the writer keeps its lease, a second writer gets it only by handover, and no older write lands over a newer acknowledged one | `lease::leader_change_mid_renewal_keeps_one_writer`; under load: `scripts/chaos/loop-test.sh lease leader_change_mid_renewal_keeps_one_writer 20 0-3 4` | **holds** (both layouts). Safety held throughout; liveness was **violated** under CPU load (3/20): a writer that asked for the lease was locked out for the whole 30 s acquire wait, because the holder handed over and its next queued write re-acquired the free lease before the asker's next poll. **Fixed** by metashard cbf7ada: a lease released on request is held for the client that asked. 0/20 under load on metashard cd2ab9b |
| 2e. A writer whose renewals stop and whose data path is slow: a FUA write that completes after its lease expired on the leader (where another writer took over) is not acknowledged. This ack-time check is what a client clock running slow defeats: client and leader clock *rates* may differ by less than the 1 s margin over the 10 s TTL (10%); beyond that is out of spec (monotonic clocks drift by ppm) | `lease::slow_write_past_lease_expiry_is_not_acknowledged` | **fixed** (chaos): was **violated** for segment volumes, acknowledged 12.7 s after expiry. The held renewal reached metadata after the new writer had closed; metadata re-granted the lease to the old writer with a new generation (a `LeaseFence`), and `WriteLease::renew` ignored the generation, so the old writer carried on under its pre-takeover view (its epoch already sealed by the takeover) and acknowledged into it. A renewal that comes back with a different generation now drops the lease (released, `ESTALE`); the next write takes it over properly, replaying first |

## 3. Drive flush and power loss

| Assumption | Test | Status |
|---|---|---|
| 3a. Chunk store (v3 index, chunk data), Raft journal, segment data and WAL records survive power loss at any point after their ack, on drives that drop unflushed writes | `sudo scripts/chaos/powerloss.sh <stripes\|segments> <secs> <cuts> <seed>` (3 metadata + 6 chunk servers on dm-log-writes; each cut: every device replayed to a random point between two acknowledged flushes, half the cuts also drop writes a volatile cache could lose; the cluster is reopened and every block checked). `CONTROL=1` is the negative control (must fail) | **holds**: 2026-12-03, 20 cuts each for stripes (493 flushes) and segments (1203 flushes), seed 7: nothing acknowledged lost; control reports the planted loss. Replayer validated against the kernel (`scripts/chaos/replay-selftest.sh`) |
| 3b. A drive that starts failing is ejected and drained under load (fsck's D1 policy), while another chunk server dies mid-drain and the writer crashes; after removal, losing the ejected node and two more loses nothing acknowledged | `eject::{stripes,segments}_eject_failing_drive_under_load` (drive faults as reported health: I/O error counters; data-path faults wait for perf's `chunk.io.*` failpoints) | **holds**: 2026-12-04, both layouts; with 1d and 4b fixed, also the m = 2 losses after repair |

## 4. Write patience

| Assumption | Test | Status |
|---|---|---|
| 4a. A chunk server that accepts connections but never answers (SIGSTOPped or hung process; the kernel still completes TCP handshakes) costs at most the request timeout, then writes route around it | `wire::silent_server_fails_requests_in_time`, `kplus1` (blackholed nodes) | **fixed** (perf a94d63a: the handshake runs inside the 2 s connect timeout, plus a per-node circuit breaker); verified 2026-12-04: a request to a silent server fails in 2 s, kplus1 passes with Blackhole. Was **violated**: `owfs-wire` `Conn::connect` runs only the TCP connect (and TLS) under its 2 s timeout; the OWD1 handshake reads wait forever, holding the client's per-node dial lock, so every later request to that node waits too. A segment write needing k+1 of k+m shards never acknowledges. → perf |
| 4b. The per-node circuit breaker never keeps a node out once it answers again | `wire::breaker_recovers_after_a_dropped_probe` (owfs-chaos), `breaker_recovers_after_a_dropped_probe` (owfs-wire unit) | **holds** (perf): the half-open probe's admission is an RAII guard; a probe dropped mid-flight (caller timeout, hedged read, `select!`) frees the probe slot, so the next request after the back-off probes again and closes the breaker once the node answers. Was violated before: `probing` was cleared only after the request completed. |
| Nodes down just under / just over the write patience; slow-but-up nodes (delayed acks); flapping nodes | | untested |

## 5. Unflushed guest writes

| Assumption | Test | Status |
|---|---|---|
| On a client crash only unflushed writes may be lost; nothing flushed; no acknowledged 4 KiB block torn into old and new | Jepsen harness (writer crash nemesis), `tests/jepsen.rs` | **holds**: 2026-12-04, chaos + readpath 4d8b592, seeds 1–4 × stripes/segments and two_servers_and_witness × both layouts, no violations |
| 5b. A passive reader that can't refresh serves its old view at most READER_STALE_MAX (5 s) past its last successful refresh, then EIO | Jepsen reader staleness rule (lag ≤ 6.5 s); readpath's `reader_staleness.rs` | **fixed** (readpath 8d3c14a / 7b39071, on phase2 9d4cd6b): without it, readers cut from the metadata leader served a view tens of seconds old (stripes seed 3, 2026-12-03) |

## 6. Others

| Assumption | Test | Status |
|---|---|---|
| A Raft leader isolated from its peers stops serving reads and granting leases within its lease window | | untested |
| No two metadata leaders accept writes for the same term | | untested |
| Manager repair racing a writer mid-epoch (`UpdateEpochPlacement`) | | untested |
| The cleaner never frees an epoch a reader still uses (grace period) | | untested |
| Snapshot and clone pins hold against the cleaner | | untested |
| Rolling restart of metadata servers during a map checkpoint | | untested |
| 6a. A metadata commit that is applied but whose reply is lost (leader crash after apply, half partition, timeout): the client can't tell it from a refusal; whatever it does next must not destroy what metadata now points at | `commit::stripes_commit_applied_but_reply_lost` | **fixed** (stripes f6e5070, on phase2 3675b67; test enabled 2026-12-04, 3/3 green). Was **violated, permanent loss** (stripes): `cache.rs` `commit_oldest` deletes every stripe version of the batch on *any* commit error. The commit was applied, so the inode now points at those (deleted) versions, and its `wal` mark already released the log copy: the FUA-acknowledged block becomes unreadable. A deletion is only an optimization (scrub collects orphans); on an ambiguous error (timeout, transport) the client must keep the versions, or first re-read the inode to learn whether the commit applied. → stripes |
| 7a. Media lies (WEKA's W1): a chunk server returning an older version of a chunk, or another chunk's data, with valid CRCs, is detected, not served; up to m lying nodes decode around, past m unavailable, never wrong | `media::{segments_one_lying_node,stripes_lying_reads}_are_detected` (failpoints `chunk.read.misdirect`, `chunk.read.stale`, `chunk.io.error` in the chunk store) | segments **hold** (summary tags: 1 and 2 liars decode around, 3 = unavailable). Stripes **violated**: one misdirecting node and 4 KiB-range reads return another stripe's blocks. `StripeCache::load_part` and `read_range_degraded` use range reads checked only against the CRCs the lying drive stores with them; only whole-stripe reads check `StripeLoc::crcs`. → stripes |
| 7c. Segments with two lying nodes (≤ m): every block still reads correctly | `media::segments_two_lying_nodes_are_detected` (`scripts/chaos/loop-test.sh media segments_two_lying_nodes_are_detected 15 0-3 4`) | **violated, intermittent** (~1 in 10–15 under CPU load; once unloaded): "block N fails its integrity tag and no k shards rebuild it (data lost)" although 4 honest shards exist. `rebuild_block` only tries leaving out the slot's data shard (plus one other); when the first read came degraded through a liar other than the data shard, every combination tried still includes a liar. One lying node holds (`segments_one_lying_node_is_detected`, 10/10 under load). → readpath |
| 7b. A drive that acknowledges writes it never made: reads decode around the hole, and after the manager runs, m more losses lose nothing | `media::{segments,stripes}_lost_writes_are_repaired` (`chunk.write.lost`) | **holds** (segments: repair fills 14 holes; stripes: scrub finds 12 missing shards, repair rebuilds them) |
