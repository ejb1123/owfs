//! Drain: move everything off nodes marked draining while they are still
//! readable, so protection never drops (`owfsctl node drain`). Design:
//! docs/design-drain-fsck.md.
//!
//! - Stripe shards: copy to a target, conditional `UpdatePlacement`, delete
//!   the source. A shard that can't be read from the draining node is
//!   handed to repair (rebuilt from parity onto a node that isn't draining).
//! - Sealed segment epochs: copy every segment of the shard, conditional
//!   `UpdateEpochPlacement`, delete the sources.
//! - A volume's newest segment epoch, or its write-ahead log: a writer may
//!   be appending, so the move happens under the volume's write lease. If a
//!   client holds it, asking makes it write back and hand over (as for live
//!   migration); the drain waits for the handover (bounded), else retries
//!   on a later pass.

use crate::{Manager, ShardKey};
use owfs_client::ClientError;
use owfs_core::{ChunkId, StripeId};
use owfs_meta::fs::{FsError, NodeState, StripeLoc, NO_NODE, SEG_STRIPE, WAL_STRIPE};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// Lease holder name the drain uses for volumes it must quiesce.
pub const DRAIN_HOLDER: &str = "owfs-manager-drain";

/// Renew a held lease this often while copying (TTL is 10 s).
const RENEW_EVERY: Duration = Duration::from_secs(3);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DrainReport {
    /// Draining nodes that are Up (Down ones wait; Out ones are repaired).
    pub nodes: usize,
    pub stripe_shards_moved: usize,
    pub epoch_shards_moved: usize,
    pub wals_moved: usize,
    /// Shards unreadable on the draining node, left to repair.
    pub to_repair: usize,
    /// Volumes whose writer was asked to hand over its lease.
    pub waiting_for_lease: usize,
    /// Moves that found no target or failed; retried next pass.
    pub stuck: usize,
    /// References metadata still has on draining nodes after this pass.
    pub remaining: u64,
}

impl DrainReport {
    pub fn moved(&self) -> usize {
        self.stripe_shards_moved + self.epoch_shards_moved + self.wals_moved
    }
}

/// A write lease the drain holds on one volume, renewed while copying.
struct Lease<'a> {
    m: &'a Manager,
    ino: u64,
    renewed: Instant,
}

impl Lease<'_> {
    async fn keep(&mut self) -> Result<(), ClientError> {
        if self.renewed.elapsed() >= RENEW_EVERY {
            self.m.meta.lease_acquire(self.ino, DRAIN_HOLDER, true).await?;
            self.renewed = Instant::now();
        }
        Ok(())
    }

    async fn release(self) {
        if let Err(e) = self.m.meta.lease_release(self.ino, DRAIN_HOLDER).await {
            tracing::warn!(ino = self.ino, error = %e, "drain: lease release failed (it expires on its own)");
        }
    }
}

impl Manager {
    /// Move shards off every draining node that is Up, at most
    /// `max_moves` per pass (so health checks keep their pace). Safe to run
    /// repeatedly; every move is conditional on metadata not having changed.
    pub async fn drain_pass(&mut self) -> Result<DrainReport, ClientError> {
        let cfg = self.refresh().await?;
        let draining: Vec<u32> = cfg.nodes.iter().filter(|n| n.draining && n.state == NodeState::Up).map(|n| n.id).collect();
        let mut report = DrainReport { nodes: draining.len(), ..Default::default() };
        self.drain_full.lock().unwrap().clear();
        if cfg.nodes.iter().all(|n| !n.draining) {
            return Ok(report);
        }
        let state: HashMap<u32, NodeState> = cfg.nodes.iter().map(|n| (n.id, n.state)).collect();
        let dset: HashSet<u32> = draining.iter().copied().collect();
        let budget = self.cfg.max_moves.max(1);

        // 1. Stripe shards.
        for (ino, stripe, mut loc) in self.meta.all_stripes().await? {
            if report.moved() >= budget {
                break;
            }
            for i in 0..loc.nodes.len() {
                if !dset.contains(&loc.nodes[i]) {
                    continue;
                }
                self.drain_stripe_shard(ino, stripe, &mut loc, i, &state, &mut report).await?;
            }
        }

        // 2. Segment epochs and write-ahead logs. Volumes needing the lease
        //    (newest epoch, or WAL, on a draining node) are collected first.
        let mut quiesce: Vec<u64> = Vec::new();
        for (ino, seg) in self.meta.seglogs().await? {
            let newest = seg.epochs.last().map(|e| e.0);
            for (epoch, nodes) in &seg.epochs {
                let Some(i) = nodes.iter().position(|n| dset.contains(n)) else { continue };
                if report.moved() >= budget {
                    break;
                }
                if Some(*epoch) == newest {
                    quiesce.push(ino);
                    continue;
                }
                let mut nodes = nodes.clone();
                // Every shard of this epoch on a draining node.
                let mut i = Some(i);
                while let Some(pos) = i {
                    let last = epoch_last(&seg, *epoch);
                    if !self.drain_epoch_shard(ino, *epoch, last, &mut nodes, pos, &state, None, &mut report).await? {
                        break;
                    }
                    i = nodes.iter().position(|n| dset.contains(n));
                }
            }
        }
        for (ino, w) in self.meta.wals().await? {
            if w.nodes.iter().any(|n| dset.contains(n)) {
                quiesce.push(ino);
            }
        }
        quiesce.sort_unstable();
        quiesce.dedup();
        for ino in quiesce {
            if report.moved() >= budget {
                break;
            }
            self.drain_under_lease(ino, &dset, &state, &mut report).await?;
        }

        report.remaining = self
            .meta
            .node_refs()
            .await?
            .into_iter()
            .filter(|(id, _)| cfg.nodes.iter().any(|n| n.id == *id && n.draining))
            .map(|(_, r)| r.total())
            .sum();
        if report.moved() > 0 || report.stuck > 0 || report.to_repair > 0 {
            tracing::info!(?report, "drain");
        }
        Ok(report)
    }

    /// Best target for a shard of a placement group keyed `sid`: Up, not
    /// draining, not already in `nodes`, in the failure domain holding the
    /// fewest of the group's other shards (rendezvous order breaks ties).
    fn drain_target(&self, sid: StripeId, nodes: &[u32], i: usize, state: &HashMap<u32, NodeState>) -> Option<u32> {
        let others = self.domain_counts(nodes.iter().enumerate().filter(|&(j, _)| j != i).map(|(_, &n)| n));
        self.data
            .candidates(sid)
            .into_iter()
            .filter(|n| state.get(n) == Some(&NodeState::Up) && !nodes.contains(n) && !self.drain_full.lock().unwrap().contains(n))
            .enumerate()
            .min_by_key(|&(pos, n)| (others.get(&self.data.domain_key(n)).copied().unwrap_or(0), pos))
            .map(|(_, n)| n)
    }

    async fn drain_stripe_shard(
        &mut self,
        ino: u64,
        stripe: u64,
        loc: &mut StripeLoc,
        i: usize,
        state: &HashMap<u32, NodeState>,
        report: &mut DrainReport,
    ) -> Result<(), ClientError> {
        let sid = StripeId { inode: ino, stripe };
        let src = loc.nodes[i];
        let c = ChunkId { stripe: sid, version: loc.version, index: i as u8 };
        let Some(bytes) = self.data.get_shard(src, &c).await else {
            // Missing or corrupt on the draining node: repair rebuilds it
            // from parity (never onto a draining node).
            let key: ShardKey = (ino, stripe, loc.version, i as u8);
            if self.missing.insert(key) {
                report.to_repair += 1;
            }
            return Ok(());
        };
        let Some(dst) = self.drain_target(sid, &loc.nodes, i, state) else {
            report.stuck += 1;
            return Ok(());
        };
        let r = self.data.put_shard_status(dst, &c, bytes).await;
        if !matches!(r, Ok(owfs_wire::Status::Ok)) {
            if matches!(r, Ok(owfs_wire::Status::NoSpace)) {
                self.drain_full.lock().unwrap().insert(dst); // retried elsewhere next pass
            }
            report.stuck += 1;
            return Ok(());
        }
        let mut nodes = loc.nodes.clone();
        nodes[i] = dst;
        match self.meta.update_placement(owfs_meta::PlacementReq { ino, stripe, version: loc.version, nodes: nodes.clone() }).await {
            Ok(_) => {
                self.data.delete_shard(src, &c).await;
                loc.nodes = nodes;
                report.stripe_shards_moved += 1;
            }
            Err(ClientError::Fs(FsError::Stale)) => self.data.delete_shard(dst, &c).await, // rewritten meanwhile
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// Copy shard `i` of a segment epoch to a target, then switch the
    /// placement (conditional) and delete the sources. Copies segments 1..
    /// until the source has no more (a writer abandons an epoch at its first
    /// failed shard write, so a source's segments have no gaps but the tail).
    /// Returns whether the shard moved.
    #[allow(clippy::too_many_arguments)]
    async fn drain_epoch_shard(
        &self,
        ino: u64,
        epoch: u64,
        last: u64,
        nodes: &mut Vec<u32>,
        i: usize,
        state: &HashMap<u32, NodeState>,
        mut lease: Option<&mut Lease<'_>>,
        report: &mut DrainReport,
    ) -> Result<bool, ClientError> {
        let sid = StripeId { inode: ino, stripe: SEG_STRIPE | epoch };
        loop {
            let Some(dst) = self.drain_target(sid, nodes, i, state) else {
                report.stuck += 1;
                return Ok(false);
            };
            match self.copy_epoch_shard(ino, epoch, last, nodes, i, dst, lease.as_deref_mut(), report).await? {
                Copy::Full => {
                    // Try the next-best target; this one is out for the pass.
                    self.drain_full.lock().unwrap().insert(dst);
                }
                Copy::Done(moved) => return Ok(moved),
            }
        }
    }

    /// One attempt at moving shard `i` of an epoch to `dst`.
    #[allow(clippy::too_many_arguments)]
    async fn copy_epoch_shard(
        &self,
        ino: u64,
        epoch: u64,
        last: u64,
        nodes: &mut Vec<u32>,
        i: usize,
        dst: u32,
        mut lease: Option<&mut Lease<'_>>,
        report: &mut DrainReport,
    ) -> Result<Copy, ClientError> {
        let sid = StripeId { inode: ino, stripe: SEG_STRIPE | epoch };
        let src = nodes[i];
        let chunk = |seg: u64| ChunkId { stripe: sid, version: seg, index: i as u8 };
        // Every segment the epoch can have, not "until a read fails": a
        // failed read is not the end of the epoch. A segment the source
        // doesn't have (degraded write), or can't read (corrupt, I/O error:
        // a failing drive), stays a gap on the target, exactly as it was;
        // repair rebuilds it. Anything else (timeout, breaker open, refused,
        // a put that fails) aborts the move: nothing is committed, the
        // copies are deleted, and the next pass tries again. A partial copy
        // must never become the placement.
        let mut copied: Vec<u64> = Vec::new();
        let mut gaps = 0u64;
        let mut failure: Option<String> = None;
        let mut full = false;
        for seg in 1..=last {
            if let Some(l) = lease.as_deref_mut() {
                l.keep().await?;
            }
            let bytes = match self.data.get_raw_status(src, &chunk(seg)).await {
                Ok(Ok(b)) => b,
                Ok(Err(owfs_wire::Status::NotFound | owfs_wire::Status::Corrupt | owfs_wire::Status::Io)) => {
                    gaps += 1;
                    continue;
                }
                Ok(Err(st)) => {
                    failure = Some(format!("reading segment {seg} from node {src}: {st:?}"));
                    break;
                }
                Err(e) => {
                    failure = Some(format!("reading segment {seg} from node {src}: {e}"));
                    break;
                }
            };
            match self.data.put_shard_status(dst, &chunk(seg), bytes).await {
                Ok(owfs_wire::Status::Ok) => copied.push(seg),
                Ok(owfs_wire::Status::NoSpace) => {
                    full = true;
                    failure = Some(format!("node {dst} is full (segment {seg})"));
                    break;
                }
                r => {
                    failure = Some(format!("writing segment {seg} to node {dst}: {r:?}"));
                    break;
                }
            }
        }
        if let Some(why) = failure {
            for seg in &copied {
                self.data.delete_shard(dst, &chunk(*seg)).await;
            }
            if full {
                tracing::info!(ino, epoch, shard = i, from = src, to = dst, %why, "drain: target full, trying another");
                return Ok(Copy::Full);
            }
            tracing::warn!(ino, epoch, shard = i, from = src, to = dst, %why, "drain: epoch shard move aborted, retrying next pass");
            report.stuck += 1;
            return Ok(Copy::Done(false));
        }
        let mut next = nodes.clone();
        next[i] = dst;
        match self.meta.update_epoch_placement(ino, epoch, nodes.clone(), next.clone()).await {
            Ok(()) => {
                for seg in &copied {
                    self.data.delete_shard(src, &chunk(*seg)).await;
                }
                tracing::info!(ino, epoch, shard = i, from = src, to = dst, segments = copied.len(), gaps, "drained segment epoch shard");
                *nodes = next;
                report.epoch_shards_moved += 1;
                Ok(Copy::Done(true))
            }
            Err(ClientError::Fs(FsError::Stale)) => {
                for seg in &copied {
                    self.data.delete_shard(dst, &chunk(*seg)).await;
                }
                Ok(Copy::Done(false))
            }
            Err(e) => Err(e),
        }
    }

    /// Under the volume's write lease: move its newest segment epoch's and
    /// its write-ahead log's replicas off draining nodes.
    async fn drain_under_lease(
        &self,
        ino: u64,
        dset: &HashSet<u32>,
        state: &HashMap<u32, NodeState>,
        report: &mut DrainReport,
    ) -> Result<(), ClientError> {
        // Busy: held by a writer (now asked to hand over), or the metadata
        // leader is in its post-election grace period. A writer lets go at
        // its next renewal (every LEASE_TTL / 3) and metadata then holds the
        // lease for us for HANDOVER_HOLD: wait for that rather than leaving
        // until the next pass, or the hold lapses unclaimed and the writer
        // stalls for nothing, again every pass (resil found the same in
        // repair, 0f73082).
        let deadline = Instant::now() + owfs_meta::LEASE_TTL / 3 + owfs_meta::HANDOVER_HOLD;
        loop {
            match self.meta.lease_acquire(ino, DRAIN_HOLDER, false).await {
                Ok(_) => break,
                Err(ClientError::Fs(FsError::Busy)) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(ClientError::Fs(FsError::Busy)) => {
                    report.waiting_for_lease += 1;
                    return Ok(());
                }
                Err(ClientError::Fs(FsError::NotFound)) => return Ok(()), // deleted meanwhile
                Err(e) => return Err(e),
            }
        }
        let mut lease = Lease { m: self, ino, renewed: Instant::now() };
        let result = self.drain_quiesced(ino, dset, state, &mut lease, report).await;
        lease.release().await;
        result
    }

    async fn drain_quiesced(
        &self,
        ino: u64,
        dset: &HashSet<u32>,
        state: &HashMap<u32, NodeState>,
        lease: &mut Lease<'_>,
        report: &mut DrainReport,
    ) -> Result<(), ClientError> {
        // Fresh state: nobody can append now.
        let inode = match self.meta.inode(ino).await {
            Ok(i) => i,
            Err(ClientError::Fs(FsError::NotFound)) => return Ok(()),
            Err(e) => return Err(e),
        };
        if let Some(seg) = &inode.seg {
            if let Some((epoch, nodes)) = seg.epochs.last() {
                let mut nodes = nodes.clone();
                while let Some(i) = nodes.iter().position(|n| dset.contains(n)) {
                    let last = epoch_last(seg, *epoch);
                    if !self.drain_epoch_shard(ino, *epoch, last, &mut nodes, i, state, Some(&mut *lease), report).await? {
                        break;
                    }
                }
            }
        }
        if let Some(w) = &inode.wal {
            self.drain_wal(ino, w, dset, state, lease, report).await?;
        }
        Ok(())
    }

    /// Replace every draining replica of a volume's write-ahead log with a
    /// new node holding every record above `applied` (copied from whichever
    /// replica has it, so the new replica set is at least as complete).
    async fn drain_wal(
        &self,
        ino: u64,
        w: &owfs_meta::fs::Wal,
        dset: &HashSet<u32>,
        state: &HashMap<u32, NodeState>,
        lease: &mut Lease<'_>,
        report: &mut DrainReport,
    ) -> Result<(), ClientError> {
        let sid = StripeId { inode: ino, stripe: WAL_STRIPE | w.epoch };
        let mut nodes = w.nodes.clone();
        let mut moved: Vec<(u32, u32)> = Vec::new(); // (from, to)
        for i in 0..nodes.len() {
            if !dset.contains(&nodes[i]) {
                continue;
            }
            let Some(dst) = self.drain_target(StripeId { inode: ino, stripe: WAL_STRIPE }, &nodes, i, state) else {
                report.stuck += 1;
                return Ok(());
            };
            moved.push((nodes[i], dst));
            nodes[i] = dst;
        }
        if moved.is_empty() {
            return Ok(());
        }
        // Records live after `applied`; replay stops at the first one no
        // replica has, so copy until then. Each replica stores record `seq`
        // under its own index.
        let old = w.nodes.clone();
        let mut copied: Vec<(u32, ChunkId)> = Vec::new();
        let mut seq = w.applied + 1;
        'records: loop {
            lease.keep().await?;
            // The log ends only where every replica answers "not found". If
            // none has the record but one couldn't be asked (timeout, breaker
            // open, down), the end is unknown: abort rather than commit a
            // shortened log.
            let mut found = None;
            let mut unsure = None;
            for (idx, &n) in old.iter().enumerate() {
                if n == NO_NODE {
                    continue;
                }
                let c = ChunkId { stripe: sid, version: seq, index: idx as u8 };
                match self.data.get_raw_status(n, &c).await {
                    Ok(Ok(b)) => {
                        found = Some(b);
                        break;
                    }
                    Ok(Err(owfs_wire::Status::NotFound)) => {}
                    Ok(Err(st)) => unsure = Some(format!("record {seq} on node {n}: {st:?}")),
                    Err(e) => unsure = Some(format!("record {seq} on node {n}: {e}")),
                }
            }
            let Some(bytes) = found else {
                if let Some(why) = unsure {
                    for (n, c) in &copied {
                        self.data.delete_shard(*n, c).await;
                    }
                    tracing::warn!(ino, epoch = w.epoch, %why, "drain: write-ahead log move aborted, retrying next pass");
                    report.stuck += 1;
                    return Ok(());
                }
                break 'records;
            };
            for &(from, to) in &moved {
                let idx = old.iter().position(|&n| n == from).unwrap();
                let c = ChunkId { stripe: sid, version: seq, index: idx as u8 };
                let r = self.data.put_shard_status(to, &c, bytes.clone()).await;
                if !matches!(r, Ok(owfs_wire::Status::Ok)) {
                    for (n, c) in &copied {
                        self.data.delete_shard(*n, c).await;
                    }
                    tracing::warn!(ino, epoch = w.epoch, seq, to, result = ?r, "drain: write-ahead log move aborted, retrying next pass");
                    report.stuck += 1;
                    return Ok(());
                }
                copied.push((to, c));
            }
            seq += 1;
        }
        match self.meta.update_wal_placement(ino, w.epoch, old.clone(), nodes).await {
            Ok(_) => {
                for &(from, _) in &moved {
                    let idx = old.iter().position(|&n| n == from).unwrap();
                    for s in w.applied + 1..seq {
                        self.data.delete_shard(from, &ChunkId { stripe: sid, version: s, index: idx as u8 }).await;
                    }
                }
                tracing::info!(ino, epoch = w.epoch, records = seq - w.applied - 1, ?moved, "drained write-ahead log");
                report.wals_moved += 1;
            }
            Err(ClientError::Fs(FsError::Stale)) => {
                for (n, c) in &copied {
                    self.data.delete_shard(*n, c).await;
                }
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }
}

/// The last segment an epoch can hold: recorded for sealed epochs, else the
/// epoch's capacity (an open epoch's missing segments are just not found).
fn epoch_last(seg: &owfs_meta::fs::SegLog, epoch: u64) -> u64 {
    seg.sealed.iter().find(|(e, _)| *e == epoch).map_or(owfs_client::seglog::SEGS_PER_EPOCH, |(_, last)| *last)
}

/// Outcome of one epoch-shard copy attempt.
enum Copy {
    /// The target ran out of space: try another.
    Full,
    /// Moved (true) or not this pass (false).
    Done(bool),
}
