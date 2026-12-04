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
//!   migration); the drain retries on a later pass.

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
                    if !self.drain_epoch_shard(ino, *epoch, &mut nodes, pos, &state, None, &mut report).await? {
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
            .filter(|n| state.get(n) == Some(&NodeState::Up) && !nodes.contains(n))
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
        if !self.data.put_shard(dst, &c, bytes).await {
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
    /// from the source; a segment the source can't supply (read error,
    /// failing drive, or a shard it never got) is rebuilt from the other
    /// shards instead. The epoch ends only where a segment certainly wasn't
    /// written (`seglog::rebuild_segment_shard`): taking the source's first
    /// missing segment as the end dropped the rest of the epoch's copies of
    /// this shard (D1 eject under load: "segment 256 unreadable").
    /// Returns whether the shard moved.
    #[allow(clippy::too_many_arguments)]
    async fn drain_epoch_shard(
        &self,
        ino: u64,
        epoch: u64,
        nodes: &mut Vec<u32>,
        i: usize,
        state: &HashMap<u32, NodeState>,
        mut lease: Option<&mut Lease<'_>>,
        report: &mut DrainReport,
    ) -> Result<bool, ClientError> {
        let sid = StripeId { inode: ino, stripe: SEG_STRIPE | epoch };
        let src = nodes[i];
        let Some(dst) = self.drain_target(sid, nodes, i, state) else {
            report.stuck += 1;
            return Ok(false);
        };
        let chunk = |seg: u64| ChunkId { stripe: sid, version: seg, index: i as u8 };
        let mut rebuilder: Option<owfs_client::Client> = None;
        let mut copied = 0u64;
        loop {
            if let Some(l) = lease.as_deref_mut() {
                l.keep().await?;
            }
            let seg = copied + 1;
            let ok = match self.data.get_raw(src, &chunk(seg)).await {
                Some(bytes) => self.data.put_shard(dst, &chunk(seg), bytes).await,
                None => {
                    // Not from the source: from the other shards, or the end.
                    if rebuilder.is_none() {
                        rebuilder = self.file_client(ino, nodes.len()).await.ok();
                    }
                    let r = match &rebuilder {
                        Some(dc) => owfs_client::seglog::rebuild_segment_shard(dc, ino, epoch, seg, nodes, i, dst).await,
                        None => Err(ClientError::Meta(format!("volume {ino}: no client for its layout"))),
                    };
                    match r {
                        Ok(true) => true,
                        Ok(false) => break, // certainly never written: the end
                        Err(e) => {
                            tracing::warn!(ino, epoch, shard = i, seg, error = %e, "drain: segment neither readable from the source nor rebuildable");
                            false
                        }
                    }
                }
            };
            if !ok {
                for s in 1..=copied {
                    self.data.delete_shard(dst, &chunk(s)).await;
                }
                report.stuck += 1;
                return Ok(false);
            }
            copied += 1;
        }
        let mut next = nodes.clone();
        next[i] = dst;
        match self.meta.update_epoch_placement(ino, epoch, nodes.clone(), next.clone()).await {
            Ok(()) => {
                for seg in 1..=copied {
                    self.data.delete_shard(src, &chunk(seg)).await;
                }
                tracing::info!(ino, epoch, shard = i, from = src, to = dst, segments = copied, "drained segment epoch shard");
                *nodes = next;
                report.epoch_shards_moved += 1;
                Ok(true)
            }
            Err(ClientError::Fs(FsError::Stale)) => {
                for seg in 1..=copied {
                    self.data.delete_shard(dst, &chunk(seg)).await;
                }
                Ok(false)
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
        match self.meta.lease_acquire(ino, DRAIN_HOLDER, false).await {
            Ok(_) => {}
            Err(ClientError::Fs(FsError::Busy)) => {
                // Held by a writer (now asked to hand over), or the metadata
                // leader is in its post-election grace period.
                report.waiting_for_lease += 1;
                return Ok(());
            }
            Err(ClientError::Fs(FsError::NotFound)) => return Ok(()), // deleted meanwhile
            Err(e) => return Err(e),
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
                    if !self.drain_epoch_shard(ino, *epoch, &mut nodes, i, state, Some(&mut *lease), report).await? {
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
            let mut found = None;
            for (idx, &n) in old.iter().enumerate() {
                if n == NO_NODE {
                    continue;
                }
                let c = ChunkId { stripe: sid, version: seq, index: idx as u8 };
                if let Some(b) = self.data.get_raw(n, &c).await {
                    found = Some(b);
                    break;
                }
            }
            let Some(bytes) = found else { break 'records };
            for &(from, to) in &moved {
                let idx = old.iter().position(|&n| n == from).unwrap();
                let c = ChunkId { stripe: sid, version: seq, index: idx as u8 };
                if !self.data.put_shard(to, &c, bytes.clone()).await {
                    for (n, c) in &copied {
                        self.data.delete_shard(*n, c).await;
                    }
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
