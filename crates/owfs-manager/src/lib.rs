//! owfs manager: keeps the cluster healthy.
//!
//! - **health**: probes chunk servers; Up -> Down on failure, Down -> Out
//!   after `down_out` (a Down node is expected back, so nothing moves yet).
//! - **repair**: for every stripe with a shard on an Out node, a pending
//!   (`NO_NODE`) shard from a relaxed-quorum write, or a shard scrub found
//!   missing/corrupt: reconstruct it from survivors, store it on a healthy
//!   node, conditionally commit the new placement. Same for the sealed
//!   epochs of segment-log volumes. Most-lost first (a stripe that lost two
//!   shards is one failure from data loss at m = 2), `repair_parallel`
//!   stripes/epochs at once, optionally paced (`rebuild_rate`) so clients
//!   keep most of the bandwidth.
//! - **rebalance**: moves shards from the most- to the least-loaded node
//!   (e.g. after adding nodes).
//! - **scrub**: asks every node to verify checksums (corrupt chunks are
//!   dropped and become "missing"), compares inventories against metadata to
//!   find missing shards, and garbage-collects unreferenced (orphan) chunks
//!   after a grace period.
//!
//! Every data movement is: copy/reconstruct shard -> conditional metadata
//! update ("only if the stripe is still at version V") -> delete the old
//! copy. If a client rewrote the stripe meanwhile, the update fails with
//! ESTALE and the copy is discarded, so moves can never clobber new data.

pub mod observe;
pub mod ui;

use futures::stream::StreamExt;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::pace::Pacer;
use owfs_client::seglog::RebuildOpts;
use owfs_client::{Client, ClientError, FileClients};
use owfs_core::{ChunkId, StripeId};
use owfs_meta::fs::{FsError, NodeInfo, NodeState, StripeLoc, NO_NODE};
use owfs_meta::{ClusterConfig, PlacementReq};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod drain;
pub use drain::{DrainReport, DRAIN_HOLDER};
pub mod eject;
pub use eject::{EjectConfig, EjectReport};

#[derive(Debug, Clone)]
pub struct ManagerConfig {
    /// How long a node may be Down before it's marked Out and rebuilt away.
    pub down_out: Duration,
    /// How long an unreferenced chunk must stay unreferenced before scrub
    /// deletes it (protects writes that are stored but not yet committed).
    pub orphan_grace: Duration,
    /// Max shard moves per rebalance pass.
    pub max_moves: usize,
    /// Stripes / segment epochs repaired at once.
    pub repair_parallel: usize,
    /// Segments in flight per epoch being rebuilt.
    pub segment_window: usize,
    /// Cap on rebuilt bytes written per second, all repairs together
    /// (0 = unlimited).
    pub rebuild_rate: u64,
    /// A volume's newest segment epoch with lost or empty positions is
    /// repaired (under the volume's write lease) only once it has stayed
    /// the newest this long: an active writer rolls to a new epoch first,
    /// and a writer still appending would skip the rebuilt position.
    pub newest_idle: Duration,
}

impl Default for ManagerConfig {
    fn default() -> Self {
        Self {
            down_out: Duration::from_secs(600),
            orphan_grace: Duration::from_secs(3600),
            max_moves: 64,
            repair_parallel: 4,
            segment_window: 8,
            rebuild_rate: 0,
            newest_idle: Duration::from_secs(20),
        }
    }
}

/// One stripe or sealed epoch with shards to rebuild.
enum Work {
    Stripe { ino: u64, stripe: u64, loc: StripeLoc, bad: Vec<usize> },
    /// `lost`: (shard index, target node); `avoid`: other shards on nodes
    /// that are down (don't read them); `only`: just these segments (shards
    /// a node that is up again missed: rebuilt in place, same placement).
    Epoch { ino: u64, epoch: u64, nodes: Vec<u32>, lost: Vec<(usize, u32)>, avoid: Vec<usize>, last: Option<u64>, only: Option<Vec<u64>> },
    /// A volume's idle newest epoch, repaired under its write lease: `lost`
    /// positions rebuilt onto (or moved to) targets, `holes` (position,
    /// segments) filled in place.
    Newest { ino: u64, epoch: u64, nodes: Vec<u32>, lost: Vec<(usize, u32)>, avoid: Vec<usize>, holes: Vec<(usize, Vec<u64>)> },
}

enum Done {
    Stripe { key: (u64, u64, u64), bad: Vec<usize>, result: Result<usize, ClientError> },
    Epoch { result: Result<EpochOutcome, ClientError> },
}

enum EpochOutcome {
    /// Segments rebuilt, placement switched.
    Repaired(u64),
    /// The epoch changed under us (moved, freed): next pass.
    Stale,
    /// Couldn't rebuild (unreadable, target write failed): stuck for now.
    Failed,
}

/// Lease holder name repair uses to quiesce an idle volume whose newest
/// epoch it rebuilds.
pub const REPAIR_HOLDER: &str = "owfs-manager-repair";

/// (ino, stripe, version, shard index)
type ShardKey = (u64, u64, u64, u8);

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RepairReport {
    pub stripes_repaired: usize,
    pub shards_rebuilt: usize,
    /// Segment-volume epochs moved off out nodes, and segment shards rebuilt.
    pub epochs_repaired: usize,
    pub segments_rebuilt: u64,
    /// Segment shards missing on nodes that are up (a node that was down
    /// while they were written, or a degraded epoch's empty position):
    /// found this pass, and queued for rebuild.
    pub segment_holes: u64,
    /// Segment epochs passed over because they changed under the pass:
    /// moved or freed meanwhile (the cleaner relocating their live data, a
    /// rebalance), or a newest epoch whose writer holds the lease. Not a
    /// failure: what's still degraded comes back next pass.
    pub epochs_stale: usize,
    /// Degraded stripes that couldn't be repaired this pass (no spare healthy
    /// node, or too few survivors to reconstruct).
    pub stuck: usize,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ScrubReport {
    pub corrupt: usize,
    pub missing: usize,
    pub orphans_deleted: usize,
}

pub struct Manager {
    meta: MetaClient,
    data: Client,
    http: reqwest::Client,
    cfg: ManagerConfig,
    pace: Arc<Pacer>,
    down_since: HashMap<u32, Instant>,
    /// Shards scrub found missing or corrupt; repair rebuilds them.
    missing: HashSet<ShardKey>,
    /// Unreferenced chunks and when scrub first saw them.
    orphan_seen: HashMap<(u32, ShardKey), Instant>,
    /// Per-file data clients: every file is repaired and moved with its own
    /// layout (16+2 next to 4+2). Cleared each pass.
    files: tokio::sync::Mutex<FileClients>,
    /// Drive health history and auto-eject state (eject.rs).
    eject: eject::EjectState,
    eject_cfg: eject::EjectConfig,
    /// Per volume: its newest epoch while degraded, and since when.
    newest_seen: std::sync::Mutex<HashMap<u64, (u64, Instant)>>,
    /// Nodes that answered NoSpace to a drain copy this pass: no more drain
    /// targets until the next pass (the cleaner may free space meanwhile).
    drain_full: std::sync::Mutex<HashSet<u32>>,
}

impl Manager {
    pub async fn connect(meta_url: &str, cfg: ManagerConfig) -> Result<Self, ClientError> {
        let meta = MetaClient::new(meta_url)?;
        let data = data_client(&meta.config().await?)?;
        let http = owfs_auth::http_builder().timeout(Duration::from_secs(5)).build()?;
        Ok(Self {
            meta,
            http,
            pace: Arc::new(Pacer::new(cfg.rebuild_rate)),
            cfg,
            down_since: HashMap::new(),
            missing: HashSet::new(),
            orphan_seen: HashMap::new(),
            files: tokio::sync::Mutex::new(FileClients::new(data.clone())),
            data,
            eject: Default::default(),
            eject_cfg: Default::default(),
            newest_seen: Default::default(),
            drain_full: Default::default(),
        })
    }

    /// The data client for a stripe or epoch of file `ino` (its owner) with
    /// `width` shards: that file's own layout.
    async fn file_client(&self, ino: u64, width: usize) -> Result<Client, ClientError> {
        self.files.lock().await.for_stripe(&self.meta, ino, width).await
    }

    async fn refresh(&self) -> Result<ClusterConfig, ClientError> {
        let cfg = self.meta.config().await?;
        self.data.update_nodes(&cfg.nodes);
        Ok(cfg)
    }

    async fn healthy(&self, n: &NodeInfo) -> bool {
        let probe = self.http.get(format!("{}/health", owfs_auth::url(&n.url))).timeout(Duration::from_secs(2)).send();
        matches!(probe.await, Ok(r) if r.status().is_success())
    }

    /// Probe every node and update states. Returns state changes made.
    pub async fn health_pass(&mut self) -> Result<Vec<(u32, NodeState)>, ClientError> {
        let cfg = self.refresh().await?;
        let mut changes = Vec::new();
        // Probe every node at once: a dead server's drives all time out
        // together, so marking them Down takes one probe timeout, not one
        // per drive.
        let nodes: Vec<&NodeInfo> = cfg.nodes.iter().filter(|n| n.state != NodeState::Out).collect();
        let alive = futures::future::join_all(nodes.iter().map(|n| self.healthy(n))).await;
        for (n, ok) in nodes.into_iter().zip(alive) {
            let next = match (ok, n.state) {
                (true, NodeState::Down) => {
                    self.down_since.remove(&n.id);
                    Some(NodeState::Up)
                }
                (true, _) => None,
                (false, NodeState::Up) => {
                    self.down_since.insert(n.id, Instant::now());
                    Some(NodeState::Down)
                }
                (false, _) => {
                    let since = *self.down_since.entry(n.id).or_insert_with(Instant::now);
                    (since.elapsed() >= self.cfg.down_out).then_some(NodeState::Out)
                }
            };
            if let Some(state) = next {
                tracing::warn!(node = n.id, url = %n.url, ?state, "node state change");
                self.meta.set_node_state(n.id, state).await?;
                changes.push((n.id, state));
            }
        }
        if !changes.is_empty() {
            self.refresh().await?;
        }
        Ok(changes)
    }

    /// Rebuild every degraded shard we can: stripes and sealed segment
    /// epochs, those with the most shards lost first, `repair_parallel` at
    /// a time.
    pub async fn repair_pass(&mut self) -> Result<RepairReport, ClientError> {
        let cfg = self.refresh().await?;
        self.files.lock().await.clear();
        let state: HashMap<u32, NodeState> = cfg.nodes.iter().map(|n| (n.id, n.state)).collect();
        let mut report = RepairReport::default();
        let mut live: HashSet<(u64, u64, u64)> = HashSet::new();
        let mut work: Vec<(usize, Work)> = Vec::new(); // (shards lost, work)

        for (ino, stripe, loc) in self.meta.all_stripes().await? {
            live.insert((ino, stripe, loc.version));
            let bad: Vec<usize> = (0..loc.nodes.len())
                .filter(|&i| {
                    let n = loc.nodes[i];
                    n == NO_NODE
                        || state.get(&n).is_none_or(|s| *s == NodeState::Out)
                        || self.missing.contains(&(ino, stripe, loc.version, i as u8))
                })
                .collect();
            if !bad.is_empty() {
                work.push((bad.len(), Work::Stripe { ino, stripe, loc, bad }));
            }
        }
        // Missing records for stripe versions that no longer exist (rewritten
        // or deleted since scrub saw them) are moot.
        self.missing.retain(|&(ino, stripe, version, _)| live.contains(&(ino, stripe, version)));
        self.segment_work(&cfg.nodes, &state, &mut work, &mut report).await?;

        // Most lost first; stable, so otherwise in metadata order.
        work.sort_by_key(|(lost, _)| std::cmp::Reverse(*lost));
        let this = &*self;
        let done: Vec<Done> = futures::stream::iter(work.into_iter().map(|(_, w)| this.repair_one(w, &state)))
            .buffer_unordered(self.cfg.repair_parallel.max(1))
            .collect()
            .await;
        for d in done {
            match d {
                Done::Stripe { key: (ino, stripe, version), bad, result } => match result {
                    Ok(0) => report.stuck += 1,
                    Ok(n) => {
                        report.stripes_repaired += 1;
                        report.shards_rebuilt += n;
                        for &i in &bad {
                            self.missing.remove(&(ino, stripe, version, i as u8));
                        }
                    }
                    Err(e) => {
                        tracing::warn!(ino, stripe, error = %e, "stripe repair failed");
                        report.stuck += 1;
                    }
                },
                Done::Epoch { result } => match result? {
                    EpochOutcome::Repaired(n) => {
                        report.epochs_repaired += 1;
                        report.segments_rebuilt += n;
                    }
                    EpochOutcome::Stale => report.epochs_stale += 1,
                    EpochOutcome::Failed => report.stuck += 1,
                },
            }
        }
        Ok(report)
    }

    async fn repair_one(&self, w: Work, state: &HashMap<u32, NodeState>) -> Done {
        match w {
            Work::Stripe { ino, stripe, loc, bad } => {
                let result = self.repair_stripe(ino, stripe, &loc, &bad, state).await;
                Done::Stripe { key: (ino, stripe, loc.version), bad, result }
            }
            Work::Epoch { ino, epoch, nodes, lost, avoid, last, only } => {
                Done::Epoch { result: self.repair_epoch(ino, epoch, nodes, lost, avoid, last, only).await }
            }
            Work::Newest { ino, epoch, nodes, lost, avoid, holes } => {
                Done::Epoch { result: self.repair_newest_epoch(ino, epoch, nodes, lost, avoid, holes).await }
            }
        }
    }

    /// Segment-log volumes, every epoch (the newest included):
    /// - shards on out nodes and empty (`NO_NODE`) positions of a degraded
    ///   epoch: rebuilt onto a target, then the placement switches. Sealed
    ///   epochs up to their sealed segment. The newest one only once it has
    ///   been the newest for `newest_idle` (an active writer rolls first),
    ///   and then under the volume's write lease: a writer still appending
    ///   would leave the new position out of every later segment, holes the
    ///   placement doesn't show (that lost data in the small-cluster tests).
    /// - holes: segments of a sealed epoch missing from a node that is up
    ///   (it was down while they were written, the writer acknowledged at
    ///   k + 1 and moved on), from the chunk servers' inventories: rebuilt
    ///   in place, just those segments.
    ///
    /// Without the second kind, one brief outage left shards missing for
    /// good, and two later failures lost the volume (chaos, durability 1d).
    ///
    /// Targets: a healthy node not in the epoch, in the failure domain
    /// holding the fewest of its other shards, then the node with the
    /// fewest epoch shards (counting the ones assigned in this pass), so a
    /// rebuild writes to every spare drive instead of the lowest-numbered.
    async fn segment_work(
        &self,
        all: &[NodeInfo],
        state: &HashMap<u32, NodeState>,
        work: &mut Vec<(usize, Work)>,
        report: &mut RepairReport,
    ) -> Result<(), ClientError> {
        // Draining nodes (fsck) take no new shards.
        let up: Vec<u32> =
            state.iter().filter(|(n, s)| **s == NodeState::Up && !self.data.is_draining(**n)).map(|(&n, _)| n).collect();
        let seglogs = self.meta.seglogs().await?;
        if seglogs.is_empty() {
            return Ok(());
        }
        let mut load: HashMap<u32, usize> = up.iter().map(|&n| (n, 0)).collect();
        for (_, seg) in &seglogs {
            for (_, nodes) in &seg.epochs {
                for n in nodes {
                    if let Some(c) = load.get_mut(n) {
                        *c += 1;
                    }
                }
            }
        }
        let have = self.segment_inventory(all).await;
        // Highest segment any node holds, per (volume, epoch stripe).
        let mut top: HashMap<(u64, u64), u64> = HashMap::new();
        for set in have.values() {
            for &(ino, stripe, v, _) in set {
                let t = top.entry((ino, stripe)).or_insert(0);
                *t = (*t).max(v);
            }
        }
        let mut degraded_newest: HashMap<u64, u64> = HashMap::new();
        for (ino, seg) in &seglogs {
            let Some(newest) = seg.epochs.last().map(|e| e.0) else { continue };
            for (epoch, nodes) in &seg.epochs {
                if nodes.is_empty() {
                    continue; // tiered: its data is in the object store
                }
                let last = seg.sealed(*epoch);
                if *epoch != newest && last.is_none() {
                    continue; // not sealed yet (the writer is between epochs)
                }
                let stripe = owfs_meta::fs::SEG_STRIPE | epoch;
                let out = |n: &u32| *n == NO_NODE || state.get(n).is_none_or(|s| *s == NodeState::Out);
                let bad: Vec<usize> = (0..nodes.len()).filter(|&i| out(&nodes[i])).collect();
                // Down (not yet out) shards: readable later, not now.
                let avoid: Vec<usize> =
                    (0..nodes.len()).filter(|&i| !bad.contains(&i) && state.get(&nodes[i]) != Some(&NodeState::Up)).collect();

                if *epoch == newest {
                    // Its writer may still append: only once it has stayed
                    // the newest for `newest_idle`, then under the write
                    // lease. Holes up to the highest segment any node has;
                    // more than m shards in one domain is fixed here too
                    // (rebalance never moves a newest epoch).
                    let holes = Self::holes(&have, *ino, stripe, nodes, &bad, &avoid, top.get(&(*ino, stripe)).copied().unwrap_or(0));
                    report.segment_holes += holes.iter().map(|(_, m)| m.len() as u64).sum::<u64>();
                    let crowded = self.crowded_positions(nodes, &bad, &up).is_some();
                    if bad.is_empty() && !crowded && holes.is_empty() {
                        continue;
                    }
                    degraded_newest.insert(*ino, *epoch);
                    // Fewer live positions than the write quorum: no writer
                    // can append to it (its next write fails the quorum and
                    // rolls), so the wait protects nothing and only keeps
                    // the epoch exposed (2-lost for 20 s at m = 2).
                    let live = (0..nodes.len()).filter(|i| !bad.contains(i) && !avoid.contains(i)).count();
                    let frozen = match self.file_client(*ino, nodes.len()).await {
                        Ok(dc) => live < (dc.layout().data_shards() + 1).min(nodes.len()),
                        Err(_) => false,
                    };
                    if !frozen {
                        let mut seen = self.newest_seen.lock().unwrap();
                        let since = seen.entry(*ino).or_insert((*epoch, Instant::now()));
                        if since.0 != *epoch {
                            *since = (*epoch, Instant::now());
                        }
                        if since.1.elapsed() < self.cfg.newest_idle {
                            continue;
                        }
                    }
                    let (lost, stuck) = self.plan_targets(nodes, &bad, &up, &mut load, true);
                    report.stuck += stuck;
                    if !lost.is_empty() || !holes.is_empty() {
                        work.push((
                            bad.len() + avoid.len() + 1,
                            Work::Newest { ino: *ino, epoch: *epoch, nodes: nodes.clone(), lost, avoid, holes },
                        ));
                    }
                    continue;
                }

                let last = last.expect("sealed");
                if !bad.is_empty() {
                    let (lost, stuck) = self.plan_targets(nodes, &bad, &up, &mut load, false);
                    report.stuck += stuck;
                    if !lost.is_empty() {
                        work.push((
                            bad.len() + avoid.len(),
                            Work::Epoch { ino: *ino, epoch: *epoch, nodes: nodes.clone(), lost, avoid: avoid.clone(), last: Some(last), only: None },
                        ));
                    }
                }
                // Holes on up nodes. Positions rebuilt whole above are skipped.
                let holes = Self::holes(&have, *ino, stripe, nodes, &bad, &avoid, last);
                // Priority: how many shards the worst segment is missing.
                let mut per_seg: HashMap<u64, usize> = HashMap::new();
                for (_, missing) in &holes {
                    for &v in missing {
                        *per_seg.entry(v).or_insert(0) += 1;
                    }
                }
                let worst = per_seg.values().copied().max().unwrap_or(0) + bad.len() + avoid.len();
                for (i, missing) in holes {
                    report.segment_holes += missing.len() as u64;
                    work.push((
                        worst,
                        Work::Epoch {
                            ino: *ino,
                            epoch: *epoch,
                            nodes: nodes.clone(),
                            lost: vec![(i, nodes[i])],
                            avoid: avoid.clone(),
                            last: Some(last),
                            only: Some(missing),
                        },
                    ));
                }
            }
        }
        self.newest_seen.lock().unwrap().retain(|ino, (e, _)| degraded_newest.get(ino) == Some(e));
        Ok(())
    }

    /// Targets for the `bad` positions of an epoch, and (with `uncrowd`)
    /// moves out of an over-full failure domain: (position, target), and
    /// how many positions found no target.
    fn plan_targets(&self, nodes: &[u32], bad: &[usize], up: &[u32], load: &mut HashMap<u32, usize>, uncrowd: bool) -> (Vec<(usize, u32)>, usize) {
        let mut planned = nodes.to_vec();
        let mut lost = Vec::new();
        let mut stuck = 0;
        for &i in bad {
            let others = self.domain_counts(planned.iter().enumerate().filter(|&(j, _)| j != i).map(|(_, &n)| n));
            let target = up
                .iter()
                .copied()
                .filter(|n| !planned.contains(n))
                .min_by_key(|&n| (others.get(&self.data.domain_key(n)).copied().unwrap_or(0), load[&n], n));
            let Some(target) = target else {
                stuck += 1;
                continue;
            };
            planned[i] = target;
            *load.get_mut(&target).unwrap() += 1;
            lost.push((i, target));
        }
        if uncrowd {
            loop {
                let moving: Vec<usize> = lost.iter().map(|&(i, _)| i).collect();
                let Some(i) = self.crowded_positions(&planned, &moving, up) else { break };
                let others = self.domain_counts(planned.iter().enumerate().filter(|&(j, _)| j != i).map(|(_, &n)| n));
                let here = self.data.domain_key(planned[i]);
                let target = up
                    .iter()
                    .copied()
                    .filter(|n| !planned.contains(n) && self.data.domain_key(*n) != here)
                    .min_by_key(|&n| (others.get(&self.data.domain_key(n)).copied().unwrap_or(0), load[&n], n));
                let Some(target) = target else { break };
                planned[i] = target;
                *load.get_mut(&target).unwrap() += 1;
                lost.push((i, target));
            }
        }
        (lost, stuck)
    }

    /// Segments 1..=`top` of an epoch missing from the up nodes holding its
    /// positions (skipping `bad` and `avoid` positions and nodes whose
    /// inventory we don't have): (position, segments).
    fn holes(have: &HashMap<u32, HashSet<ShardKey>>, ino: u64, stripe: u64, nodes: &[u32], bad: &[usize], avoid: &[usize], top: u64) -> Vec<(usize, Vec<u64>)> {
        let mut out = Vec::new();
        for (i, &n) in nodes.iter().enumerate() {
            if bad.contains(&i) || avoid.contains(&i) {
                continue;
            }
            let Some(set) = have.get(&n) else { continue }; // not scanned
            let missing: Vec<u64> = (1..=top).filter(|&v| !set.contains(&(ino, stripe, v, i as u8))).collect();
            if !missing.is_empty() {
                out.push((i, missing));
            }
        }
        out
    }

    /// A position (not in `skip`) in a failure domain holding more than
    /// max(m, ceil(width / usable domains)) of `nodes`, if any.
    fn crowded_positions(&self, nodes: &[u32], skip: &[usize], up: &[u32]) -> Option<usize> {
        let domains: HashSet<String> = up.iter().map(|&n| self.data.domain_key(n)).collect();
        if domains.len() < 2 {
            return None;
        }
        let m = self.data.layout().parity_shards();
        let cap = m.max(nodes.len().div_ceil(domains.len()));
        let counts = self.domain_counts(nodes.iter().copied());
        (0..nodes.len()).find(|&i| {
            !skip.contains(&i) && nodes[i] != NO_NODE && counts.get(&self.data.domain_key(nodes[i])).is_some_and(|&c| c > cap)
        })
    }

    /// Rebuild the lost or empty positions of a volume's newest epoch while
    /// holding its write lease, so nothing appends meanwhile (a writer would
    /// leave the new position out of every later segment, a hole nothing
    /// sees). Busy: a writer has it; it is asked to hand over and we wait
    /// for that (bounded), else next pass.
    async fn repair_newest_epoch(
        &self,
        ino: u64,
        epoch: u64,
        nodes: Vec<u32>,
        lost: Vec<(usize, u32)>,
        avoid: Vec<usize>,
        holes: Vec<(usize, Vec<u64>)>,
    ) -> Result<EpochOutcome, ClientError> {
        // Busy asks the writer to hand over: it lets go at its next renewal
        // (every LEASE_TTL / 3), and metadata then holds the lease for us
        // for HANDOVER_HOLD. Wait for that rather than leaving until the
        // next pass: an unclaimed hold stalls the writer for nothing, and
        // could again every pass.
        let deadline = Instant::now() + owfs_meta::LEASE_TTL / 3 + owfs_meta::HANDOVER_HOLD;
        loop {
            match self.meta.lease_acquire(ino, REPAIR_HOLDER, false).await {
                Ok(_) => break,
                Err(ClientError::Fs(FsError::Busy)) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(ClientError::Fs(FsError::Busy | FsError::NotFound)) => return Ok(EpochOutcome::Stale),
                Err(e) => return Err(e),
            }
        }
        // Still the newest, with the same placement? (A writer may have
        // rolled it just before we got the lease.)
        let seg = self.meta.inode(ino).await.ok().and_then(|i| i.seg);
        let current = seg.as_ref().and_then(|s| s.epochs.last().cloned());
        // Handing over usually rolls the writer (it flushes): then the epoch
        // is sealed with the same placement, and is rebuilt as any sealed
        // one, now rather than a pass later (it may be one failure from
        // loss). Holes, if any, are the next pass's.
        let sealed = seg.as_ref().filter(|s| s.nodes(epoch) == Some(nodes.as_slice())).and_then(|s| s.sealed(epoch));
        let result = if current.as_ref() == Some(&(epoch, nodes.clone())) {
            self.repair_newest_leased(ino, epoch, nodes, lost, avoid, holes).await
        } else if let (Some(last), false) = (sealed, lost.is_empty()) {
            self.repair_epoch(ino, epoch, nodes, lost, avoid, Some(last), None).await
        } else {
            Ok(EpochOutcome::Stale)
        };
        if let Err(e) = self.meta.lease_release(ino, REPAIR_HOLDER).await {
            tracing::warn!(ino, error = %e, "repair: lease release failed (it expires on its own)");
        }
        result
    }

    /// Holes first (in place, the placement doesn't change), then the
    /// positions that move.
    async fn repair_newest_leased(
        &self,
        ino: u64,
        epoch: u64,
        nodes: Vec<u32>,
        lost: Vec<(usize, u32)>,
        avoid: Vec<usize>,
        holes: Vec<(usize, Vec<u64>)>,
    ) -> Result<EpochOutcome, ClientError> {
        let mut filled = 0;
        if !holes.is_empty() {
            let dc = match self.file_client(ino, nodes.len()).await {
                Ok(dc) => dc,
                Err(_) => return Ok(EpochOutcome::Failed),
            };
            for (i, missing) in holes.into_iter().filter(|(i, _)| !lost.iter().any(|(j, _)| j == i)) {
                let opts = RebuildOpts { avoid: avoid.clone(), window: self.cfg.segment_window, pace: Some(self.pace.clone()), only: Some(missing), ..Default::default() };
                match owfs_client::seglog::rebuild_shards(&dc, ino, epoch, &nodes, &[(i, nodes[i])], &opts).await {
                    Ok(n) => filled += n,
                    Err(e) => {
                        tracing::warn!(ino, epoch, shard = i, error = %e, "newest epoch hole fill failed");
                        return Ok(EpochOutcome::Failed);
                    }
                }
            }
            tracing::info!(ino, epoch, segments = filled, "filled newest epoch holes (volume idle)");
        }
        if lost.is_empty() {
            return Ok(EpochOutcome::Repaired(filled));
        }
        match self.repair_epoch_leased(ino, epoch, nodes, lost, avoid).await? {
            EpochOutcome::Repaired(n) => Ok(EpochOutcome::Repaired(filled + n)),
            other => Ok(other),
        }
    }

    async fn repair_epoch_leased(&self, ino: u64, epoch: u64, nodes: Vec<u32>, lost: Vec<(usize, u32)>, avoid: Vec<usize>) -> Result<EpochOutcome, ClientError> {
        let opts = RebuildOpts { avoid, window: self.cfg.segment_window, pace: Some(self.pace.clone()), ..Default::default() };
        let dc = match self.file_client(ino, nodes.len()).await {
            Ok(dc) => dc,
            Err(_) => return Ok(EpochOutcome::Failed),
        };
        let n = match owfs_client::seglog::rebuild_shards(&dc, ino, epoch, &nodes, &lost, &opts).await {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!(ino, epoch, ?lost, error = %e, "newest epoch repair failed");
                return Ok(EpochOutcome::Failed);
            }
        };
        // The rebuild skipped the moved positions' sources: it is complete
        // only if the next segment doesn't decode even with them.
        if owfs_client::seglog::segment_decodes(&dc, ino, epoch, &nodes, n + 1).await {
            tracing::warn!(ino, epoch, rebuilt = n, "newest epoch rebuild stopped early; not switching");
            return Ok(EpochOutcome::Failed);
        }
        // Lost the lease meanwhile (a long rebuild, a writer took over):
        // something may have appended; don't switch.
        if self.meta.lease_acquire(ino, REPAIR_HOLDER, true).await.is_err() {
            return Ok(EpochOutcome::Stale);
        }
        let mut next = nodes.clone();
        for &(i, t) in &lost {
            next[i] = t;
        }
        match self.meta.update_epoch_placement(ino, epoch, nodes.clone(), next).await {
            Ok(()) => {
                // Moved off a healthy node: its copies are superseded.
                for &(i, _) in &lost {
                    let src = nodes[i];
                    if src == NO_NODE {
                        continue;
                    }
                    for seg in 1..=n {
                        let c = ChunkId { stripe: StripeId { inode: ino, stripe: owfs_meta::fs::SEG_STRIPE | epoch }, version: seg, index: i as u8 };
                        self.data.delete_shard(src, &c).await;
                    }
                }
                tracing::info!(ino, epoch, ?lost, segments = n, "repaired newest segment epoch (volume idle)");
                Ok(EpochOutcome::Repaired(n))
            }
            Err(ClientError::Fs(FsError::Stale | FsError::NotFound)) => Ok(EpochOutcome::Stale),
            Err(e) => Err(e),
        }
    }

    /// Segment chunks each up node holds, from its inventory (nodes that
    /// don't answer are left out: no holes are inferred for them).
    async fn segment_inventory(&self, all: &[NodeInfo]) -> HashMap<u32, HashSet<ShardKey>> {
        let scan = all.iter().filter(|n| n.state == NodeState::Up).map(|n| async move {
            let r = self.http.get(format!("{}/inventory", owfs_auth::url(&n.url))).send().await.ok()?;
            let inv = r.json::<Vec<[u64; 4]>>().await.ok()?;
            let set: HashSet<ShardKey> = inv
                .into_iter()
                .filter(|[_, stripe, _, _]| stripe & owfs_meta::fs::SEG_STRIPE != 0 && stripe & owfs_meta::fs::WAL_STRIPE == 0)
                .map(|[ino, stripe, version, index]| (ino, stripe, version, index as u8))
                .collect();
            Some((n.id, set))
        });
        futures::future::join_all(scan).await.into_iter().flatten().collect()
    }

    /// Rebuild the lost shards of one epoch onto their targets and switch
    /// the placement (conditional). Errors: metadata failures only.
    #[allow(clippy::too_many_arguments)]
    async fn repair_epoch(
        &self,
        ino: u64,
        epoch: u64,
        nodes: Vec<u32>,
        lost: Vec<(usize, u32)>,
        avoid: Vec<usize>,
        last: Option<u64>,
        only: Option<Vec<u64>>,
    ) -> Result<EpochOutcome, ClientError> {
        let in_place = only.is_some();
        let opts = RebuildOpts { last, avoid, window: self.cfg.segment_window, pace: Some(self.pace.clone()), only };
        // The volume's own layout (16+2 next to 4+2).
        let dc = match self.file_client(ino, nodes.len()).await {
            Ok(dc) => dc,
            Err(e) => {
                tracing::warn!(ino, epoch, error = %e, "segment epoch skipped: no client for its layout");
                return Ok(EpochOutcome::Failed);
            }
        };
        let n = match owfs_client::seglog::rebuild_shards(&dc, ino, epoch, &nodes, &lost, &opts).await {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!(ino, epoch, ?lost, error = %e, "segment epoch repair failed");
                return Ok(EpochOutcome::Failed);
            }
        };
        if in_place {
            tracing::info!(ino, epoch, ?lost, segments = n, "filled segment holes");
            return Ok(EpochOutcome::Repaired(n));
        }
        let mut next = nodes.clone();
        for &(i, t) in &lost {
            next[i] = t;
        }
        match self.meta.update_epoch_placement(ino, epoch, nodes.clone(), next).await {
            Ok(()) => {
                tracing::info!(ino, epoch, ?lost, segments = n, "repaired segment epoch");
                Ok(EpochOutcome::Repaired(n))
            }
            // Moved, or freed by the cleaner, meanwhile: our copies are
            // orphans for scrub.
            Err(ClientError::Fs(FsError::Stale | FsError::NotFound)) => Ok(EpochOutcome::Stale),
            Err(e) => Err(e),
        }
    }

    /// Returns the number of shards rebuilt (0 = no healthy target).
    async fn repair_stripe(
        &self,
        ino: u64,
        stripe: u64,
        loc: &StripeLoc,
        bad: &[usize],
        state: &HashMap<u32, NodeState>,
    ) -> Result<usize, ClientError> {
        let sid = StripeId { inode: ino, stripe };
        let (shards, _) = self.file_client(ino, loc.nodes.len()).await?.reconstruct(ino, stripe, loc).await?;
        let mut nodes = loc.nodes.clone();
        let mut placed = Vec::new();
        for &i in bad {
            // Prefer a healthy node holding no shard of this stripe, in the
            // failure domain with the fewest of the stripe's other shards;
            // if there is none, a healthy node can take back its own lost shard.
            let in_use: HashSet<u32> = nodes.iter().copied().collect();
            let own = loc.nodes[i];
            let others = self.domain_counts(nodes.iter().enumerate().filter(|&(j, _)| j != i).map(|(_, &n)| n));
            let target = self
                .data
                .candidates(sid)
                .into_iter()
                .filter(|n| state.get(n) == Some(&NodeState::Up) && !in_use.contains(n))
                .enumerate()
                .min_by_key(|&(pos, n)| (others.get(&self.data.domain_key(n)).copied().unwrap_or(0), pos))
                .map(|(_, n)| n)
                .or_else(|| (own != NO_NODE && state.get(&own) == Some(&NodeState::Up) && !self.data.is_draining(own)).then_some(own));
            let Some(target) = target else { continue };
            let c = ChunkId { stripe: sid, version: loc.version, index: i as u8 };
            self.pace.take(shards[i].len() as u64).await;
            if self.data.put_shard(target, &c, shards[i].clone()).await {
                nodes[i] = target;
                placed.push((target, c));
            }
        }
        if placed.is_empty() {
            return Ok(0);
        }
        let req = PlacementReq { ino, stripe, version: loc.version, nodes };
        match self.meta.update_placement(req).await {
            Ok(_) => {
                tracing::info!(ino, stripe, shards = placed.len(), "repaired stripe");
                Ok(placed.len())
            }
            Err(ClientError::Fs(FsError::Stale | FsError::NotFound)) => {
                // Rewritten meanwhile: the new version is fully written by
                // its writer; our rebuilt copies of the old one are garbage.
                for (n, c) in &placed {
                    if !loc.nodes.contains(n) {
                        self.data.delete_shard(*n, c).await;
                    }
                }
                Ok(0)
            }
            Err(e) => Err(e),
        }
    }

    /// Move shards from the most- to the least-loaded Up nodes until balanced
    /// (within one shard) or `max_moves`. Returns moves made.
    pub async fn rebalance_pass(&mut self) -> Result<usize, ClientError> {
        let cfg = self.refresh().await?;
        self.files.lock().await.clear();
        // Draining nodes are neither sources nor destinations here: the
        // drain pass empties them.
        let up: Vec<u32> = cfg.nodes.iter().filter(|n| n.placeable()).map(|n| n.id).collect();
        if up.len() < 2 {
            return Ok(0);
        }
        let mut stripes = self.meta.all_stripes().await?;
        let mut load: HashMap<u32, usize> = up.iter().map(|&n| (n, 0)).collect();
        for (_, _, loc) in &stripes {
            for n in &loc.nodes {
                if let Some(c) = load.get_mut(n) {
                    *c += 1;
                }
            }
        }

        let mut moves = 0;

        // 1. Failure domains: no domain should hold more of a stripe's shards
        //    than an even spread over the domains with Up nodes allows (this
        //    is what makes adding a second server add protection).
        let up_domains: HashSet<String> = up.iter().map(|&n| self.data.domain_key(n)).collect();
        if up_domains.len() > 1 {
            for pos in 0..stripes.len() {
                if moves >= self.cfg.max_moves {
                    break;
                }
                let width = stripes[pos].2.nodes.len();
                let cap = width.div_ceil(up_domains.len());
                loop {
                    let loc = stripes[pos].2.clone();
                    let counts = self.domain_counts(loc.nodes.iter().copied());
                    let Some((crowded, &most)) = counts.iter().max_by_key(|(d, c)| (**c, std::cmp::Reverse((*d).clone()))) else {
                        break;
                    };
                    if most <= cap {
                        break;
                    }
                    // Least-represented domain with an Up node not in this stripe.
                    let dst = up
                        .iter()
                        .copied()
                        .filter(|n| !loc.nodes.contains(n))
                        .min_by_key(|&n| (counts.get(&self.data.domain_key(n)).copied().unwrap_or(0), load[&n], n));
                    let Some(dst) = dst else { break };
                    if counts.get(&self.data.domain_key(dst)).copied().unwrap_or(0) + 1 >= most {
                        break; // no move would improve the spread
                    }
                    let i = loc.nodes.iter().position(|&n| n != NO_NODE && &self.data.domain_key(n) == crowded).unwrap();
                    let src = loc.nodes[i];
                    if !self.move_shard(&mut stripes[pos], i, dst).await? {
                        break;
                    }
                    if let Some(c) = load.get_mut(&src) {
                        *c -= 1;
                    }
                    *load.get_mut(&dst).unwrap() += 1;
                    moves += 1;
                }
            }
        }

        // 2. Load: from the fullest node to the emptiest, never making a
        //    stripe's domain spread worse.
        while moves < self.cfg.max_moves {
            let (&src, &hi) = load.iter().max_by_key(|(id, c)| (**c, std::cmp::Reverse(**id))).unwrap();
            let (&dst, &lo) = load.iter().min_by_key(|(id, c)| (**c, **id)).unwrap();
            if hi <= lo + 1 {
                break;
            }
            // A stripe with a shard on `src`, none on `dst`, where `dst`'s
            // domain holds fewer of its shards than `src`'s (or is the same).
            let (ds, dd) = (self.data.domain_key(src), self.data.domain_key(dst));
            let Some(pos) = stripes.iter().position(|(_, _, l)| {
                if !l.nodes.contains(&src) || l.nodes.contains(&dst) {
                    return false;
                }
                let counts = self.domain_counts(l.nodes.iter().copied());
                ds == dd || counts.get(&dd).copied().unwrap_or(0) < counts.get(&ds).copied().unwrap_or(0)
            }) else {
                break;
            };
            let i = stripes[pos].2.nodes.iter().position(|&n| n == src).unwrap();
            let moved = self.move_shard(&mut stripes[pos], i, dst).await?;
            if moved {
                *load.get_mut(&src).unwrap() -= 1;
                *load.get_mut(&dst).unwrap() += 1;
                moves += 1;
            } else {
                stripes.remove(pos); // skip it this pass
            }
        }
        moves += self.rebalance_segment_epochs(&up, &mut load, self.cfg.max_moves.saturating_sub(moves)).await?;
        if moves > 0 {
            tracing::info!(moves, "rebalanced");
        }
        Ok(moves)
    }

    /// Segment-log volumes: move shards of sealed epochs, first out of
    /// over-full failure domains, then from the fullest to the emptiest Up
    /// node. `load` (shards per node from stripes) is extended with epoch
    /// shards weighted by their segment count. Returns epoch shards moved.
    async fn rebalance_segment_epochs(&self, up: &[u32], load: &mut HashMap<u32, usize>, budget: usize) -> Result<usize, ClientError> {
        let mut epochs: Vec<(u64, u64, Vec<u32>, usize)> = Vec::new(); // (ino, epoch, nodes, segments)
        for (ino, seg) in self.meta.seglogs().await? {
            let newest = seg.epochs.last().map(|e| e.0);
            for (e, nodes) in &seg.epochs {
                if Some(*e) == newest {
                    continue; // its writer may still append
                }
                let Some(last) = seg.sealed(*e) else { continue };
                for &n in nodes {
                    if let Some(c) = load.get_mut(&n) {
                        *c += last as usize;
                    }
                }
                epochs.push((ino, *e, nodes.clone(), last as usize));
            }
        }
        let up_domains: HashSet<String> = up.iter().map(|&n| self.data.domain_key(n)).collect();
        let mut moves = 0;

        // 1. Failure domains.
        if up_domains.len() > 1 {
            for (ino, e, nodes, segs) in epochs.iter_mut() {
                if moves >= budget {
                    break;
                }
                let width = nodes.len();
                let cap = width.div_ceil(up_domains.len());
                loop {
                    let counts = self.domain_counts(nodes.iter().copied());
                    let Some((crowded, &most)) = counts.iter().max_by_key(|(d, c)| (**c, std::cmp::Reverse((*d).clone()))) else { break };
                    if most <= cap || moves >= budget {
                        break;
                    }
                    let dst = up
                        .iter()
                        .copied()
                        .filter(|n| !nodes.contains(n))
                        .min_by_key(|&n| (counts.get(&self.data.domain_key(n)).copied().unwrap_or(0), load[&n], n));
                    let Some(dst) = dst else { break };
                    if counts.get(&self.data.domain_key(dst)).copied().unwrap_or(0) + 1 >= most {
                        break;
                    }
                    let crowded = crowded.clone();
                    let i = nodes.iter().position(|&n| n != NO_NODE && self.data.domain_key(n) == crowded).unwrap();
                    let src = nodes[i];
                    if !self.move_epoch_shard(*ino, *e, nodes, i, dst, *segs as u64).await? {
                        break;
                    }
                    if let Some(c) = load.get_mut(&src) {
                        *c -= *segs;
                    }
                    *load.get_mut(&dst).unwrap() += *segs;
                    moves += 1;
                }
            }
        }

        // 2. Load: fullest node to emptiest, never worsening the spread.
        while moves < budget {
            let Some((&src, &hi)) = load.iter().max_by_key(|(id, c)| (**c, std::cmp::Reverse(**id))) else { break };
            let Some((&dst, &lo)) = load.iter().min_by_key(|(id, c)| (**c, **id)) else { break };
            let (ds, dd) = (self.data.domain_key(src), self.data.domain_key(dst));
            // An epoch on src, not on dst, whose move narrows the gap.
            let Some(pos) = epochs.iter().position(|(_, _, nodes, segs)| {
                if !nodes.contains(&src) || nodes.contains(&dst) || hi < lo + 2 * segs {
                    return false;
                }
                let counts = self.domain_counts(nodes.iter().copied());
                ds == dd || counts.get(&dd).copied().unwrap_or(0) < counts.get(&ds).copied().unwrap_or(0)
            }) else {
                break;
            };
            let (ino, e, mut nodes, segs) = epochs[pos].clone();
            let i = nodes.iter().position(|&n| n == src).unwrap();
            if self.move_epoch_shard(ino, e, &mut nodes, i, dst, segs as u64).await? {
                *load.get_mut(&src).unwrap() -= segs;
                *load.get_mut(&dst).unwrap() += segs;
                epochs[pos].2 = nodes;
                moves += 1;
            } else {
                epochs.remove(pos);
            }
        }
        Ok(moves)
    }

    /// Move shard `i` of a sealed epoch to `dst`: rebuild it there, switch
    /// the placement (conditional), then delete the old copies. Updates
    /// `nodes` on success.
    async fn move_epoch_shard(&self, ino: u64, epoch: u64, nodes: &mut Vec<u32>, i: usize, dst: u32, segs: u64) -> Result<bool, ClientError> {
        let src = nodes[i];
        let dc = match self.file_client(ino, nodes.len()).await {
            Ok(dc) => dc,
            Err(e) => {
                tracing::warn!(ino, epoch, error = %e, "epoch move skipped: no client for its layout");
                return Ok(false);
            }
        };
        // Every segment up to the sealed last one must be rebuilt before the
        // placement switches and the source copies go: stopping at the first
        // segment that doesn't decode (without the source shard) and then
        // deleting up to `segs` dropped a shard of a degraded segment for
        // good. An undecodable segment fails the move instead.
        let opts = RebuildOpts { last: Some(segs), ..Default::default() };
        let rebuilt = match owfs_client::seglog::rebuild_shards(&dc, ino, epoch, nodes, &[(i, dst)], &opts).await {
            Ok(n) if n == segs => n,
            Ok(n) => {
                tracing::warn!(ino, epoch, shard = i, rebuilt = n, last = segs, "epoch move incomplete; keeping the source");
                for seg in 1..=n {
                    self.data.delete_shard(dst, &ChunkId { stripe: StripeId { inode: ino, stripe: owfs_meta::fs::SEG_STRIPE | epoch }, version: seg, index: i as u8 }).await;
                }
                return Ok(false);
            }
            Err(e) => {
                tracing::warn!(ino, epoch, shard = i, error = %e, "epoch move failed");
                return Ok(false);
            }
        };
        let mut next = nodes.clone();
        next[i] = dst;
        let chunk = |seg: u64| ChunkId { stripe: StripeId { inode: ino, stripe: owfs_meta::fs::SEG_STRIPE | epoch }, version: seg, index: i as u8 };
        match self.meta.update_epoch_placement(ino, epoch, nodes.clone(), next.clone()).await {
            Ok(()) => {
                if src != NO_NODE {
                    for seg in 1..=segs {
                        self.data.delete_shard(src, &chunk(seg)).await;
                    }
                }
                tracing::info!(ino, epoch, shard = i, from = src, to = dst, segments = rebuilt, "moved segment epoch shard");
                *nodes = next;
                Ok(true)
            }
            // Moved, or freed by the cleaner, meanwhile.
            Err(ClientError::Fs(FsError::Stale | FsError::NotFound)) => {
                for seg in 1..=rebuilt {
                    self.data.delete_shard(dst, &chunk(seg)).await;
                }
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// How many of these nodes are in each failure domain (`NO_NODE` skipped).
    fn domain_counts(&self, nodes: impl Iterator<Item = u32>) -> HashMap<String, usize> {
        let mut m = HashMap::new();
        for n in nodes.filter(|&n| n != NO_NODE) {
            *m.entry(self.data.domain_key(n)).or_insert(0) += 1;
        }
        m
    }

    /// Copy shard `i` of a stripe to `dst`, then point metadata at it
    /// (conditional: refused if the stripe was rewritten meanwhile), then
    /// delete the old copy. Updates `entry` on success.
    async fn move_shard(&self, entry: &mut (u64, u64, StripeLoc), i: usize, dst: u32) -> Result<bool, ClientError> {
        let (ino, stripe, loc) = entry.clone();
        let src = loc.nodes[i];
        let c = ChunkId { stripe: StripeId { inode: ino, stripe }, version: loc.version, index: i as u8 };
        let dc = match self.file_client(ino, loc.nodes.len()).await {
            Ok(dc) => dc,
            Err(e) => {
                tracing::warn!(ino, stripe, error = %e, "shard move skipped: no client for its layout");
                return Ok(false);
            }
        };
        let copied = match dc.get_shard(src, &c).await {
            Some(bytes) => self.data.put_shard(dst, &c, bytes).await,
            None => false,
        };
        if !copied {
            return Ok(false);
        }
        let mut nodes = loc.nodes.clone();
        nodes[i] = dst;
        match self.meta.update_placement(PlacementReq { ino, stripe, version: loc.version, nodes: nodes.clone() }).await {
            Ok(_) => {
                self.data.delete_shard(src, &c).await;
                entry.2.nodes = nodes;
                Ok(true)
            }
            Err(ClientError::Fs(FsError::Stale | FsError::NotFound)) => {
                self.data.delete_shard(dst, &c).await;
                Ok(false)
            }
            Err(e) => Err(e),
        }
    }

    /// Verify checksums everywhere, detect missing shards, collect orphans.
    pub async fn scrub_pass(&mut self) -> Result<ScrubReport, ClientError> {
        let cfg = self.refresh().await?;
        let up: Vec<&NodeInfo> = cfg.nodes.iter().filter(|n| n.state == NodeState::Up).collect();
        let mut report = ScrubReport::default();

        // 1. Checksums: nodes drop corrupt chunks and report them.
        for n in &up {
            if let Ok(r) = self.http.post(format!("{}/scrub", owfs_auth::url(&n.url))).timeout(Duration::from_secs(600)).send().await {
                let bad: Vec<[u64; 4]> = r.json().await.unwrap_or_default();
                report.corrupt += bad.len();
            }
        }

        // 2. Referenced shards (metadata first, then inventories: anything
        //    referenced in this snapshot was stored before it was committed).
        let mut referenced: HashSet<(u32, ShardKey)> = HashSet::new();
        for (ino, stripe, loc) in self.meta.all_stripes().await? {
            for (i, &n) in loc.nodes.iter().enumerate() {
                if n != NO_NODE {
                    referenced.insert((n, (ino, stripe, loc.version, i as u8)));
                }
            }
        }
        let mut present: HashSet<(u32, ShardKey)> = HashSet::new();
        let mut scanned: HashSet<u32> = HashSet::new();
        for n in &up {
            let Ok(r) = self.http.get(format!("{}/inventory", owfs_auth::url(&n.url))).send().await else { continue };
            let Ok(inv) = r.json::<Vec<[u64; 4]>>().await else { continue };
            scanned.insert(n.id);
            for [ino, stripe, version, index] in inv {
                present.insert((n.id, (ino, stripe, version, index as u8)));
            }
        }

        // 3. Missing: referenced on a scanned node but not there.
        for (node, key) in &referenced {
            if scanned.contains(node) && !present.contains(&(*node, *key)) && self.missing.insert(*key) {
                report.missing += 1;
            }
        }

        // Write-ahead-log records not yet folded into stripes are live data
        // (a crashed writer's acknowledged writes): never collect them.
        let wals: HashMap<u64, owfs_meta::fs::Wal> = self.meta.wals().await?.into_iter().collect();
        let live_wal = |node: u32, (ino, stripe, version, _): ShardKey| {
            stripe & owfs_meta::fs::WAL_STRIPE != 0
                && wals.get(&ino).is_some_and(|w| {
                    stripe == owfs_meta::fs::WAL_STRIPE | w.epoch && version > w.applied && w.nodes.contains(&node)
                })
        };
        // Segment-log volumes: a chunk of a live epoch is live on the node
        // the epoch's placement names for its shard. Copies left on a node
        // the shard moved off (repair, rebalance) become orphans.
        let segs: HashMap<u64, HashMap<u64, Vec<u32>>> = self
            .meta
            .seglogs()
            .await?
            .into_iter()
            .map(|(ino, s)| (ino, s.epochs.into_iter().collect()))
            .collect();
        let live_seg = |node: u32, (ino, stripe, _, index): ShardKey| {
            stripe & owfs_meta::fs::WAL_STRIPE == 0
                && stripe & owfs_meta::fs::SEG_STRIPE != 0
                && segs
                    .get(&ino)
                    .and_then(|e| e.get(&(stripe & !owfs_meta::fs::SEG_STRIPE)))
                    .is_some_and(|nodes| nodes.get(index as usize) == Some(&node))
        };
        for k in present.iter() {
            if live_wal(k.0, k.1) || live_seg(k.0, k.1) {
                referenced.insert(*k);
            }
        }

        // 4. Orphans: present but unreferenced for longer than the grace.
        let now = Instant::now();
        self.orphan_seen.retain(|k, _| present.contains(k) && !referenced.contains(k));
        for k in present.difference(&referenced) {
            let first = *self.orphan_seen.entry(*k).or_insert(now);
            if now.duration_since(first) >= self.cfg.orphan_grace {
                let (node, (ino, stripe, version, index)) = *k;
                let c = ChunkId { stripe: StripeId { inode: ino, stripe }, version, index };
                self.data.delete_shard(node, &c).await;
                self.orphan_seen.remove(k);
                report.orphans_deleted += 1;
            }
        }
        if report != ScrubReport::default() {
            tracing::info!(?report, "scrub");
        }
        Ok(report)
    }
}
