//! The tier mover: copies cold units to object storage, releases their SSD
//! copies, compacts and garbage-collects objects, and rehydrates on demand.
//! See docs/design-tiering.md ("The mover").
//!
//! The mover is stateless as far as correctness goes: every decision is
//! committed through conditional metadata ops, and what it keeps locally
//! (when it first saw each unit, when a unit was last read) only delays
//! tiering if lost.

use crate::TierError;
use futures::stream::{FuturesUnordered, StreamExt};
use owfs_client::meta::MetaClient;
use owfs_client::tier::{self, IndexEntry, ObjIndex, BLOCK, KIND_EPOCH, KIND_GROUP};
use owfs_client::{seglog, Client, ClientError};
use owfs_core::{ChunkId, StripeId};
use owfs_meta::fs::{FsError, StripeLoc, TierRef, TierTarget, TierUnit, TierView, NO_NODE, SEG_STRIPE};
use owfs_s3::S3;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct MoverConfig {
    /// Wait this long after a release before deleting the SSD chunks
    /// (readers holding an old map refresh before that).
    pub release_grace: Duration,
    /// An unreferenced object is deleted once seen unreferenced this long
    /// (and written at least this long ago).
    pub gc_grace: Duration,
    /// Multipart part size and uploads in flight per object.
    pub part_size: usize,
    pub parallel: usize,
    /// Bytes copied per pass at most (a big first pass doesn't starve I/O).
    pub max_bytes_per_pass: u64,
    /// Objects whose live fraction is below this are rewritten.
    pub compact_below: f64,
    /// Where heat/age state is kept between runs (None: memory only).
    pub state_path: Option<PathBuf>,
    /// Poll chunk servers for read heat.
    pub heat: bool,
    /// Policies are hints: above this fraction of chunk-server capacity
    /// used, cold units of volumes with a policy are copied and released
    /// early (coldest first) until usage is back under `evict_to`. 1.0 = off.
    pub evict_above: f64,
    pub evict_to: f64,
}

impl Default for MoverConfig {
    fn default() -> Self {
        Self {
            release_grace: Duration::from_secs(300),
            gc_grace: Duration::from_secs(3600),
            part_size: 16 << 20,
            parallel: 4,
            max_bytes_per_pass: 64 << 30,
            compact_below: 0.5,
            state_path: None,
            heat: true,
            evict_above: 0.85,
            evict_to: 0.75,
        }
    }
}

/// What one pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct PassReport {
    pub copied_units: usize,
    pub copied_bytes: u64,
    pub objects_written: usize,
    pub released_units: usize,
    pub compacted_objects: usize,
    pub objects_deleted: usize,
    pub chunks_deleted: usize,
    /// Units released early because the SSDs were filling up.
    pub evicted_units: usize,
    pub errors: Vec<String>,
}

/// Heat/age of one unit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitState {
    /// Unix seconds: first seen (epochs), or last seen changing (groups).
    pub changed: u64,
    /// Unix seconds of the last read the chunk servers reported (0: none).
    pub read: u64,
    /// Fingerprint of a stripe group's versions.
    pub fp: u64,
}

/// (inode, 'e' epoch | 'u' 1 MiB unit of a stripe volume, number).
pub type UnitKey = (u64, char, u64);

/// Tiering selection unit of stripe volumes (WEKA's 1 MB): as many
/// stripes as make about 1 MiB, at least one.
pub const UNIT_BYTES: u64 = tier::PIECE;
/// Cold units of a volume are packed into objects of at most this size.
pub const OBJECT_BYTES: u64 = 64 << 20;
/// Stripe versions released per metadata op at most.
const RELEASE_BATCH: usize = 1024;

/// Stripes per selection unit for stripes of `stripe_bytes`.
pub fn unit_stripes(stripe_bytes: u64) -> u64 {
    (UNIT_BYTES / stripe_bytes.max(1)).max(1)
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Persisted {
    units: Vec<(UnitKey, UnitState)>,
}

/// One chunk server's `/heat` answer.
#[derive(Debug, Default, Deserialize)]
struct Heat {
    #[serde(default)]
    overflow: bool,
    /// (inode, unit, unix secs): unit = epoch for segment chunks, stripe
    /// group for stripe chunks.
    #[serde(default)]
    keys: Vec<(u64, u64, u64)>,
}

pub struct Mover {
    meta: MetaClient,
    data: Client,
    cfg: MoverConfig,
    http: reqwest::Client,
    units: HashMap<UnitKey, UnitState>,
    /// Chunks of released units, deleted once their grace has passed.
    /// (released at, chunks, bytes they take on the chunk servers).
    doomed: Vec<(Instant, Vec<(u32, ChunkId)>, u64)>,
    /// Unreferenced objects and when they were first seen so.
    unreferenced: HashMap<(String, String), Instant>,
    clients: HashMap<String, S3>,
    /// Test clock: seconds added to the real time.
    clock_offset: u64,
    /// When the mover itself read a unit (copying it), in wall-clock
    /// seconds: heat from those reads isn't a user's read.
    own_reads: HashMap<UnitKey, (u64, u64)>,
    /// Stripes per selection unit, per stripe volume (from its layout).
    unit_size: HashMap<u64, u64>,
}

impl Mover {
    pub fn new(meta: MetaClient, data: Client, cfg: MoverConfig) -> Self {
        data.ensure_tier(&meta);
        let mut m = Self {
            meta,
            data,
            http: owfs_auth::http_builder().timeout(Duration::from_secs(30)).build().expect("http client"),
            cfg,
            units: HashMap::new(),
            doomed: Vec::new(),
            unreferenced: HashMap::new(),
            clients: HashMap::new(),
            clock_offset: 0,
            own_reads: HashMap::new(),
            unit_size: HashMap::new(),
        };
        m.load_state();
        m
    }

    /// Use this S3 client for target `name` instead of local credentials.
    pub fn add_target(&mut self, name: &str, s3: S3) {
        if let Some(t) = self.data.tier() {
            t.add_target(name, s3.clone());
        }
        self.clients.insert(name.to_string(), s3);
    }

    /// Tests: pretend `secs` more have passed.
    pub fn advance_clock(&mut self, secs: u64) {
        self.clock_offset += secs;
    }

    fn now(&self) -> u64 {
        owfs_s3::time::now_secs() + self.clock_offset
    }

    pub fn unit_state(&self, k: &UnitKey) -> Option<UnitState> {
        self.units.get(k).copied()
    }

    fn load_state(&mut self) {
        let Some(p) = &self.cfg.state_path else { return };
        match std::fs::read(p) {
            Ok(b) => match serde_json::from_slice::<Persisted>(&b) {
                Ok(s) => self.units = s.units.into_iter().collect(),
                Err(e) => tracing::warn!(path = %p.display(), error = %e, "ignoring unreadable tier state"),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => tracing::warn!(path = %p.display(), error = %e, "can't read tier state"),
        }
    }

    fn save_state(&self) {
        let Some(p) = &self.cfg.state_path else { return };
        let mut units: Vec<_> = self.units.iter().map(|(k, v)| (*k, *v)).collect();
        units.sort_by_key(|u| u.0);
        let tmp = p.with_extension("tmp");
        let r = serde_json::to_vec(&Persisted { units })
            .map_err(std::io::Error::other)
            .and_then(|b| std::fs::write(&tmp, b))
            .and_then(|()| std::fs::rename(&tmp, p));
        if let Err(e) = r {
            tracing::warn!(path = %p.display(), error = %e, "can't save tier state");
        }
    }

    async fn s3(&mut self, name: &str, targets: &[(String, TierTarget)]) -> Result<S3, TierError> {
        if let Some(c) = self.clients.get(name) {
            return Ok(c.clone());
        }
        let t = targets.iter().find(|(n, _)| n == name).map(|(_, t)| t).ok_or_else(|| TierError::Other(format!("unknown tier target {name}")))?;
        let c = tier::s3_for(name, t)?;
        self.clients.insert(name.to_string(), c.clone());
        Ok(c)
    }

    /// The data client for one file: its own EC layout (files may differ
    /// from the cluster default). The cluster's when the inode is gone (a
    /// linked clone keeps its deleted origin's stripes alive; clones share
    /// their origin's layout, but we can't look it up any more).
    async fn client_for(&self, ino: u64) -> Result<Client, TierError> {
        match self.meta.inode(ino).await {
            Ok(i) => Ok(self.data.for_inode(&i)?),
            Err(ClientError::Fs(FsError::NotFound)) => Ok(self.data.clone()),
            Err(e) => Err(e.into()),
        }
    }

    // ------------------------------------------------------------- heat

    /// Drain every chunk server's read heat into the unit table.
    async fn poll_heat(&mut self) {
        if !self.cfg.heat {
            return;
        }
        let Ok(cfg) = self.meta.config().await else { return };
        let now = self.now();
        let mut overflow = false;
        for n in cfg.nodes.iter().filter(|n| n.state == owfs_meta::fs::NodeState::Up) {
            let r = self.http.get(format!("{}/heat?drain=1", n.url.trim_end_matches('/'))).send().await;
            let Ok(r) = r else { continue };
            if !r.status().is_success() {
                continue; // an older chunk server: no heat
            }
            let Ok(h) = r.json::<Heat>().await else { continue };
            overflow |= h.overflow;
            for (ino, unit, secs) in h.keys {
                // A segment chunk's stripe carries SEG_STRIPE | epoch.
                // Segment chunks: SEG_STRIPE | epoch. Stripe chunks: the stripe.
                let key = if unit & SEG_STRIPE != 0 {
                    (ino, 'e', unit & !SEG_STRIPE)
                } else {
                    (ino, 'u', unit / self.unit_size.get(&ino).copied().unwrap_or(1))
                };
                if self.own_reads.get(&key).is_some_and(|&(a, b)| secs + 1 >= a && secs <= b + 1) {
                    continue; // our own copy reading it
                }
                let secs = secs + self.clock_offset;
                let e = self.units.entry(key).or_insert(UnitState { changed: now, ..Default::default() });
                e.read = e.read.max(secs.min(now));
            }
        }
        self.own_reads.clear();
        if overflow {
            // Some reads weren't recorded: treat everything as just read.
            tracing::warn!("chunk server heat overflowed; treating every unit as read now");
            for u in self.units.values_mut() {
                u.read = now;
            }
        }
    }

    /// Seconds since a unit was last written or read (first sight counts as
    /// a write, so a new mover never tiers early).
    fn cold_for(&mut self, key: UnitKey, fp: u64) -> u64 {
        let now = self.now();
        let e = self.units.entry(key).or_insert(UnitState { changed: now, read: 0, fp });
        if e.fp != fp {
            e.fp = fp;
            e.changed = now;
        }
        now.saturating_sub(e.changed.max(e.read))
    }

    // ------------------------------------------------------------- pass

    /// One pass: heat, copy, release, compact, collect garbage, delete the
    /// chunks of earlier releases whose grace is over.
    pub async fn pass(&mut self) -> Result<PassReport, TierError> {
        let mut rep = PassReport::default();
        self.poll_heat().await;
        let view = self.meta.tier_view().await?;
        if let Ok(cfg) = self.meta.config().await {
            self.data.update_nodes(&cfg.nodes);
        }
        for v in view.volumes.iter().filter(|v| v.seg.is_none()) {
            if let Some(l) = v.layout {
                self.unit_size.insert(v.ino, unit_stripes(l.data as u64 * l.chunk_size as u64));
            }
        }
        let mut budget = self.cfg.max_bytes_per_pass;
        let mut seen: HashSet<UnitKey> = HashSet::new();
        for v in &view.volumes {
            let Some(p) = v.policy.clone() else { continue };
            if !view.targets.iter().any(|(n, _)| *n == p.target) {
                continue;
            }
            let r = match &v.seg {
                Some(seg) => self.segment_volume(&view, v.ino, seg, &p, &mut budget, &mut rep, &mut seen).await,
                None => self.stripe_volume(&view, v.ino, &p, &mut budget, &mut rep, &mut seen).await,
            };
            if let Err(e) = r {
                tracing::warn!(ino = v.ino, error = %e, "tiering a volume failed");
                rep.errors.push(format!("volume {}: {e}", v.ino));
            }
        }
        if let Err(e) = self.evict_if_full(&mut rep).await {
            rep.errors.push(format!("evict: {e}"));
        }
        // Forget units that no longer exist (or lost their policy).
        self.units.retain(|k, _| seen.contains(k));
        // GC needs every reference, including the objects this pass wrote.
        let view = self.meta.tier_view().await?;
        if let Err(e) = self.compact_and_gc(&view, &mut rep).await {
            rep.errors.push(format!("gc: {e}"));
        }
        self.purge(&mut rep, false).await;
        self.save_state();
        if rep.copied_units + rep.released_units + rep.objects_deleted + rep.compacted_objects + rep.chunks_deleted > 0 {
            tracing::info!(?rep, "tier pass");
        }
        Ok(rep)
    }

    /// Chunk-server bytes (used, total) over Up nodes, minus what released
    /// units still occupy until their grace ends (already accounted for).
    async fn usage(&self) -> Result<(u64, u64), TierError> {
        let cfg = self.meta.config().await?;
        let (mut used, mut total) = (0u64, 0u64);
        for n in cfg.nodes.iter().filter(|n| n.state == owfs_meta::fs::NodeState::Up) {
            let Ok(r) = self.http.get(format!("{}/usage", n.url.trim_end_matches('/'))).send().await else { continue };
            let Ok(v) = r.json::<serde_json::Value>().await else { continue };
            used += v["used_bytes"].as_u64().unwrap_or(0);
            total += v["total_bytes"].as_u64().unwrap_or(0);
        }
        let pending: u64 = self.doomed.iter().map(|d| d.2).sum();
        Ok((used.saturating_sub(pending), total))
    }

    /// Policies are hints (WEKA): when the SSDs fill past `evict_above`,
    /// release cold units of volumes with a policy early, coldest first,
    /// copying them first if needed, until usage would be under `evict_to`.
    async fn evict_if_full(&mut self, rep: &mut PassReport) -> Result<(), TierError> {
        if self.cfg.evict_above >= 1.0 {
            return Ok(());
        }
        let (used, total) = self.usage().await?;
        if total == 0 || (used as f64) < self.cfg.evict_above * total as f64 {
            return Ok(());
        }
        let mut need = used.saturating_sub((self.cfg.evict_to * total as f64) as u64);
        tracing::warn!(used, total, need, "chunk servers filling up: releasing cold data early");
        let view = self.meta.tier_view().await?;
        // Candidates: (coldness, unit). Epochs: sealed, not newest/checkpoint.
        // Stripe groups: their unreleased versions.
        enum Cand {
            Epoch { ino: u64, epoch: u64, nodes: Vec<u32>, last: u64, tiered: bool, target: String, width: u64, data: u64 },
            Unit { ino: u64, members: Vec<(u64, StripeLoc)>, width: u64, data: u64, sb: u64 },
        }
        let mut cands: Vec<(u64, Cand)> = Vec::new();
        for v in &view.volumes {
            let Some(p) = &v.policy else { continue };
            let (width, data) = v.layout.map_or((6, 4), |l| (l.data as u64 + l.parity as u64, l.data as u64));
            match &v.seg {
                Some(seg) => {
                    let newest = seg.epochs.last().map(|e| e.0);
                    let ckpt = seg.checkpoint.map(|c| c.epoch);
                    for (epoch, nodes) in &seg.epochs {
                        let Some(last) = seg.sealed(*epoch) else { continue };
                        if Some(*epoch) == newest || Some(*epoch) == ckpt || last == 0 || nodes.is_empty() {
                            continue;
                        }
                        let cold = self.cold_for((v.ino, 'e', *epoch), 0);
                        let c = Cand::Epoch { ino: v.ino, epoch: *epoch, nodes: nodes.clone(), last, tiered: seg.tier(*epoch).is_some(), target: p.target.clone(), width, data };
                        cands.push((cold, c));
                    }
                }
                None => {
                    let sb = v.layout.map_or(1 << 20, |l| l.data as u64 * l.chunk_size as u64);
                    for (u, members) in self.units_of(&view, v.ino) {
                        let members: Vec<(u64, StripeLoc)> = members.into_iter().filter(|(_, l)| !l.nodes.is_empty()).collect();
                        if members.is_empty() {
                            continue;
                        }
                        let fp = Self::fingerprint(&members);
                        let cold = self.cold_for((v.ino, 'u', u), fp);
                        cands.push((cold, Cand::Unit { ino: v.ino, members, width, data, sb }));
                    }
                }
            }
        }
        cands.sort_by_key(|c| std::cmp::Reverse(c.0)); // coldest first
        let mut picked: BTreeMap<u64, Vec<(Vec<(u64, StripeLoc)>, u64)>> = BTreeMap::new();
        for (_, c) in cands {
            if need == 0 {
                break;
            }
            match c {
                Cand::Epoch { ino, epoch, nodes, last, tiered, target, width, data } => {
                    let bytes = if tiered {
                        let seg = self.meta.inode(ino).await?.seg.unwrap_or_default();
                        seg.tier(epoch).map_or(0, |r| r.len)
                    } else {
                        match self.copy_epoch(&view, ino, epoch, &nodes, last, &target).await {
                            Ok(b) => {
                                rep.copied_units += 1;
                                rep.objects_written += 1;
                                rep.copied_bytes += b;
                                b
                            }
                            Err(e) => {
                                rep.errors.push(format!("evict volume {ino} epoch {epoch}: {e}"));
                                continue;
                            }
                        }
                    };
                    match self.meta.tier_release(vec![(TierUnit::Epoch { ino, epoch }, nodes.clone())]).await {
                        Ok(()) => {
                            let freed = bytes * width / data.max(1);
                            let chunks = (1..=last)
                                .flat_map(|s| {
                                    nodes.iter().enumerate().filter(|(_, &n)| n != NO_NODE).map(move |(i, &n)| {
                                        (n, ChunkId { stripe: StripeId { inode: ino, stripe: SEG_STRIPE | epoch }, version: s, index: i as u8 })
                                    })
                                })
                                .collect();
                            self.doomed.push((Instant::now(), chunks, freed));
                            rep.released_units += 1;
                            rep.evicted_units += 1;
                            need = need.saturating_sub(freed);
                        }
                        Err(ClientError::Fs(FsError::Stale | FsError::Busy)) => {}
                        Err(e) => rep.errors.push(format!("evict release volume {ino} epoch {epoch}: {e}")),
                    }
                }
                Cand::Unit { ino, members, width, data, sb } => {
                    // Executed per volume below (packed into objects).
                    need = need.saturating_sub(members.len() as u64 * sb * width / data.max(1));
                    picked.entry(ino).or_default().push((members, sb * width / data.max(1)));
                }
            }
        }
        // Stripe units picked: copy what isn't copied yet (packed), release all.
        let targets: HashMap<u64, String> = view.volumes.iter().filter_map(|v| v.policy.as_ref().map(|p| (v.ino, p.target.clone()))).collect();
        for (ino, units) in picked {
            let mut budget = u64::MAX;
            let all: Vec<(u64, StripeLoc)> = units.iter().flat_map(|(m, _)| m.iter().cloned()).collect();
            let per = units.first().map_or(0, |u| u.1);
            let todo: Vec<(u64, StripeLoc)> = all.iter().filter(|(_, l)| l.tier.is_none()).cloned().collect();
            let errors = rep.errors.len();
            self.copy_packed(&view, ino, todo, &targets[&ino], &mut budget, rep).await;
            if rep.errors.len() > errors {
                continue; // don't release what may not have been copied
            }
            let rel: Vec<(TierUnit, Vec<u32>)> = all.iter().map(|(s, l)| (TierUnit::Stripe { ino, stripe: *s, version: l.version }, l.nodes.clone())).collect();
            let n = self.release_stripes(ino, rel, rep, per).await;
            rep.released_units += n;
            rep.evicted_units += n;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn segment_volume(
        &mut self,
        view: &TierView,
        ino: u64,
        seg: &owfs_meta::fs::SegLog,
        p: &owfs_meta::fs::TierPolicy,
        budget: &mut u64,
        rep: &mut PassReport,
        seen: &mut HashSet<UnitKey>,
    ) -> Result<(), TierError> {
        let newest = seg.epochs.last().map(|e| e.0);
        let ckpt = seg.checkpoint.map(|c| c.epoch);
        for (epoch, nodes) in &seg.epochs {
            let Some(last) = seg.sealed(*epoch) else { continue };
            if Some(*epoch) == newest || Some(*epoch) == ckpt || last == 0 {
                continue;
            }
            let key = (ino, 'e', *epoch);
            seen.insert(key);
            let cold = self.cold_for(key, 0);
            match seg.tier(*epoch) {
                None if cold >= p.copy_after_secs && *budget > 0 && !nodes.is_empty() => {
                    match self.copy_epoch(view, ino, *epoch, nodes, last, &p.target).await {
                        Ok(bytes) => {
                            *budget = budget.saturating_sub(bytes);
                            rep.copied_units += 1;
                            rep.objects_written += 1;
                            rep.copied_bytes += bytes;
                        }
                        Err(e) => rep.errors.push(format!("volume {ino} epoch {epoch}: {e}")),
                    }
                }
                Some(_) if p.release_after_secs > 0 && cold >= p.release_after_secs && !nodes.is_empty() => {
                    let u = TierUnit::Epoch { ino, epoch: *epoch };
                    match self.meta.tier_release(vec![(u, nodes.clone())]).await {
                        Ok(()) => {
                            rep.released_units += 1;
                            let chunks = (1..=last)
                                .flat_map(|s| {
                                    nodes.iter().enumerate().filter(|(_, &n)| n != NO_NODE).map(move |(i, &n)| {
                                        (n, ChunkId { stripe: StripeId { inode: ino, stripe: SEG_STRIPE | epoch }, version: s, index: i as u8 })
                                    })
                                })
                                .collect();
                            self.doomed.push((Instant::now(), chunks, 0));
                        }
                        Err(ClientError::Fs(FsError::Stale | FsError::Busy)) => {} // changed meanwhile: next pass
                        Err(e) => rep.errors.push(format!("release volume {ino} epoch {epoch}: {e}")),
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Copy one sealed epoch: every segment's slots, streamed into one
    /// object, then `TierCopied`. Returns bytes uploaded.
    async fn copy_epoch(&mut self, view: &TierView, ino: u64, epoch: u64, nodes: &[u32], last: u64, target: &str) -> Result<u64, TierError> {
        let s3 = self.s3(target, &view.targets).await?;
        let t = &view.targets.iter().find(|(n, _)| n == target).unwrap().1;
        let key = tier::object_key(t, ino, &format!("e{epoch}"));
        let data = self.client_for(ino).await?;
        let started = owfs_s3::time::now_secs();
        let mut up = s3.upload(&key, self.cfg.part_size, self.cfg.parallel);
        let mut idx = ObjIndex { kind: KIND_EPOCH, ino, unit: epoch, entries: Vec::new(), crcs: Vec::new() };
        let r: Result<(), TierError> = async {
            // A few segments read ahead while uploading.
            let mut reads = FuturesUnordered::new();
            let mut next = 1u64;
            let mut ready: BTreeMap<u64, Option<Vec<u8>>> = BTreeMap::new();
            let mut want = 1u64;
            while want <= last {
                while next <= last && reads.len() < 8 {
                    let (data, s) = (&data, next);
                    reads.push(async move { (s, seglog::read_segment_slots(data, ino, epoch, s, nodes).await) });
                    next += 1;
                }
                if let Some((s, slots)) = reads.next().await {
                    ready.insert(s, slots);
                }
                while let Some(slots) = ready.remove(&want) {
                    let slots = slots.ok_or_else(|| TierError::Other(format!("segment {want} unreadable")))?;
                    let first = idx.crcs.len() as u64;
                    idx.crcs.extend(slots.chunks(BLOCK).map(crc32c::crc32c));
                    idx.entries.push(IndexEntry::Segment { seg: want, first, slots: (slots.len() / BLOCK) as u32 });
                    up.write(&slots).await.map_err(tier::s3_err)?;
                    want += 1;
                }
            }
            Ok(())
        }
        .await;
        if let Err(e) = r {
            up.abort().await;
            return Err(e);
        }
        self.own_reads.insert((ino, 'e', epoch), (started, owfs_s3::time::now_secs()));
        let (tail, crc) = idx.encode();
        up.write(&tail).await.map_err(tier::s3_err)?;
        let len = up.finish().await.map_err(tier::s3_err)?;
        let tref = TierRef { target: target.into(), key: key.clone(), off: 0, len, crc };
        match self.meta.tier_copied(vec![(TierUnit::Epoch { ino, epoch }, tref)], None).await {
            Ok(()) => Ok(len),
            Err(e) => {
                let _ = s3.delete(&key).await; // never referenced
                Err(e.into())
            }
        }
    }

    /// A stripe volume's versions grouped by selection unit.
    fn units_of(&self, view: &TierView, ino: u64) -> BTreeMap<u64, Vec<(u64, StripeLoc)>> {
        let us = self.unit_size.get(&ino).copied().unwrap_or(1);
        let mut units: BTreeMap<u64, Vec<(u64, StripeLoc)>> = BTreeMap::new();
        for (_, stripe, loc) in view.stripes.iter().filter(|(o, _, _)| *o == ino) {
            units.entry(stripe / us).or_default().push((*stripe, loc.clone()));
        }
        units
    }

    fn fingerprint(members: &[(u64, StripeLoc)]) -> u64 {
        members.iter().fold(0u64, |a, (s, l)| owfs_core::mix64(a ^ owfs_core::mix64(s ^ l.version.rotate_left(17))))
    }

    #[allow(clippy::too_many_arguments)]
    async fn stripe_volume(
        &mut self,
        view: &TierView,
        ino: u64,
        p: &owfs_meta::fs::TierPolicy,
        budget: &mut u64,
        rep: &mut PassReport,
        seen: &mut HashSet<UnitKey>,
    ) -> Result<(), TierError> {
        let mut to_copy: Vec<(u64, StripeLoc)> = Vec::new();
        let mut to_release: Vec<(TierUnit, Vec<u32>)> = Vec::new();
        for (u, members) in self.units_of(view, ino) {
            let key = (ino, 'u', u);
            seen.insert(key);
            let cold = self.cold_for(key, Self::fingerprint(&members));
            if cold >= p.copy_after_secs {
                to_copy.extend(members.iter().filter(|(_, l)| l.tier.is_none() && !l.nodes.is_empty()).cloned());
            }
            if p.release_after_secs > 0 && cold >= p.release_after_secs {
                to_release.extend(
                    members
                        .iter()
                        .filter(|(_, l)| l.tier.is_some() && !l.nodes.is_empty())
                        .map(|(s, l)| (TierUnit::Stripe { ino, stripe: *s, version: l.version }, l.nodes.clone())),
                );
            }
        }
        self.copy_packed(view, ino, to_copy, &p.target, budget, rep).await;
        let n = self.release_stripes(ino, to_release, rep, 0).await;
        rep.released_units += n;
        Ok(())
    }

    /// Copy stripe versions of a volume into objects of at most
    /// `OBJECT_BYTES`, in stripe order, within `budget`.
    async fn copy_packed(&mut self, view: &TierView, ino: u64, mut members: Vec<(u64, StripeLoc)>, target: &str, budget: &mut u64, rep: &mut PassReport) {
        if members.is_empty() {
            return;
        }
        let sb = match self.client_for(ino).await {
            Ok(d) => d.layout().stripe_bytes() as u64,
            Err(e) => {
                rep.errors.push(format!("volume {ino}: {e}"));
                return;
            }
        };
        members.sort_by_key(|(s, l)| (*s, l.version));
        let per_object = (OBJECT_BYTES / sb).max(1) as usize;
        for pack in members.chunks(per_object) {
            if *budget == 0 {
                break;
            }
            match self.copy_group(view, ino, pack[0].0, pack, target, None).await {
                Ok(bytes) => {
                    *budget = budget.saturating_sub(bytes);
                    rep.copied_units += pack.len();
                    rep.objects_written += 1;
                    rep.copied_bytes += bytes;
                }
                Err(e) => rep.errors.push(format!("volume {ino} stripes from {}: {e}", pack[0].0)),
            }
        }
    }

    /// Release copied stripe versions (batched ops; conditional on their
    /// nodes). Schedules their chunks for deletion, each version counted as
    /// `bytes_each` toward pending frees. Returns versions released.
    async fn release_stripes(&mut self, ino: u64, rel: Vec<(TierUnit, Vec<u32>)>, rep: &mut PassReport, bytes_each: u64) -> usize {
        let mut done = 0;
        for batch in rel.chunks(RELEASE_BATCH) {
            match self.meta.tier_release(batch.to_vec()).await {
                Ok(()) => {
                    let chunks = batch
                        .iter()
                        .flat_map(|(u, nodes)| {
                            let TierUnit::Stripe { ino, stripe, version } = *u else { unreachable!() };
                            nodes.iter().enumerate().filter(|(_, &n)| n != NO_NODE).map(move |(i, &n)| {
                                (n, ChunkId { stripe: StripeId { inode: ino, stripe }, version, index: i as u8 })
                            })
                        })
                        .collect();
                    self.doomed.push((Instant::now(), chunks, bytes_each * batch.len() as u64));
                    done += batch.len();
                }
                Err(ClientError::Fs(FsError::Stale | FsError::Busy)) => {} // changed meanwhile: next pass
                Err(e) => rep.errors.push(format!("release volume {ino}: {e}")),
            }
        }
        done
    }

    /// Copy stripe versions into one object, named after its first stripe
    /// `g` (`old`: the object they're being moved out of, when compacting).
    /// Returns bytes uploaded.
    async fn copy_group(&mut self, view: &TierView, ino: u64, g: u64, members: &[(u64, StripeLoc)], target: &str, old: Option<&str>) -> Result<u64, TierError> {
        let s3 = self.s3(target, &view.targets).await?;
        let t = view.targets.iter().find(|(n, _)| n == target).unwrap().1.clone();
        let key = tier::object_key(&t, ino, &format!("g{g}"));
        let started = owfs_s3::time::now_secs();
        let data = self.client_for(ino).await?;
        let sb = data.layout().stripe_bytes();
        let mut up = s3.upload(&key, self.cfg.part_size, self.cfg.parallel);
        let mut idx = ObjIndex { kind: KIND_GROUP, ino, unit: g, entries: Vec::new(), crcs: Vec::new() };
        let mut units = Vec::new();
        let r: Result<(), TierError> = async {
            for (stripe, loc) in members {
                let bytes = data.read_stripe(ino, *stripe, loc, sb).await?;
                let first = idx.crcs.len() as u64;
                let mut padded = bytes.clone();
                padded.resize(bytes.len().div_ceil(BLOCK) * BLOCK, 0);
                idx.crcs.extend(padded.chunks(BLOCK).map(crc32c::crc32c));
                idx.entries.push(IndexEntry::Stripe { stripe: *stripe, version: loc.version, first, bytes: bytes.len() as u32 });
                up.write(&padded).await.map_err(tier::s3_err)?;
                let tref = TierRef { target: target.into(), key: key.clone(), off: first * BLOCK as u64, len: bytes.len() as u64, crc: crc32c::crc32c(&bytes) };
                units.push((TierUnit::Stripe { ino, stripe: *stripe, version: loc.version }, tref));
            }
            Ok(())
        }
        .await;
        if let Err(e) = r {
            up.abort().await;
            return Err(e);
        }
        let us = self.unit_size.get(&ino).copied().unwrap_or(1);
        let done = owfs_s3::time::now_secs();
        for (s, _) in members {
            self.own_reads.insert((ino, 'u', s / us), (started, done));
        }
        let (tail, _) = idx.encode();
        up.write(&tail).await.map_err(tier::s3_err)?;
        let len = up.finish().await.map_err(tier::s3_err)?;
        match self.meta.tier_copied(units, old.map(String::from)).await {
            Ok(()) => Ok(len),
            Err(e) => {
                let _ = s3.delete(&key).await;
                Err(e.into())
            }
        }
    }

    // ------------------------------------------------- compaction and GC

    /// Rewrite mostly-dead stripe-group objects; delete objects nothing
    /// references (after a grace period).
    async fn compact_and_gc(&mut self, view: &TierView, rep: &mut PassReport) -> Result<(), TierError> {
        // Live bytes per (target, key).
        let mut live: HashMap<(String, String), u64> = HashMap::new();
        let mut members: HashMap<(String, String), Vec<(u64, u64, StripeLoc)>> = HashMap::new();
        for (owner, stripe, loc) in &view.stripes {
            if let Some(r) = &loc.tier {
                *live.entry((r.target.clone(), r.key.clone())).or_default() += r.len;
                members.entry((r.target.clone(), r.key.clone())).or_default().push((*owner, *stripe, loc.clone()));
            }
        }
        for v in &view.volumes {
            for (_, r) in v.seg.iter().flat_map(|s| s.tiered.iter()) {
                *live.entry((r.target.clone(), r.key.clone())).or_default() += r.len;
            }
        }
        let now = Instant::now();
        let referenced: HashSet<(String, String)> = live.keys().cloned().collect();
        for (name, t) in view.targets.clone() {
            let s3 = match self.s3(&name, &view.targets).await {
                Ok(s) => s,
                Err(e) => {
                    rep.errors.push(format!("target {name}: {e}"));
                    continue;
                }
            };
            let objects = s3.list(&format!("{}tier/v1/", t.prefix)).await.map_err(tier::s3_err)?;
            let wall = owfs_s3::time::now_secs();
            for o in objects {
                let k = (name.clone(), o.key.clone());
                if referenced.contains(&k) {
                    self.unreferenced.remove(&k);
                    // Compact a group object that's mostly dead.
                    let l = live[&k];
                    let group = o.key.rsplit('/').next().is_some_and(|f| f.starts_with('g'));
                    if group && o.size > (1 << 20) && (l as f64) < self.cfg.compact_below * o.size as f64 {
                        let ms = members.get(&k).cloned().unwrap_or_default();
                        let Some(&(owner, stripe, _)) = ms.first() else { continue };
                        // Every member is one owner's group (objects are per group).
                        let locs: Vec<(u64, StripeLoc)> = ms.iter().map(|(_, s, l)| (*s, l.clone())).collect();
                        let _ = stripe;
                        let first = locs.iter().map(|(s, _)| *s).min().unwrap_or(0);
                        match self.copy_group(view, owner, first, &locs, &name, Some(&o.key)).await {
                            Ok(_) => rep.compacted_objects += 1,
                            Err(e) => rep.errors.push(format!("compact {}: {e}", o.key)),
                        }
                    }
                    continue;
                }
                let first = *self.unreferenced.entry(k.clone()).or_insert(now);
                let old_enough = wall.saturating_sub(o.last_modified) >= self.cfg.gc_grace.as_secs();
                if now.duration_since(first) >= self.cfg.gc_grace && old_enough {
                    match s3.delete(&o.key).await {
                        Ok(()) => {
                            rep.objects_deleted += 1;
                            self.unreferenced.remove(&k);
                        }
                        Err(e) => rep.errors.push(format!("delete {}: {e}", o.key)),
                    }
                }
            }
        }
        Ok(())
    }

    /// Delete the chunks of released units once their grace is over (all of
    /// them when `force`).
    async fn purge(&mut self, rep: &mut PassReport, force: bool) {
        let grace = self.cfg.release_grace;
        let (due, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut self.doomed).into_iter().partition(|d| force || d.0.elapsed() >= grace);
        self.doomed = keep;
        for (_, chunks, _) in due {
            let mut dels = FuturesUnordered::new();
            for (n, c) in chunks {
                let data = &self.data;
                dels.push(async move { data.delete_shard(n, &c).await });
                while dels.len() >= 64 {
                    dels.next().await;
                    rep.chunks_deleted += 1;
                }
            }
            while dels.next().await.is_some() {
                rep.chunks_deleted += 1;
            }
        }
    }

    /// Delete released chunks now, ignoring the grace (tests, shutdown).
    pub async fn purge_now(&mut self) -> usize {
        let mut rep = PassReport::default();
        self.purge(&mut rep, true).await;
        rep.chunks_deleted
    }

    // ---------------------------------------------------------- rehydrate

    /// Write every released unit of a volume back to chunk servers. Returns
    /// units rehydrated. (Clear the volume's policy first, or a later pass
    /// may release them again.)
    pub async fn rehydrate(&mut self, ino: u64) -> Result<usize, TierError> {
        let view = self.meta.tier_view().await?;
        if let Ok(cfg) = self.meta.config().await {
            self.data.update_nodes(&cfg.nodes);
        }
        let reader = self.data.tier().expect("installed in new()");
        let data = self.client_for(ino).await?;
        let mut done = 0;
        if let Some(seg) = view.volumes.iter().find(|v| v.ino == ino).and_then(|v| v.seg.clone()) {
            for (epoch, _) in seg.epochs.iter().filter(|(_, n)| n.is_empty()) {
                let Some(r) = seg.tier(*epoch).cloned() else { continue };
                let width = data.layout().width();
                let place: Vec<u32> = data.up_candidates(StripeId { inode: ino, stripe: SEG_STRIPE | epoch }).into_iter().take(width).collect();
                if place.len() < width {
                    return Err(TierError::Other(format!("need {width} up nodes to rehydrate, have {}", place.len())));
                }
                let idx = reader.index(&r).await?;
                for e in &idx.entries {
                    let IndexEntry::Segment { seg: s, .. } = *e else { continue };
                    let slots = reader.read_segment(&r, s).await?.ok_or_else(|| TierError::Other(format!("segment {s} missing from {}", r.key)))?;
                    let shards = seglog::segment_shards(&data, ino, *epoch, s, &slots)?;
                    let puts = shards.into_iter().zip(&place).map(|((c, b), &n)| {
                        let data = &data;
                        async move { data.put_shard(n, &c, b).await }
                    });
                    if !futures::future::join_all(puts).await.into_iter().all(|ok| ok) {
                        return Err(TierError::Other(format!("volume {ino} epoch {epoch}: writing shards failed")));
                    }
                }
                match self.meta.tier_rehydrate(vec![(TierUnit::Epoch { ino, epoch: *epoch }, place)]).await {
                    Ok(()) => done += 1,
                    Err(ClientError::Fs(FsError::Stale)) => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        let released: Vec<(u64, StripeLoc)> =
            view.stripes.iter().filter(|(o, _, l)| *o == ino && l.nodes.is_empty() && l.tier.is_some()).map(|(_, s, l)| (*s, l.clone())).collect();
        let sb = data.layout().stripe_bytes();
        for (stripe, loc) in released {
            let bytes = reader.read_stripe(loc.tier.as_ref().unwrap(), sb).await?;
            let nodes = data.write_stripe(ino, stripe, loc.version, &bytes).await?;
            match self.meta.tier_rehydrate(vec![(TierUnit::Stripe { ino, stripe, version: loc.version }, nodes.clone())]).await {
                Ok(()) => done += 1,
                Err(ClientError::Fs(FsError::Stale)) => {
                    let _ = data.delete_stripe(ino, stripe, loc.version, &nodes).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(done)
    }
}

/// Per-volume summary for `owfsctl tier status`.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct VolumeTierStatus {
    pub ino: u64,
    pub policy: Option<owfs_meta::fs::TierPolicy>,
    /// Units only on SSD, on SSD and in S3, only in S3.
    pub ssd: usize,
    pub copied: usize,
    pub released: usize,
    /// Bytes in objects referenced by this volume's units.
    pub object_bytes: u64,
}

/// Tiering state of every volume the view covers.
pub fn status(view: &TierView) -> Vec<VolumeTierStatus> {
    let mut out: BTreeMap<u64, VolumeTierStatus> = BTreeMap::new();
    for v in &view.volumes {
        let s = out.entry(v.ino).or_insert(VolumeTierStatus { ino: v.ino, policy: v.policy.clone(), ..Default::default() });
        if let Some(seg) = &v.seg {
            for (e, nodes) in &seg.epochs {
                match (seg.tier(*e), nodes.is_empty()) {
                    (None, _) => s.ssd += 1,
                    (Some(r), false) => {
                        s.copied += 1;
                        s.object_bytes += r.len;
                    }
                    (Some(r), true) => {
                        s.released += 1;
                        s.object_bytes += r.len;
                    }
                }
            }
        }
    }
    for (owner, _, loc) in &view.stripes {
        let s = out.entry(*owner).or_insert(VolumeTierStatus { ino: *owner, ..Default::default() });
        match (&loc.tier, loc.nodes.is_empty()) {
            (None, _) => s.ssd += 1,
            (Some(r), false) => {
                s.copied += 1;
                s.object_bytes += r.len;
            }
            (Some(r), true) => {
                s.released += 1;
                s.object_bytes += r.len;
            }
        }
    }
    out.into_values().collect()
}
