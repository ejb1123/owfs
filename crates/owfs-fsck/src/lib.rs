//! Offline consistency check of an owfs cluster: metadata journals and
//! every chunk store, with the cluster stopped. See
//! docs/design-drain-fsck.md (part 2) and `owfs-fsck --help`.
//!
//! Without `repair` nothing is written: opening a journal or a chunk store
//! only reads (the exclusive device lock still makes sure no server has it
//! open). With `repair`, only actions that need no metadata change:
//! rebuilding a missing or corrupt shard in place (same chunk id, the node
//! placement already names) from good shards, copying a misplaced copy
//! home, completing write-ahead-log replicas, and finally deleting orphan
//! and corrupt chunks nothing references. Lost data is reported (and can be
//! turned into holes online with `owfsctl fsck mark-lost`).

use owfs_chunkserver::store::{ChunkStore, StoreError};
use owfs_core::{ChunkId, StripeId};
use owfs_meta::fs::{Fs, NodeInfo, Op, NO_NODE, SEG_STRIPE, WAL_STRIPE};
use owfs_meta::offline::{LostData, LostSegment, LostStripe, LostUser, OfflineJournal};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap, HashSet};

/// (inode, stripe, version, shard index): a chunk's identity on a device.
pub type Key = (u64, u64, u64, u8);

fn key(c: &ChunkId) -> Key {
    (c.stripe.inode, c.stripe.stripe, c.version, c.index)
}

fn cid(k: Key) -> ChunkId {
    ChunkId { stripe: StripeId { inode: k.0, stripe: k.1 }, version: k.2, index: k.3 }
}

/// A chunk store to check, and which node it belongs to.
pub struct Device {
    /// As given on the command line (`ID=PATH` or `URL=PATH`): the node part.
    pub node: String,
    pub path: String,
    pub store: ChunkStore,
}

/// A metadata journal to check.
pub struct JournalInput {
    pub path: String,
    pub journal: OfflineJournal,
}

#[derive(Debug, Clone, Serialize)]
pub struct JournalSummary {
    pub path: String,
    pub snapshot_index: u64,
    pub last_index: u64,
    pub last_term: u64,
    pub commit_hint: u64,
    pub format_version: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct DeviceSummary {
    pub node: u32,
    pub path: String,
    pub chunks: usize,
    pub corrupt: usize,
    pub used_bytes: u64,
}

/// One thing found wrong (or noteworthy).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct Finding {
    /// Class: journal, metadata, missing, corrupt, misplaced, unplaced, lost,
    /// orphan, segment, checkpoint, wal, unchecked.
    pub kind: String,
    /// Errors make the check fail; notes (`error == false`) don't.
    pub error: bool,
    pub detail: String,
    /// Fixed by `--repair` in this run.
    pub repaired: bool,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct Report {
    pub journals: Vec<JournalSummary>,
    /// Index into `journals` of the one taken as the truth.
    pub authoritative: usize,
    pub devices: Vec<DeviceSummary>,
    pub stripes_checked: usize,
    pub segments_checked: u64,
    pub wal_records_checked: u64,
    pub findings: Vec<Finding>,
    pub lost: LostData,
}

impl Report {
    /// Errors left after this run (unrepaired).
    pub fn unresolved(&self) -> usize {
        self.findings.iter().filter(|f| f.error && !f.repaired).count()
    }

    pub fn count(&self, kind: &str) -> usize {
        self.findings.iter().filter(|f| f.kind == kind).count()
    }

    fn add(&mut self, kind: &str, error: bool, detail: String) -> usize {
        self.findings.push(Finding { kind: kind.into(), error, detail, repaired: false });
        self.findings.len() - 1
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Health {
    Good,
    Corrupt,
}

/// The run's working state.
struct Check<'a> {
    fs: Fs,
    devices: HashMap<u32, &'a Device>,
    /// What every device holds, verified.
    held: HashMap<u32, HashMap<Key, Health>>,
    repair: bool,
    report: Report,
    /// Chunks something (any replica's state, any log tail) references.
    referenced: HashSet<(u32, Key)>,
    /// Segment and WAL chunks are referenced by (node, inode, stripe, shard
    /// index) with any version at or above a floor (1 for segments,
    /// `applied + 1` for WAL records).
    referenced_runs: HashMap<(u32, u64, u64, u8), u64>,
}

/// Run the check. `devices[i].node` is resolved against the registered
/// nodes (by id or URL).
pub async fn check(journals: Vec<JournalInput>, devices: &[Device], repair: bool) -> Result<Report, String> {
    if journals.is_empty() {
        return Err("no metadata journal given".into());
    }
    let mut report = Report::default();

    // ---- metadata: pick the most up-to-date log (Raft's election rule).
    for j in &journals {
        let o = &j.journal;
        report.journals.push(JournalSummary {
            path: j.path.clone(),
            snapshot_index: o.snapshot_index,
            last_index: o.last_index(),
            last_term: o.last_term(),
            commit_hint: o.hard_state.commit,
            format_version: o.format.version,
        });
    }
    let best = (0..journals.len())
        .max_by_key(|&i| (journals[i].journal.last_term(), journals[i].journal.last_index(), std::cmp::Reverse(i)))
        .unwrap();
    report.authoritative = best;
    check_replicas(&journals, &mut report);
    let fs = journals[best].journal.state_at(u64::MAX);
    for pr in fs.fsck() {
        report.add("metadata", true, format!("{}: {}", pr.kind, pr.detail));
    }

    // ---- devices -> nodes.
    let nodes = fs.nodes();
    let mut by_id: HashMap<u32, &Device> = HashMap::new();
    for d in devices {
        let n = resolve(&nodes, &d.node).ok_or_else(|| format!("{}: no registered node {:?}", d.path, d.node))?;
        if by_id.insert(n.id, d).is_some() {
            return Err(format!("two devices given for node {}", n.id));
        }
    }

    let mut c = Check { fs, devices: by_id, held: HashMap::new(), repair, report, referenced: HashSet::new(), referenced_runs: HashMap::new() };
    c.scan_devices().await;
    for n in &nodes {
        if !c.devices.contains_key(&n.id) {
            c.report.add("unchecked", false, format!("node {} ({}): no device given, its shards are not checked", n.id, n.url));
        }
    }
    c.collect_references(&journals);
    c.check_stripes().await;
    c.check_segments().await;
    c.check_wals().await;
    c.collect_orphans().await;
    Ok(c.report)
}

/// `spec` is a node id or its URL.
fn resolve<'a>(nodes: &'a [NodeInfo], spec: &str) -> Option<&'a NodeInfo> {
    match spec.parse::<u32>() {
        Ok(id) => nodes.iter().find(|n| n.id == id),
        Err(_) => nodes.iter().find(|n| n.url.trim_end_matches('/') == spec.trim_end_matches('/')),
    }
}

/// Raft log matching: replicas must agree on the term of every entry both
/// have up to the lower commit hint. Lagging replicas are only noted.
fn check_replicas(journals: &[JournalInput], report: &mut Report) {
    let a = &journals[report.authoritative].journal;
    for (i, j) in journals.iter().enumerate() {
        if i == report.authoritative {
            continue;
        }
        let b = &j.journal;
        let upto = a.hard_state.commit.min(b.hard_state.commit);
        let from = a.snapshot_index.max(b.snapshot_index) + 1;
        let diverged = (from..=upto).find(|&idx| matches!((a.term_at(idx), b.term_at(idx)), (Some(x), Some(y)) if x != y));
        if let Some(idx) = diverged {
            report.add("journal", true, format!("{}: committed entry {idx} has a different term than in the authoritative log: replicas diverged", j.path));
        }
        if b.last_index() < a.last_index() {
            report.add(
                "journal",
                false,
                format!("{}: {} entries behind (last index {} vs {}); it catches up from the leader", j.path, a.last_index() - b.last_index(), b.last_index(), a.last_index()),
            );
        }
    }
}

impl Check<'_> {
    async fn scan_devices(&mut self) {
        let mut ids: Vec<u32> = self.devices.keys().copied().collect();
        ids.sort_unstable();
        for id in ids {
            let d = self.devices[&id];
            let mut held = HashMap::new();
            let mut corrupt = 0;
            for c in d.store.inventory() {
                let h = match d.store.get(&c).await {
                    Ok(_) => Health::Good,
                    Err(StoreError::NotFound) => continue, // raced? nothing runs; skip
                    Err(e) => {
                        tracing::debug!(node = id, chunk = ?key(&c), error = %e, "unreadable chunk");
                        corrupt += 1;
                        Health::Corrupt
                    }
                };
                held.insert(key(&c), h);
            }
            let (used, _) = d.store.usage();
            self.report.devices.push(DeviceSummary { node: id, path: d.path.clone(), chunks: held.len(), corrupt, used_bytes: used });
            self.held.insert(id, held);
        }
    }

    fn health(&self, node: u32, k: Key) -> Option<Health> {
        self.held.get(&node).and_then(|h| h.get(&k)).copied()
    }

    fn scanned(&self, node: u32) -> bool {
        self.held.contains_key(&node)
    }

    async fn read(&self, node: u32, k: Key) -> Option<Vec<u8>> {
        if self.health(node, k) != Some(Health::Good) {
            return None;
        }
        self.devices[&node].store.get(&cid(k)).await.ok()
    }

    async fn write(&mut self, node: u32, k: Key, data: &[u8]) -> bool {
        match self.devices[&node].store.put(&cid(k), data).await {
            Ok(()) => {
                self.held.get_mut(&node).unwrap().insert(k, Health::Good);
                true
            }
            Err(e) => {
                self.report.add("repair", true, format!("node {node}: writing chunk {k:?} failed: {e}"));
                false
            }
        }
    }

    /// Everything any replica's state (at its commit hint and at its last
    /// entry) or any op in a log tail places somewhere. Orphans are what's
    /// on a device and not in here, so a lagging commit hint can't make a
    /// committed chunk look like garbage.
    fn collect_references(&mut self, journals: &[JournalInput]) {
        for j in journals {
            let o = &j.journal;
            for at in [o.hard_state.commit, u64::MAX] {
                let fs = o.state_at(at);
                self.reference_state(&fs);
            }
            for op in o.ops_after(o.hard_state.commit.min(o.last_index())) {
                self.reference_op(op);
            }
        }
    }

    fn run_ref(&mut self, node: u32, ino: u64, stripe: u64, index: u8, from: u64) {
        let e = self.referenced_runs.entry((node, ino, stripe, index)).or_insert(from);
        *e = (*e).min(from);
    }

    fn reference_state(&mut self, fs: &Fs) {
        for (owner, stripe, loc) in fs.all_stripes() {
            for (i, &n) in loc.nodes.iter().enumerate() {
                if n != NO_NODE {
                    self.referenced.insert((n, (owner, stripe, loc.version, i as u8)));
                }
            }
        }
        for (ino, seg) in fs.seglogs() {
            for (e, nodes) in &seg.epochs {
                for (i, &n) in nodes.iter().enumerate() {
                    if n != NO_NODE {
                        self.run_ref(n, ino, SEG_STRIPE | e, i as u8, 1);
                    }
                }
            }
        }
        for (ino, w) in fs.wals() {
            for (i, &n) in w.nodes.iter().enumerate() {
                self.run_ref(n, ino, WAL_STRIPE | w.epoch, i as u8, w.applied + 1);
            }
        }
    }

    fn reference_op(&mut self, op: &Op) {
        match op {
            Op::CommitStripes { ino, stripes, .. } => {
                for w in stripes.iter().filter(|w| w.version != 0) {
                    for (i, &n) in w.nodes.iter().enumerate() {
                        self.referenced.insert((n, (*ino, w.stripe, w.version, i as u8)));
                    }
                }
            }
            Op::UpdatePlacement { ino, stripe, version, nodes } => {
                // The owner is `ino` for the chunk table key.
                for (i, &n) in nodes.iter().enumerate() {
                    self.referenced.insert((n, (*ino, *stripe, *version, i as u8)));
                }
            }
            Op::UpdateEpochPlacement { ino, epoch, old, nodes } => {
                for list in [old, nodes] {
                    for (i, &n) in list.iter().enumerate() {
                        self.run_ref(n, *ino, SEG_STRIPE | epoch, i as u8, 1);
                    }
                }
            }
            Op::UpdateWalPlacement { ino, epoch, old, nodes } => {
                for list in [old, nodes] {
                    for (i, &n) in list.iter().enumerate() {
                        self.run_ref(n, *ino, WAL_STRIPE | epoch, i as u8, 1);
                    }
                }
            }
            _ => {}
        }
    }

    fn is_referenced(&self, node: u32, k: Key) -> bool {
        self.referenced.contains(&(node, k)) || self.referenced_runs.get(&(node, k.0, k.1, k.3)).is_some_and(|&from| k.2 >= from)
    }

    /// Where else a chunk is held, good (a leftover of an interrupted move).
    fn elsewhere(&self, k: Key, not: u32) -> Option<u32> {
        let mut ids: Vec<u32> = self.held.keys().copied().filter(|&n| n != not).collect();
        ids.sort_unstable();
        ids.into_iter().find(|&n| self.health(n, k) == Some(Health::Good))
    }

    fn users(&self, users: &owfs_meta::fs::StripeUsers, k: (u64, u64, u64)) -> Vec<LostUser> {
        users
            .get(&k)
            .map(|v| v.iter().map(|(ino, snap)| LostUser { ino: *ino, path: self.fs.path_of(*ino), snapshot: snap.clone() }).collect())
            .unwrap_or_default()
    }

    async fn check_stripes(&mut self) {
        let users = self.fs.stripe_users();
        for (owner, stripe, loc) in self.fs.all_stripes() {
            self.report.stripes_checked += 1;
            let what = format!("stripe {stripe} v{} of #{owner}", loc.version);
            let width = loc.nodes.len();
            let k = self.fs.stripe_data(owner, stripe, loc.version).unwrap_or(1) as usize;
            let mut good: Vec<Option<Vec<u8>>> = vec![None; width];
            // Missing or corrupt on a scanned node: (shard, finding index).
            let mut bad: Vec<(usize, usize)> = Vec::new();
            let mut unknown = 0;
            for (i, &n) in loc.nodes.iter().enumerate() {
                let kk = (owner, stripe, loc.version, i as u8);
                if n == NO_NODE {
                    self.report.add("unplaced", false, format!("{what}: shard {i} is not placed anywhere (the manager rebuilds it)"));
                    continue;
                }
                if !self.scanned(n) {
                    unknown += 1;
                    continue;
                }
                if self.health(n, kk) == Some(Health::Good) {
                    good[i] = self.read(n, kk).await;
                }
                if good[i].is_none() {
                    let kind = if self.health(n, kk) == Some(Health::Corrupt) { "corrupt" } else { "missing" };
                    bad.push((i, self.report.add(kind, true, format!("{what}: shard {i} on node {n} is {kind}"))));
                }
            }
            let ngood = good.iter().filter(|g| g.is_some()).count();
            for &(i, idx) in &bad {
                let n = loc.nodes[i];
                let kk = (owner, stripe, loc.version, i as u8);
                if !self.repair {
                    continue;
                }
                // A good copy on another node (interrupted move): bring it home.
                if let Some(other) = self.elsewhere(kk, n) {
                    if let Some(b) = self.read(other, kk).await {
                        if self.write(n, kk, &b).await {
                            good[i] = Some(b);
                            self.report.findings[idx].repaired = true;
                            self.report.findings[idx].detail += &format!(" (copied from node {other})");
                        }
                        continue;
                    }
                }
            }
            let ngood_now = good.iter().filter(|g| g.is_some()).count();
            let still_bad: Vec<(usize, usize)> = bad.iter().copied().filter(|&(i, _)| good[i].is_none()).collect();
            if ngood_now < k {
                if ngood + unknown >= k && unknown > 0 {
                    self.report.add("unverified", true, format!("{what}: only {ngood} good shards on the devices given ({unknown} on unchecked nodes)"));
                } else {
                    let u = self.users(&users, (owner, stripe, loc.version));
                    let names: Vec<String> =
                        u.iter().map(|u| format!("{}{}", u.path, u.snapshot.as_ref().map(|s| format!("@{s}")).unwrap_or_default())).collect();
                    self.report.add("lost", true, format!("{what}: {ngood} good shards, needs {k}; used by {}", names.join(", ")));
                    self.report.lost.stripes.push(LostStripe { owner, stripe, version: loc.version, users: u });
                }
                continue;
            }
            if !self.repair || still_bad.is_empty() {
                continue;
            }
            // Rebuild the rest from parity, in place.
            let len = good.iter().flatten().map(|g| g.len()).max().unwrap_or(0);
            let layout = match owfs_core::layout::StripeLayout::new(k as u8, (width - k) as u8, len) {
                Ok(l) => l,
                Err(e) => {
                    self.report.add("repair", true, format!("{what}: can't rebuild ({e})"));
                    continue;
                }
            };
            let all = match owfs_ec::reconstruct_all(&layout, good.clone()) {
                Ok(a) => a,
                Err(e) => {
                    self.report.add("repair", true, format!("{what}: reconstruction failed ({e})"));
                    continue;
                }
            };
            for (i, idx) in still_bad {
                let kk = (owner, stripe, loc.version, i as u8);
                if self.write(loc.nodes[i], kk, &all[i]).await {
                    self.report.findings[idx].repaired = true;
                    self.report.findings[idx].detail += " (rebuilt from parity)";
                }
            }
        }
    }

    async fn check_segments(&mut self) {
        // Packed files' runs per file-log segment: (log, epoch, seg) ->
        // (file, first block, blocks). A file log's segments are only data
        // through these; a lost one is reported against its files.
        let mut file_runs: HashMap<(u64, u64, u64), Vec<(u64, u64, u32)>> = HashMap::new();
        let packed: Vec<u64> = self.fs.inodes().iter().map(|i| i.ino).filter(|&i| self.fs.is_packed(i)).collect();
        for f in packed {
            for (blk, e) in self.fs.file_map(f).unwrap_or_default() {
                file_runs.entry((e.log, e.epoch, e.seg)).or_default().push((f, blk, e.len));
            }
        }
        for (ino, seg) in self.fs.seglogs() {
            let is_flog = self.fs.is_flog(ino);
            let path = self.fs.path_of(ino);
            let Some(l) = self.fs.get(ino).ok().and_then(|i| i.layout) else { continue };
            let (k, m) = (l.data as usize, l.parity as usize);
            let newest = seg.epochs.last().map(|e| e.0);
            let mut decoded_maps: BTreeMap<(u64, u64), Vec<u8>> = BTreeMap::new();
            for (epoch, nodes) in &seg.epochs {
                let sid = SEG_STRIPE | epoch;
                let sealed = seg.sealed(*epoch);
                // How far to look: the sealed end, else the highest segment
                // any device holds for this epoch.
                let held_max = self
                    .held
                    .values()
                    .flat_map(|h| h.keys())
                    .filter(|k| k.0 == ino && k.1 == sid)
                    .map(|k| k.2)
                    .max()
                    .unwrap_or(0);
                // A file log's runs may point past what any device holds.
                let used_max = file_runs.keys().filter(|k| k.0 == ino && k.1 == *epoch).map(|k| k.2).max().unwrap_or(0);
                let last = sealed.unwrap_or(held_max.max(used_max));
                let mut tail_from: Option<u64> = None;
                for s in 1..=last {
                    self.report.segments_checked += 1;
                    let mut shards: Vec<Option<Vec<u8>>> = vec![None; k + m];
                    let mut unknown = 0;
                    for (i, &n) in nodes.iter().enumerate() {
                        if n == NO_NODE {
                            continue;
                        }
                        if !self.scanned(n) {
                            unknown += 1;
                            continue;
                        }
                        shards[i] = self.read(n, (ino, sid, s, i as u8)).await;
                    }
                    let Some(img) = owfs_client::seglog::decode_segment_offline(ino, k, m, *epoch, s, shards.clone()) else {
                        if is_flog {
                            // Committed runs point here (sealed or not: a
                            // FileWrite commits after its segment is durable).
                            let users = file_runs.get(&(ino, *epoch, s)).cloned().unwrap_or_default();
                            self.file_log_loss(ino, *epoch, s, unknown, &users);
                            continue;
                        }
                        if sealed.is_some() {
                            if unknown > 0 {
                                self.report.add("unverified", true, format!("{path}: segment {epoch}/{s} doesn't decode from the devices given ({unknown} shards on unchecked nodes)"));
                            } else {
                                self.report.add("lost", true, format!("{path}: sealed segment {epoch}/{s} doesn't decode"));
                                self.report.lost.segments.push(LostSegment { ino, path: path.clone(), epoch: *epoch, seg: s });
                            }
                        } else if tail_from.is_none() {
                            tail_from = Some(s);
                        }
                        continue;
                    };
                    if let Some(t) = tail_from.take() {
                        // Replay stops at the first undecodable segment: what
                        // follows was never acknowledged as part of the log.
                        self.report.add("segment", false, format!("{path}: unsealed epoch {epoch}: segment {t} doesn't decode but {s} does; replay ends at {t}"));
                    }
                    if img.is_map {
                        decoded_maps.insert((*epoch, s), img.payload.clone());
                    }
                    // Shards missing or corrupt on their (scanned) node.
                    for (i, &n) in nodes.iter().enumerate() {
                        if n == NO_NODE || !self.scanned(n) || shards[i].is_some() {
                            continue;
                        }
                        let kk = (ino, sid, s, i as u8);
                        let kind = if self.health(n, kk) == Some(Health::Corrupt) { "corrupt" } else { "missing" };
                        let idx = self.report.add(kind, true, format!("{path}: segment {epoch}/{s} shard {i} on node {n} is {kind}"));
                        if self.repair && self.write(n, kk, &img.shards[i]).await {
                            self.report.findings[idx].repaired = true;
                            self.report.findings[idx].detail += " (rebuilt from parity)";
                        }
                    }
                }
                if let Some(t) = tail_from {
                    let note = if Some(*epoch) == newest { "the writer's unacknowledged tail" } else { "an abandoned epoch's tail" };
                    self.report.add("segment", false, format!("{path}: epoch {epoch} ends at segment {} ({note})", t - 1));
                }
            }
            // Map checkpoints: the current one and every snapshot's.
            let epochs: HashSet<u64> = seg.epochs.iter().map(|e| e.0).collect();
            let origin_epochs: HashSet<u64> = self
                .fs
                .get(ino)
                .ok()
                .and_then(|i| i.origin.clone())
                .and_then(|o| self.fs.get(o.ino).ok().and_then(|i| i.seg.clone()))
                .map(|s| s.epochs.iter().map(|e| e.0).collect())
                .unwrap_or_default();
            let ckpts = seg.checkpoint.iter().map(|c| ("checkpoint".to_string(), *c)).chain(seg.snapshots.iter().map(|s| (format!("snapshot {}", s.name), s.ckpt)));
            for (what, c) in ckpts.collect::<Vec<_>>() {
                let mut bytes = Vec::new();
                let mut ok = true;
                for s in c.first_seg..c.first_seg + c.nsegs {
                    match decoded_maps.get(&(c.epoch, s)) {
                        Some(p) => bytes.extend_from_slice(p),
                        None => {
                            ok = false;
                            break;
                        }
                    }
                }
                if !ok {
                    self.report.add("checkpoint", true, format!("{path}: {what} map (epoch {} segments {}..{}) is unreadable or not a map", c.epoch, c.first_seg, c.first_seg + c.nsegs));
                    continue;
                }
                bytes.truncate(c.bytes as usize);
                let Some(map) = owfs_client::seglog::ExtentMap::decode(&bytes) else {
                    self.report.add("checkpoint", true, format!("{path}: {what} map doesn't decode (bad checksum or format)"));
                    continue;
                };
                let mut dangling = BTreeMap::new();
                for (_, _, t) in map.iter() {
                    if let owfs_client::seglog::Target::At { epoch, .. } = t {
                        if !epochs.contains(&epoch) && !origin_epochs.contains(&epoch) {
                            *dangling.entry(epoch).or_insert(0u64) += 1;
                        }
                    }
                }
                for (e, n) in dangling {
                    self.report.add("checkpoint", true, format!("{path}: {what} map points {n} extents into epoch {e}, which no longer exists"));
                }
            }
        }
    }

    /// A file-log segment that doesn't decode: lost data for every packed
    /// file with blocks in it; garbage (a note) if none has.
    fn file_log_loss(&mut self, log: u64, epoch: u64, seg: u64, unknown: usize, users: &[(u64, u64, u32)]) {
        if users.is_empty() {
            if unknown == 0 {
                self.report.add("segment", false, format!("file log #{log}: segment {epoch}/{seg} doesn't decode; no file uses it (garbage)"));
            }
            return;
        }
        for &(f, blk, len) in users {
            let path = self.fs.path_of(f);
            let at = format!("blocks {blk}..{} in file log #{log} segment {epoch}/{seg}", blk + len as u64);
            if unknown > 0 {
                self.report.add("unverified", true, format!("{path}: {at} don't decode from the devices given ({unknown} shards on unchecked nodes)"));
            } else {
                self.report.add("lost", true, format!("{path}: {at} don't decode"));
                self.report.lost.file_runs.push(owfs_meta::offline::LostFileRun { ino: f, path: path.clone(), blk, len, log, epoch, seg });
            }
        }
    }

    async fn check_wals(&mut self) {
        for (ino, w) in self.fs.wals() {
            let path = self.fs.path_of(ino);
            let sid = WAL_STRIPE | w.epoch;
            let mut seq = w.applied + 1;
            loop {
                let mut have: Option<Vec<u8>> = None;
                let mut lacking: Vec<(usize, u32)> = Vec::new();
                for (i, &n) in w.nodes.iter().enumerate() {
                    if !self.scanned(n) {
                        continue;
                    }
                    match self.read(n, (ino, sid, seq, i as u8)).await {
                        Some(b) => have = have.or(Some(b)),
                        None => lacking.push((i, n)),
                    }
                }
                let Some(rec) = have else { break };
                self.report.wal_records_checked += 1;
                for (i, n) in lacking {
                    let kk = (ino, sid, seq, i as u8);
                    let idx = self.report.add("wal", false, format!("{path}: write-ahead-log record {seq} missing on replica {i} (node {n})"));
                    if self.repair && self.write(n, kk, &rec).await {
                        self.report.findings[idx].repaired = true;
                        self.report.findings[idx].detail += " (copied from another replica)";
                    }
                }
                seq += 1;
            }
        }
    }

    async fn collect_orphans(&mut self) {
        let mut ids: Vec<u32> = self.held.keys().copied().collect();
        ids.sort_unstable();
        let all: Vec<u32> = self.fs.nodes().iter().map(|n| n.id).collect();
        for n in ids {
            let mut keys: Vec<(Key, Health)> = self.held[&n].iter().map(|(k, h)| (*k, *h)).collect();
            keys.sort_unstable_by_key(|(k, _)| *k);
            for (k, h) in keys {
                if self.is_referenced(n, k) {
                    continue;
                }
                let state = if h == Health::Corrupt { "corrupt, " } else { "" };
                let idx = match all.iter().find(|&&m| m != n && self.is_referenced(m, k)) {
                    Some(home) => self.report.add("misplaced", false, format!("node {n}: chunk {k:?} ({state}belongs on node {home}; a leftover copy)")),
                    None => self.report.add("orphan", false, format!("node {n}: chunk {k:?} ({state}referenced by nothing)")),
                };
                if self.repair {
                    match self.devices[&n].store.delete(&cid(k)).await {
                        Ok(()) => {
                            self.report.findings[idx].repaired = true;
                            self.held.get_mut(&n).unwrap().remove(&k);
                        }
                        Err(e) => {
                            self.report.add("repair", true, format!("node {n}: deleting orphan {k:?} failed: {e}"));
                        }
                    }
                }
            }
        }
    }
}

