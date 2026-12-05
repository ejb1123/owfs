//! Adding, draining and removing chunk servers on a running cluster
//! (`owfsctl node add|drain|undrain|remove|refs`). The data movement itself
//! is the manager's (rebalance onto new nodes, the drain pass off draining
//! ones); this is the operator side: checks before acting, progress, and
//! the final unregister. Design: docs/design-drain-fsck.md.

use owfs_client::meta::MetaClient;
use owfs_client::ClientError;
use owfs_meta::fs::{NodeInfo, NodeRefs, NodeState};
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// What a chunk server says about itself before it is registered.
#[derive(Debug, Clone, Serialize)]
pub struct Probe {
    pub url: String,
    pub device_version: u32,
    pub build: String,
    pub used_bytes: u64,
    pub total_bytes: u64,
    pub chunks: usize,
}

#[derive(Deserialize)]
struct FormatResp {
    device: DeviceFormat,
    #[serde(default)]
    build: String,
    #[serde(default)]
    wire: Option<WireRange>,
}

#[derive(Deserialize)]
struct DeviceFormat {
    version: u32,
    #[serde(default)]
    read_only: bool,
}

#[derive(Deserialize)]
struct WireRange {
    min: u16,
    max: u16,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
pub struct Usage {
    pub used_bytes: u64,
    pub total_bytes: u64,
}

fn http() -> Result<reqwest::Client, ClientError> {
    Ok(owfs_auth::http_builder().timeout(Duration::from_secs(10)).build()?)
}

async fn get_json<T: serde::de::DeserializeOwned>(http: &reqwest::Client, url: &str) -> Result<T, String> {
    let r = http.get(url).send().await.map_err(|e| format!("{url}: {e}"))?;
    if !r.status().is_success() {
        return Err(format!("{url}: HTTP {}", r.status()));
    }
    r.json().await.map_err(|e| format!("{url}: {e}"))
}

/// Usage of one chunk server.
pub async fn usage(url: &str) -> Result<Usage, String> {
    let http = http().map_err(|e| e.to_string())?;
    get_json(&http, &format!("{}/usage", url.trim_end_matches('/'))).await
}

/// Check that `url` is a chunk server this cluster can use: reachable, a
/// formatted owfs device that isn't read-only, a data protocol range that
/// overlaps ours. Reports how much it already holds (a device that comes
/// from another cluster should be reformatted first).
pub async fn probe(url: &str) -> Result<Probe, String> {
    let url = url.trim_end_matches('/').to_string();
    let http = http().map_err(|e| e.to_string())?;
    let f: FormatResp = get_json(&http, &format!("{url}/format")).await?;
    if f.device.read_only {
        return Err(format!("{url}: device is read-only (it uses on-disk features this owfs doesn't know)"));
    }
    if let Some(w) = f.wire {
        if w.max < owfs_wire::PROTO_MIN || w.min > owfs_wire::PROTO_MAX {
            return Err(format!(
                "{url}: speaks data protocol {}..={}, this owfs {}..={}: upgrade one of them",
                w.min,
                w.max,
                owfs_wire::PROTO_MIN,
                owfs_wire::PROTO_MAX
            ));
        }
    }
    let u: Usage = get_json(&http, &format!("{url}/usage")).await?;
    let inv: Vec<[u64; 4]> = get_json(&http, &format!("{url}/inventory")).await?;
    Ok(Probe {
        url,
        device_version: f.device.version,
        build: f.build,
        used_bytes: u.used_bytes,
        total_bytes: u.total_bytes,
        chunks: inv.len(),
    })
}

/// Result of checking whether a node can be drained.
#[derive(Debug, Clone, Default, Serialize)]
pub struct DrainCheck {
    /// Reasons it must not be drained (overridable only with `--force`,
    /// except protection, which metadata enforces anyway).
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

/// Widest stripe (data + parity) and the most parity any file uses.
fn layout_needs(cfg: &owfs_meta::ClusterConfig) -> (usize, usize) {
    (cfg.layout.data as usize + cfg.layout.parity as usize, cfg.layout.parity as usize)
}

/// Before draining `id`: enough other nodes taking data for a full stripe,
/// enough free space on them for what it holds, and whether the remaining
/// failure domains still let a stripe survive losing a whole domain.
pub async fn drain_check(meta: &MetaClient, id: u32) -> Result<DrainCheck, ClientError> {
    let cfg = meta.config().await?;
    let mut out = DrainCheck::default();
    let Some(node) = cfg.nodes.iter().find(|n| n.id == id) else {
        out.errors.push(format!("no node {id}"));
        return Ok(out);
    };
    if node.draining {
        out.warnings.push(format!("node {id} is already draining"));
    }
    let (width, parity) = layout_needs(&cfg);
    let rest: Vec<&NodeInfo> = cfg.nodes.iter().filter(|n| n.id != id && n.placeable()).collect();
    if rest.len() < width {
        out.errors.push(format!(
            "only {} other nodes take new data; a {width}-wide stripe needs {width} (add a node first)",
            rest.len()
        ));
    }
    if node.state != NodeState::Up {
        out.warnings.push(format!(
            "node {id} is {:?}: its data can't be copied until it is back; `node out` rebuilds it from parity instead",
            node.state
        ));
    }

    // Space: what it holds must fit in the others' free space (raw bytes,
    // so the erasure-coding overhead is already included).
    let mut free = 0u64;
    let mut unknown = 0;
    for n in &rest {
        match usage(&n.url).await {
            Ok(u) => free += u.total_bytes.saturating_sub(u.used_bytes),
            Err(_) => unknown += 1,
        }
    }
    match usage(&node.url).await {
        Ok(u) if u.used_bytes > free => out.errors.push(format!(
            "node {id} holds {} but the other nodes have only {} free{}",
            human(u.used_bytes),
            human(free),
            if unknown > 0 { format!(" ({unknown} didn't report usage)") } else { String::new() }
        )),
        Ok(_) => {}
        Err(e) => out.warnings.push(format!("can't read node {id}'s usage ({e}); space not checked")),
    }

    // Failure domains: a stripe survives losing a domain when no domain
    // holds more than `parity` of its shards, i.e. with at least
    // ceil(width / parity) domains.
    if parity > 0 {
        let needed = width.div_ceil(parity);
        let domains = |nodes: &[&NodeInfo]| nodes.iter().map(|n| n.domain_key()).collect::<std::collections::HashSet<_>>().len();
        let before: Vec<&NodeInfo> = cfg.nodes.iter().filter(|n| n.placeable()).collect();
        let (b, a) = (domains(&before), domains(&rest));
        if a < needed && a < b {
            out.warnings.push(format!(
                "after the drain {a} failure domains take data (was {b}); surviving the loss of a whole domain needs {needed}"
            ));
        }
    }
    Ok(out)
}

/// References metadata still has on node `id` (None: not registered).
pub async fn refs_of(meta: &MetaClient, id: u32) -> Result<Option<NodeRefs>, ClientError> {
    Ok(meta.node_refs().await?.into_iter().find(|(n, _)| *n == id).map(|(_, r)| r))
}

/// Poll until nothing references node `id`, printing progress (unless
/// `quiet`). Gives up after `timeout` without progress.
pub async fn wait_drained(meta: &MetaClient, id: u32, timeout: Duration, quiet: bool) -> Result<(), String> {
    let mut last: Option<u64> = None;
    let mut since = std::time::Instant::now();
    loop {
        let r = refs_of(meta, id).await.map_err(|e| e.to_string())?.ok_or(format!("node {id} is not registered"))?;
        let left = r.total();
        if last != Some(left) {
            if !quiet {
                eprintln!(
                    "node {id}: {left} left ({} stripe shards, {} segment-epoch shards, {} write-ahead logs)",
                    r.stripe_shards, r.epoch_shards, r.wals
                );
            }
            if last.is_none_or(|l| left < l) {
                since = std::time::Instant::now();
            }
            last = Some(left);
        }
        if left == 0 {
            return Ok(());
        }
        if since.elapsed() >= timeout {
            return Err(format!(
                "node {id}: no progress for {}s with {left} references left (is owfs-manager running? `owfsctl health`)",
                timeout.as_secs()
            ));
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// Poll until rebalance has given node `id` about its share of stripe
/// shards (or it stops gaining for `settle`), printing progress.
pub async fn wait_rebalanced(meta: &MetaClient, id: u32, settle: Duration, quiet: bool) -> Result<(), String> {
    let mut last = None;
    let mut since = std::time::Instant::now();
    loop {
        let cfg = meta.config().await.map_err(|e| e.to_string())?;
        let refs = meta.node_refs().await.map_err(|e| e.to_string())?;
        let placeable: Vec<u32> = cfg.nodes.iter().filter(|n| n.placeable()).map(|n| n.id).collect();
        let total: u64 = refs.iter().filter(|(n, _)| placeable.contains(n)).map(|(_, r)| r.stripe_shards + r.epoch_shards).sum();
        let share = total / placeable.len().max(1) as u64;
        let mine = refs.iter().find(|(n, _)| *n == id).map_or(0, |(_, r)| r.stripe_shards + r.epoch_shards);
        if last != Some(mine) {
            if !quiet {
                eprintln!("node {id}: {mine} shards, fair share about {share}");
            }
            last = Some(mine);
            since = std::time::Instant::now();
        }
        if mine + 1 >= share {
            return Ok(());
        }
        if since.elapsed() >= settle {
            if !quiet {
                eprintln!("node {id}: rebalance settled at {mine} of about {share} shards");
            }
            return Ok(());
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

pub fn human(b: u64) -> String {
    const U: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut v = b as f64;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < U.len() {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{b} B")
    } else {
        format!("{v:.1} {}", U[i])
    }
}

/// What `mark_lost` did with one lost stripe user.
#[derive(Debug, Clone, Serialize)]
pub struct MarkLost {
    pub ino: u64,
    pub path: String,
    pub stripe: u64,
    pub outcome: String,
    pub marked: bool,
}

/// Lease holder `owfsctl fsck mark-lost` uses.
pub const MARK_LOST_HOLDER: &str = "owfsctl-fsck";

/// Turn each lost stripe (from `owfs-fsck --lost FILE`) into a hole in the
/// live files still pointing at it, so reads return zeros instead of
/// failing (like e2fsck zeroing a bad block). Under each file's write
/// lease; a file in use is skipped. Snapshots that use a lost stripe can't
/// be changed (they're immutable): they're reported, and deleting them is
/// the operator's call.
pub async fn mark_lost(meta: &MetaClient, lost: &owfs_meta::offline::LostData) -> Result<Vec<MarkLost>, ClientError> {
    let mut out = Vec::new();
    let mut by_file: std::collections::BTreeMap<u64, Vec<(&owfs_meta::offline::LostStripe, String)>> = Default::default();
    for s in &lost.stripes {
        for u in &s.users {
            match &u.snapshot {
                None => by_file.entry(u.ino).or_default().push((s, u.path.clone())),
                Some(name) => out.push(MarkLost {
                    ino: u.ino,
                    path: format!("{}@{name}", u.path),
                    stripe: s.stripe,
                    outcome: "in a snapshot: left as is (delete the snapshot to drop it)".into(),
                    marked: false,
                }),
            }
        }
    }
    for (ino, items) in by_file {
        match meta.lease_acquire(ino, MARK_LOST_HOLDER, false).await {
            Ok(_) => {}
            Err(ClientError::Fs(owfs_meta::fs::FsError::Busy)) => {
                for (s, path) in items {
                    out.push(MarkLost { ino, path, stripe: s.stripe, outcome: "file in use (write lease held): stop it and retry".into(), marked: false });
                }
                continue;
            }
            Err(ClientError::Fs(owfs_meta::fs::FsError::NotFound)) => continue,
            Err(e) => return Err(e),
        }
        let current: std::collections::HashMap<u64, owfs_meta::fs::StripeLoc> = meta.stripes(ino).await?.into_iter().collect();
        let mut holes = Vec::new();
        for (s, path) in items {
            // Only if the file still points at the lost version (it may
            // have been rewritten since fsck ran).
            let still = current.get(&s.stripe).is_some_and(|l| l.ino == s.owner && l.version == s.version);
            if still {
                holes.push(owfs_meta::fs::StripeWrite { stripe: s.stripe, version: 0, nodes: vec![], crcs: vec![] });
            }
            out.push(MarkLost {
                ino,
                path,
                stripe: s.stripe,
                outcome: if still { "now a hole (reads as zeros)".into() } else { "rewritten since: nothing to do".into() },
                marked: still,
            });
        }
        let r = if holes.is_empty() {
            Ok(())
        } else {
            meta.commit(owfs_meta::CommitReq { ino, stripes: holes, size: None, wal: None, fence: None }).await.map(|_| ())
        };
        let _ = meta.lease_release(ino, MARK_LOST_HOLDER).await;
        r?;
    }
    Ok(out)
}

/// A node chosen by id or by its drive's serial: (id, url).
pub async fn find_node(meta: &MetaClient, target: &str) -> Result<(u32, String), String> {
    let cfg = meta.config().await.map_err(|e| e.to_string())?;
    let by_id = target.parse::<u32>().ok().and_then(|id| cfg.nodes.iter().find(|n| n.id == id));
    let by_serial = || cfg.nodes.iter().find(|n| n.drive.as_ref().and_then(|d| d.serial.as_deref()) == Some(target));
    by_id.or_else(by_serial).map(|n| (n.id, n.url.trim_end_matches('/').to_string())).ok_or(format!("no node or drive serial {target:?}"))
}

/// A chunk server's drive identity (`GET /drive`) and health (`/drive/health`).
pub async fn drive_info(url: &str) -> Result<(serde_json::Value, serde_json::Value), String> {
    let http = http().map_err(|e| e.to_string())?;
    let info: serde_json::Value = get_json(&http, &format!("{url}/drive")).await?;
    let health: serde_json::Value = get_json(&http, &format!("{url}/drive/health")).await?;
    Ok((info, health))
}

/// Turn a drive's bay locate LED on or off (through its chunk server).
pub async fn locate(url: &str, on: bool) -> Result<(), String> {
    let http = http().map_err(|e| e.to_string())?;
    let r = http.post(format!("{url}/drive/locate")).json(&serde_json::json!({ "on": on })).send().await.map_err(|e| format!("{url}: {e}"))?;
    if r.status().is_success() {
        return Ok(());
    }
    let body: serde_json::Value = r.json().await.unwrap_or_default();
    Err(body["error"].as_str().unwrap_or("locate failed (older chunk server without /drive/locate?)").to_string())
}

/// Data-level check of what the cluster stores (`owfsctl fsck online`):
/// metadata against every Up chunk server's inventory. Read-only. A group
/// (stripe, segment, WAL record) is degraded when a shard is missing or on
/// a node that isn't Up, and unreadable when fewer than k shards are
/// present (a WAL record: no replica). Run it after a scrub, which drops
/// corrupt chunks; a corrupt chunk still on disk counts as present. A
/// segment missing from every node isn't seen (it may have been cleaned).
#[derive(Debug, Clone, Default, Serialize)]
pub struct OnlineCheck {
    /// Up nodes whose inventory was read.
    pub scanned: Vec<u32>,
    /// Up nodes whose inventory couldn't be read (their shards count as
    /// missing, so the counts are pessimistic).
    pub unreachable: Vec<u32>,
    pub stripes: usize,
    pub stripes_degraded: usize,
    pub stripes_unreadable: usize,
    pub segments: usize,
    pub segments_degraded: usize,
    pub segments_unreadable: usize,
    pub wal_records: usize,
    pub wal_records_degraded: usize,
    pub wal_records_unreadable: usize,
    /// The first unreadable groups, for the report.
    pub examples: Vec<String>,
}

impl OnlineCheck {
    pub fn unreadable(&self) -> usize {
        self.stripes_unreadable + self.segments_unreadable + self.wal_records_unreadable
    }
    pub fn degraded(&self) -> usize {
        self.stripes_degraded + self.segments_degraded + self.wal_records_degraded
    }
}

/// Chunks each Up node holds: (node, [ino, stripe, version, index]).
pub async fn inventories(meta: &MetaClient) -> Result<(std::collections::HashSet<(u32, [u64; 4])>, Vec<u32>, Vec<u32>), ClientError> {
    let cfg = meta.config().await?;
    // Inventories of big stores take a while.
    let http = owfs_auth::http_builder().timeout(Duration::from_secs(300)).build()?;
    let mut present = std::collections::HashSet::new();
    let (mut scanned, mut unreachable) = (Vec::new(), Vec::new());
    for n in cfg.nodes.iter().filter(|n| n.state == NodeState::Up) {
        match get_json::<Vec<[u64; 4]>>(&http, &format!("{}/inventory", owfs_auth::url(n.url.trim_end_matches('/')))).await {
            Ok(inv) => {
                scanned.push(n.id);
                present.extend(inv.into_iter().map(|k| (n.id, k)));
            }
            Err(e) => {
                tracing::warn!(node = n.id, error = %e, "no inventory");
                unreachable.push(n.id);
            }
        }
    }
    Ok((present, scanned, unreachable))
}

pub async fn online_check(meta: &MetaClient) -> Result<OnlineCheck, ClientError> {
    use owfs_meta::fs::{NO_NODE, SEG_STRIPE, WAL_STRIPE};
    use std::collections::{HashMap, HashSet};
    let cfg = meta.config().await?;
    let stripes = meta.all_stripes().await?;
    let seglogs = meta.seglogs().await?;
    let wals = meta.wals().await?;
    let (present, scanned, unreachable) = inventories(meta).await?;
    let mut r = OnlineCheck { scanned, unreachable, ..Default::default() };
    let mut layouts: HashMap<u64, owfs_meta::fs::Layout> = HashMap::new();
    for ino in stripes.iter().map(|(i, _, _)| *i).chain(seglogs.iter().map(|(i, _)| *i)) {
        if let std::collections::hash_map::Entry::Vacant(e) = layouts.entry(ino) {
            e.insert(meta.inode(ino).await.ok().and_then(|i| i.layout).unwrap_or(cfg.layout));
        }
    }
    let example = |r: &mut OnlineCheck, what: String| {
        if r.examples.len() < 20 {
            r.examples.push(what);
        }
    };

    // Stripes: a linked clone's unmodified stripes are its origin's chunks,
    // counted once.
    let mut seen = HashSet::new();
    for (ino, stripe, loc) in &stripes {
        if loc.nodes.is_empty() || !seen.insert((loc.ino, *stripe, loc.version)) {
            continue; // released to a tier, or already counted
        }
        let k = layouts[ino].data as usize;
        let here = loc
            .nodes
            .iter()
            .enumerate()
            .filter(|&(i, &n)| n != NO_NODE && present.contains(&(n, [loc.ino, *stripe, loc.version, i as u64])))
            .count();
        r.stripes += 1;
        if here < k {
            r.stripes_unreadable += 1;
            example(&mut r, format!("stripe {}/{stripe} v{}: {here} of {} shards, needs {k}", loc.ino, loc.version, loc.nodes.len()));
        } else if here < loc.nodes.len() {
            r.stripes_degraded += 1;
        }
    }

    // Segments: every segment some node holds a shard of, counted against
    // its epoch's placement.
    let epochs: HashMap<(u64, u64), &Vec<u32>> =
        seglogs.iter().flat_map(|(ino, s)| s.epochs.iter().map(move |(e, nodes)| ((*ino, *e), nodes))).collect();
    let mut segs: HashMap<(u64, u64, u64), usize> = HashMap::new();
    for &(n, [ino, stripe, version, index]) in &present {
        if stripe & WAL_STRIPE != 0 || stripe & SEG_STRIPE == 0 {
            continue;
        }
        let epoch = stripe & !SEG_STRIPE;
        let here = epochs.get(&(ino, epoch)).is_some_and(|nodes| nodes.get(index as usize) == Some(&n));
        let c = segs.entry((ino, epoch, version)).or_default();
        *c += usize::from(here);
    }
    let mut keys: Vec<_> = segs.into_iter().collect();
    keys.sort_unstable();
    for ((ino, epoch, seg), here) in keys {
        let Some(nodes) = epochs.get(&(ino, epoch)) else { continue }; // epoch gone: an orphan
        let k = layouts.get(&ino).unwrap_or(&cfg.layout).data as usize;
        r.segments += 1;
        if here < k {
            r.segments_unreadable += 1;
            example(&mut r, format!("segment {ino} epoch {epoch} #{seg}: {here} of {} shards, needs {k}", nodes.len()));
        } else if here < nodes.len() {
            r.segments_degraded += 1;
        }
    }

    // WAL records above `applied`: each replica holds the whole record.
    let mut recs: HashMap<(u64, u64), usize> = HashMap::new();
    let by_ino: HashMap<u64, &owfs_meta::fs::Wal> = wals.iter().map(|(i, w)| (*i, w)).collect();
    for &(n, [ino, stripe, version, _]) in &present {
        let Some(w) = by_ino.get(&ino) else { continue };
        if stripe == WAL_STRIPE | w.epoch && version > w.applied {
            *recs.entry((ino, version)).or_default() += usize::from(w.nodes.contains(&n));
        }
    }
    for ((ino, seq), here) in recs {
        let w = by_ino[&ino];
        r.wal_records += 1;
        if here == 0 {
            r.wal_records_unreadable += 1;
            example(&mut r, format!("wal {ino} record {seq}: no replica on its nodes"));
        } else if here < w.nodes.iter().filter(|&&n| n != NO_NODE).count() {
            r.wal_records_degraded += 1;
        }
    }
    Ok(r)
}
