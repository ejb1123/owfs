//! What the manager knows about the cluster, for `/metrics`, the web UI and
//! the event log: pass results and durations, a periodic cluster status
//! (nodes, capacity, throughput, degraded stripes, metadata servers), and
//! rebuild/scrub events. Lives beside the passes rather than inside them.

use crate::{EjectReport, RepairReport, ScrubReport};
use owfs_client::meta::MetaClient;
use owfs_meta::events::{kind, NewEvent, Severity};
use owfs_meta::fs::{DriveIdent, NodeState, NO_NODE};
use owfs_metrics::{Counter, Histogram, Out, Registry};
use serde::Serialize;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Background passes, for per-pass metrics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pass {
    Health = 0,
    Repair = 1,
    Rebalance = 2,
    Scrub = 3,
    Drain = 4,
    Eject = 5,
}
const PASSES: [(Pass, &str); 6] = [
    (Pass::Health, "health"),
    (Pass::Repair, "repair"),
    (Pass::Rebalance, "rebalance"),
    (Pass::Scrub, "scrub"),
    (Pass::Drain, "drain"),
    (Pass::Eject, "eject"),
];

#[derive(Default)]
struct PassStats {
    runs: Counter,
    failures: Counter,
    duration: Histogram,
    last_success: Mutex<Option<f64>>,
}

#[derive(Default)]
struct Totals {
    stripes_repaired: Counter,
    shards_rebuilt: Counter,
    epochs_repaired: Counter,
    segments_rebuilt: Counter,
    rebalance_moves: Counter,
    scrub_corrupt: Counter,
    scrub_missing: Counter,
    orphans_deleted: Counter,
    drive_ejects: Counter,
    drives_removed: Counter,
    drives_swapped: Counter,
}

/// Drive verdicts as the last eject pass judged them.
#[derive(Default)]
struct DriveView {
    /// Node → (verdict, why) for nodes that aren't healthy.
    verdict: HashMap<u32, (&'static str, String)>,
    /// Why the wanted eject is held back, if it is.
    blocked: Option<String>,
    /// Drive identity per node, kept after the node is removed (for the
    /// "replace drive …" event).
    idents: HashMap<u32, DriveIdent>,
}

/// "node 3 (KCD61LUL7T68 31C0A0FYT7C8, slot 167)": what an operator needs.
fn drive_name(id: u32, d: Option<&DriveIdent>) -> String {
    let Some(d) = d else { return format!("node {id}") };
    let what: Vec<&str> = [&d.model, &d.serial].into_iter().filter_map(|v| v.as_deref()).collect();
    match (what.is_empty(), &d.slot) {
        (true, None) => format!("node {id}"),
        (true, Some(slot)) => format!("node {id} (slot {slot})"),
        (false, None) => format!("node {id} ({})", what.join(" ")),
        (false, Some(slot)) => format!("node {id} ({}, slot {slot})", what.join(" ")),
    }
}

/// One chunk server as the manager last saw it.
#[derive(Debug, Clone, Serialize, Default)]
pub struct NodeStatus {
    pub id: u32,
    pub url: String,
    pub state: String,
    pub domain: String,
    pub reachable: bool,
    pub used_bytes: u64,
    pub total_bytes: u64,
    pub chunks: u64,
    /// Bytes/s and ops/s since the previous sample.
    pub read_bps: f64,
    pub write_bps: f64,
    pub read_iops: f64,
    pub write_iops: f64,
    pub errors_total: u64,
    pub rdma: bool,
    pub build: String,
    /// The drive as metadata records it (model, serial, slot).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub drive: Option<DriveIdent>,
    /// healthy, suspect, faulty or slow (the manager's last drive verdict).
    pub verdict: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub verdict_reason: String,
    /// Being ejected (drained) and why.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub eject: Option<String>,
    /// Never auto-ejected (operator hold).
    pub hold: bool,
}

/// One metadata server.
#[derive(Debug, Clone, Serialize, Default)]
pub struct MetaStatus {
    pub url: String,
    pub reachable: bool,
    pub role: String,
    pub term: u64,
    pub commit: u64,
    pub applied: u64,
    pub build: String,
}

/// The cluster at the last status sample (`/api/overview`).
#[derive(Debug, Clone, Serialize, Default)]
pub struct ClusterStatus {
    /// Unix seconds of the sample (0 = none yet).
    pub time: f64,
    /// "ok", "degraded" (redundancy reduced, rebuild pending or running),
    /// "critical" (no metadata leader, or data unavailable), "unknown".
    pub health: String,
    pub reasons: Vec<String>,
    pub nodes: Vec<NodeStatus>,
    pub meta: Vec<MetaStatus>,
    pub level: u32,
    pub stripes: u64,
    pub degraded_stripes: u64,
    /// Stripes with more shards lost than parity (unreadable until a node returns).
    pub unavailable_stripes: u64,
    pub degraded_epochs: u64,
    pub used_bytes: u64,
    pub total_bytes: u64,
    pub read_bps: f64,
    pub write_bps: f64,
    pub read_iops: f64,
    pub write_iops: f64,
    pub layout: String,
}

/// Previous throughput sample of a node: (when, read bytes, write bytes, read ops, write ops).
type Sample = (Instant, f64, f64, f64, f64);

pub struct Observer {
    pub registry: Registry,
    passes: [PassStats; 6],
    totals: Totals,
    status: Mutex<ClusterStatus>,
    samples: Mutex<HashMap<u32, Sample>>,
    /// Per node: cumulative shard-latency histograms at each sample, oldest
    /// first, kept for `latency_window` (slow-drive detection).
    lat_hist: Mutex<HashMap<u32, std::collections::VecDeque<(Instant, LatHist)>>>,
    latency_window: Mutex<Duration>,
    /// Rebuild in progress since (for rebuild_start/rebuild_done events).
    rebuild_since: Mutex<Option<(Instant, u64)>>,
    stuck: Mutex<bool>,
    drives: Mutex<DriveView>,
    meta: MetaClient,
    meta_urls: Vec<String>,
    http: reqwest::Client,
    source: String,
}

fn now_unix() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0.0, |d| d.as_secs_f64())
}

impl Observer {
    /// `meta_urls`: the comma-separated metadata URLs the manager was given.
    pub fn new(meta_urls: &str) -> Result<Arc<Self>, owfs_client::ClientError> {
        let o = Arc::new(Self {
            registry: Registry::new(),
            passes: Default::default(),
            totals: Default::default(),
            status: Mutex::new(ClusterStatus { health: "unknown".into(), ..Default::default() }),
            samples: Default::default(),
            lat_hist: Default::default(),
            latency_window: Mutex::new(Duration::from_secs(300)),
            rebuild_since: Default::default(),
            stuck: Default::default(),
            drives: Default::default(),
            meta: MetaClient::new(meta_urls)?,
            meta_urls: meta_urls.split(',').map(|u| u.trim().trim_end_matches('/').to_string()).filter(|u| !u.is_empty()).collect(),
            http: owfs_auth::http_builder().timeout(Duration::from_secs(3)).build()?,
            source: format!("manager@{}", hostname()),
        });
        let w = Arc::downgrade(&o);
        o.registry
            .collect(move |out| {
                if let Some(o) = w.upgrade() {
                    o.collect(out)
                }
            })
            .forever();
        Ok(o)
    }

    pub fn meta(&self) -> &MetaClient {
        &self.meta
    }

    pub fn status(&self) -> ClusterStatus {
        self.status.lock().unwrap().clone()
    }

    /// Record a pass that ran for `d`.
    pub fn pass_done(&self, p: Pass, d: Duration, ok: bool) {
        let s = &self.passes[p as usize];
        s.runs.inc();
        s.duration.observe_duration(d);
        if ok {
            *s.last_success.lock().unwrap() = Some(now_unix());
        } else {
            s.failures.inc();
        }
    }

    pub async fn repair_done(&self, r: &RepairReport) {
        let t = &self.totals;
        t.stripes_repaired.add(r.stripes_repaired as u64);
        t.shards_rebuilt.add(r.shards_rebuilt as u64);
        t.epochs_repaired.add(r.epochs_repaired as u64);
        t.segments_rebuilt.add(r.segments_rebuilt);
        let was = std::mem::replace(&mut *self.stuck.lock().unwrap(), r.stuck > 0);
        if r.stuck > 0 && !was {
            let msg = format!("{} degraded stripes can't be repaired now (no spare healthy node, or too few survivors)", r.stuck);
            self.event(NewEvent::new(Severity::Critical, kind::REPAIR_STUCK, &self.source, msg)).await;
        }
    }

    pub async fn rebalance_done(&self, moves: usize) {
        self.totals.rebalance_moves.add(moves as u64);
        if moves > 0 {
            self.event(NewEvent::new(Severity::Info, kind::REBALANCE, &self.source, format!("rebalance moved {moves} shards"))).await;
        }
    }

    pub async fn scrub_done(&self, r: &ScrubReport) {
        let t = &self.totals;
        t.scrub_corrupt.add(r.corrupt as u64);
        t.scrub_missing.add(r.missing as u64);
        t.orphans_deleted.add(r.orphans_deleted as u64);
        if r.corrupt > 0 || r.missing > 0 {
            let msg = format!("scrub found {} corrupt and {} missing shards; repair rebuilds them", r.corrupt, r.missing);
            self.event(NewEvent::new(Severity::Warning, kind::CORRUPTION, &self.source, msg)).await;
        }
        let msg = format!("scrub done: {} corrupt, {} missing, {} orphans deleted", r.corrupt, r.missing, r.orphans_deleted);
        self.event(NewEvent::new(Severity::Info, kind::SCRUB_DONE, &self.source, msg)).await;
    }

    /// Turn an eject pass's report into events (on changes only) and the
    /// verdicts shown in metrics and the UI.
    pub async fn eject_done(&self, r: &EjectReport) {
        for ev in self.drive_events(r) {
            self.event(ev).await;
        }
    }

    /// The state change behind `eject_done`: the events to record.
    fn drive_events(&self, r: &EjectReport) -> Vec<NewEvent> {
        let live: Option<Vec<u32>> = {
            let st = self.status.lock().unwrap();
            (st.time > 0.0).then(|| st.nodes.iter().map(|n| n.id).collect())
        };
        let mut evs = Vec::new();
        {
            let mut d = self.drives.lock().unwrap();
            let mut now: HashMap<u32, (&'static str, String)> = HashMap::new();
            for (list, v) in [(&r.suspect, "suspect"), (&r.slow, "slow"), (&r.faulty, "faulty")] {
                for (id, why) in list {
                    now.insert(*id, (v, why.clone()));
                }
            }
            for (id, (v, why)) in &now {
                if d.verdict.get(id).map(|p| p.0) != Some(*v) {
                    let (sev, k) = match *v {
                        "faulty" => (Severity::Critical, kind::DRIVE_FAULTY),
                        "slow" => (Severity::Warning, kind::DRIVE_SLOW),
                        _ => (Severity::Warning, kind::DRIVE_SUSPECT),
                    };
                    let msg = format!("drive {} {v}: {why}", drive_name(*id, d.idents.get(id)));
                    evs.push(NewEvent::new(sev, k, &self.source, msg).node(*id));
                }
            }
            for (id, (v, _)) in &d.verdict {
                // Gone from the lists: healthy again, unless the node itself is gone.
                if !now.contains_key(id) && live.as_ref().map_or(true, |l| l.contains(id)) {
                    let msg = format!("drive {} healthy again (was {v})", drive_name(*id, d.idents.get(id)));
                    evs.push(NewEvent::new(Severity::Info, kind::DRIVE_HEALTHY, &self.source, msg).node(*id));
                }
            }
            d.verdict = now;
            if let Some((id, why)) = &r.ejected {
                self.totals.drive_ejects.inc();
                let msg = format!("auto-eject: draining drive {} ({why}); shards move off while it still serves reads", drive_name(*id, d.idents.get(id)));
                evs.push(NewEvent::new(Severity::Warning, kind::DRIVE_EJECT_START, &self.source, msg).node(*id));
            }
            for id in &r.removed {
                self.totals.drives_removed.inc();
                let msg = match d.idents.get(id) {
                    Some(i) => {
                        let what: Vec<&str> = [&i.model, &i.serial].into_iter().filter_map(|v| v.as_deref()).collect();
                        let slot = i.slot.as_deref().map_or("unknown slot".to_string(), |s| format!("slot {s}"));
                        format!("ejected drive drained and node {id} removed: replace drive in {slot} ({})", what.join(" "))
                    }
                    None => format!("ejected drive drained and node {id} removed: replace its drive"),
                };
                evs.push(NewEvent::new(Severity::Warning, kind::DRIVE_EJECTED, &self.source, msg).node(*id));
                d.verdict.remove(id);
            }
            for id in &r.swapped {
                self.totals.drives_swapped.inc();
                let msg = format!("a different drive answers behind node {id}: its old shards are gone, repair rebuilds them");
                evs.push(NewEvent::new(Severity::Critical, kind::DRIVE_SWAPPED, &self.source, msg).node(*id));
            }
            if r.deferred != d.blocked {
                if let Some(why) = &r.deferred {
                    evs.push(NewEvent::new(Severity::Warning, kind::DRIVE_EJECT_BLOCKED, &self.source, format!("auto-eject held back: {why}")));
                }
                d.blocked = r.deferred.clone();
            }
        }
        evs
    }

    /// Best effort: the event log may be disabled (cluster level) or the
    /// leader away; the manager carries on either way.
    pub async fn event(&self, ev: NewEvent) {
        if let Err(e) = self.meta.post_event(&ev).await {
            tracing::debug!(error = %e, kind = %ev.kind, "event not recorded");
        }
    }

    pub async fn started(&self) {
        let msg = format!("manager started ({})", owfs_core::format::BUILD);
        self.event(NewEvent::new(Severity::Info, kind::MANAGER_STARTED, &self.source, msg)).await;
    }

    /// Take a new cluster status sample (every few seconds).
    pub async fn refresh(&self) {
        let mut st = ClusterStatus { time: now_unix(), ..Default::default() };
        let mut reasons = Vec::new();
        // Metadata servers.
        for url in &self.meta_urls {
            let mut m = MetaStatus { url: url.clone(), ..Default::default() };
            if let Ok(r) = self.http.get(format!("{url}/raft/status")).send().await {
                if let Ok(s) = r.json::<owfs_meta::raft::RaftStatus>().await {
                    m.reachable = true;
                    m.role = format!("{:?}", s.role).to_lowercase();
                    m.term = s.term;
                    m.commit = s.commit;
                    m.applied = s.applied;
                    m.build = s.build.unwrap_or_default();
                }
            }
            st.meta.push(m);
        }
        let cfg = match self.meta.config().await {
            Ok(c) => c,
            Err(e) => {
                st.health = "critical".into();
                st.reasons = vec![format!("metadata service unavailable: {e}")];
                *self.status.lock().unwrap() = st;
                return;
            }
        };
        st.layout = format!("{}+{}", cfg.layout.data, cfg.layout.parity);
        st.level = self.meta.level().await.map_or(0, |l| l.level);
        let parity = cfg.layout.parity as usize;
        let state: HashMap<u32, NodeState> = cfg.nodes.iter().map(|n| (n.id, n.state)).collect();

        // Chunk servers: usage and throughput from their /metrics.
        let mut asks = tokio::task::JoinSet::new();
        for n in cfg.nodes.clone() {
            let http = self.http.clone();
            asks.spawn(async move {
                let url = n.url.trim_end_matches('/').to_string();
                let text = async {
                    let r = http.get(format!("{url}/metrics")).send().await.ok()?;
                    if !r.status().is_success() {
                        return None;
                    }
                    r.text().await.ok()
                };
                let text = if n.state == NodeState::Out { None } else { text.await };
                (n, text)
            });
        }
        let now = Instant::now();
        let mut samples = self.samples.lock().unwrap().clone();
        while let Some(Ok((n, text))) = asks.join_next().await {
            let mut ns = NodeStatus {
                id: n.id,
                url: n.url.clone(),
                state: n.state.as_str().into(),
                domain: n.domain.clone(),
                drive: n.drive.clone(),
                eject: n.eject.as_ref().map(|e| e.reason.clone()),
                hold: n.hold,
                ..Default::default()
            };
            {
                let mut d = self.drives.lock().unwrap();
                if let Some(i) = &n.drive {
                    d.idents.insert(n.id, i.clone());
                }
                let (v, why) = d.verdict.get(&n.id).cloned().unwrap_or(("healthy", String::new()));
                ns.verdict = v.into();
                ns.verdict_reason = why;
            }
            if let Some(text) = text {
                let p = parse_prometheus(&text);
                ns.reachable = true;
                ns.used_bytes = p.get("owfs_chunk_used_bytes", &[]) as u64;
                ns.total_bytes = p.get("owfs_chunk_capacity_bytes", &[]) as u64;
                ns.chunks = p.get("owfs_chunk_chunks", &[]) as u64;
                ns.errors_total = p.sum("owfs_chunk_op_errors_total", &[]) as u64;
                ns.rdma = p.get("owfs_rdma_connections", &[]) > 0.0;
                ns.build = p.label("owfs_build_info", "build").unwrap_or_default();
                let rb = p.sum("owfs_chunk_bytes_total", &[("op", "get")]) + p.sum("owfs_chunk_bytes_total", &[("op", "get_range")]);
                let wb = p.sum("owfs_chunk_bytes_total", &[("op", "put")]);
                let ro = p.sum("owfs_chunk_ops_total", &[("op", "get")]) + p.sum("owfs_chunk_ops_total", &[("op", "get_range")]);
                let wo = p.sum("owfs_chunk_ops_total", &[("op", "put")]);
                if let Some((t0, rb0, wb0, ro0, wo0)) = samples.get(&n.id) {
                    let dt = now.duration_since(*t0).as_secs_f64();
                    // A restarted server's counters start over: no rate then.
                    if dt > 0.0 && rb >= *rb0 && wb >= *wb0 && ro >= *ro0 && wo >= *wo0 {
                        ns.read_bps = (rb - rb0) / dt;
                        ns.write_bps = (wb - wb0) / dt;
                        ns.read_iops = (ro - ro0) / dt;
                        ns.write_iops = (wo - wo0) / dt;
                    }
                }
                samples.insert(n.id, (now, rb, wb, ro, wo));
                self.record_latency(n.id, now, LatHist::from_scrape(&p));
            } else {
                samples.remove(&n.id);
                self.lat_hist.lock().unwrap().remove(&n.id);
            }
            st.used_bytes += ns.used_bytes;
            st.total_bytes += ns.total_bytes;
            st.read_bps += ns.read_bps;
            st.write_bps += ns.write_bps;
            st.read_iops += ns.read_iops;
            st.write_iops += ns.write_iops;
            st.nodes.push(ns);
        }
        *self.samples.lock().unwrap() = samples;
        st.nodes.sort_by_key(|n| n.id);

        // Data protection: stripes with shards on nodes that aren't up.
        if let Ok(stripes) = self.meta.all_stripes().await {
            st.stripes = stripes.len() as u64;
            for (_, _, l) in &stripes {
                let lost = l.nodes.iter().filter(|n| **n == NO_NODE || state.get(n) != Some(&NodeState::Up)).count();
                if lost > 0 {
                    st.degraded_stripes += 1;
                }
                if lost > parity {
                    st.unavailable_stripes += 1;
                }
            }
        }
        if let Ok(segs) = self.meta.seglogs().await {
            for (_, s) in segs {
                for (_, nodes) in s.epochs {
                    if nodes.iter().any(|n| *n == NO_NODE || state.get(n) != Some(&NodeState::Up)) {
                        st.degraded_epochs += 1;
                    }
                }
            }
        }

        let leader = st.meta.iter().any(|m| m.role == "leader");
        let (down, out) = (
            cfg.nodes.iter().filter(|n| n.state == NodeState::Down).count(),
            cfg.nodes.iter().filter(|n| n.state == NodeState::Out).count(),
        );
        if !leader && !st.meta.is_empty() {
            reasons.push("no metadata leader".to_string());
        }
        if st.unavailable_stripes > 0 {
            reasons.push(format!("{} stripes have lost more shards than parity", st.unavailable_stripes));
        }
        let critical = !reasons.is_empty();
        if down > 0 {
            reasons.push(format!("{down} node(s) down"));
        }
        if out > 0 {
            reasons.push(format!("{out} node(s) out"));
        }
        if st.degraded_stripes + st.degraded_epochs > 0 {
            reasons.push(format!("{} stripes and {} segment epochs degraded", st.degraded_stripes, st.degraded_epochs));
        }
        let faulty: Vec<String> = st.nodes.iter().filter(|n| n.verdict == "faulty" && n.eject.is_none()).map(|n| n.id.to_string()).collect();
        if !faulty.is_empty() {
            reasons.push(format!("faulty drive on node {} (not ejected)", faulty.join(", ")));
        }
        let ejecting: Vec<String> = st.nodes.iter().filter(|n| n.eject.is_some()).map(|n| n.id.to_string()).collect();
        if !ejecting.is_empty() {
            reasons.push(format!("draining ejected node {}", ejecting.join(", ")));
        }
        if st.total_bytes > 0 && st.used_bytes as f64 / st.total_bytes as f64 > 0.85 {
            reasons.push(format!("capacity {:.0}% used", 100.0 * st.used_bytes as f64 / st.total_bytes as f64));
        }
        st.health = if critical { "critical" } else if reasons.is_empty() { "ok" } else { "degraded" }.into();
        st.reasons = reasons;

        // Rebuild start / finish events, from the degraded count.
        let degraded = st.degraded_stripes + st.degraded_epochs;
        let change = {
            let mut r = self.rebuild_since.lock().unwrap();
            match (*r, degraded) {
                (None, d) if d > 0 => {
                    *r = Some((now, d));
                    Some(NewEvent::new(
                        Severity::Warning,
                        kind::REBUILD_START,
                        &self.source,
                        format!("{} stripes and {} segment epochs degraded: rebuild pending", st.degraded_stripes, st.degraded_epochs),
                    ))
                }
                (Some((t0, d0)), 0) => {
                    *r = None;
                    let secs = now.duration_since(t0).as_secs();
                    Some(NewEvent::new(Severity::Info, kind::REBUILD_DONE, &self.source, format!("redundancy restored: {d0} degraded stripes/epochs repaired in {secs}s")))
                }
                (Some((t0, d0)), d) if d > d0 => {
                    *r = Some((t0, d));
                    None
                }
                _ => None,
            }
        };
        *self.status.lock().unwrap() = st;
        if let Some(ev) = change {
            self.event(ev).await;
        }
    }

    /// How far back `node_latency` looks (default 5 minutes).
    pub fn set_latency_window(&self, w: Duration) {
        *self.latency_window.lock().unwrap() = w;
    }

    fn record_latency(&self, node: u32, now: Instant, h: LatHist) {
        let window = *self.latency_window.lock().unwrap();
        let mut all = self.lat_hist.lock().unwrap();
        let q = all.entry(node).or_default();
        // Counters went backwards: the server restarted, start over.
        if q.back().is_some_and(|(_, last)| h.total() < last.total()) {
            q.clear();
        }
        q.push_back((now, h));
        // Keep the newest sample at least `window` old as the baseline.
        while q.len() > 2 && now.duration_since(q[1].0) >= window {
            q.pop_front();
        }
    }

    /// Shard latency per node over the latency window (bucket deltas of
    /// `owfs_chunk_op_seconds`, all transports): the input for slow-drive
    /// detection. Percentiles are bucket upper bounds (log2 buckets, so at
    /// most 2x high); compare nodes with each other, not with absolutes.
    /// `ops` tells busy nodes from idle ones (ignore those with few ops).
    pub fn node_latency(&self) -> Vec<NodeLatency> {
        let all = self.lat_hist.lock().unwrap();
        let mut out: Vec<NodeLatency> = all
            .iter()
            .filter_map(|(&node, q)| {
                let ((t0, first), (t1, last)) = (q.front()?, q.back()?);
                if q.len() < 2 {
                    return None;
                }
                let d = last.minus(first);
                Some(NodeLatency {
                    node,
                    secs: t1.duration_since(*t0).as_secs_f64(),
                    ops: d.total() as u64,
                    p50: quantile(&d.all, 0.5),
                    p99: quantile(&d.all, 0.99),
                    read_p99: quantile(&d.read, 0.99),
                    write_p99: quantile(&d.write, 0.99),
                    peer_ratio: None,
                })
            })
            .collect();
        out.sort_by_key(|n| n.node);
        // Ratio to the median p99 of the other busy nodes.
        let busy: Vec<(u32, f64)> = out.iter().filter(|n| n.ops >= MIN_OPS_FOR_PEERS).filter_map(|n| Some((n.node, n.p99?))).collect();
        for n in out.iter_mut() {
            let (Some(p99), true) = (n.p99, n.ops >= MIN_OPS_FOR_PEERS) else { continue };
            let mut peers: Vec<f64> = busy.iter().filter(|(id, _)| *id != n.node).map(|(_, v)| *v).collect();
            if peers.is_empty() {
                continue;
            }
            peers.sort_by(f64::total_cmp);
            let median = peers[peers.len() / 2];
            if median > 0.0 {
                n.peer_ratio = Some(p99 / median);
            }
        }
        out
    }

    fn collect(&self, o: &mut Out) {
        for (p, name) in PASSES {
            let s = &self.passes[p as usize];
            let l = [("pass", name)];
            o.counter("owfs_manager_pass_runs_total", "Manager passes run", &l, s.runs.get());
            o.counter("owfs_manager_pass_failures_total", "Manager passes that failed", &l, s.failures.get());
            o.histogram("owfs_manager_pass_seconds", "Duration of manager passes", &l, &s.duration);
            if let Some(t) = *s.last_success.lock().unwrap() {
                o.gauge("owfs_manager_pass_last_success_timestamp_seconds", "When each pass last succeeded", &l, t);
            }
        }
        let t = &self.totals;
        o.counter("owfs_manager_stripes_repaired_total", "Stripes repaired", &[], t.stripes_repaired.get());
        o.counter("owfs_manager_shards_rebuilt_total", "Stripe shards rebuilt", &[], t.shards_rebuilt.get());
        o.counter("owfs_manager_epochs_repaired_total", "Segment epochs moved off failed nodes", &[], t.epochs_repaired.get());
        o.counter("owfs_manager_segments_rebuilt_total", "Segment shards rebuilt", &[], t.segments_rebuilt.get());
        o.counter("owfs_manager_rebalance_moves_total", "Shards moved by rebalance", &[], t.rebalance_moves.get());
        o.counter("owfs_manager_scrub_corrupt_total", "Corrupt shards found by scrub", &[], t.scrub_corrupt.get());
        o.counter("owfs_manager_scrub_missing_total", "Missing shards found by scrub", &[], t.scrub_missing.get());
        o.counter("owfs_manager_orphans_deleted_total", "Unreferenced chunks deleted by scrub", &[], t.orphans_deleted.get());
        o.counter("owfs_manager_drive_ejects_total", "Auto-ejects started (drive drained)", &[], t.drive_ejects.get());
        o.counter("owfs_manager_drives_removed_total", "Ejected drives drained and removed (replace them)", &[], t.drives_removed.get());
        o.counter("owfs_manager_drives_swapped_total", "Drives found swapped behind a registered node", &[], t.drives_swapped.get());
        o.gauge("owfs_manager_eject_blocked", "1 if a wanted auto-eject is held back by a safety rule", &[], self.drives.lock().unwrap().blocked.is_some() as u8 as f64);
        o.gauge("owfs_manager_repair_stuck", "1 if the last repair pass left stripes it could not repair", &[], *self.stuck.lock().unwrap() as u8 as f64);

        // Latency samples come from node scrapes, not the status snapshot.
        for n in self.node_latency() {
            let id = n.node.to_string();
            let l = [("node", id.as_str())];
            if let Some(v) = n.p99 {
                o.gauge("owfs_node_latency_p99_seconds", "Shard op p99 per node over the latency window (bucket bound)", &l, v);
            }
            if let Some(v) = n.peer_ratio {
                o.gauge("owfs_node_latency_peer_ratio", "Node's shard p99 divided by the median p99 of its busy peers", &l, v);
            }
            o.gauge("owfs_node_latency_window_ops", "Shard ops counted in the latency window", &l, n.ops as f64);
        }
        let st = self.status.lock().unwrap();
        if st.time == 0.0 {
            return;
        }
        o.gauge("owfs_cluster_status_timestamp_seconds", "When the manager last sampled the cluster", &[], st.time);
        for h in ["ok", "degraded", "critical"] {
            o.gauge("owfs_cluster_health", "1 for the cluster's current health", &[("health", h)], (st.health == h) as u8 as f64);
        }
        o.gauge("owfs_cluster_stripes", "Stripes in the cluster", &[], st.stripes as f64);
        o.gauge("owfs_cluster_degraded_stripes", "Stripes with a shard on a node that isn't up (rebuild remaining)", &[], st.degraded_stripes as f64);
        o.gauge("owfs_cluster_unavailable_stripes", "Stripes with more shards lost than parity", &[], st.unavailable_stripes as f64);
        o.gauge("owfs_cluster_degraded_epochs", "Segment epochs with a shard on a node that isn't up", &[], st.degraded_epochs as f64);
        o.gauge("owfs_cluster_used_bytes", "Chunk data stored, all nodes", &[], st.used_bytes as f64);
        o.gauge("owfs_cluster_capacity_bytes", "Chunk capacity, all reachable nodes", &[], st.total_bytes as f64);
        o.gauge("owfs_cluster_level", "Cluster feature level", &[], st.level as f64);
        if let Some((t0, _)) = *self.rebuild_since.lock().unwrap() {
            o.gauge("owfs_cluster_rebuild_seconds", "How long redundancy has been reduced", &[], t0.elapsed().as_secs_f64());
        }
        let mut by = std::collections::BTreeMap::from([("up", 0u32), ("down", 0), ("out", 0)]);
        for n in &st.nodes {
            if let Some(c) = by.get_mut(n.state.as_str()) {
                *c += 1;
            }
            let id = n.id.to_string();
            let l = [("node", id.as_str()), ("url", n.url.as_str())];
            o.gauge("owfs_node_up", "1 if the node is up and its /metrics answered", &l, (n.state == "up" && n.reachable) as u8 as f64);
            let nl = [("node", id.as_str())];
            for v in ["healthy", "suspect", "slow", "faulty"] {
                let l = [("node", id.as_str()), ("verdict", v)];
                o.gauge("owfs_drive_verdict", "1 for each node's current drive verdict (manager)", &l, (n.verdict == v) as u8 as f64);
            }
            o.gauge("owfs_node_ejecting", "1 if the node is being ejected (drained)", &nl, n.eject.is_some() as u8 as f64);
            o.gauge("owfs_node_eject_hold", "1 if the node is held from auto-eject", &nl, n.hold as u8 as f64);
        }
        for (state, c) in by {
            o.gauge("owfs_cluster_nodes", "Chunk servers by state", &[("state", state)], c as f64);
        }
        let leaders = st.meta.iter().filter(|m| m.role == "leader").count();
        o.gauge("owfs_cluster_meta_leaders", "Metadata servers that report being leader", &[], leaders as f64);
        o.gauge("owfs_cluster_meta_reachable", "Metadata servers reachable", &[], st.meta.iter().filter(|m| m.reachable).count() as f64);
        o.gauge("owfs_cluster_meta_servers", "Metadata servers configured", &[], st.meta.len() as f64);
    }
}

/// Nodes with fewer ops than this in the window don't count as peers and
/// get no ratio (idle noise).
pub const MIN_OPS_FOR_PEERS: u64 = 1000;

/// Shard latency of one node over the latency window. See `Observer::node_latency`.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NodeLatency {
    pub node: u32,
    /// Length of the window actually covered.
    pub secs: f64,
    pub ops: u64,
    pub p50: Option<f64>,
    pub p99: Option<f64>,
    pub read_p99: Option<f64>,
    pub write_p99: Option<f64>,
    /// p99 / median p99 of the other busy nodes (None: idle, or no peers).
    pub peer_ratio: Option<f64>,
}

/// Cumulative `owfs_chunk_op_seconds` buckets of one scrape: (le, count),
/// sorted by le, +Inf last; all ops, reads (get, get_range), writes (put).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LatHist {
    all: Vec<(f64, f64)>,
    read: Vec<(f64, f64)>,
    write: Vec<(f64, f64)>,
}

impl LatHist {
    pub fn from_scrape(p: &Scrape) -> Self {
        let pick = |ops: &[&str]| -> Vec<(f64, f64)> {
            let mut by: std::collections::BTreeMap<u64, (f64, f64)> = Default::default();
            for (name, labels, v) in &p.0 {
                if name != "owfs_chunk_op_seconds_bucket" {
                    continue;
                }
                let op = labels.iter().find(|(k, _)| k == "op").map(|(_, v)| v.as_str()).unwrap_or("");
                if !ops.is_empty() && !ops.contains(&op) {
                    continue;
                }
                let Some(le) = labels.iter().find(|(k, _)| k == "le").map(|(_, v)| v.as_str()) else { continue };
                let le: f64 = if le == "+Inf" { f64::INFINITY } else { le.parse().unwrap_or(f64::INFINITY) };
                let e = by.entry(le.to_bits()).or_insert((le, 0.0));
                e.1 += v;
            }
            let mut v: Vec<(f64, f64)> = by.into_values().collect();
            v.sort_by(|a, b| a.0.total_cmp(&b.0));
            v
        };
        Self { all: pick(&[]), read: pick(&["get", "get_range"]), write: pick(&["put"]) }
    }
    fn total(&self) -> f64 {
        self.all.last().map_or(0.0, |b| b.1)
    }
    /// `self - earlier`, bucket by bucket (same bucket bounds).
    fn minus(&self, earlier: &LatHist) -> LatHist {
        let sub = |a: &[(f64, f64)], b: &[(f64, f64)]| -> Vec<(f64, f64)> {
            a.iter().map(|&(le, c)| (le, (c - b.iter().find(|x| x.0 == le).map_or(0.0, |x| x.1)).max(0.0))).collect()
        };
        LatHist { all: sub(&self.all, &earlier.all), read: sub(&self.read, &earlier.read), write: sub(&self.write, &earlier.write) }
    }
}

/// Upper bound of the bucket holding quantile `q` of cumulative buckets.
/// None when empty; the largest finite bound when it falls in +Inf.
fn quantile(cum: &[(f64, f64)], q: f64) -> Option<f64> {
    let total = cum.last()?.1;
    if total <= 0.0 {
        return None;
    }
    let rank = (q * total).ceil().max(1.0);
    let finite_max = cum.iter().rev().find(|b| b.0.is_finite()).map(|b| b.0);
    cum.iter().find(|b| b.1 >= rank).map(|b| if b.0.is_finite() { b.0 } else { finite_max.unwrap_or(b.0) })
}

#[cfg(test)]
pub(crate) fn render_for_test(o: &Observer) -> String {
    owfs_metrics::render(&[&o.registry])
}

fn hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "?".into())
}

/// Parsed Prometheus text: (name, labels, value) triples.
pub struct Scrape(Vec<(String, Vec<(String, String)>, f64)>);

impl Scrape {
    fn matches(l: &[(String, String)], want: &[(&str, &str)]) -> bool {
        want.iter().all(|(k, v)| l.iter().any(|(a, b)| a == k && b == v))
    }
    /// First sample of `name` whose labels include `want` (0 if none).
    pub fn get(&self, name: &str, want: &[(&str, &str)]) -> f64 {
        self.0.iter().find(|(n, l, _)| n == name && Self::matches(l, want)).map_or(0.0, |s| s.2)
    }
    /// Sum of every sample of `name` whose labels include `want`.
    pub fn sum(&self, name: &str, want: &[(&str, &str)]) -> f64 {
        self.0.iter().filter(|(n, l, _)| n == name && Self::matches(l, want)).map(|s| s.2).sum()
    }
    pub fn label(&self, name: &str, label: &str) -> Option<String> {
        self.0.iter().find(|(n, _, _)| n == name)?.1.iter().find(|(k, _)| k == label).map(|(_, v)| v.clone())
    }
}

/// Parse the Prometheus text format (enough for owfs's own output).
pub fn parse_prometheus(text: &str) -> Scrape {
    let mut out = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (head, value) = match line.rfind(' ') {
            Some(i) => (&line[..i], &line[i + 1..]),
            None => continue,
        };
        let Ok(v) = value.parse::<f64>().or_else(|_| if value == "+Inf" { Ok(f64::INFINITY) } else { Err(()) }) else { continue };
        let (name, labels) = match head.find('{') {
            Some(i) => (&head[..i], parse_labels(head[i + 1..].trim_end_matches('}'))),
            None => (head, Vec::new()),
        };
        out.push((name.to_string(), labels, v));
    }
    Scrape(out)
}

fn parse_labels(s: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut chars = s.chars().peekable();
    loop {
        let key: String = chars.by_ref().take_while(|c| *c != '=').collect::<String>().trim_start_matches(',').trim().to_string();
        if key.is_empty() || chars.next() != Some('"') {
            break;
        }
        let mut val = String::new();
        while let Some(c) = chars.next() {
            match c {
                '\\' => match chars.next() {
                    Some('n') => val.push('\n'),
                    Some(c) => val.push(c),
                    None => break,
                },
                '"' => break,
                c => val.push(c),
            }
        }
        out.push((key, val));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse() {
        let p = parse_prometheus(
            "# HELP x y\nowfs_chunk_bytes_total{op=\"get\",transport=\"tcp\"} 10\nowfs_chunk_bytes_total{op=\"get\",transport=\"rdma\"} 5\n\
             owfs_chunk_used_bytes 1e3\nowfs_build_info{version=\"0.1.0\",build=\"a \\\"b\\\"\"} 1\nh_bucket{le=\"+Inf\"} 3\n",
        );
        assert_eq!(p.sum("owfs_chunk_bytes_total", &[("op", "get")]), 15.0);
        assert_eq!(p.get("owfs_chunk_bytes_total", &[("transport", "rdma")]), 5.0);
        assert_eq!(p.get("owfs_chunk_used_bytes", &[]), 1000.0);
        assert_eq!(p.label("owfs_build_info", "build").as_deref(), Some("a \"b\""));
        assert_eq!(p.get("h_bucket", &[("le", "+Inf")]), 3.0);
        assert_eq!(p.get("missing", &[]), 0.0);
    }

    fn scrape(op: &str, buckets: &[(&str, f64)]) -> Scrape {
        let mut t = String::new();
        for (le, c) in buckets {
            t.push_str(&format!("owfs_chunk_op_seconds_bucket{{op=\"{op}\",transport=\"tcp\",le=\"{le}\"}} {c}\n"));
        }
        parse_prometheus(&t)
    }

    #[test]
    fn latency_quantiles_from_bucket_deltas() {
        // 1000 ops, 990 under 1 ms, 10 between 1 and 2 ms.
        let a = LatHist::from_scrape(&scrape("get", &[("0.001", 100.0), ("0.002", 100.0), ("+Inf", 100.0)]));
        let b = LatHist::from_scrape(&scrape("get", &[("0.001", 1090.0), ("0.002", 1100.0), ("+Inf", 1100.0)]));
        let d = b.minus(&a);
        assert_eq!(d.total(), 1000.0);
        assert_eq!(quantile(&d.all, 0.5), Some(0.001));
        assert_eq!(quantile(&d.read, 0.99), Some(0.001));
        assert_eq!(quantile(&d.read, 0.995), Some(0.002));
        assert_eq!(quantile(&d.write, 0.99), None, "no puts");
        // Everything past the last finite bound reports that bound.
        let slow = LatHist::from_scrape(&scrape("put", &[("0.001", 0.0), ("+Inf", 5.0)]));
        assert_eq!(quantile(&slow.write, 0.5), Some(0.001));
    }

    #[test]
    fn drive_names_carry_what_an_operator_needs() {
        let d = |model: Option<&str>, serial: Option<&str>, slot: Option<&str>| DriveIdent {
            model: model.map(Into::into),
            serial: serial.map(Into::into),
            slot: slot.map(Into::into),
            wwid: None,
        };
        assert_eq!(drive_name(3, None), "node 3");
        assert_eq!(drive_name(3, Some(&d(None, None, None))), "node 3");
        assert_eq!(drive_name(3, Some(&d(None, None, Some("167")))), "node 3 (slot 167)");
        assert_eq!(drive_name(3, Some(&d(Some("M"), Some("S"), None))), "node 3 (M S)");
        assert_eq!(drive_name(3, Some(&d(Some("M"), None, Some("167")))), "node 3 (M, slot 167)");
    }

    #[test]
    fn drive_verdicts_change_only_on_transitions() {
        let o = Observer::new("http://127.0.0.1:1").unwrap();
        let rep = |suspect: Vec<u32>, faulty: Vec<u32>, deferred: Option<&str>, swapped: Vec<u32>| EjectReport {
            suspect: suspect.into_iter().map(|id| (id, "temperature".to_string())).collect(),
            faulty: faulty.into_iter().map(|id| (id, "media errors +3".to_string())).collect(),
            deferred: deferred.map(Into::into),
            swapped,
            ..Default::default()
        };
        type K = Vec<(String, Option<u32>)>;
        let kinds = |evs: Vec<NewEvent>| -> K { evs.into_iter().map(|e| (e.kind, e.node)).collect() };
        let ev = |k: &str, n: Option<u32>| (k.to_string(), n);
        let none = K::new;
        let mut k = kinds(o.drive_events(&rep(vec![1], vec![2], Some("node 4 is down"), vec![5])));
        k.sort();
        assert_eq!(
            k,
            vec![
                ev(kind::DRIVE_EJECT_BLOCKED, None),
                ev(kind::DRIVE_FAULTY, Some(2)),
                ev(kind::DRIVE_SUSPECT, Some(1)),
                ev(kind::DRIVE_SWAPPED, Some(5)),
            ]
        );
        let text = render_for_test(&o);
        assert!(text.contains("owfs_manager_eject_blocked 1"), "{text}");
        assert!(text.contains("owfs_manager_drives_swapped_total 1"), "{text}");
        // Same verdicts, same block: nothing new.
        assert_eq!(kinds(o.drive_events(&rep(vec![1], vec![2], Some("node 4 is down"), vec![]))), none());
        // Node 1 recovers, node 2 stays faulty, the block clears (no event for clearing).
        assert_eq!(kinds(o.drive_events(&rep(vec![], vec![2], None, vec![]))), vec![ev(kind::DRIVE_HEALTHY, Some(1))]);
        let text = render_for_test(&o);
        assert!(text.contains("owfs_manager_eject_blocked 0"), "{text}");
        assert!(text.contains("owfs_manager_pass_runs_total{pass=\"eject\"} 0"), "{text}");
        // Removal: one event, and the node is forgotten for good.
        let r = EjectReport { faulty: vec![(2, "x".into())], removed: vec![2], ..Default::default() };
        assert_eq!(kinds(o.drive_events(&r)), vec![ev(kind::DRIVE_EJECTED, Some(2))]);
        assert_eq!(kinds(o.drive_events(&EjectReport::default())), none(), "no healthy-again for a removed node");
    }

    #[test]
    fn slow_node_stands_out_from_its_peers() {
        let o = Observer::new("http://127.0.0.1:1").unwrap();
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(60);
        let fast = |n: f64| LatHist::from_scrape(&scrape("get", &[("0.0005", n), ("0.004", n), ("+Inf", n)]));
        // Node 3: p99 between 2 and 4 ms; the others under 0.5 ms; node 4 idle.
        let slow = |n: f64| LatHist::from_scrape(&scrape("get", &[("0.0005", n * 0.5), ("0.004", n), ("+Inf", n)]));
        for id in 0..3 {
            o.record_latency(id, t0, fast(0.0));
            o.record_latency(id, t1, fast(5000.0));
        }
        o.record_latency(3, t0, slow(0.0));
        o.record_latency(3, t1, slow(5000.0));
        o.record_latency(4, t0, slow(0.0));
        o.record_latency(4, t1, slow(10.0));
        let l = o.node_latency();
        let by = |id: u32| l.iter().find(|n| n.node == id).unwrap().clone();
        assert_eq!(by(0).p99, Some(0.0005));
        assert_eq!(by(3).p99, Some(0.004));
        assert_eq!(by(3).peer_ratio, Some(8.0));
        assert_eq!(by(0).peer_ratio, Some(1.0));
        assert_eq!(by(4).peer_ratio, None, "idle: no ratio");
        assert_eq!(by(3).ops, 5000);
        // A restart (counters drop) starts the window over.
        o.record_latency(3, t1 + Duration::from_secs(5), slow(10.0));
        assert!(o.node_latency().iter().all(|n| n.node != 3), "one sample: no window yet");
        let text = render_for_test(&o);
        assert!(text.contains("owfs_node_latency_peer_ratio{node=\"0\"} 1"), "{text}");
    }
}
