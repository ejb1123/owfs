//! What the manager knows about the cluster, for `/metrics`, the web UI and
//! the event log: pass results and durations, a periodic cluster status
//! (nodes, capacity, throughput, degraded stripes, metadata servers), and
//! rebuild/scrub events. Lives beside the passes rather than inside them.

use crate::{RepairReport, ScrubReport};
use owfs_client::meta::MetaClient;
use owfs_meta::events::{kind, NewEvent, Severity};
use owfs_meta::fs::{NodeState, NO_NODE};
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
}
const PASSES: [(Pass, &str); 4] = [(Pass::Health, "health"), (Pass::Repair, "repair"), (Pass::Rebalance, "rebalance"), (Pass::Scrub, "scrub")];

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
    passes: [PassStats; 4],
    totals: Totals,
    status: Mutex<ClusterStatus>,
    samples: Mutex<HashMap<u32, Sample>>,
    /// Rebuild in progress since (for rebuild_start/rebuild_done events).
    rebuild_since: Mutex<Option<(Instant, u64)>>,
    stuck: Mutex<bool>,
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
            rebuild_since: Default::default(),
            stuck: Default::default(),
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
                ..Default::default()
            };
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
            } else {
                samples.remove(&n.id);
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
        o.gauge("owfs_manager_repair_stuck", "1 if the last repair pass left stripes it could not repair", &[], *self.stuck.lock().unwrap() as u8 as f64);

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
}
