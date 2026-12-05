//! Metadata service metrics (`GET /metrics`): Raft state, proposal (commit)
//! latency by op kind, HTTP requests by route, namespace and event-log
//! sizes. Names: `docs/design-observability.md`.

use crate::node::MetaNode;
use crate::raft::Role;
use crate::shard::GroupId;
use crate::MetaService;
use axum::extract::{MatchedPath, Request, State};
use axum::middleware::Next;
use axum::response::Response;
use owfs_metrics::{Counter, Family, Histogram, Out, Registry, Timer};
use std::sync::{Arc, Weak};

#[derive(Default)]
pub(crate) struct OpStat {
    ok: Counter,
    failed: Counter,
    latency: Histogram,
}

#[derive(Default)]
pub(crate) struct HttpStat {
    requests: Counter,
    errors: Counter,
    latency: Histogram,
}

/// Per-server metrics (several servers share a test process).
#[derive(Default)]
pub struct MetaMetrics {
    pub(crate) registry: Registry,
    ops: Family<&'static str, OpStat>,
    http: Family<(String, &'static str), HttpStat>,
    pub(crate) elections_won: Counter,
    pub(crate) events_failed: Counter,
    registered: std::sync::Once,
    node_registered: std::sync::Once,
}

impl MetaMetrics {
    /// A proposal of `kind` took from `t` to now.
    pub(crate) fn proposal(&self, kind: &'static str, t: Timer, ok: bool) {
        let s = self.ops.get(&kind);
        if ok { s.ok.inc() } else { s.failed.inc() }
        s.latency.observe_since(t);
    }

    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Register the server's collector (once; `app` calls it).
    pub(crate) fn register(svc: &Arc<MetaService>) {
        svc.obs.registered.call_once(|| {
            let w: Weak<MetaService> = Arc::downgrade(svc);
            svc.obs
                .registry
                .collect(move |o| {
                    if let Some(s) = w.upgrade() {
                        collect(&s, o);
                    }
                })
                .forever();
        });
    }
}

fn collect(s: &MetaService, o: &mut Out) {
    let m = &s.obs;
    for ((route, method), st) in m.http.entries() {
        let l = [("route", route.as_str()), ("method", method)];
        o.counter("owfs_meta_http_requests_total", "HTTP requests by route", &l, st.requests.get());
        o.counter("owfs_meta_http_errors_total", "HTTP requests answered 5xx", &l, st.errors.get());
        o.histogram("owfs_meta_http_request_seconds", "HTTP request latency by route", &l, &st.latency);
    }
    o.counter("owfs_meta_event_append_failures_total", "Internal events that could not be recorded", &[], m.events_failed.get());
    o.gauge("owfs_meta_max_level", "Highest cluster feature level this binary supports", &[], s.status().max_level as f64);
    collect_group(s, o, None);
    // Server-wide state held by the root group only.
    if let Ok(fs) = s.fs.try_lock() {
        o.gauge("owfs_meta_level", "Cluster feature level", &[], fs.level() as f64);
        o.gauge("owfs_meta_events_last_seq", "Sequence number of the newest cluster event", &[], fs.counts().event_seq as f64);
        let mut by = std::collections::BTreeMap::from([("up", 0u32), ("down", 0), ("out", 0)]);
        for n in fs.nodes() {
            *by.entry(n.state.as_str()).or_default() += 1;
        }
        for (state, n) in by {
            o.gauge("owfs_meta_nodes", "Chunk servers registered, by state", &[("state", state)], n as f64);
        }
    }
}

/// One Raft group's replica on this server: Raft state, proposals, leases
/// and the part of the namespace the group owns. The root group's series
/// carry no `group` label (as before metadata sharding); every other group
/// this server hosts adds `group="N"`.
fn collect_group(s: &MetaService, o: &mut Out, group: Option<GroupId>) {
    let g = group.map(|g| g.to_string());
    let with = |l: &[(&'static str, &'static str)]| -> Vec<(&'static str, String)> {
        let mut v: Vec<(&'static str, String)> = l.iter().map(|&(k, x)| (k, x.to_string())).collect();
        if let Some(g) = &g {
            v.push(("group", g.clone()));
        }
        v
    };
    fn lab<'a>(v: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
        v.iter().map(|(k, x)| (*k, x.as_str())).collect()
    }
    let base = with(&[]);
    let base = lab(&base);
    let m = &s.obs;
    for (kind, st) in m.ops.entries() {
        let l = with(&[("op", kind)]);
        let l = lab(&l);
        o.counter("owfs_meta_proposals_total", "Metadata ops proposed through Raft and applied", &l, st.ok.get());
        o.counter("owfs_meta_proposal_failures_total", "Proposals refused or failed (ENOENT, ESTALE, not leader...)", &l, st.failed.get());
        o.histogram("owfs_meta_proposal_seconds", "Proposal latency: journal, replication to a majority, apply", &l, &st.latency);
    }
    o.counter("owfs_raft_elections_won_total", "Elections this server won", &base, m.elections_won.get());

    let st = s.status();
    for (r, name) in [(Role::Follower, "follower"), (Role::Candidate, "candidate"), (Role::Leader, "leader")] {
        let l = with(&[("role", name)]);
        o.gauge("owfs_raft_role", "1 for this server's current Raft role", &lab(&l), (st.role == r) as u8 as f64);
    }
    o.gauge("owfs_raft_is_leader", "1 if this server is the Raft leader", &base, (st.role == Role::Leader) as u8 as f64);
    o.gauge("owfs_raft_has_leader", "1 if this server knows a leader", &base, st.leader.is_some() as u8 as f64);
    o.gauge("owfs_raft_term", "Current Raft term", &base, st.term as f64);
    o.gauge("owfs_raft_last_index", "Index of the last log entry", &base, st.last_index as f64);
    o.gauge("owfs_raft_commit_index", "Highest committed log index", &base, st.commit as f64);
    o.gauge("owfs_raft_applied_index", "Highest applied log index", &base, st.applied as f64);
    o.gauge("owfs_raft_snapshot_index", "Highest index folded into the snapshot", &base, st.snapshot_index as f64);
    o.gauge("owfs_raft_peers", "Metadata servers in the Raft group", &base, st.members.len().max(1) as f64);
    o.gauge("owfs_meta_halted", "1 if this server stopped applying (needs a newer build)", &base, s.halted().is_some() as u8 as f64);
    o.gauge("owfs_meta_leases", "Write leases held (leader only)", &base, s.leases.lock().unwrap().len() as f64);

    // The namespace: skip (rather than wait) if it's busy.
    if let Ok(fs) = s.fs.try_lock() {
        let c = fs.counts();
        o.gauge("owfs_meta_inodes", "Inodes in the namespace (this group's part)", &base, c.inodes as f64);
        o.gauge("owfs_meta_volumes", "Regular files (volumes) in the namespace (this group's part)", &base, c.files as f64);
        o.gauge("owfs_meta_stripe_versions", "Physical stripe versions referenced (this group's part)", &base, c.chunks as f64);
    }
}

/// Add the other groups this server hosts (`MetaNode`, metadata sharding)
/// to the root group's registry, i.e. to the server's `/metrics`. Groups
/// come and go with the hosting loop; each scrape lists the current ones.
pub fn register_node(node: &Arc<MetaNode>) {
    MetaMetrics::register(&node.root);
    let root = &node.root.obs;
    root.node_registered.call_once(|| {
        let w: Weak<MetaNode> = Arc::downgrade(node);
        root.registry
            .collect(move |o| {
                let Some(n) = w.upgrade() else { return };
                for g in n.hosted() {
                    if let Some(s) = n.group(g) {
                        collect_group(&s, o, Some(g));
                    }
                }
            })
            .forever();
    });
}

/// Axum middleware (as a `route_layer`): requests, 5xx and latency by route.
pub(crate) async fn track(State(m): State<Arc<MetaMetrics>>, req: Request, next: Next) -> Response {
    let route = req.extensions().get::<MatchedPath>().map_or_else(|| "other".to_string(), |p| p.as_str().to_string());
    let method = match *req.method() {
        axum::http::Method::GET => "GET",
        axum::http::Method::POST => "POST",
        axum::http::Method::PUT => "PUT",
        axum::http::Method::DELETE => "DELETE",
        _ => "OTHER",
    };
    let t = Timer::start();
    let resp = next.run(req).await;
    let st = m.http.get(&(route, method));
    st.requests.inc();
    if resp.status().is_server_error() {
        st.errors.inc();
    }
    st.latency.observe_since(t);
    resp
}
