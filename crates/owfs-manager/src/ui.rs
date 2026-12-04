//! The manager's HTTP service: the web UI (one embedded page), its JSON
//! API, and `/metrics`.
//!
//!   GET /                 the UI (static, no build step, no CDN)
//!   GET /health           "ok"
//!   GET /metrics          Prometheus (manager + cluster status gauges)
//!   GET /api/overview     ClusterStatus: health, nodes, capacity, throughput, metadata servers
//!   GET /api/volumes      volumes (name, size, layout, kind)
//!   GET /api/events       ?since=SEQ&limit=N: the cluster event log
//!
//! `/api/*` and `/metrics` need the cluster token when one is configured
//! (`OWFS_METRICS_OPEN=1` opens `/metrics`); the page asks for it once.

use crate::observe::Observer;
use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use owfs_meta::fs::{Kind, ROOT};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const INDEX: &str = include_str!("ui/index.html");

/// Where volumes live (owfs-volume's `VOLUME_DIR`).
const VOLUME_DIR: &str = ".volumes";

#[derive(Debug, Clone, Serialize)]
pub struct VolumeRow {
    pub name: String,
    pub ino: u64,
    pub size: u64,
    /// "stripes" or "segments".
    pub layout: String,
    /// e.g. "4+2".
    pub protection: String,
    pub clone_of: Option<String>,
}

#[derive(Debug, Deserialize)]
struct EventsQ {
    since: Option<u64>,
    limit: Option<usize>,
}

fn err(e: impl std::fmt::Display) -> Response {
    (StatusCode::BAD_GATEWAY, Json(serde_json::json!({ "error": e.to_string() }))).into_response()
}

pub async fn volumes(o: &Observer) -> Result<Vec<VolumeRow>, owfs_client::ClientError> {
    let meta = o.meta();
    let dir = match meta.lookup(ROOT, VOLUME_DIR).await {
        Ok(d) => d,
        Err(owfs_client::ClientError::Fs(owfs_meta::fs::FsError::NotFound)) => return Ok(vec![]),
        Err(e) => return Err(e),
    };
    let entries = meta.readdir(dir.ino).await?;
    let names: std::collections::HashMap<u64, String> = entries.iter().map(|e| (e.ino, e.name.clone())).collect();
    let mut asks = tokio::task::JoinSet::new();
    for e in entries.into_iter().filter(|e| e.kind == Kind::File).take(5000) {
        let meta = meta.clone();
        asks.spawn(async move { meta.inode(e.ino).await.map(|i| (e.name, i)) });
    }
    let mut out = Vec::new();
    while let Some(r) = asks.join_next().await {
        let Ok(Ok((name, i))) = r else { continue };
        out.push(VolumeRow {
            name,
            ino: i.ino,
            size: i.size,
            layout: if i.seg.is_some() { "segments" } else { "stripes" }.into(),
            protection: i.layout.map_or_else(String::new, |l| format!("{}+{}", l.data, l.parity)),
            clone_of: i.origin.as_ref().map(|o| format!("{}@{}", names.get(&o.ino).cloned().unwrap_or_else(|| o.ino.to_string()), o.snapshot)),
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

pub fn router(o: Arc<Observer>, token: Option<String>) -> Router {
    let reg = o.registry.clone();
    let api = Router::new()
        .route("/api/overview", get(|State(o): State<Arc<Observer>>| async move { Json(o.status()) }))
        .route(
            "/api/volumes",
            get(|State(o): State<Arc<Observer>>| async move {
                match volumes(&o).await {
                    Ok(v) => Json(v).into_response(),
                    Err(e) => err(e),
                }
            }),
        )
        .route(
            "/api/events",
            get(|State(o): State<Arc<Observer>>, Query(q): Query<EventsQ>| async move {
                let limit = q.limit.unwrap_or(200).min(2000);
                // Without `since`: the newest `limit`.
                let since = match q.since {
                    Some(s) => s,
                    None => match o.meta().events(u64::MAX, 0).await {
                        Ok(p) => p.last_seq.saturating_sub(limit as u64),
                        Err(e) => return err(e),
                    },
                };
                match o.meta().events(since, limit).await {
                    Ok(p) => Json(p).into_response(),
                    Err(e) => err(e),
                }
            }),
        )
        .with_state(o);
    let metrics = Router::new().route(
        "/metrics",
        get(move || {
            let reg = reg.clone();
            async move { ([(header::CONTENT_TYPE, owfs_metrics::CONTENT_TYPE)], owfs_metrics::render_with_global(&reg)) }
        }),
    );
    let open = Router::new()
        .route("/", get(|| async { Html(INDEX) }))
        .route("/health", get(|| async { "ok" }));
    let protected = if owfs_metrics::open_metrics() {
        open.clone().merge(metrics).merge(owfs_auth::protect(api, token))
    } else {
        open.clone().merge(owfs_auth::protect(api.merge(metrics), token))
    };
    protected.layer(axum::middleware::from_fn(no_store))
}

/// Never cache API answers (the page polls them).
async fn no_store(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let mut r = next.run(req).await;
    r.headers_mut().insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
    r
}
