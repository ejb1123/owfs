//! Chunk server: exposes a node's `ChunkStore` over HTTP.
//!
//! Routes:
//!   PUT    /chunks/{inode}/{stripe}/{version}/{index}   body = chunk bytes
//!   GET    /chunks/{inode}/{stripe}/{version}/{index}
//!   DELETE /chunks/{inode}/{stripe}/{version}/{index}
//!   GET    /inventory                                   all chunk ids (scrub)
//!   POST   /scrub                                       verify all checksums, drop corrupt chunks
//!   GET    /health
//!   GET    /format                            on-disk format of the device, supported versions
//!   GET    /usage                             {used_bytes, total_bytes}
//!   GET    /drive/latency                     device latency histograms, I/O errors, checksum mismatches (drive health)
//!   GET    /rdma                              RDMA endpoint and this process's RDMA counters
//!   GET    /heat[?drain=1]                    tiering units read recently (see `heat`)
//!   GET    /metrics                           Prometheus metrics (see `metrics`)
//!
//! The same port also speaks the binary data protocol (`owfs-wire`), which
//! clients use for shard I/O; `serve` tells the two apart by the first bytes
//! of each connection. HTTP remains for admin, scrub and debugging (curl).
//! With an RDMA listener (`serve_with_rdma`) the same requests are also
//! served over RDMA; the TCP handshake and `/format` advertise it.
//!
//! A corrupt chunk is reported as 500 with `x-owfs-error: corrupt`, so the
//! client can treat it as a lost shard and rebuild it from parity.

pub use owfs_blockio::{blockdev, ioq};
pub mod heat;
pub mod drive;
pub mod metrics;
pub mod store;

#[cfg(all(feature = "spdk", feature = "dpdk"))]
compile_error!("features `spdk` and `dpdk` both link DPDK: build one or the other");

use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use owfs_core::lat::{self, Stage};
use owfs_core::{ChunkId, StripeId};
use store::{ChunkStore, StoreError};

pub fn router(store: ChunkStore) -> Router {
    router_with(store, None)
}

/// `router`, with the RDMA endpoint to report in `/format` (`ip:port`, or
/// `:port` for "the host you reached over TCP").
pub fn router_with(store: ChunkStore, rdma: Option<String>) -> Router {
    router_full(store, rdma, None)
}

/// `router_with`, plus the drive's identity, health and locate LED
/// (`/drive*`, and `drive` in `/format`).
pub fn router_full(store: ChunkStore, rdma: Option<String>, drive: Option<std::sync::Arc<drive::DriveState>>) -> Router {
    let max_body = store.max_chunk();
    let drive_info = drive.as_ref().map(|d| d.info.clone());
    let base = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/format",
            get({
                let rdma = rdma.clone();
                let drive_info = drive_info.clone();
                move |State(store): State<ChunkStore>| async move {
                axum::Json(serde_json::json!({
                    "device": store.format_info(),
                    "drive": drive_info,
                    "rdma": rdma,
                    "supports": { "oldest": store::SUPPORT.oldest, "current": store::SUPPORT.current },
                    "wire": { "min": owfs_wire::PROTO_MIN, "max": owfs_wire::PROTO_MAX },
                    "build": owfs_core::format::BUILD,
                }))
                }
            }),
        )
        .route(
            "/rdma",
            get({
                let ep = rdma.clone();
                move || async move {
                    let mut m = serde_json::Map::new();
                    m.insert("endpoint".into(), serde_json::json!(ep));
                    for (k, v) in owfs_wire::rdma::stats().fields() {
                        m.insert(k.into(), v.into());
                    }
                    axum::Json(serde_json::Value::Object(m))
                }
            }),
        )
        .route(
            "/heat",
            get(|axum::extract::RawQuery(q): axum::extract::RawQuery| async move {
                let (overflow, keys) = if q.as_deref().is_some_and(|q| q.contains("drain=1")) { heat::drain() } else { heat::peek() };
                axum::Json(serde_json::json!({ "overflow": overflow, "keys": keys }))
            }),
        )
        .route(
            "/inventory",
            get(|State(store): State<ChunkStore>| async move {
                let ids: Vec<[u64; 4]> = store
                    .inventory()
                    .into_iter()
                    .map(|c| [c.stripe.inode, c.stripe.stripe, c.version, c.index as u64])
                    .collect();
                axum::Json(ids)
            }),
        )
        .route(
            "/scrub",
            axum::routing::post(|State(store): State<ChunkStore>| async move {
                let bad: Vec<[u64; 4]> = store
                    .verify_all()
                    .await
                    .into_iter()
                    .map(|c| [c.stripe.inode, c.stripe.stripe, c.version, c.index as u64])
                    .collect();
                axum::Json(bad)
            }),
        )
        .route(
            "/usage",
            get(|State(store): State<ChunkStore>| async move {
                let (used, total) = store.usage();
                axum::Json(serde_json::json!({ "used_bytes": used, "total_bytes": total }))
            }),
        )
        .route(
            "/drive/latency",
            // Drive health as the store sees it (D1): device latency per op
            // kind (cumulative log2-us histograms + p50/p99), failed I/Os,
            // checksum mismatches. Diff two snapshots for a window.
            get(|State(store): State<ChunkStore>| async move { axum::Json(store.health()) }),
        )
        .route(
            "/chunks/{inode}/{stripe}/{version}/{index}",
            get(get_chunk).put(put_chunk).delete(delete_chunk),
        )
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(store);
    match drive {
        Some(d) => base.merge(drive::routes(d)),
        None => base,
    }
}

fn chunk_id((inode, stripe, version, index): (u64, u64, u64, u8)) -> ChunkId {
    ChunkId { stripe: StripeId { inode, stripe }, version, index }
}

async fn put_chunk(
    State(store): State<ChunkStore>,
    Path(p): Path<(u64, u64, u64, u8)>,
    body: Bytes,
) -> Response {
    let id = chunk_id(p);
    match store.put(&id, &body).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => error_response(e),
    }
}

async fn get_chunk(State(store): State<ChunkStore>, Path(p): Path<(u64, u64, u64, u8)>) -> Response {
    let id = chunk_id(p);
    match store.get(&id).await {
        Ok(data) => (StatusCode::OK, data).into_response(),
        Err(e) => error_response(e),
    }
}

async fn delete_chunk(State(store): State<ChunkStore>, Path(p): Path<(u64, u64, u64, u8)>) -> Response {
    let id = chunk_id(p);
    match store.delete(&id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => error_response(e),
    }
}

fn error_response(e: StoreError) -> Response {
    match e {
        StoreError::NotFound => StatusCode::NOT_FOUND.into_response(),
        StoreError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        StoreError::NoSpace => StatusCode::INSUFFICIENT_STORAGE.into_response(),
        StoreError::Corrupt(why) => {
            tracing::warn!(why, "corrupt chunk");
            let mut h = HeaderMap::new();
            h.insert("x-owfs-error", HeaderValue::from_static("corrupt"));
            (StatusCode::INTERNAL_SERVER_ERROR, h, why).into_response()
        }
        StoreError::ReadOnly(_) => (StatusCode::SERVICE_UNAVAILABLE, e.to_string()).into_response(),
        StoreError::BadRange { .. } => (StatusCode::RANGE_NOT_SATISFIABLE, e.to_string()).into_response(),
        StoreError::BadDevice(err) => {
            tracing::error!(%err, "device error");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        StoreError::Io(err) => {
            tracing::error!(%err, "io error");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn capabilities_from_the_metadata_service_are_accepted() {
        // owfs-wire checks the prefix before calling the verifier.
        assert_eq!(owfs_wire::limits::CAPABILITY_PREFIX, owfs_auth::CAPABILITY_PREFIX);
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        let cap = owfs_auth::Capability { tenant: 2, filesystems: vec![5, 6], read_only: true, expires: now + 100 };
        let s = cap.sign("cluster");
        assert_eq!(owfs_wire::limits::capability_expiry(&s), Some(now + 100), "client reads the same expiry");
        let g = capability_grant("cluster", &s).expect("genuine");
        assert_eq!((g.filesystems, g.read_only), (vec![5, 6], true));
        assert!(g.ttl.as_secs() > 90 && g.ttl.as_secs() <= 100);
        assert!(capability_grant("other-cluster", &s).is_none());
        let old = owfs_auth::Capability { expires: now - 1, ..cap };
        assert!(capability_grant("cluster", &old.sign("cluster")).is_none());
    }
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    fn req(method: &str, uri: &str, body: Vec<u8>) -> Request<Body> {
        Request::builder().method(method).uri(uri).body(Body::from(body)).unwrap()
    }

    #[tokio::test]
    async fn http_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let app = router(ChunkStore::create_image(dir.path().join("dev.img"), 1 << 20, 4096).await.unwrap());

        let r = app.clone().oneshot(req("PUT", "/chunks/1/2/7/3", b"abc".to_vec())).await.unwrap();
        assert_eq!(r.status(), StatusCode::NO_CONTENT);

        let r = app.clone().oneshot(req("GET", "/chunks/1/2/7/3", vec![])).await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.into_body().collect().await.unwrap().to_bytes(), &b"abc"[..]);

        let r = app.clone().oneshot(req("DELETE", "/chunks/1/2/7/3", vec![])).await.unwrap();
        assert_eq!(r.status(), StatusCode::NO_CONTENT);

        let r = app.oneshot(req("GET", "/chunks/1/2/7/3", vec![])).await.unwrap();
        assert_eq!(r.status(), StatusCode::NOT_FOUND);
    }
}

// ------------------------------------------------------------ serving

/// Shard I/O for the binary protocol, counted in `metrics`.
#[derive(Clone)]
struct WireBackend {
    store: ChunkStore,
    m: std::sync::Arc<metrics::ChunkMetrics>,
    transport: metrics::Transport,
}

/// A store result counts as an error for metrics unless it's "not found".
fn failed<T>(r: &Result<T, StoreError>) -> bool {
    matches!(r, Err(e) if !matches!(e, StoreError::NotFound))
}

fn wire_status(e: StoreError) -> owfs_wire::Status {
    use owfs_wire::Status;
    match e {
        StoreError::NotFound => Status::NotFound,
        StoreError::Corrupt(why) => {
            tracing::warn!(why, "corrupt chunk");
            Status::Corrupt
        }
        StoreError::TooLarge { .. } => Status::TooLarge,
        StoreError::NoSpace => Status::NoSpace,
        StoreError::ReadOnly(_) => Status::ReadOnly,
        StoreError::BadRange { .. } => Status::BadRequest,
        StoreError::BadDevice(_) | StoreError::Io(_) => {
            tracing::error!(error = %e, "chunk I/O error");
            Status::Io
        }
    }
}

impl owfs_wire::Backend for WireBackend {
    async fn put(&self, id: ChunkId, data: Vec<u8>) -> owfs_wire::Status {
        self.put_ref(id, &data).await
    }
    async fn put_ref(&self, id: ChunkId, data: &[u8]) -> owfs_wire::Status {
        let op = self.m.start(self.transport, metrics::Op::Put);
        let t = lat::start();
        let r = self.store.put(&id, data).await;
        lat::record(Stage::StorePut, t);
        op.done(data.len(), !failed(&r));
        r.err().map_or(owfs_wire::Status::Ok, wire_status)
    }
    async fn get(&self, id: ChunkId) -> Result<Vec<u8>, owfs_wire::Status> {
        heat::touch(&id);
        let op = self.m.start(self.transport, metrics::Op::Get);
        let t = lat::start();
        let r = self.store.get(&id).await;
        lat::record(Stage::StoreGet, t);
        op.done(r.as_ref().map_or(0, |d| d.len()), !failed(&r));
        r.map_err(wire_status)
    }
    async fn delete(&self, id: ChunkId) -> owfs_wire::Status {
        let op = self.m.start(self.transport, metrics::Op::Delete);
        let t = lat::start();
        let r = self.store.delete(&id).await;
        lat::record(Stage::StoreDelete, t);
        op.done(0, !failed(&r));
        r.err().map_or(owfs_wire::Status::Ok, wire_status)
    }
    async fn get_range(&self, id: ChunkId, first: u32, count: u32) -> Result<(Vec<u8>, Vec<u32>), owfs_wire::Status> {
        heat::touch(&id);
        let op = self.m.start(self.transport, metrics::Op::GetRange);
        let t = lat::start();
        let r = self.store.get_range(&id, first, count).await;
        lat::record(Stage::StoreGetRange, t);
        op.done(r.as_ref().map_or(0, |d| d.data.len()), !failed(&r));
        r.map(|r| (r.data, r.crcs)).map_err(wire_status)
    }
    /// The TCP range path: like `get_range`, the data sent from the store's
    /// read buffer (no copy).
    async fn get_range_body(&self, id: ChunkId, first: u32, count: u32) -> Result<(owfs_wire::Body, Vec<u32>), owfs_wire::Status> {
        heat::touch(&id);
        let op = self.m.start(self.transport, metrics::Op::GetRange);
        let r = self.store.get_range_body(&id, first, count).await;
        op.done(r.as_ref().map_or(0, |d| (*d.0).as_ref().len()), !failed(&r));
        r.map_err(wire_status)
    }
}

/// `GET /metrics`: the process-wide registry plus `reg`.
pub fn metrics_route(reg: owfs_metrics::Registry) -> Router {
    Router::new().route(
        "/metrics",
        get(move || {
            let reg = reg.clone();
            async move {
                ([(axum::http::header::CONTENT_TYPE, owfs_metrics::CONTENT_TYPE)], owfs_metrics::render_with_global(&reg))
            }
        }),
    )
}

/// Serve a chunk server on `listener`: the binary data protocol and the
/// HTTP API on the same port. Every connection is owned by this future, so
/// dropping/aborting it stops the node completely.
/// Accept tenant capabilities (signed by the metadata service with the
/// cluster token) on the data path, as limited connections: chunks of the
/// capability's filesystems only. Process-wide; call once at startup.
/// Without a cluster token nothing is authenticated anyway.
pub fn accept_capabilities(cluster_token: Option<String>) {
    let Some(key) = cluster_token else { return };
    owfs_wire::limits::set_verifier(Box::new(move |presented: &str| capability_grant(&key, presented)));
}

/// What a presented capability allows, if it's genuine (signed with this
/// cluster's token) and unexpired.
pub fn capability_grant(cluster_token: &str, presented: &str) -> Option<owfs_wire::limits::Grant> {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).ok()?.as_secs();
    let cap = owfs_auth::Capability::verify(presented, cluster_token, now)?;
    Some(owfs_wire::limits::Grant {
        filesystems: cap.filesystems,
        read_only: cap.read_only,
        ttl: std::time::Duration::from_secs(cap.expires - now),
    })
}

pub async fn serve(listener: tokio::net::TcpListener, store: ChunkStore, token: Option<String>) -> std::io::Result<()> {
    serve_with_rdma(listener, store, token, None).await
}

/// `serve`, plus the data protocol over RDMA on `rdma` (advertised to
/// clients in the TCP handshake and `/format`).
pub async fn serve_with_rdma(
    listener: tokio::net::TcpListener,
    store: ChunkStore,
    token: Option<String>,
    rdma: Option<owfs_wire::rdma::Server>,
) -> std::io::Result<()> {
    serve_full(listener, store, token, rdma, None).await
}

/// An owx (AF_XDP) listener: `owfs_wire::xdp::server::Server` with the
/// `xdp` feature on Linux, uninhabited otherwise.
#[cfg(all(target_os = "linux", feature = "xdp"))]
pub type XdpServer = owfs_wire::xdp::server::Server;
#[cfg(not(all(target_os = "linux", feature = "xdp")))]
pub enum XdpServer {}

/// `serve_with_rdma`, plus the drive's `/drive*` routes.
pub async fn serve_full(
    listener: tokio::net::TcpListener,
    store: ChunkStore,
    token: Option<String>,
    rdma: Option<owfs_wire::rdma::Server>,
    drive: Option<std::sync::Arc<drive::DriveState>>,
) -> std::io::Result<()> {
    serve_all(listener, store, token, rdma, None, drive).await
}

/// `serve_full`, plus the data protocol over owx (AF_XDP) on `xdp`
/// (advertised to v4 clients in the TCP handshake).
pub async fn serve_all(
    listener: tokio::net::TcpListener,
    store: ChunkStore,
    token: Option<String>,
    rdma: Option<owfs_wire::rdma::Server>,
    xdp: Option<XdpServer>,
    drive: Option<std::sync::Arc<drive::DriveState>>,
) -> std::io::Result<()> {
    // A wildcard RDMA address means "the host clients reached over TCP".
    let endpoint = rdma.as_ref().map(|r| {
        let a = r.local_addr();
        let host = if a.ip().is_unspecified() { String::new() } else { a.ip().to_string() };
        owfs_wire::RdmaEndpoint { host, port: a.port() }
    });
    #[cfg(all(target_os = "linux", feature = "xdp"))]
    let xdp_endpoint = xdp.as_ref().map(|x| owfs_wire::XdpEndpoint { ip: *x.endpoint.local.ip(), port: x.endpoint.local.port() });
    #[cfg(not(all(target_os = "linux", feature = "xdp")))]
    let xdp_endpoint: Option<owfs_wire::XdpEndpoint> = None;
    let adverts = owfs_wire::Adverts { rdma: endpoint.clone(), xdp: xdp_endpoint };
    let m = std::sync::Arc::new(metrics::ChunkMetrics::default());
    let reg = owfs_metrics::Registry::new();
    m.register(&reg, store.clone());
    owfs_wire::metrics::register();
    if let Some(d) = drive.clone() {
        reg.collect(move |o| d.collect(o)).forever();
    }
    let router = router_full(store.clone(), endpoint.as_ref().map(|e| format!("{}:{}", e.host, e.port)), drive);
    // /metrics follows the token unless OWFS_METRICS_OPEN=1.
    let app = if owfs_metrics::open_metrics() {
        owfs_auth::protect(router, token.clone()).merge(metrics_route(reg))
    } else {
        owfs_auth::protect(router.merge(metrics_route(reg)), token.clone())
    };
    let backend = |transport| WireBackend { store: store.clone(), m: m.clone(), transport };
    let token = token.map(std::sync::Arc::new);
    let max_payload = store.max_chunk();
    let rdma_serve = async {
        match rdma {
            Some(r) => r.serve(backend(metrics::Transport::Rdma), token.clone(), max_payload).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(rdma_serve);
    let mut rdma_stopped = false;
    let xdp_serve = async {
        let r: std::io::Result<()> = match xdp {
            #[cfg(all(target_os = "linux", feature = "xdp"))]
            Some(x) => x.serve(backend(metrics::Transport::Xdp), token.clone(), max_payload).await,
            #[cfg(not(all(target_os = "linux", feature = "xdp")))]
            Some(x) => match x {},
            None => std::future::pending().await,
        };
        r
    };
    tokio::pin!(xdp_serve);
    let mut xdp_stopped = false;
    let mut conns = tokio::task::JoinSet::new();
    loop {
        let (stream, _) = tokio::select! {
            r = listener.accept() => r?,
            r = &mut rdma_serve, if !rdma_stopped => {
                // The TCP side keeps serving; clients fall back to it.
                tracing::error!(error = ?r.err(), "RDMA listener stopped");
                rdma_stopped = true;
                continue;
            }
            r = &mut xdp_serve, if !xdp_stopped => {
                tracing::error!(error = ?r.err(), "owx (AF_XDP) listener stopped");
                xdp_stopped = true;
                continue;
            }
            Some(_) = conns.join_next(), if !conns.is_empty() => continue,
        };
        let (app, tcp, token, endpoint) = (app.clone(), backend(metrics::Transport::Tcp), token.clone(), adverts.clone());
        conns.spawn(async move {
            // Peek (don't consume) the first bytes to pick the protocol.
            let mut magic = [0u8; 4];
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                match stream.peek(&mut magic).await {
                    Ok(n) if n >= 4 => break,
                    Ok(0) | Err(_) => return,
                    Ok(_) if tokio::time::Instant::now() > deadline => return,
                    Ok(_) => tokio::time::sleep(std::time::Duration::from_millis(1)).await,
                }
            }
            // TLS (docs/design-security.md): handshake + kernel TLS here in
            // the per-connection task, then ALPN picks the protocol.
            use owfs_auth::tls::Proto;
            let tls = owfs_auth::tls::global();
            if magic[0] == owfs_auth::tls::TLS_HANDSHAKE_BYTE {
                match tls.accept_tls(stream).await {
                    Ok((s, alpn)) if alpn.as_deref() == Some(owfs_auth::tls::ALPN_OWD1) => {
                        serve_wire(s, tcp, token, max_payload, endpoint).await
                    }
                    Ok((s, _)) => serve_http(s, app).await,
                    Err(e) => tracing::debug!(error = %e, "TLS accept failed"),
                }
                return;
            }
            let wire = &magic == owfs_wire::MAGIC;
            if !tls.plaintext_ok(if wire { Proto::Data } else { Proto::Http }) {
                let peer = stream.peer_addr().map(|a| a.to_string()).unwrap_or_default();
                tracing::warn!(%peer, wire, "plaintext connection refused: this server requires TLS (OWFS_TLS=on)");
                if wire {
                    // Handshake reply: Denied, our max version.
                    let mut s = stream;
                    let v = owfs_wire::PROTO_MAX.to_le_bytes();
                    let _ = tokio::io::AsyncWriteExt::write_all(&mut s, &[owfs_wire::Status::Denied as u8, v[0], v[1]]).await;
                } else {
                    owfs_auth::tls::refuse_http(stream).await;
                }
            } else if wire {
                serve_wire(stream, tcp, token, max_payload, endpoint).await;
            } else {
                serve_http(stream, app).await;
            }
        });
    }
}

async fn serve_wire(
    stream: tokio::net::TcpStream,
    backend: WireBackend,
    token: Option<std::sync::Arc<String>>,
    max_payload: usize,
    adverts: owfs_wire::Adverts,
) {
    if let Err(e) = owfs_wire::serve_conn_with(stream, backend, token, max_payload, adverts).await {
        tracing::debug!(error = %e, "wire connection closed");
    }
}

async fn serve_http(stream: tokio::net::TcpStream, app: axum::Router) {
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use hyper_util::service::TowerToHyperService;
    let _ = stream.set_nodelay(true);
    let svc = TowerToHyperService::new(app);
    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new()).serve_connection(TokioIo::new(stream), svc).await;
}
