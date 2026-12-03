//! Cluster authentication: a shared secret token sent as
//! `Authorization: Bearer <token>` on every request between owfs processes.
//!
//! The token is found, in order, in `$OWFS_TOKEN`, the file named by
//! `$OWFS_TOKEN_FILE`, or `/etc/owfs/token`. Generate one per cluster and copy
//! it to every node:
//!
//!   head -c 32 /dev/urandom | base64 > /etc/owfs/token && chmod 600 /etc/owfs/token
//!
//! The token authenticates; it doesn't encrypt. For encryption (and mutual
//! certificate authentication) turn on TLS (`OWFS_TLS`, crate `owfs-tls`):
//! [`http_builder`] then speaks TLS with this node's certificate and
//! [`listener`] accepts TLS. `/health` stays open (to TLS clients) so load
//! balancers and probes work.

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::Router;
use std::sync::Arc;

pub use owfs_tls as tls;

/// Client feature header (see `owfs_meta::FEATURES_HEADER`).
pub const FEATURES_HEADER: &str = "x-owfs-features";
/// What this build's clients support: encryption at rest (`crypt1`).
pub const FEATURES: &str = "crypt1";

pub const DEFAULT_TOKEN_FILE: &str = "/etc/owfs/token";

/// The cluster token, if one is configured.
pub fn token() -> Option<String> {
    if let Ok(t) = std::env::var("OWFS_TOKEN") {
        return Some(t.trim().to_string()).filter(|t| !t.is_empty());
    }
    let path = std::env::var("OWFS_TOKEN_FILE").unwrap_or_else(|_| DEFAULT_TOKEN_FILE.to_string());
    std::fs::read_to_string(path).ok().map(|t| t.trim().to_string()).filter(|t| !t.is_empty())
}

/// Compare without leaking how many leading bytes matched.
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn check(State(token): State<Arc<String>>, req: Request, next: Next) -> Response {
    if req.uri().path() == "/health" {
        return next.run(req).await;
    }
    let presented = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "));
    match presented {
        Some(t) if constant_time_eq(t.as_bytes(), token.as_bytes()) => next.run(req).await,
        _ => (StatusCode::UNAUTHORIZED, "owfs: missing or invalid cluster token\n").into_response(),
    }
}

/// Require the token on every route except `/health`. With no token
/// configured the router is returned as-is (with a loud warning).
pub fn protect(router: Router, token: Option<String>) -> Router {
    match token {
        Some(t) => router.layer(middleware::from_fn_with_state(Arc::new(t), check)),
        None => {
            tracing::warn!(
                "no cluster token configured ({DEFAULT_TOKEN_FILE} / $OWFS_TOKEN): API is UNAUTHENTICATED"
            );
            router
        }
    }
}

/// An HTTP client builder that sends the cluster token (if configured) and,
/// with TLS on, uses TLS with this node's certificate and the cluster CA.
pub fn http_builder() -> reqwest::ClientBuilder {
    http_builder_with(owfs_tls::global())
}

/// `http_builder` with an explicit TLS context (tests, embedders).
pub fn http_builder_with(tls: &owfs_tls::Context) -> reqwest::ClientBuilder {
    let mut headers = HeaderMap::new();
    if let Some(t) = token() {
        if let Ok(mut v) = HeaderValue::from_str(&format!("Bearer {t}")) {
            v.set_sensitive(true);
            headers.insert(header::AUTHORIZATION, v);
        }
    }
    // Features this client understands; the metadata service refuses
    // clients without `crypt1` once volumes may be encrypted.
    headers.insert(HeaderName::from_static(FEATURES_HEADER), HeaderValue::from_static(FEATURES));
    let b = reqwest::Client::builder().default_headers(headers);
    match tls.http_client_config() {
        Some(cfg) => b.use_preconfigured_tls((*cfg).clone()).https_only(true),
        None => b,
    }
}

/// A URL as this process should dial it: `https://` with TLS on, `http://`
/// with it off. Use it where URLs enter (configuration, node registry).
pub fn url(u: &str) -> String {
    owfs_tls::global().url(u)
}

/// A listener for `axum::serve` that does TLS per the global context.
pub fn listener(tcp: tokio::net::TcpListener) -> std::io::Result<TlsListener> {
    listener_with(tcp, owfs_tls::global().clone())
}

pub fn listener_with(tcp: tokio::net::TcpListener, tls: Arc<owfs_tls::Context>) -> std::io::Result<TlsListener> {
    Ok(TlsListener(owfs_tls::Listener::new(tcp, tls)?))
}

/// `owfs_tls::Listener` as an axum listener.
pub struct TlsListener(owfs_tls::Listener);

impl axum::serve::Listener for TlsListener {
    type Io = tokio::net::TcpStream;
    type Addr = std::net::SocketAddr;
    fn accept(&mut self) -> impl std::future::Future<Output = (Self::Io, Self::Addr)> + Send {
        self.0.accept()
    }
    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.0.local_addr())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::routing::get;
    use tower::ServiceExt;

    fn app() -> Router {
        let r = Router::new().route("/health", get(|| async { "ok" })).route("/data", get(|| async { "secret" }));
        protect(r, Some("s3cret-token".into()))
    }

    async fn status(auth: Option<&str>, path: &str) -> StatusCode {
        let mut req = Request::builder().uri(path);
        if let Some(a) = auth {
            req = req.header(header::AUTHORIZATION, a);
        }
        app().oneshot(req.body(Body::empty()).unwrap()).await.unwrap().status()
    }

    #[tokio::test]
    async fn token_required_except_health() {
        assert_eq!(status(None, "/data").await, StatusCode::UNAUTHORIZED);
        assert_eq!(status(Some("Bearer wrong-token!"), "/data").await, StatusCode::UNAUTHORIZED);
        assert_eq!(status(Some("s3cret-token"), "/data").await, StatusCode::UNAUTHORIZED, "scheme required");
        assert_eq!(status(Some("Bearer s3cret-token"), "/data").await, StatusCode::OK);
        assert_eq!(status(None, "/health").await, StatusCode::OK);
    }

    #[test]
    fn constant_time_compare() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
    }
}
