//! Cluster authentication: a shared secret token sent as
//! `Authorization: Bearer <token>` on every request between owfs processes.
//!
//! The token is found, in order, in `$OWFS_TOKEN`, the file named by
//! `$OWFS_TOKEN_FILE`, or `/etc/owfs/token`. Generate one per cluster and copy
//! it to every node:
//!
//!   head -c 32 /dev/urandom | base64 > /etc/owfs/token && chmod 600 /etc/owfs/token
//!
//! This authenticates; it doesn't encrypt. Run the storage network privately
//! (or add TLS). `/health` stays open so load balancers and probes work.

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::Router;
use std::sync::Arc;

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

/// An HTTP client builder that sends the cluster token (if configured).
pub fn http_builder() -> reqwest::ClientBuilder {
    let mut headers = HeaderMap::new();
    if let Some(t) = token() {
        if let Ok(mut v) = HeaderValue::from_str(&format!("Bearer {t}")) {
            v.set_sensitive(true);
            headers.insert(header::AUTHORIZATION, v);
        }
    }
    reqwest::Client::builder().default_headers(headers)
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
