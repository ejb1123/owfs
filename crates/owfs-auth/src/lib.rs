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
//!
//! Tenants (docs/design-tenancy.md) get their own tokens,
//! `owfs1.<credential id>.<secret>`, verified by the metadata service
//! ([`protect_with`]); a request then carries a [`Principal`]. Chunk servers
//! accept tenants through signed [`Capability`]s instead, which they verify
//! with the cluster token alone.

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::Router;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::future::Future;
use std::pin::Pin;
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

/// What a tenant credential may do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// Manage the tenant's filesystems, credentials and volumes.
    Admin,
    /// Read and write data and namespace in the tenant's filesystems.
    User,
    /// Read only.
    #[serde(rename = "readonly")]
    ReadOnly,
}

impl Role {
    pub fn can_write(self) -> bool {
        self != Role::ReadOnly
    }
}

impl std::str::FromStr for Role {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "admin" => Ok(Self::Admin),
            "user" => Ok(Self::User),
            "readonly" | "read-only" | "ro" => Ok(Self::ReadOnly),
            _ => Err(format!("unknown role {s:?} (admin, user, readonly)")),
        }
    }
}

/// Who is making a request (a request extension set by [`protect_with`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Principal {
    /// The cluster token (or no token configured at all): everything.
    Cluster,
    /// A tenant credential.
    Tenant { tenant: u32, cred: u32, role: Role },
}

impl Principal {
    /// The tenant this principal is confined to (None = cluster).
    pub fn tenant(&self) -> Option<u32> {
        match self {
            Principal::Cluster => None,
            Principal::Tenant { tenant, .. } => Some(*tenant),
        }
    }
}

pub const TENANT_TOKEN_PREFIX: &str = "owfs1.";

/// `owfs1.<id>.<secret>` -> (id, secret).
pub fn parse_tenant_token(t: &str) -> Option<(u32, &str)> {
    let rest = t.strip_prefix(TENANT_TOKEN_PREFIX)?;
    let (id, secret) = rest.split_once('.')?;
    let id = id.parse().ok()?;
    (!secret.is_empty()).then_some((id, secret))
}

pub fn format_tenant_token(id: u32, secret: &str) -> String {
    format!("{TENANT_TOKEN_PREFIX}{id}.{secret}")
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// What the metadata service stores for a tenant secret: hex SHA-256.
pub fn secret_hash(secret: &str) -> String {
    hex(&Sha256::digest(secret.as_bytes()))
}

/// Does `secret` match a stored [`secret_hash`]? Constant time.
pub fn secret_matches(secret: &str, hash: &str) -> bool {
    constant_time_eq(secret_hash(secret).as_bytes(), hash.as_bytes())
}

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let pad = |b: u8| k.iter().map(|x| x ^ b).collect::<Vec<u8>>();
    let inner = Sha256::new().chain_update(pad(0x36)).chain_update(msg).finalize();
    Sha256::new().chain_update(pad(0x5c)).chain_update(inner).finalize().into()
}

/// Data-path access for a tenant: chunks of these filesystems only (a
/// chunk's filesystem is `ChunkId.inode >> 40`), until `expires` (unix s).
/// Issued by the metadata service, verified by chunk servers with nothing
/// but the cluster token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capability {
    pub tenant: u32,
    pub filesystems: Vec<u32>,
    pub read_only: bool,
    pub expires: u64,
}

pub const CAPABILITY_PREFIX: &str = "cap1.";

fn cap_key(cluster_token: &str) -> [u8; 32] {
    Sha256::new().chain_update(b"owfs-cap").chain_update(cluster_token.as_bytes()).finalize().into()
}

impl Capability {
    fn body(&self) -> String {
        let fs: Vec<String> = self.filesystems.iter().map(|f| f.to_string()).collect();
        format!("{}.{}.{}.{}", self.tenant, if fs.is_empty() { "none".into() } else { fs.join("-") }, self.read_only as u8, self.expires)
    }

    /// `cap1.<tenant>.<fs-fs-...>.<ro>.<expires>.<hex hmac>`
    pub fn sign(&self, cluster_token: &str) -> String {
        let body = self.body();
        let mac = hmac_sha256(&cap_key(cluster_token), body.as_bytes());
        format!("{CAPABILITY_PREFIX}{body}.{}", hex(&mac))
    }

    /// Parse and verify a signed capability; `None` if forged, malformed
    /// or expired at `now` (unix s).
    pub fn verify(s: &str, cluster_token: &str, now: u64) -> Option<Capability> {
        let rest = s.strip_prefix(CAPABILITY_PREFIX)?;
        let (body, mac) = rest.rsplit_once('.')?;
        let want = hex(&hmac_sha256(&cap_key(cluster_token), body.as_bytes()));
        if !constant_time_eq(want.as_bytes(), mac.as_bytes()) {
            return None;
        }
        let mut f = body.split('.');
        let tenant = f.next()?.parse().ok()?;
        let fs = f.next()?;
        let filesystems =
            if fs == "none" { vec![] } else { fs.split('-').map(|x| x.parse().ok()).collect::<Option<Vec<u32>>>()? };
        let read_only = f.next()? == "1";
        let expires = f.next()?.parse().ok()?;
        if f.next().is_some() || expires <= now {
            return None;
        }
        Some(Capability { tenant, filesystems, read_only, expires })
    }

    /// May this capability touch chunks of inode `ino`?
    pub fn allows_inode(&self, ino: u64) -> bool {
        self.filesystems.contains(&((ino >> 40) as u32))
    }
}

/// Resolves a presented non-cluster bearer token to a principal.
pub type Verifier = Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Option<Principal>> + Send>> + Send + Sync>;

#[derive(Clone)]
struct Auth {
    cluster: Option<Arc<String>>,
    verifier: Verifier,
}

async fn check_principal(State(auth): State<Auth>, mut req: Request, next: Next) -> Response {
    if req.uri().path() == "/health" {
        return next.run(req).await;
    }
    let presented = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::to_string);
    let principal = match (&presented, &auth.cluster) {
        (Some(t), Some(c)) if constant_time_eq(t.as_bytes(), c.as_bytes()) => Some(Principal::Cluster),
        (Some(t), _) if t.starts_with(TENANT_TOKEN_PREFIX) => (auth.verifier)(t.clone()).await,
        // No cluster token configured: unauthenticated cluster, as before.
        (_, None) => Some(Principal::Cluster),
        _ => None,
    };
    match principal {
        Some(p) => {
            req.extensions_mut().insert(p);
            next.run(req).await
        }
        None => (StatusCode::UNAUTHORIZED, "owfs: missing or invalid token\n").into_response(),
    }
}

/// Like [`protect`], but tenant tokens (`owfs1.*`) are also accepted when
/// `verifier` knows them, and every request gets a [`Principal`] extension.
/// With no cluster token configured, requests without a valid tenant token
/// are the cluster principal (unauthenticated, as with `protect`).
pub fn protect_with(router: Router, token: Option<String>, verifier: Verifier) -> Router {
    if token.is_none() {
        tracing::warn!("no cluster token configured ({DEFAULT_TOKEN_FILE} / $OWFS_TOKEN): API is UNAUTHENTICATED");
    }
    router.layer(middleware::from_fn_with_state(Auth { cluster: token.map(Arc::new), verifier }, check_principal))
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

    fn tenant_app() -> Router {
        use axum::Extension;
        let r = Router::new().route("/who", get(|Extension(p): Extension<Principal>| async move { format!("{p:?}") }));
        let verifier: Verifier = Arc::new(|t: String| {
            Box::pin(async move {
                let (id, secret) = parse_tenant_token(&t)?;
                (id == 4 && secret_matches(secret, &secret_hash("good"))).then_some(Principal::Tenant { tenant: 9, cred: 4, role: Role::User })
            })
        });
        protect_with(r, Some("s3cret-token".into()), verifier)
    }

    async fn who(app: Router, auth: Option<&str>) -> (StatusCode, String) {
        let mut req = Request::builder().uri("/who");
        if let Some(a) = auth {
            req = req.header(header::AUTHORIZATION, a);
        }
        let resp = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 16).await.unwrap();
        (status, String::from_utf8_lossy(&body).into_owned())
    }

    #[tokio::test]
    async fn tenant_tokens_resolve_to_principals() {
        assert_eq!(who(tenant_app(), Some("Bearer s3cret-token")).await, (StatusCode::OK, "Cluster".into()));
        let (s, b) = who(tenant_app(), Some("Bearer owfs1.4.good")).await;
        assert_eq!((s, b.as_str()), (StatusCode::OK, "Tenant { tenant: 9, cred: 4, role: User }"));
        assert_eq!(who(tenant_app(), Some("Bearer owfs1.4.bad")).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(who(tenant_app(), Some("Bearer owfs1.5.good")).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(who(tenant_app(), None).await.0, StatusCode::UNAUTHORIZED);
        // No cluster token: unauthenticated cluster, but tenant tokens still confine.
        let r = Router::new().route("/who", get(|axum::Extension(p): axum::Extension<Principal>| async move { format!("{p:?}") }));
        let v: Verifier = Arc::new(|_| Box::pin(async { Some(Principal::Tenant { tenant: 1, cred: 1, role: Role::ReadOnly }) }));
        let open = protect_with(r, None, v);
        assert_eq!(who(open.clone(), None).await.1, "Cluster");
        assert!(who(open, Some("Bearer owfs1.1.x")).await.1.starts_with("Tenant"));
    }

    #[test]
    fn tenant_token_format() {
        assert_eq!(parse_tenant_token("owfs1.12.abc-_x"), Some((12, "abc-_x")));
        assert_eq!(parse_tenant_token(&format_tenant_token(7, "s")), Some((7, "s")));
        for bad in ["owfs1.12.", "owfs1.x.abc", "owfs2.1.abc", "s3cret", "owfs1.12"] {
            assert_eq!(parse_tenant_token(bad), None, "{bad}");
        }
        assert!(secret_matches("abc", &secret_hash("abc")));
        assert!(!secret_matches("abd", &secret_hash("abc")));
        assert_eq!(secret_hash("abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    #[test]
    fn hmac_matches_rfc4231() {
        // RFC 4231 test case 2.
        let mac = hmac_sha256(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(hex(&mac), "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843");
        // Case 6: key longer than the block.
        let mac = hmac_sha256(&[0xaa; 131], b"Test Using Larger Than Block-Size Key - Hash Key First");
        assert_eq!(hex(&mac), "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
    }

    #[test]
    fn capabilities_verify_and_confine() {
        let cap = Capability { tenant: 3, filesystems: vec![1, 5], read_only: false, expires: 1000 };
        let s = cap.sign("cluster-token");
        assert_eq!(Capability::verify(&s, "cluster-token", 999), Some(cap.clone()));
        assert_eq!(Capability::verify(&s, "cluster-token", 1000), None, "expired");
        assert_eq!(Capability::verify(&s, "other-token", 999), None, "other cluster");
        let forged = s.replace(".1-5.", ".1-6.");
        assert_eq!(Capability::verify(&forged, "cluster-token", 999), None, "tampered");
        assert!(cap.allows_inode((5 << 40) | 77) && cap.allows_inode((1 << 40) | 1));
        assert!(!cap.allows_inode(77) && !cap.allows_inode((2 << 40) | 1));
        let none = Capability { tenant: 3, filesystems: vec![], read_only: true, expires: 5 };
        assert_eq!(Capability::verify(&none.sign("k"), "k", 1), Some(none));
    }

    #[test]
    fn constant_time_compare() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
    }
}
