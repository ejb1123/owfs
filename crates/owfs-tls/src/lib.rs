//! TLS between owfs processes. See docs/design-security.md.
//!
//! - TLS 1.3 only, mutual: every process presents a certificate from the
//!   cluster CA and requires one from its peer.
//! - Servers (and data-path clients) use **kernel TLS**: the handshake runs
//!   in rustls, then the keys go to the socket and callers keep a plain
//!   `TcpStream` (so `owfs-wire`'s non-blocking vectored writes and hyper
//!   work unchanged). HTTP clients (`reqwest`) use rustls in userspace via
//!   [`Context::http_client_config`].
//! - Certificates, keys and the CA bundle are reloaded when their files
//!   change (rotation without restarts).
//!
//! Configuration: [`Settings::from_env`] (`OWFS_TLS=off|on|mixed`, ...).
//! Daemons call [`init`] at startup; everything else uses [`global`].

pub mod certs;
mod config;
mod ktls;
mod material;

pub use config::{conf_var, Mode, Settings, DEFAULT_DIR};
pub use ktls::{probe, HANDSHAKE_TIMEOUT};

use material::{CertResolver, ClientVerifier, Material, ServerVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, Connection, ServerConfig, ServerConnection};
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

/// ALPN for the data protocol; HTTP uses the standard ones.
pub const ALPN_OWD1: &[u8] = b"owd1";
/// First byte of a TLS handshake record.
pub const TLS_HANDSHAKE_BYTE: u8 = 0x16;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("TLS configuration: {0}")]
    Config(String),
    #[error("TLS: {0}")]
    Material(String),
}

impl From<Error> for io::Error {
    fn from(e: Error) -> Self {
        io::Error::other(e.to_string())
    }
}

/// The crypto provider: ring, TLS 1.3 suites with AES-128-GCM first (the
/// cheapest with AES-NI/VAES, and what NIC offloads support).
#[allow(deprecated)] // ring's provider lacks post-quantum key exchange (aws-lc-rs needs cmake); revisit
pub fn provider() -> Arc<CryptoProvider> {
    use rustls::crypto::ring::cipher_suite::*;
    let mut p = rustls::crypto::ring::default_provider();
    p.cipher_suites = vec![TLS13_AES_128_GCM_SHA256, TLS13_AES_256_GCM_SHA384, TLS13_CHACHA20_POLY1305_SHA256];
    Arc::new(p)
}

struct Tls {
    server: Arc<ServerConfig>,
    data_client: Arc<ClientConfig>,
    http_client: Arc<ClientConfig>,
    material: Arc<Material>,
}

/// What a server-side connection turned out to be.
pub enum Incoming {
    /// TLS, handshake done, kernel TLS installed: read and write plaintext.
    Tls { stream: TcpStream, alpn: Option<Vec<u8>> },
    /// Plaintext, allowed by the mode (first bytes not consumed).
    Plain(TcpStream),
    /// Plaintext where TLS is required (the caller should refuse it).
    PlainRefused(TcpStream),
}

/// What a listener serves on plaintext connections (for the refusal).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Proto {
    Http,
    Data,
}

/// TLS state of a process: settings plus, unless off, loaded material.
pub struct Context {
    settings: Settings,
    tls: Option<Tls>,
}

impl std::fmt::Debug for Context {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Context").field("settings", &self.settings).finish()
    }
}

impl Context {
    /// Build from settings, loading the certificate material unless TLS is off.
    pub fn new(settings: Settings) -> Result<Self, Error> {
        if settings.mode == Mode::Off {
            return Ok(Self { settings, tls: None });
        }
        let provider = provider();
        let material = Material::open(&settings.ca, &settings.cert, &settings.key, provider.clone())?;
        let v13 = &[&rustls::version::TLS13];

        let mut server = ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(v13)
            .map_err(|e| Error::Config(e.to_string()))?
            .with_client_cert_verifier(Arc::new(ClientVerifier(material.clone())))
            .with_cert_resolver(Arc::new(CertResolver(material.clone())));
        server.alpn_protocols = vec![ALPN_OWD1.to_vec(), b"h2".to_vec(), b"http/1.1".to_vec()];
        server.send_tls13_tickets = 0; // kTLS readers can't take post-handshake records
        server.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        server.enable_secret_extraction = true;

        let client = |alpn: Vec<Vec<u8>>, extract: bool| -> Result<Arc<ClientConfig>, Error> {
            let mut c = ClientConfig::builder_with_provider(provider.clone())
                .with_protocol_versions(v13)
                .map_err(|e| Error::Config(e.to_string()))?
                .dangerous() // our own verifier: cluster CA, reloadable, optional name check
                .with_custom_certificate_verifier(Arc::new(ServerVerifier {
                    material: material.clone(),
                    verify_name: settings.verify_name,
                }))
                .with_client_cert_resolver(Arc::new(CertResolver(material.clone())));
            c.alpn_protocols = alpn;
            c.enable_secret_extraction = extract;
            if extract {
                c.resumption = rustls::client::Resumption::disabled();
            }
            Ok(Arc::new(c))
        };
        let data_client = client(vec![ALPN_OWD1.to_vec()], true)?;
        let http_client = client(vec![b"http/1.1".to_vec()], false)?;
        Ok(Self { tls: Some(Tls { server: Arc::new(server), data_client, http_client, material }), settings })
    }

    pub fn off() -> Self {
        Self { settings: Settings::off(), tls: None }
    }

    pub fn settings(&self) -> &Settings {
        &self.settings
    }

    pub fn mode(&self) -> Mode {
        self.settings.mode
    }

    /// Does this process use TLS as a client (HTTP)?
    pub fn enabled(&self) -> bool {
        self.tls.is_some()
    }

    /// Does this process put the data protocol in TLS as a client?
    pub fn data_tls(&self) -> bool {
        self.tls.is_some() && self.settings.data
    }

    /// May this client move data over RDMA (which TLS doesn't cover)?
    pub fn rdma_ok(&self) -> bool {
        !self.data_tls() || self.settings.rdma_allowed
    }

    /// Do servers take plaintext connections of this kind?
    pub fn plaintext_ok(&self, proto: Proto) -> bool {
        match self.settings.mode {
            Mode::Off | Mode::Mixed => true,
            Mode::On => proto == Proto::Data && !self.settings.data,
        }
    }

    /// rustls config for HTTP clients (`reqwest::ClientBuilder::use_preconfigured_tls`).
    pub fn http_client_config(&self) -> Option<Arc<ClientConfig>> {
        self.tls.as_ref().map(|t| t.http_client.clone())
    }

    /// The scheme of a URL as this process dials it: `https` with TLS,
    /// `http` without. URLs in configuration and metadata may carry either.
    pub fn url(&self, u: &str) -> String {
        let rest = u.strip_prefix("https://").or_else(|| u.strip_prefix("http://"));
        match (rest, self.enabled()) {
            (Some(r), true) => format!("https://{r}"),
            (Some(r), false) => format!("http://{r}"),
            (None, _) => u.to_string(),
        }
    }

    /// Make this node's certificate files be re-read on the next handshake.
    pub fn reload_now(&self) {
        if let Some(t) = &self.tls {
            t.material.recheck_now();
            let _ = t.material.current();
        }
    }

    /// Client side of a data-path (`OWD1`) connection: TLS with kernel
    /// offload when data TLS is on, else the stream as is. `host` is what
    /// was dialed (checked against the server's certificate).
    pub async fn connect_data(&self, mut stream: TcpStream, host: &str) -> io::Result<TcpStream> {
        let Some(t) = self.tls.as_ref().filter(|_| self.settings.data) else {
            return Ok(stream);
        };
        let name = server_name(host)?;
        let conn = ClientConnection::new(t.data_client.clone(), name).map_err(io::Error::other)?;
        let mut conn = Connection::Client(conn);
        ktls::handshake(&mut stream, &mut conn).await.map_err(|e| annotate(e, "data connection to", host))?;
        if conn.alpn_protocol() != Some(ALPN_OWD1) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, format!("{host}: server didn't agree to owd1 over TLS")));
        }
        ktls::install(&stream, conn)?;
        Ok(stream)
    }

    /// Server side: TLS handshake (when the first byte says TLS), or pass
    /// plaintext through / mark it refused according to the mode. With TLS
    /// off nothing is read.
    pub async fn accept(&self, stream: TcpStream) -> io::Result<Incoming> {
        let Some(t) = &self.tls else {
            return Ok(Incoming::Plain(stream));
        };
        let mut first = [0u8; 1];
        let n = tokio::time::timeout(HANDSHAKE_TIMEOUT, stream.peek(&mut first))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no data from client"))??;
        if n == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        if first[0] != TLS_HANDSHAKE_BYTE {
            return Ok(match self.settings.mode {
                Mode::Mixed => Incoming::Plain(stream),
                _ => Incoming::PlainRefused(stream),
            });
        }
        let _ = t;
        let (stream, alpn) = self.accept_tls(stream).await?;
        Ok(Incoming::Tls { stream, alpn })
    }

    /// Server handshake on a connection the caller already knows starts
    /// with a TLS record (it peeked `TLS_HANDSHAKE_BYTE`). Returns the
    /// kernel-TLS stream and the negotiated ALPN.
    pub async fn accept_tls(&self, mut stream: TcpStream) -> io::Result<(TcpStream, Option<Vec<u8>>)> {
        let Some(t) = &self.tls else {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "TLS client on a server with OWFS_TLS=off"));
        };
        let conn = ServerConnection::new(t.server.clone()).map_err(io::Error::other)?;
        let mut conn = Connection::Server(conn);
        let peer = stream.peer_addr().map(|a| a.to_string()).unwrap_or_default();
        ktls::handshake(&mut stream, &mut conn).await.map_err(|e| annotate(e, "connection from", &peer))?;
        let alpn = conn.alpn_protocol().map(|a| a.to_vec());
        ktls::install(&stream, conn)?;
        Ok((stream, alpn))
    }

    /// `accept` for a pure HTTP server: refused plaintext gets a `426`
    /// telling the operator what's wrong, and `None`.
    pub async fn accept_http(&self, stream: TcpStream) -> io::Result<Option<TcpStream>> {
        match self.accept(stream).await? {
            Incoming::Tls { stream, .. } | Incoming::Plain(stream) => Ok(Some(stream)),
            Incoming::PlainRefused(s) => {
                refuse_http(s).await;
                Ok(None)
            }
        }
    }
}

fn annotate(e: io::Error, what: &str, peer: &str) -> io::Error {
    io::Error::new(e.kind(), format!("TLS {what} {peer}: {e}"))
}

fn server_name(host: &str) -> io::Result<ServerName<'static>> {
    let h = host.trim_start_matches('[').trim_end_matches(']');
    ServerName::try_from(h.to_string()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("{host}: {e}")))
}

/// Answer a plaintext HTTP request on a TLS-only port, then close.
pub async fn refuse_http(mut s: TcpStream) {
    let body = "owfs: this server requires TLS (OWFS_TLS=on): use https:// and a cluster certificate\n";
    let msg = format!(
        "HTTP/1.1 426 Upgrade Required\r\nUpgrade: TLS/1.3\r\nConnection: close\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        let _ = s.write_all(msg.as_bytes()).await;
        let _ = s.shutdown().await;
    })
    .await;
}

static GLOBAL: OnceLock<Arc<Context>> = OnceLock::new();

/// Load this process's TLS context from the environment and make it the
/// global one. Daemons call this first so a bad configuration fails at
/// startup with a clear message. With TLS on it also checks that the kernel
/// can do TLS.
pub async fn init() -> Result<Arc<Context>, io::Error> {
    let ctx = Arc::new(Context::new(Settings::from_env()?)?);
    if ctx.enabled() {
        probe().await?;
    }
    let _ = GLOBAL.set(ctx);
    let g = global().clone();
    if g.enabled() {
        tracing::info!(mode = ?g.mode(), data = g.settings.data, "TLS on");
    }
    Ok(g)
}

/// Use `ctx` as the global context (tests, embedders). Fails if a global
/// context was already set or used.
pub fn install(ctx: Context) -> Result<(), Arc<Context>> {
    GLOBAL.set(Arc::new(ctx))
}

/// The process's TLS context: whatever [`init`]/[`install`] set, else
/// loaded from the environment on first use. A broken configuration with
/// TLS requested panics rather than silently running in plaintext.
pub fn global() -> &'static Arc<Context> {
    GLOBAL.get_or_init(|| match Settings::from_env().and_then(Context::new) {
        Ok(c) => Arc::new(c),
        Err(e) => panic!("owfs TLS: {e}"),
    })
}

/// A TCP listener that does TLS (per the context) on accepted connections,
/// handshaking off the accept loop so a slow client can't stall others.
/// Yields only connections that are ready for plaintext I/O.
pub struct Listener {
    rx: tokio::sync::mpsc::Receiver<(TcpStream, SocketAddr)>,
    local: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Listener {
    pub fn new(tcp: TcpListener, ctx: Arc<Context>) -> io::Result<Self> {
        let local = tcp.local_addr()?;
        let (tx, rx) = tokio::sync::mpsc::channel(256);
        let task = tokio::spawn(async move {
            loop {
                let (s, peer) = match tcp.accept().await {
                    Ok(a) => a,
                    Err(e) => {
                        // EMFILE and friends: back off instead of spinning.
                        tracing::warn!(error = %e, "accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                if !ctx.enabled() {
                    if tx.send((s, peer)).await.is_err() {
                        return;
                    }
                    continue;
                }
                let (tx, ctx) = (tx.clone(), ctx.clone());
                tokio::spawn(async move {
                    match ctx.accept_http(s).await {
                        Ok(Some(s)) => {
                            let _ = tx.send((s, peer)).await;
                        }
                        Ok(None) => tracing::debug!(%peer, "plaintext connection refused (TLS required)"),
                        Err(e) => tracing::warn!(%peer, error = %e, "TLS accept failed"),
                    }
                });
            }
        });
        Ok(Self { rx, local, task })
    }

    pub async fn accept(&mut self) -> (TcpStream, SocketAddr) {
        match self.rx.recv().await {
            Some(c) => c,
            None => std::future::pending().await, // accept loop gone (runtime shutting down)
        }
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }
}
