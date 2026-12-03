//! End to end over loopback with kernel TLS (Linux, `tls` module).

use owfs_tls::{certs, Context, Incoming, Mode, Settings};
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct Pki {
    _dir: tempfile::TempDir,
    root: std::path::PathBuf,
}

impl Pki {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        certs::init_ca(&root.join("ca"), "ca1", 30).unwrap();
        certs::init_ca(&root.join("ca2"), "ca2", 30).unwrap();
        Self { _dir: dir, root }
    }
    /// A node directory with a cert from `ca` naming 127.0.0.1 and `name`.
    fn node(&self, ca: &str, name: &str) -> std::path::PathBuf {
        let out = self.root.join(format!("{ca}-{name}"));
        certs::issue(&self.root.join(ca), &out, name, &["127.0.0.1".into()], 5).unwrap();
        out
    }
}

fn ctx(mode: Mode, dir: &Path) -> Arc<Context> {
    Arc::new(Context::new(Settings::in_dir(mode, dir)).unwrap())
}

/// Server: accept one connection, return what it was, echo-transform it.
async fn serve_one(l: TcpListener, ctx: Arc<Context>) -> std::io::Result<(&'static str, Option<Vec<u8>>)> {
    let (s, _) = l.accept().await?;
    match ctx.accept(s).await? {
        Incoming::Tls { mut stream, alpn } => {
            // Read 1 MiB, answer with its length and 3 MiB of pattern.
            let mut buf = vec![0u8; 1 << 20];
            stream.read_exact(&mut buf).await?;
            assert!(buf.iter().enumerate().all(|(i, &b)| b == (i % 251) as u8), "payload intact");
            stream.write_u64(buf.len() as u64).await?;
            let out: Vec<u8> = (0..3 << 20).map(|i| (i % 253) as u8).collect();
            stream.write_all(&out).await?;
            stream.flush().await?;
            Ok(("tls", alpn))
        }
        Incoming::Plain(_) => Ok(("plain", None)),
        Incoming::PlainRefused(_) => Ok(("refused", None)),
    }
}

async fn client_exchange(ctx: &Context, addr: std::net::SocketAddr, host: &str) -> std::io::Result<()> {
    let s = TcpStream::connect(addr).await?;
    let mut s = ctx.connect_data(s, host).await?;
    // Written right behind the handshake: must not be swallowed by it.
    let payload: Vec<u8> = (0..1 << 20).map(|i| (i % 251) as u8).collect();
    s.write_all(&payload).await?;
    assert_eq!(s.read_u64().await?, 1 << 20);
    let mut back = vec![0u8; 3 << 20];
    s.read_exact(&mut back).await?;
    assert!(back.iter().enumerate().all(|(i, &b)| b == (i % 253) as u8), "reply intact");
    Ok(())
}

async fn listener() -> (TcpListener, std::net::SocketAddr) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    (l, a)
}

#[tokio::test]
async fn mutual_tls_with_kernel_offload() {
    owfs_tls::probe().await.expect("kernel TLS (modprobe tls)");
    let pki = Pki::new();
    let (srv, cli) = (ctx(Mode::On, &pki.node("ca", "server")), ctx(Mode::On, &pki.node("ca", "client")));
    let (l, addr) = listener().await;
    let server = tokio::spawn(serve_one(l, srv));
    client_exchange(&cli, addr, "127.0.0.1").await.unwrap();
    let (kind, alpn) = server.await.unwrap().unwrap();
    assert_eq!(kind, "tls");
    assert_eq!(alpn.as_deref(), Some(owfs_tls::ALPN_OWD1));
}

#[tokio::test]
async fn foreign_ca_client_is_rejected() {
    let pki = Pki::new();
    let (srv, cli) = (ctx(Mode::On, &pki.node("ca", "server")), ctx(Mode::On, &pki.node("ca2", "client")));
    let (l, addr) = listener().await;
    let server = tokio::spawn(serve_one(l, srv));
    // The client trusts only ca2, so it rejects the server first; either way
    // nothing gets through.
    assert!(client_exchange(&cli, addr, "127.0.0.1").await.is_err());
    assert!(server.await.unwrap().is_err());
}

#[tokio::test]
async fn client_with_wrong_cert_but_right_trust_is_rejected_by_server() {
    let pki = Pki::new();
    let srv = ctx(Mode::On, &pki.node("ca", "server"));
    // Client trusts ca1 (so it accepts the server) but its own cert is from ca2.
    let c = pki.node("ca2", "client");
    std::fs::copy(pki.root.join("ca/ca.crt"), c.join("ca.crt")).unwrap();
    let cli = ctx(Mode::On, &c);
    let (l, addr) = listener().await;
    let server = tokio::spawn(serve_one(l, srv));
    let _ = client_exchange(&cli, addr, "127.0.0.1").await; // may fail at first read
    let r = server.await.unwrap();
    assert!(r.is_err(), "server must refuse a client cert from a foreign CA: {r:?}");
}

#[tokio::test]
async fn server_name_is_checked_unless_disabled() {
    let pki = Pki::new();
    let srv_dir = pki.node("ca", "server");
    let cli_dir = pki.node("ca", "client");
    let (l, addr) = listener().await;
    let server = tokio::spawn(serve_one(l, ctx(Mode::On, &srv_dir)));
    let e = client_exchange(&ctx(Mode::On, &cli_dir), addr, "other.example").await.unwrap_err();
    assert!(e.to_string().contains("TLS"), "{e}");
    let _ = server.await;

    let (l, addr) = listener().await;
    let server = tokio::spawn(serve_one(l, ctx(Mode::On, &srv_dir)));
    let mut s = Settings::in_dir(Mode::On, &cli_dir);
    s.verify_name = false;
    client_exchange(&Context::new(s).unwrap(), addr, "other.example").await.unwrap();
    assert_eq!(server.await.unwrap().unwrap().0, "tls");
}

#[tokio::test]
async fn plaintext_refused_when_on_and_passed_when_mixed() {
    let pki = Pki::new();
    let dir = pki.node("ca", "server");
    for (mode, want) in [(Mode::On, "refused"), (Mode::Mixed, "plain")] {
        let (l, addr) = listener().await;
        let server = tokio::spawn(serve_one(l, ctx(mode, &dir)));
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"OWD1").await.unwrap();
        assert_eq!(server.await.unwrap().unwrap().0, want);
    }
    // Data TLS off: plaintext data allowed even with TLS on; HTTP still TLS-only.
    let mut st = Settings::in_dir(Mode::On, &dir);
    st.data = false;
    let c = Context::new(st).unwrap();
    assert!(c.plaintext_ok(owfs_tls::Proto::Data));
    assert!(!c.plaintext_ok(owfs_tls::Proto::Http));
    assert!(!c.data_tls() && c.rdma_ok());
    assert!(!ctx(Mode::On, &dir).rdma_ok(), "RDMA bypasses TLS: off unless allowed");
}

#[tokio::test]
async fn ca_bundle_reload_admits_new_ca() {
    let pki = Pki::new();
    let srv_dir = pki.node("ca", "server");
    let cli_dir = pki.node("ca2", "client");
    // Client trusts both CAs (so only the server's trust decides).
    certs::trust_add(&cli_dir.join("ca.crt"), &pki.root.join("ca/ca.crt")).unwrap();
    let srv = ctx(Mode::On, &srv_dir);
    let cli = ctx(Mode::On, &cli_dir);

    let (l, addr) = listener().await;
    let server = tokio::spawn(serve_one(l, srv.clone()));
    let _ = client_exchange(&cli, addr, "127.0.0.1").await;
    assert!(server.await.unwrap().is_err(), "ca2 not trusted yet");

    certs::trust_add(&srv_dir.join("ca.crt"), &pki.root.join("ca2/ca.crt")).unwrap();
    srv.reload_now();
    let (l, addr) = listener().await;
    let server = tokio::spawn(serve_one(l, srv.clone()));
    client_exchange(&cli, addr, "127.0.0.1").await.unwrap();
    assert_eq!(server.await.unwrap().unwrap().0, "tls");
}

#[tokio::test]
async fn bad_material_fails_at_startup() {
    let pki = Pki::new();
    let d = pki.node("ca", "n");
    std::fs::copy(pki.node("ca", "m").join("node.key"), d.join("node.key")).unwrap();
    let e = Context::new(Settings::in_dir(Mode::On, &d)).unwrap_err();
    assert!(e.to_string().contains("doesn't match"), "{e}");
    let e = Context::new(Settings::in_dir(Mode::On, &pki.root.join("nope"))).unwrap_err();
    assert!(e.to_string().contains("nope"), "{e}");
}

#[test]
fn url_scheme_follows_mode() {
    let off = Context::off();
    assert_eq!(off.url("https://a:1/x"), "http://a:1/x");
    assert_eq!(off.url("http://a:1"), "http://a:1");
    assert_eq!(off.url("a:1"), "a:1");
}
