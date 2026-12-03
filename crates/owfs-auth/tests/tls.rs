//! HTTP over TLS: axum behind `listener_with`, reqwest from `http_builder_with`.

use axum::routing::get;
use axum::Router;
use owfs_auth::tls::{certs, Context, Mode, Settings};
use std::sync::Arc;

fn pki() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let d = tempfile::tempdir().unwrap();
    let ca = d.path().join("ca");
    certs::init_ca(&ca, "ca", 30).unwrap();
    let (s, c) = (d.path().join("srv"), d.path().join("cli"));
    certs::issue(&ca, &s, "localhost", &["127.0.0.1".into()], 5).unwrap();
    certs::issue(&ca, &c, "client", &[], 5).unwrap();
    (d, s, c)
}

async fn serve(mode: Mode, dir: &std::path::Path) -> String {
    let ctx = Arc::new(Context::new(Settings::in_dir(mode, dir)).unwrap());
    let app = Router::new().route("/health", get(|| async { "ok" })).route("/data", get(|| async { "secret" }));
    let app = owfs_auth::protect(app, Some("tok".into()));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let l = owfs_auth::listener_with(l, ctx).unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("127.0.0.1:{}", addr.port())
}

fn client(dir: Option<&std::path::Path>) -> reqwest::Client {
    let ctx = match dir {
        Some(d) => Context::new(Settings::in_dir(Mode::On, d)).unwrap(),
        None => Context::off(),
    };
    let mut h = reqwest::header::HeaderMap::new();
    h.insert(reqwest::header::AUTHORIZATION, "Bearer tok".parse().unwrap());
    owfs_auth::http_builder_with(&ctx).default_headers(h).build().unwrap()
}

#[tokio::test]
async fn https_with_cluster_certs() {
    let (_d, srv, cli) = pki();
    let a = serve(Mode::On, &srv).await;
    let c = client(Some(&cli));
    for _ in 0..3 {
        // several requests: keep-alive over the kernel-TLS connection
        let r = c.get(format!("https://{a}/data")).send().await.unwrap();
        assert_eq!(r.status(), 200);
        assert_eq!(r.text().await.unwrap(), "secret");
    }
    // https_only: a plaintext URL is refused on the client side, not sent.
    assert!(c.get(format!("http://{a}/data")).send().await.is_err());
}

#[tokio::test]
async fn plaintext_gets_426_when_tls_required() {
    let (_d, srv, _cli) = pki();
    let a = serve(Mode::On, &srv).await;
    let r = client(None).get(format!("http://{a}/health")).send().await.unwrap();
    assert_eq!(r.status(), 426);
    assert!(r.text().await.unwrap().contains("requires TLS"));
}

#[tokio::test]
async fn client_without_cert_is_refused() {
    let (_d, srv, _cli) = pki();
    let a = serve(Mode::On, &srv).await;
    // A TLS client that trusts the CA but has no client certificate.
    let mut roots = rustls::RootCertStore::empty();
    for c in certs::read_pem(&srv.join("ca.crt")).unwrap() {
        roots.add(c).unwrap();
    }
    let cfg = rustls::ClientConfig::builder_with_provider(owfs_auth::tls::provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let c = reqwest::Client::builder().use_preconfigured_tls(cfg).build().unwrap();
    assert!(c.get(format!("https://{a}/health")).send().await.is_err());
}

#[tokio::test]
async fn mixed_mode_takes_both() {
    let (_d, srv, cli) = pki();
    let a = serve(Mode::Mixed, &srv).await;
    assert_eq!(client(None).get(format!("http://{a}/data")).send().await.unwrap().text().await.unwrap(), "secret");
    assert_eq!(client(Some(&cli)).get(format!("https://{a}/data")).send().await.unwrap().text().await.unwrap(), "secret");
}
