//! The Vault transit provider against an in-process transit double (same
//! routes, JSON and token header as Vault/OpenBao), and optionally against a
//! real one: OWFS_TEST_VAULT_URL=http://127.0.0.1:8200/transit/owfs with
//! VAULT_TOKEN set.

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use owfs_crypt::kms::{FileKms, Kms, Provider, VaultKms};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};

/// Transit double: "encryption" is XOR with a per-version byte, which is
/// enough to tell versions apart and to check plaintext never leaks as is.
#[derive(Default)]
struct Transit {
    version: Mutex<u32>,
}

fn xor(data: &[u8], v: u32) -> Vec<u8> {
    data.iter().map(|b| b ^ (0x5a ^ v as u8)).collect()
}

async fn op(
    State(t): State<Arc<Transit>>,
    Path((mount, op, key)): Path<(String, String, String)>,
    h: HeaderMap,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    if h.get("x-vault-token").and_then(|v| v.to_str().ok()) != Some("s.test") {
        return (StatusCode::FORBIDDEN, Json(json!({"errors": ["permission denied"]})));
    }
    if mount != "transit" || key != "owfs" {
        return (StatusCode::BAD_REQUEST, Json(json!({"errors": ["no such key"]})));
    }
    let cur = *t.version.lock().unwrap();
    let parse = |ct: &str| -> Option<(u32, Vec<u8>)> {
        let rest = ct.strip_prefix("vault:v")?;
        let (v, b) = rest.split_once(':')?;
        Some((v.parse().ok()?, B64.decode(b).ok()?))
    };
    match op.as_str() {
        "encrypt" => {
            let p = B64.decode(body["plaintext"].as_str().unwrap()).unwrap();
            let ct = format!("vault:v{cur}:{}", B64.encode(xor(&p, cur)));
            (StatusCode::OK, Json(json!({"data": {"ciphertext": ct, "key_version": cur}})))
        }
        "decrypt" => match parse(body["ciphertext"].as_str().unwrap_or("")) {
            Some((v, c)) if v <= cur => (StatusCode::OK, Json(json!({"data": {"plaintext": B64.encode(xor(&c, v))}}))),
            _ => (StatusCode::BAD_REQUEST, Json(json!({"errors": ["invalid ciphertext"]}))),
        },
        "rewrap" => match parse(body["ciphertext"].as_str().unwrap_or("")) {
            Some((v, c)) if v <= cur => {
                let ct = format!("vault:v{cur}:{}", B64.encode(xor(&xor(&c, v), cur)));
                (StatusCode::OK, Json(json!({"data": {"ciphertext": ct}})))
            }
            _ => (StatusCode::BAD_REQUEST, Json(json!({"errors": ["invalid ciphertext"]}))),
        },
        _ => (StatusCode::NOT_FOUND, Json(json!({"errors": ["unsupported path"]}))),
    }
}

async fn transit() -> (String, Arc<Transit>) {
    let t = Arc::new(Transit { version: Mutex::new(1) });
    let app = Router::new().route("/v1/{mount}/{op}/{key}", post(op)).with_state(t.clone());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    (format!("http://{a}/transit/owfs"), t)
}

fn env(token: Option<&'static str>) -> impl Fn(&str) -> Option<String> {
    move |k| match k {
        "VAULT_TOKEN" => token.map(String::from),
        "OWFS_VAULT_TOKEN_FILE" => Some("/nonexistent/owfs-vault-token".into()),
        _ => None,
    }
}

#[tokio::test]
async fn vault_wrap_unwrap_rewrap() {
    let (url, t) = transit().await;
    let kms = Kms::new(vec![Provider::Vault(VaultKms::new(&url, &env(Some("s.test"))).unwrap())]);
    let key = owfs_crypt::generate_key();
    let w = kms.wrap(9, &key[..]).await.unwrap();
    assert_eq!((w.provider.as_str(), w.kek.as_str()), ("vault", "transit/owfs"));
    assert!(String::from_utf8(w.wrapped.clone()).unwrap().starts_with("vault:v1:"));
    assert_eq!(&kms.unwrap(9, &w).await.unwrap()[..], &key[..]);

    // KEK rotated in Vault: rewrap happens server-side and lands on v2.
    *t.version.lock().unwrap() = 2;
    let w2 = kms.rewrap(9, &w).await.unwrap();
    assert!(String::from_utf8(w2.wrapped.clone()).unwrap().starts_with("vault:v2:"));
    assert_eq!(&kms.unwrap(9, &w2).await.unwrap()[..], &key[..]);
}

#[tokio::test]
async fn vault_errors_are_reported() {
    let (url, _t) = transit().await;
    let bad = Kms::new(vec![Provider::Vault(VaultKms::new(&url, &env(Some("wrong"))).unwrap())]);
    let e = bad.wrap(1, &[1u8; 64]).await.unwrap_err().to_string();
    assert!(e.contains("permission denied"), "{e}");
    let none = Kms::new(vec![Provider::Vault(VaultKms::new(&url, &env(None)).unwrap())]);
    let e = none.wrap(1, &[1u8; 64]).await.unwrap_err().to_string();
    assert!(e.contains("VAULT_TOKEN"), "{e}");
}

#[tokio::test]
async fn migrate_file_kek_to_vault() {
    let (url, _t) = transit().await;
    let d = tempfile::tempdir().unwrap();
    FileKms::generate(d.path()).unwrap();
    let old = Kms::new(vec![Provider::File(FileKms::new(d.path()))]);
    let key = owfs_crypt::generate_key();
    let w = old.wrap(5, &key[..]).await.unwrap();
    // OWFS_KMS=vault:...,file:... : wraps with Vault, still unwraps file keys.
    let both = Kms::new(vec![
        Provider::Vault(VaultKms::new(&url, &env(Some("s.test"))).unwrap()),
        Provider::File(FileKms::new(d.path())),
    ]);
    assert_eq!(&both.unwrap(5, &w).await.unwrap()[..], &key[..]);
    let w2 = both.rewrap(5, &w).await.unwrap();
    assert_eq!(w2.provider, "vault");
    assert_eq!(&both.unwrap(5, &w2).await.unwrap()[..], &key[..]);
}

#[tokio::test]
async fn real_vault_if_configured() {
    let Ok(url) = std::env::var("OWFS_TEST_VAULT_URL") else { return };
    let kms = Kms::new(vec![Provider::Vault(VaultKms::new(&url, &|k| std::env::var(k).ok()).unwrap())]);
    let key = owfs_crypt::generate_key();
    let w = kms.wrap(77, &key[..]).await.unwrap();
    assert_eq!(&kms.unwrap(77, &w).await.unwrap()[..], &key[..]);
    let w2 = kms.rewrap(77, &w).await.unwrap();
    assert_eq!(&kms.unwrap(77, &w2).await.unwrap()[..], &key[..]);
}
