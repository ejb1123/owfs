//! Key providers: wrap and unwrap volume keys with a master key (KEK) the
//! metadata service never sees.
//!
//! `OWFS_KMS` is a comma-separated list; the **first** provider wraps new
//! keys, any of them may unwrap (so a KEK migration from one provider to
//! another is `OWFS_KMS=new,old` plus `owfsctl volume rekey --kek`):
//!
//! - `file:/etc/owfs/kek`: a directory of KEKs, `<id>.key` (32 random bytes
//!   as 64 hex digits) and `current` (the id to wrap with). Wrapping is
//!   AES-256-GCM with the volume's inode and the KEK id as associated data.
//!   Rotation: add a key file, point `current` at it, rekey.
//! - `vault:https://vault:8200/<mount>/<key>`: a HashiCorp Vault or OpenBao
//!   transit engine (`encrypt`, `decrypt`, `rewrap`); the KEK never leaves
//!   Vault and rotates there (`vault write -f <mount>/keys/<key>/rotate`).
//!   Token: `$VAULT_TOKEN`, else the file `$OWFS_VAULT_TOKEN_FILE` (default
//!   `/etc/owfs/vault-token`, re-read on every call so an agent can renew
//!   it). `$VAULT_NAMESPACE`, `$VAULT_CACERT` as in the Vault CLI.

use crate::CryptError;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use ring::aead;
use ring::rand::{SecureRandom, SystemRandom};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use zeroize::Zeroizing;

/// A wrapped volume key as stored in metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wrapped {
    /// `file` or `vault`.
    pub provider: String,
    /// Which KEK: the file key id, or `<mount>/<key>` in Vault.
    pub kek: String,
    /// Opaque ciphertext (base64 in JSON).
    #[serde(with = "b64")]
    pub wrapped: Vec<u8>,
}

mod b64 {
    use base64::engine::general_purpose::STANDARD as B64;
    use base64::Engine;
    pub fn serialize<S: serde::Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&B64.encode(v))
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s: String = serde::Deserialize::deserialize(d)?;
        B64.decode(s).map_err(serde::de::Error::custom)
    }
}

fn kms_err(e: impl std::fmt::Display) -> CryptError {
    CryptError::Kms(e.to_string())
}

// ------------------------------------------------------------------- file

pub struct FileKms {
    dir: PathBuf,
}

impl FileKms {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    fn key(&self, id: &str) -> Result<Zeroizing<[u8; 32]>, CryptError> {
        if id.is_empty() || !id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_') {
            return Err(kms_err(format!("bad key id {id:?}")));
        }
        let p = self.dir.join(format!("{id}.key"));
        let text = Zeroizing::new(std::fs::read_to_string(&p).map_err(|e| kms_err(format!("{}: {e}", p.display())))?);
        let hex = text.trim();
        if hex.len() != 64 {
            return Err(kms_err(format!("{}: expected 64 hex digits", p.display())));
        }
        let mut k = Zeroizing::new([0u8; 32]);
        for i in 0..32 {
            k[i] = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).map_err(|_| kms_err(format!("{}: not hex", p.display())))?;
        }
        Ok(k)
    }

    fn current(&self) -> Result<String, CryptError> {
        let p = self.dir.join("current");
        Ok(std::fs::read_to_string(&p).map_err(|e| kms_err(format!("{}: {e}", p.display())))?.trim().to_string())
    }

    fn aad(ino: u64, id: &str) -> Vec<u8> {
        let mut a = b"owfs-dek-v1".to_vec();
        a.extend_from_slice(&ino.to_le_bytes());
        a.extend_from_slice(id.as_bytes());
        a
    }

    fn wrap(&self, ino: u64, key: &[u8]) -> Result<Wrapped, CryptError> {
        let id = self.current()?;
        let kek = aead::LessSafeKey::new(aead::UnboundKey::new(&aead::AES_256_GCM, &self.key(&id)?[..]).map_err(kms_err)?);
        let mut nonce = [0u8; 12];
        SystemRandom::new().fill(&mut nonce).map_err(kms_err)?;
        let mut out = nonce.to_vec();
        out.extend_from_slice(key);
        let tag = kek
            .seal_in_place_separate_tag(aead::Nonce::assume_unique_for_key(nonce), aead::Aad::from(Self::aad(ino, &id)), &mut out[12..])
            .map_err(kms_err)?;
        out.extend_from_slice(tag.as_ref());
        Ok(Wrapped { provider: "file".into(), kek: id, wrapped: out })
    }

    fn unwrap(&self, ino: u64, w: &Wrapped) -> Result<Zeroizing<Vec<u8>>, CryptError> {
        let kek = aead::LessSafeKey::new(aead::UnboundKey::new(&aead::AES_256_GCM, &self.key(&w.kek)?[..]).map_err(kms_err)?);
        if w.wrapped.len() < 12 + 16 {
            return Err(kms_err("wrapped key too short"));
        }
        let nonce = aead::Nonce::try_assume_unique_for_key(&w.wrapped[..12]).map_err(kms_err)?;
        let mut body = Zeroizing::new(w.wrapped[12..].to_vec());
        let n = kek
            .open_in_place(nonce, aead::Aad::from(Self::aad(ino, &w.kek)), &mut body)
            .map_err(|_| kms_err(format!("volume key doesn't unwrap with file KEK {:?} (wrong key or volume)", w.kek)))?
            .len();
        body.truncate(n);
        Ok(body)
    }

    fn has(&self, kek: &str) -> bool {
        self.dir.join(format!("{kek}.key")).is_file()
    }

    /// Create a new KEK file and make it current. Returns its id.
    pub fn generate(dir: &Path) -> Result<String, CryptError> {
        std::fs::create_dir_all(dir).map_err(|e| kms_err(format!("{}: {e}", dir.display())))?;
        let mut raw = Zeroizing::new([0u8; 32]);
        let rng = SystemRandom::new();
        rng.fill(&mut raw[..]).map_err(kms_err)?;
        let mut idb = [0u8; 4];
        rng.fill(&mut idb).map_err(kms_err)?;
        let secs = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
        let id = format!("k{secs}-{:02x}{:02x}{:02x}{:02x}", idb[0], idb[1], idb[2], idb[3]);
        let hex = Zeroizing::new(raw.iter().map(|b| format!("{b:02x}")).collect::<String>() + "\n");
        write_file(&dir.join(format!("{id}.key")), hex.as_bytes(), true)?;
        write_file(&dir.join("current"), format!("{id}\n").as_bytes(), false)?;
        Ok(id)
    }
}

fn write_file(path: &Path, data: &[u8], secret: bool) -> Result<(), CryptError> {
    use std::io::Write;
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(if secret { 0o600 } else { 0o644 });
    }
    let r = (|| {
        let mut f = o.open(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    r.map_err(|e| kms_err(format!("{}: {e}", path.display())))
}

// ------------------------------------------------------------------ vault

#[allow(deprecated)] // ring has no post-quantum key exchange; fine for a KMS call
fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

pub struct VaultKms {
    addr: String,
    mount: String,
    key: String,
    http: reqwest::Client,
    token: Option<String>,
    token_file: PathBuf,
    namespace: Option<String>,
}

#[derive(Deserialize)]
struct VaultResp {
    data: Option<serde_json::Value>,
    #[serde(default)]
    errors: Vec<String>,
}

impl VaultKms {
    /// `url` = `https://host:8200/<mount path>/<key name>`.
    pub fn new(url: &str, get: &dyn Fn(&str) -> Option<String>) -> Result<Self, CryptError> {
        let (scheme, rest) = url.split_once("://").ok_or_else(|| kms_err(format!("vault URL {url:?} needs http(s)://")))?;
        let (host, path) = rest.split_once('/').ok_or_else(|| kms_err(format!("vault URL {url:?} needs /<mount>/<key>")))?;
        let path = path.trim_matches('/');
        let (mount, key) = path.rsplit_once('/').ok_or_else(|| kms_err(format!("vault URL {url:?} needs /<mount>/<key>")))?;
        let mut roots = rustls::RootCertStore::empty();
        match get("VAULT_CACERT").filter(|v| !v.is_empty()) {
            Some(ca) => {
                use rustls_pki_types::pem::PemObject;
                for c in rustls_pki_types::CertificateDer::pem_file_iter(&ca).map_err(|e| kms_err(format!("{ca}: {e}")))? {
                    roots.add(c.map_err(|e| kms_err(format!("{ca}: {e}")))?).map_err(kms_err)?;
                }
            }
            None => {
                for c in rustls_native_certs::load_native_certs().certs {
                    let _ = roots.add(c);
                }
            }
        }
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(ring_provider()))
            .with_safe_default_protocol_versions()
            .map_err(kms_err)?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let http = reqwest::Client::builder()
            .use_preconfigured_tls(tls)
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .map_err(kms_err)?;
        Ok(Self {
            addr: format!("{scheme}://{host}"),
            mount: mount.into(),
            key: key.into(),
            http,
            token: get("VAULT_TOKEN").filter(|t| !t.trim().is_empty()).map(|t| t.trim().to_string()),
            token_file: get("OWFS_VAULT_TOKEN_FILE").unwrap_or_else(|| "/etc/owfs/vault-token".into()).into(),
            namespace: get("VAULT_NAMESPACE").filter(|n| !n.is_empty()),
        })
    }

    fn kek_name(&self) -> String {
        format!("{}/{}", self.mount, self.key)
    }

    fn token(&self) -> Result<Zeroizing<String>, CryptError> {
        if let Some(t) = &self.token {
            return Ok(Zeroizing::new(t.clone()));
        }
        let t = std::fs::read_to_string(&self.token_file)
            .map_err(|e| kms_err(format!("no VAULT_TOKEN and {}: {e}", self.token_file.display())))?;
        Ok(Zeroizing::new(t.trim().to_string()))
    }

    async fn call(&self, op: &str, body: serde_json::Value) -> Result<serde_json::Value, CryptError> {
        let url = format!("{}/v1/{}/{op}/{}", self.addr, self.mount, self.key);
        let mut req = self.http.post(&url).header("X-Vault-Token", self.token()?.as_str()).json(&body);
        if let Some(ns) = &self.namespace {
            req = req.header("X-Vault-Namespace", ns);
        }
        let r = req.send().await.map_err(|e| kms_err(format!("vault {op}: {e}")))?;
        let status = r.status();
        let v: VaultResp = r.json().await.map_err(|e| kms_err(format!("vault {op}: HTTP {status}: {e}")))?;
        if !status.is_success() || v.data.is_none() {
            return Err(kms_err(format!("vault {op}: HTTP {status}: {}", v.errors.join("; "))));
        }
        Ok(v.data.unwrap())
    }

    fn field(v: &serde_json::Value, f: &str) -> Result<String, CryptError> {
        v.get(f).and_then(|s| s.as_str()).map(str::to_string).ok_or_else(|| kms_err(format!("vault reply lacks {f}")))
    }

    async fn wrap(&self, key: &[u8]) -> Result<Wrapped, CryptError> {
        let b = Zeroizing::new(B64.encode(key));
        let d = self.call("encrypt", serde_json::json!({ "plaintext": b.as_str() })).await?;
        Ok(Wrapped { provider: "vault".into(), kek: self.kek_name(), wrapped: Self::field(&d, "ciphertext")?.into_bytes() })
    }

    async fn unwrap(&self, w: &Wrapped) -> Result<Zeroizing<Vec<u8>>, CryptError> {
        let ct = String::from_utf8(w.wrapped.clone()).map_err(kms_err)?;
        let d = self.call("decrypt", serde_json::json!({ "ciphertext": ct })).await?;
        let p = Zeroizing::new(Self::field(&d, "plaintext")?);
        Ok(Zeroizing::new(B64.decode(p.as_bytes()).map_err(kms_err)?))
    }

    async fn rewrap(&self, w: &Wrapped) -> Result<Wrapped, CryptError> {
        let ct = String::from_utf8(w.wrapped.clone()).map_err(kms_err)?;
        let d = self.call("rewrap", serde_json::json!({ "ciphertext": ct })).await?;
        Ok(Wrapped { provider: "vault".into(), kek: self.kek_name(), wrapped: Self::field(&d, "ciphertext")?.into_bytes() })
    }
}

// -------------------------------------------------------------------- kms

pub enum Provider {
    File(FileKms),
    Vault(VaultKms),
}

impl Provider {
    fn kind(&self) -> &'static str {
        match self {
            Provider::File(_) => "file",
            Provider::Vault(_) => "vault",
        }
    }
    fn can_unwrap(&self, w: &Wrapped) -> bool {
        match self {
            Provider::File(f) => w.provider == "file" && f.has(&w.kek),
            Provider::Vault(v) => w.provider == "vault" && w.kek == v.kek_name(),
        }
    }
}

/// The configured key providers.
pub struct Kms {
    providers: Vec<Provider>,
}

impl Kms {
    /// From `$OWFS_KMS` (else `OWFS_KMS=` in `/etc/owfs/owfs.env`). `None`
    /// when no provider is configured.
    pub fn from_env() -> Result<Option<Self>, CryptError> {
        let get = |k: &str| conf_var(k);
        match get("OWFS_KMS").filter(|s| !s.trim().is_empty()) {
            None => Ok(None),
            Some(spec) => Self::parse(&spec, &get).map(Some),
        }
    }

    pub fn parse(spec: &str, get: &dyn Fn(&str) -> Option<String>) -> Result<Self, CryptError> {
        let mut providers = Vec::new();
        for s in spec.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            providers.push(match s.split_once(':') {
                Some(("file", dir)) => Provider::File(FileKms::new(dir)),
                Some(("vault", url)) => Provider::Vault(VaultKms::new(url, get)?),
                _ => return Err(kms_err(format!("OWFS_KMS entry {s:?}: expected file:<dir> or vault:<url>"))),
            });
        }
        if providers.is_empty() {
            return Err(kms_err("OWFS_KMS is empty"));
        }
        Ok(Self { providers })
    }

    pub fn new(providers: Vec<Provider>) -> Self {
        assert!(!providers.is_empty());
        Self { providers }
    }

    /// Wrap a volume key with the first provider.
    pub async fn wrap(&self, ino: u64, key: &[u8]) -> Result<Wrapped, CryptError> {
        match &self.providers[0] {
            Provider::File(f) => f.wrap(ino, key),
            Provider::Vault(v) => v.wrap(key).await,
        }
    }

    pub async fn unwrap(&self, ino: u64, w: &Wrapped) -> Result<Zeroizing<Vec<u8>>, CryptError> {
        let p = self.providers.iter().find(|p| p.can_unwrap(w)).ok_or_else(|| {
            kms_err(format!(
                "no configured key provider holds KEK {}:{} (OWFS_KMS has {})",
                w.provider,
                w.kek,
                self.providers.iter().map(|p| p.kind()).collect::<Vec<_>>().join(", ")
            ))
        })?;
        match p {
            Provider::File(f) => f.unwrap(ino, w),
            Provider::Vault(v) => v.unwrap(w).await,
        }
    }

    /// Re-wrap with the first provider's current KEK (KEK rotation). Vault
    /// to the same Vault key rewraps server-side, without the plaintext key.
    pub async fn rewrap(&self, ino: u64, w: &Wrapped) -> Result<Wrapped, CryptError> {
        if let p @ Provider::Vault(v) = &self.providers[0] {
            if p.can_unwrap(w) {
                return v.rewrap(w).await;
            }
        }
        let k = self.unwrap(ino, w).await?;
        self.wrap(ino, &k).await
    }

    /// Is `w` already wrapped by the current KEK? (File: current id. Vault:
    /// can't tell the key version locally, so rewrap is always worth it.)
    pub fn is_current(&self, w: &Wrapped) -> bool {
        match &self.providers[0] {
            Provider::File(f) => w.provider == "file" && f.current().is_ok_and(|c| c == w.kek),
            Provider::Vault(_) => false,
        }
    }
}

/// A setting from the environment, else `NAME=value` in `$OWFS_CONF`
/// (default `/etc/owfs/owfs.env`).
fn conf_var(name: &str) -> Option<String> {
    if let Ok(v) = std::env::var(name) {
        return Some(v);
    }
    let conf = std::env::var("OWFS_CONF").unwrap_or_else(|_| "/etc/owfs/owfs.env".into());
    let text = std::fs::read_to_string(conf).ok()?;
    text.lines().find_map(|l| {
        let l = l.trim().strip_prefix("export ").unwrap_or(l.trim());
        let (k, v) = l.split_once('=')?;
        (k.trim() == name).then(|| v.trim().trim_matches('"').trim_matches('\'').to_string())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn file_kms_wrap_unwrap_rotate() {
        let d = tempfile::tempdir().unwrap();
        let id1 = FileKms::generate(d.path()).unwrap();
        let kms = Kms::new(vec![Provider::File(FileKms::new(d.path()))]);
        let key = crate::generate_key();
        let w = kms.wrap(42, &key[..]).await.unwrap();
        assert_eq!((w.provider.as_str(), w.kek.as_str()), ("file", id1.as_str()));
        assert!(!w.wrapped.windows(16).any(|x| x == &key[..16]), "no plaintext in the wrapped key");
        assert_eq!(&kms.unwrap(42, &w).await.unwrap()[..], &key[..]);
        assert!(kms.unwrap(43, &w).await.is_err(), "bound to its volume");
        assert!(kms.is_current(&w));
        // Rotate: new KEK becomes current; old keys still unwrap; rewrap moves them.
        std::thread::sleep(std::time::Duration::from_millis(1100)); // distinct id timestamp
        let id2 = FileKms::generate(d.path()).unwrap();
        assert_ne!(id1, id2);
        assert!(!kms.is_current(&w));
        assert_eq!(&kms.unwrap(42, &w).await.unwrap()[..], &key[..]);
        let w2 = kms.rewrap(42, &w).await.unwrap();
        assert_eq!(w2.kek, id2);
        assert_eq!(&kms.unwrap(42, &w2).await.unwrap()[..], &key[..]);
        // JSON form (metadata) round-trips.
        let j = serde_json::to_string(&w2).unwrap();
        assert_eq!(serde_json::from_str::<Wrapped>(&j).unwrap(), w2);
        // Once the old KEK file is gone, the old wrapping is useless.
        std::fs::remove_file(d.path().join(format!("{id1}.key"))).unwrap();
        assert!(kms.unwrap(42, &w).await.is_err());
    }

    #[test]
    fn parse_spec() {
        let none = |_: &str| None;
        assert!(Kms::parse("file:/x,vault:http://127.0.0.1:8200/transit/owfs", &none).is_ok());
        assert!(Kms::parse("vault:http://127.0.0.1:8200/owfs", &none).is_err(), "needs mount and key");
        assert!(Kms::parse("kmip:foo", &none).is_err());
        let v = VaultKms::new("https://v.example:8200/ns1/transit/owfs-kek/", &none).unwrap();
        assert_eq!((v.addr.as_str(), v.mount.as_str(), v.key.as_str()), ("https://v.example:8200", "ns1/transit", "owfs-kek"));
    }
}
