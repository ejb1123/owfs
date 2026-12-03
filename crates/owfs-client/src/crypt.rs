//! Encrypted volumes on the client side: turn the wrapped keys in metadata
//! (`Inode.crypt`) into a [`VolumeCipher`] with the key providers this host
//! is configured with (`OWFS_KMS`), and create keys for new volumes.
//! See docs/design-security.md.

use crate::ClientError;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use owfs_crypt::kms::{Kms, Wrapped};
use owfs_crypt::VolumeCipher;
use owfs_meta::fs::{VolCrypt, VolKey};
use std::sync::{Arc, OnceLock};

pub use owfs_crypt::{Family, FORMAT};

fn err(e: impl std::fmt::Display) -> ClientError {
    ClientError::Crypt(e.to_string())
}

/// The process's key providers (from `OWFS_KMS`), loaded once.
pub fn kms() -> Result<&'static Kms, ClientError> {
    static KMS: OnceLock<Result<Option<Kms>, String>> = OnceLock::new();
    match KMS.get_or_init(|| Kms::from_env().map_err(|e| e.to_string())) {
        Ok(Some(k)) => Ok(k),
        Ok(None) => Err(err("this volume is encrypted and no key provider is configured: set OWFS_KMS (see docs/design-security.md)")),
        Err(e) => Err(err(e)),
    }
}

fn wrapped(k: &VolKey) -> Result<Wrapped, ClientError> {
    Ok(Wrapped { provider: k.provider.clone(), kek: k.kek.clone(), wrapped: B64.decode(&k.wrapped).map_err(err)? })
}

fn vol_key(gen: u8, w: Wrapped) -> VolKey {
    VolKey { gen, provider: w.provider, kek: w.kek, wrapped: B64.encode(&w.wrapped) }
}

/// Unwrap every key generation of volume `ino` with `kms`.
pub async fn cipher_with(kms: &Kms, ino: u64, c: &VolCrypt) -> Result<Arc<VolumeCipher>, ClientError> {
    if c.fmt != FORMAT || c.cipher != owfs_crypt::CIPHER {
        return Err(err(format!("volume {ino} uses encryption format {} ({}); this client knows {FORMAT}: upgrade owfs", c.fmt, c.cipher)));
    }
    let mut keys = Vec::with_capacity(c.keys.len());
    for k in &c.keys {
        keys.push((k.gen, kms.unwrap(ino, &wrapped(k)?).await.map_err(err)?));
    }
    VolumeCipher::new(c.fmt, keys).map_err(err)
}

/// `cipher_with` the process's providers.
pub async fn cipher(ino: u64, c: &VolCrypt) -> Result<Arc<VolumeCipher>, ClientError> {
    cipher_with(kms()?, ino, c).await
}

/// Key material for a new encrypted volume: one fresh key (generation 1),
/// wrapped.
pub async fn new_crypt_with(kms: &Kms, ino: u64) -> Result<VolCrypt, ClientError> {
    let key = owfs_crypt::generate_key();
    let w = kms.wrap(ino, &key[..]).await.map_err(err)?;
    Ok(VolCrypt { fmt: FORMAT, cipher: owfs_crypt::CIPHER.into(), keys: vec![vol_key(1, w)] })
}

/// `c` plus a fresh generation (volume key rotation). New data uses it;
/// old data stays readable with the older generations until rewritten.
pub async fn add_generation_with(kms: &Kms, ino: u64, c: &VolCrypt) -> Result<VolCrypt, ClientError> {
    let next = c.keys.iter().map(|k| k.gen).max().unwrap_or(0).checked_add(1).ok_or_else(|| err("255 key generations used"))?;
    let key = owfs_crypt::generate_key();
    let w = kms.wrap(ino, &key[..]).await.map_err(err)?;
    let mut c = c.clone();
    c.keys.push(vol_key(next, w));
    Ok(c)
}

/// `c` with every generation re-wrapped by the current KEK (KEK rotation;
/// the volume keys, hence the data, don't change).
pub async fn rewrap_with(kms: &Kms, ino: u64, c: &VolCrypt) -> Result<VolCrypt, ClientError> {
    let mut out = c.clone();
    for k in out.keys.iter_mut() {
        let w = kms.rewrap(ino, &wrapped(k)?).await.map_err(err)?;
        *k = vol_key(k.gen, w);
    }
    Ok(out)
}

/// Create a file master key in `dir` and make it current (`owfsctl kms new-key`).
pub fn new_file_kek(dir: &std::path::Path) -> Result<String, ClientError> {
    owfs_crypt::kms::FileKms::generate(dir).map_err(err)
}
