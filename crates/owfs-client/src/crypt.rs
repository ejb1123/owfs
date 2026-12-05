//! Encrypted volumes on the client side: turn the wrapped keys in metadata
//! (`Inode.crypt`) into a [`VolumeCipher`] with the key providers this host
//! is configured with (`OWFS_KMS`), and create keys for new volumes.
//! See docs/design-security.md.

use crate::ClientError;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use owfs_crypt::kms::{Kms, Wrapped};
use owfs_crypt::VolumeCipher;
use crate::meta::MetaClient;
use owfs_meta::fs::{VolCrypt, VolKey};
use owfs_meta::tenancy::FsCrypt;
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

/// Provider of derived keys (`LEVEL_FILE_CRYPT`): POSIX files and file
/// logs of an encrypted filesystem. No wrapped key is stored; the key is
/// `kms::file_key(fs_key, ino)` with the filesystem key named by `kek`
/// (`<fs>/<gen>`), so it can be set at create, before the inode number
/// is known, and is still bound to the inode.
pub const DERIVED: &str = "fs-derived";
/// `VolKey.wrapped` of a derived key (metadata wants it non-empty).
const DERIVED_MARK: &str = "ZGVyaXZlZA=="; // base64("derived")

/// Unwrap (or derive) every key generation of volume `ino` with `kms`.
pub async fn cipher_with(kms: &Kms, ino: u64, c: &VolCrypt) -> Result<Arc<VolumeCipher>, ClientError> {
    if c.fmt != FORMAT || c.cipher != owfs_crypt::CIPHER {
        return Err(err(format!("volume {ino} uses encryption format {} ({}); this client knows {FORMAT}: upgrade owfs", c.fmt, c.cipher)));
    }
    let mut keys = Vec::with_capacity(c.keys.len());
    for k in &c.keys {
        let key = if k.provider == DERIVED { kms.fs.derive(ino, &k.kek).map_err(err)? } else { kms.unwrap(ino, &wrapped(k)?).await.map_err(err)? };
        keys.push((k.gen, key));
    }
    VolumeCipher::new(c.fmt, keys).map_err(err)
}

/// `cipher_with` the process's providers, first loading any filesystem
/// keys (W9) the volume's keys are wrapped with.
pub async fn cipher(meta: &MetaClient, ino: u64, c: &VolCrypt) -> Result<Arc<VolumeCipher>, ClientError> {
    let kms = kms()?;
    load_fs_keys(kms, meta, c).await?;
    cipher_with(kms, ino, c).await
}

// ------------------------------------------------ backup chunks

/// Backup chunks of an encrypted volume (`owfs-tier` backup push/restore,
/// [`crate::tier::RemoteImage`]): named by a keyed content id instead of
/// the SHA-256 of the plaintext (equal chunks of one volume still dedup,
/// but the name can't confirm a guess of the data), stored AES-256-GCM
/// sealed with the volume key's current generation. Ids are
/// `x<gen, 2 hex>-<HMAC-SHA256 hex>`; plaintext backups use bare SHA-256
/// hex, so the two never collide.
#[derive(Clone)]
pub struct BackupSeal(pub Arc<VolumeCipher>);

impl BackupSeal {
    fn aad(id: &str) -> Vec<u8> {
        [b"owfs-backup-chunk-v1:".as_slice(), id.as_bytes()].concat()
    }

    /// Whether `id` names a sealed chunk.
    pub fn is_sealed_id(id: &str) -> bool {
        id.starts_with('x')
    }

    fn id_with(&self, gen: u8, plain: &[u8]) -> Result<String, ClientError> {
        Ok(format!("x{gen:02x}-{}", owfs_s3::sigv4::hex(&self.0.content_id(gen, plain).map_err(err)?)))
    }

    /// The id of chunk `plain` (current generation).
    pub fn id(&self, plain: &[u8]) -> String {
        self.id_with(self.0.current(), plain).expect("the current generation is loaded")
    }

    /// The stored form of chunk `plain` named `id`.
    pub fn seal(&self, id: &str, plain: &[u8]) -> Vec<u8> {
        self.0.seal(&Self::aad(id), plain)
    }

    /// Chunk `id` from its stored form: authenticated, and checked to be
    /// the content `id` names (so a valid chunk stored under another id
    /// is refused too).
    pub fn open(&self, id: &str, body: &[u8]) -> Result<Vec<u8>, ClientError> {
        let gen = id.get(1..3).and_then(|g| u8::from_str_radix(g, 16).ok()).filter(|_| Self::is_sealed_id(id));
        let gen = gen.ok_or_else(|| err(format!("backup chunk {id}: not a sealed chunk id")))?;
        let plain = self.0.open(&Self::aad(id), body).map_err(|e| err(format!("backup chunk {id}: {e}")))?;
        if self.id_with(gen, &plain)? != id {
            return Err(err(format!("backup chunk {id}: content doesn't match its id")));
        }
        Ok(plain)
    }
}

// ------------------------------------------------ filesystem keys (W9)

/// `"<fs>/<gen>"` -> (fs, gen).
fn parse_fs_kek(kek: &str) -> Result<(u32, u8), ClientError> {
    let (f, g) = kek.split_once('/').ok_or_else(|| err(format!("bad filesystem key name {kek:?}")))?;
    Ok((f.parse().map_err(err)?, g.parse().map_err(err)?))
}

/// Unwrap generation `gen` of filesystem `fs`'s key through the KMS (once
/// per client) and keep it in `kms.fs`. Returns its kek name.
pub async fn load_fs_key(kms: &Kms, meta: &MetaClient, fs: u32, gen: u8) -> Result<String, ClientError> {
    let kek = owfs_crypt::kms::fs_kek(fs, gen);
    if kms.fs.has(&kek) {
        return Ok(kek);
    }
    let info = meta.filesystem(fs).await?;
    let fc = info.fs.crypt.ok_or_else(|| err(format!("filesystem {fs} has no keys")))?;
    let k = fc.keys.iter().find(|k| k.gen == gen).ok_or_else(|| err(format!("filesystem {fs} has no key generation {gen}")))?;
    let w = Wrapped { provider: k.provider.clone(), kek: k.kek.clone(), wrapped: B64.decode(&k.wrapped).map_err(err)? };
    let key = kms.unwrap(owfs_crypt::kms::fs_key_ino(fs), &w).await.map_err(err)?;
    kms.fs.insert(&kek, &key).map_err(err)?;
    Ok(kek)
}

async fn load_fs_keys(kms: &Kms, meta: &MetaClient, c: &VolCrypt) -> Result<(), ClientError> {
    for k in c.keys.iter().filter(|k| (k.provider == "fs" || k.provider == DERIVED) && !kms.fs.has(&k.kek)) {
        let (fs, gen) = parse_fs_kek(&k.kek)?;
        load_fs_key(kms, meta, fs, gen).await?;
    }
    Ok(())
}

/// The newest usable generation of a filesystem's keys, loaded.
async fn current_fs_kek(kms: &Kms, meta: &MetaClient, fs: u32, fc: &FsCrypt) -> Result<String, ClientError> {
    let gen = fc.keys.iter().filter(|k| !k.retired).map(|k| k.gen).max().ok_or_else(|| err(format!("filesystem {fs} has no live key")))?;
    load_fs_key(kms, meta, fs, gen).await
}

/// Key material for a new volume in filesystem `fs` (which has keys): a
/// fresh volume key wrapped by the filesystem key, so opening the volume
/// needs no KMS call beyond the filesystem key's.
pub async fn new_crypt_in_fs(kms: &Kms, meta: &MetaClient, fs: u32, fc: &FsCrypt, ino: u64) -> Result<VolCrypt, ClientError> {
    let kek = current_fs_kek(kms, meta, fs, fc).await?;
    let key = owfs_crypt::generate_key();
    let w = kms.fs.wrap(ino, &kek, &key[..]).map_err(err)?;
    Ok(VolCrypt { fmt: FORMAT, cipher: owfs_crypt::CIPHER.into(), keys: vec![vol_key(1, w)] })
}

/// Keys for a new POSIX file or file log in filesystem `fs` (which encrypts
/// new files): one derived generation under the filesystem's newest key.
/// The same for every inode (the inode number goes into the derivation),
/// so callers may reuse it for many creates.
pub async fn derived_crypt(meta: &MetaClient, fs: u32, fc: &FsCrypt) -> Result<VolCrypt, ClientError> {
    let kek = current_fs_kek(kms()?, meta, fs, fc).await?;
    Ok(VolCrypt { fmt: FORMAT, cipher: owfs_crypt::CIPHER.into(), keys: vec![VolKey { gen: 1, provider: DERIVED.into(), kek, wrapped: DERIVED_MARK.into() }] })
}

/// `c` (derived keys) plus a generation under the filesystem's newest key
/// (after the filesystem key was rotated). New data uses it; data under
/// older generations stays readable until rewritten (the file-log cleaner
/// rewrites it). Unchanged if the newest generation already uses that key.
pub async fn derived_rotate(meta: &MetaClient, fs: u32, c: &VolCrypt) -> Result<VolCrypt, ClientError> {
    let fc = meta.filesystem(fs).await?.fs.crypt.ok_or_else(|| err(format!("filesystem {fs} has no keys")))?;
    let kek = current_fs_kek(kms()?, meta, fs, &fc).await?;
    if c.keys.last().is_some_and(|k| k.kek == kek) {
        return Ok(c.clone());
    }
    let next = c.keys.iter().map(|k| k.gen).max().unwrap_or(0).checked_add(1).ok_or_else(|| err("255 key generations used"))?;
    let mut out = c.clone();
    out.keys.push(VolKey { gen: next, provider: DERIVED.into(), kek, wrapped: DERIVED_MARK.into() });
    Ok(out)
}

/// The filesystem a volume's keys are wrapped under, if any.
fn fs_of_crypt(c: &VolCrypt) -> Option<u32> {
    c.keys.iter().rev().find(|k| k.provider == "fs").and_then(|k| parse_fs_kek(&k.kek).ok()).map(|(f, _)| f)
}

/// Rotation for a volume, filesystem-aware: a new generation is wrapped by
/// the same filesystem's newest key (else the master key); `kek_only`
/// re-wraps every generation: fs-wrapped ones onto the filesystem's newest
/// key (so old filesystem generations can be retired), master-wrapped ones
/// with the KMS's current master key.
pub async fn rotate(meta: &MetaClient, ino: u64, c: &VolCrypt, kek_only: bool) -> Result<VolCrypt, ClientError> {
    if c.keys.iter().any(|k| k.provider == DERIVED) {
        // Nothing wrapped to rewrap: a derived key changes with its
        // filesystem key (`derived_rotate`).
        return Err(err(format!("inode {ino} has derived keys (a POSIX file or file log): rotate its filesystem's key instead")));
    }
    let kms = kms()?;
    load_fs_keys(kms, meta, c).await?;
    let fs = match fs_of_crypt(c) {
        Some(fs) => {
            let fc = meta.filesystem(fs).await?.fs.crypt.ok_or_else(|| err(format!("filesystem {fs} lost its keys")))?;
            Some((fs, current_fs_kek(kms, meta, fs, &fc).await?))
        }
        None => None,
    };
    if !kek_only {
        let Some((_, kek)) = fs else { return add_generation_with(kms, ino, c).await };
        let next = c.keys.iter().map(|k| k.gen).max().unwrap_or(0).checked_add(1).ok_or_else(|| err("255 key generations used"))?;
        let key = owfs_crypt::generate_key();
        let mut out = c.clone();
        out.keys.push(vol_key(next, kms.fs.wrap(ino, &kek, &key[..]).map_err(err)?));
        return Ok(out);
    }
    let mut out = c.clone();
    for k in out.keys.iter_mut() {
        let w = wrapped(k)?;
        let new = match (&fs, w.provider.as_str()) {
            (Some((_, kek)), "fs") => {
                let dek = kms.unwrap(ino, &w).await.map_err(err)?;
                kms.fs.wrap(ino, kek, &dek).map_err(err)?
            }
            _ => kms.rewrap(ino, &w).await.map_err(err)?,
        };
        *k = vol_key(k.gen, new);
    }
    Ok(out)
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
