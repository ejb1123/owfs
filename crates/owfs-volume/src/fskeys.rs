//! Filesystem keys (W9, docs/design-tenancy.md): the per-filesystem key
//! between the KMS master key and the volume/file keys.
//!
//! The filesystem key is generated here, wrapped by the KMS (identity
//! `owfs_crypt::kms::fs_key_ino(fs)`), and stored wrapped in
//! `Filesystem.crypt` with a conditional `FsSetKeys`. Volume keys of the
//! filesystem's volumes are wrapped by it (provider `fs`, kek
//! `fs_kek(fs, gen)`), so rotating the master key rewraps only these few
//! filesystem keys.

use owfs_client::meta::MetaClient;
use owfs_client::ClientError;
use owfs_crypt::kms::{fs_kek, fs_key_ino, new_fs_key, Kms, Wrapped};
use owfs_meta::access::{FsInfo, FsKeysReq};
use owfs_meta::tenancy::{FsCrypt, FsKey, FS_CRYPT_FMT};

fn err(e: impl std::fmt::Display) -> ClientError {
    ClientError::Meta(format!("filesystem keys: {e}"))
}

/// Metadata form of a KMS-wrapped key (same JSON: provider, kek, base64).
fn to_fs_key(gen: u8, w: &Wrapped) -> Result<FsKey, ClientError> {
    let v = serde_json::to_value(w).map_err(err)?;
    let wrapped = v["wrapped"].as_str().ok_or_else(|| err("wrapped key isn't base64 text"))?.to_string();
    Ok(FsKey { gen, provider: w.provider.clone(), kek: w.kek.clone(), wrapped, retired: false })
}

fn to_wrapped(k: &FsKey) -> Result<Wrapped, ClientError> {
    serde_json::from_value(serde_json::json!({ "provider": k.provider, "kek": k.kek, "wrapped": k.wrapped })).map_err(err)
}

fn gens(c: &Option<FsCrypt>) -> Vec<u8> {
    c.iter().flat_map(|c| c.keys.iter().map(|k| k.gen)).collect()
}

/// Turn on encryption for filesystem `fs`: a first filesystem key, and
/// every volume/file created from now on encrypted under it. Refused if the
/// filesystem already has keys.
pub async fn enable(meta: &MetaClient, kms: &Kms, fs: u32) -> Result<FsInfo, ClientError> {
    let info = meta.filesystem(fs).await?;
    if info.fs.crypt.is_some() {
        return Err(err(format!("filesystem {} already has keys (use rekey)", info.fs.name)));
    }
    let key = new_fs_key();
    let w = kms.wrap(fs_key_ino(fs), &key).await.map_err(err)?;
    let crypt = FsCrypt { fmt: FS_CRYPT_FMT, keys: vec![to_fs_key(1, &w)?], encrypt_new: true };
    meta.fs_set_keys(fs, &FsKeysReq { expect_gens: vec![], crypt: Some(crypt) }).await
}

/// Master-key rotation: rewrap every generation of the filesystem key with
/// the KMS's current master key. One metadata op; no volume key changes.
pub async fn rewrap(meta: &MetaClient, kms: &Kms, fs: u32) -> Result<FsInfo, ClientError> {
    let info = meta.filesystem(fs).await?;
    let Some(mut c) = info.fs.crypt.clone() else { return Err(err(format!("filesystem {} is not encrypted", info.fs.name))) };
    let expect = gens(&info.fs.crypt);
    for k in &mut c.keys {
        let w = kms.rewrap(fs_key_ino(fs), &to_wrapped(k)?).await.map_err(err)?;
        *k = FsKey { retired: k.retired, ..to_fs_key(k.gen, &w)? };
    }
    meta.fs_set_keys(fs, &FsKeysReq { expect_gens: expect, crypt: Some(c) }).await
}

/// A new filesystem key generation: new volume keys wrap with it; older
/// generations stay for the volumes that use them (retire them once those
/// are rewrapped).
pub async fn new_generation(meta: &MetaClient, kms: &Kms, fs: u32) -> Result<FsInfo, ClientError> {
    let info = meta.filesystem(fs).await?;
    let Some(mut c) = info.fs.crypt.clone() else { return Err(err(format!("filesystem {} is not encrypted", info.fs.name))) };
    let expect = gens(&info.fs.crypt);
    let next = expect.iter().max().copied().unwrap_or(0).checked_add(1).ok_or_else(|| err("255 key generations used"))?;
    let w = kms.wrap(fs_key_ino(fs), &new_fs_key()).await.map_err(err)?;
    c.keys.push(to_fs_key(next, &w)?);
    meta.fs_set_keys(fs, &FsKeysReq { expect_gens: expect, crypt: Some(c) }).await
}

/// Mark generation `gen` retired (no new volume keys wrap with it).
pub async fn retire(meta: &MetaClient, fs: u32, gen: u8) -> Result<FsInfo, ClientError> {
    let info = meta.filesystem(fs).await?;
    let Some(mut c) = info.fs.crypt.clone() else { return Err(err(format!("filesystem {} is not encrypted", info.fs.name))) };
    let expect = gens(&info.fs.crypt);
    let k = c.keys.iter_mut().find(|k| k.gen == gen).ok_or_else(|| err(format!("no key generation {gen}")))?;
    k.retired = true;
    meta.fs_set_keys(fs, &FsKeysReq { expect_gens: expect, crypt: Some(c) }).await
}

/// Unwrap every generation of filesystem `fs`'s key through the KMS into
/// `kms.fs`, so volume keys wrapped by them open without further KMS calls.
/// Returns the kek name of the newest generation still in use (the one new
/// volume keys should wrap with), if any. Each generation goes through the
/// client's own loader (`owfs_client::crypt::load_fs_key`, what volume
/// open uses), so there is one way filesystem keys enter the keyring.
pub async fn load(meta: &MetaClient, kms: &Kms, fs: u32) -> Result<Option<String>, ClientError> {
    let info = meta.filesystem(fs).await?;
    let Some(c) = &info.fs.crypt else { return Ok(None) };
    for k in &c.keys {
        owfs_client::crypt::load_fs_key(kms, meta, fs, k.gen).await?;
    }
    Ok(c.keys.iter().filter(|k| !k.retired).map(|k| k.gen).max().map(|g| fs_kek(fs, g)))
}
