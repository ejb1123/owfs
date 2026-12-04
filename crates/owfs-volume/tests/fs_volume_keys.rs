//! Filesystem keys (W9): volumes in a filesystem with keys get volume keys
//! wrapped by the filesystem key; `encrypt_new` encrypts every new volume;
//! a client unwraps the filesystem key once through the KMS. The filesystem
//! keys are set up through the metadata API here, as `owfsctl fs create
//! --encrypt` (tenancy) does.

use base64::Engine;
use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_crypt::kms::{fs_kek, fs_key_ino, new_fs_key, FileKms, Kms, Provider};
use owfs_meta::fs::Layout;
use owfs_meta::tenancy::{FsCrypt, FsKey, FS_CRYPT_FMT};
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::Volumes;
use std::sync::{Arc, OnceLock};
use tempfile::TempDir;

fn kms_dir() -> &'static std::path::Path {
    static D: OnceLock<TempDir> = OnceLock::new();
    D.get_or_init(|| {
        let d = tempfile::tempdir().unwrap();
        FileKms::generate(d.path()).unwrap();
        std::env::set_var("OWFS_KMS", format!("file:{}", d.path().display()));
        d
    })
    .path()
}

async fn cluster(dir: &TempDir) -> Volumes {
    kms_dir();
    let mut chunkservers = Vec::new();
    for i in 0..6 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 65536).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        chunkservers.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &chunkservers).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, owfs_meta::router(Arc::new(svc))).await.unwrap() });
    Volumes::connect(&url).await.unwrap()
}

/// A filesystem key generation, wrapped by the master key.
async fn fs_key(kms: &Kms, fs: u32, gen: u8) -> FsKey {
    let key = new_fs_key();
    let w = kms.wrap(fs_key_ino(fs), &key).await.unwrap();
    FsKey { gen, provider: w.provider, kek: w.kek, wrapped: base64::engine::general_purpose::STANDARD.encode(&w.wrapped), retired: false }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn volumes_in_an_encrypted_filesystem() {
    let dir = tempfile::tempdir().unwrap();
    let vols = cluster(&dir).await;
    let meta = vols.meta();
    let master = Kms::new(vec![Provider::File(FileKms::new(kms_dir()))]);

    let fs = meta.fs_create(&serde_json::from_value(serde_json::json!({"name": "enc"})).unwrap()).await.unwrap().fs.id;
    let crypt = FsCrypt { fmt: FS_CRYPT_FMT, keys: vec![fs_key(&master, fs, 1).await], encrypt_new: true };
    meta.fs_set_keys(fs, &serde_json::from_value(serde_json::json!({"expect_gens": [], "crypt": crypt})).unwrap()).await.unwrap();

    // No --encrypt needed: encrypt_new. The volume key is wrapped by the fs key.
    let v = vols.create("enc/v1", 4 << 20).await.unwrap();
    assert_eq!(v.key_gens, vec![1]);
    let i = vols.get("enc/v1").await.unwrap();
    let k = &i.crypt.as_ref().unwrap().keys[0];
    assert_eq!((k.provider.as_str(), k.kek.clone()), ("fs", fs_kek(fs, 1)));
    // A plain filesystem's volumes stay plain.
    assert!(vols.create("plain", 1 << 20).await.unwrap().key_gens.is_empty());

    // Data round trip through a session.
    let data: Vec<u8> = (0..1 << 20).map(|i| (i % 251) as u8).collect();
    let s = Session::open(&vols, "enc/v1", 64).await.unwrap();
    s.write(4096, &data, true).await.unwrap();
    s.flush().await.unwrap();
    assert_eq!(s.read(4096, data.len() as u64).await.unwrap(), data);
    s.close().await;

    // A fresh client (empty keyring) gets the fs key from metadata once.
    let fresh = Kms::new(vec![Provider::File(FileKms::new(kms_dir()))]);
    let c = i.crypt.clone().unwrap();
    assert!(owfs_client::crypt::cipher_with(&fresh, i.ino, &c).await.is_err(), "fs key not loaded yet");
    owfs_client::crypt::load_fs_key(&fresh, meta, fs, 1).await.unwrap();
    owfs_client::crypt::cipher_with(&fresh, i.ino, &c).await.unwrap();

    // New volume key generation: wrapped by the same filesystem.
    let v = vols.rekey("enc/v1", false).await.unwrap();
    assert_eq!(v.key_gens, vec![1, 2]);
    // Filesystem key rotation, then --kek moves every volume key onto it.
    let mut crypt2 = crypt.clone();
    crypt2.keys.push(fs_key(&master, fs, 2).await);
    meta.fs_set_keys(fs, &serde_json::from_value(serde_json::json!({"expect_gens": [1], "crypt": crypt2})).unwrap()).await.unwrap();
    vols.rekey("enc/v1", true).await.unwrap();
    let i = vols.get("enc/v1").await.unwrap();
    assert!(i.crypt.unwrap().keys.iter().all(|k| k.kek == fs_kek(fs, 2)), "all on fs key gen 2");

    // Still readable after both rotations (a new session reloads the keys).
    let s = Session::open(&vols, "enc/v1", 64).await.unwrap();
    assert_eq!(s.read(4096, data.len() as u64).await.unwrap(), data);
    s.close().await;
}
