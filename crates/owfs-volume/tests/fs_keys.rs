//! Filesystem keys (W9): a filesystem key wrapped by the KMS master key,
//! volume keys wrapped by it; master-key rotation rewraps only the
//! filesystem key, volume keys keep working (docs/design-tenancy.md).

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_client::meta::MetaClient;
use owfs_crypt::kms::{FileKms, Kms};
use owfs_meta::access::FsCreateReq;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::fskeys;
use std::sync::Arc;

async fn meta(dir: &tempfile::TempDir) -> MetaClient {
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &[]).await.unwrap();
    svc.raise_level(None).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    MetaClient::new(&url).unwrap()
}

fn file_kms(dir: &std::path::Path) -> Kms {
    Kms::parse(&format!("file:{}", dir.display()), &|_| None).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn filesystem_keys_rotate_without_touching_volume_keys() {
    let dir = tempfile::tempdir().unwrap();
    let kek_dir = dir.path().join("kek");
    let first = FileKms::generate(&kek_dir).unwrap();
    let m = meta(&dir).await;
    let fs = m.fs_create(&FsCreateReq { name: "enc".into(), ..Default::default() }).await.unwrap().fs.id;

    // Encrypt the filesystem: generation 1 wrapped by the current master key.
    let kms = file_kms(&kek_dir);
    let f = fskeys::enable(&m, &kms, fs).await.unwrap();
    let c = f.fs.crypt.clone().unwrap();
    assert!(c.encrypt_new);
    assert_eq!((c.keys.len(), c.keys[0].provider.as_str(), c.keys[0].kek.as_str()), (1, "file", first.as_str()));
    assert!(fskeys::enable(&m, &kms, fs).await.is_err(), "already encrypted");

    // A volume key wrapped by the filesystem key (provider "fs").
    let newest = fskeys::load(&m, &kms, fs).await.unwrap().expect("a usable generation");
    assert_eq!(newest, owfs_crypt::kms::fs_kek(fs, 1));
    let ino = (fs as u64) << 40 | 42;
    let dek = [7u8; 64];
    let vol_key = kms.fs.wrap(ino, &newest, &dek).unwrap();
    assert_eq!(vol_key.provider, "fs");
    assert!(kms.fs.wrap(ino + 1, &newest, &dek).is_ok());
    assert!(kms.unwrap(ino + 1, &vol_key).await.is_err(), "bound to its inode");

    // Rotate the master key: a new KEK file, rewrap, delete the old KEK.
    let second = FileKms::generate(&kek_dir).unwrap();
    let f = fskeys::rewrap(&m, &file_kms(&kek_dir), fs).await.unwrap();
    assert_eq!(f.fs.crypt.as_ref().unwrap().keys[0].kek, second);
    std::fs::remove_file(kek_dir.join(format!("{first}.key"))).unwrap();
    // A fresh client (empty keyring) still opens the old volume key: the
    // filesystem key didn't change, only its wrapping.
    let fresh = file_kms(&kek_dir);
    fskeys::load(&m, &fresh, fs).await.unwrap();
    assert_eq!(&fresh.unwrap(ino, &vol_key).await.unwrap()[..], &dek[..]);

    // A new generation for new volumes; old one retired once unused.
    let f = fskeys::new_generation(&m, &fresh, fs).await.unwrap();
    assert_eq!(f.fs.crypt.as_ref().unwrap().keys.iter().map(|k| k.gen).collect::<Vec<_>>(), [1, 2]);
    fskeys::retire(&m, fs, 1).await.unwrap();
    let again = file_kms(&kek_dir);
    assert_eq!(fskeys::load(&m, &again, fs).await.unwrap(), Some(owfs_crypt::kms::fs_kek(fs, 2)));
    assert_eq!(&again.unwrap(ino, &vol_key).await.unwrap()[..], &dek[..], "retired generations still unwrap");
    assert!(fskeys::retire(&m, fs, 2).await.is_err(), "the last generation in use can't be retired");

    // Without the master key the filesystem key can't be loaded.
    std::fs::remove_file(kek_dir.join(format!("{second}.key"))).unwrap();
    assert!(fskeys::load(&m, &file_kms(&kek_dir), fs).await.is_err());

    // Deleting the filesystem drops its keys.
    m.fs_delete(fs).await.unwrap();
    assert!(m.filesystem(fs).await.is_err());
}
