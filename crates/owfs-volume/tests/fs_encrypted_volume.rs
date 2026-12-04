//! W9 end to end: a volume in an encrypted filesystem (`owfsctl fs create
//! --encrypt`, i.e. `fskeys::enable`) stays readable after a master-key
//! rotation (`owfsctl fs rekey --kek`, i.e. `fskeys::rewrap`) with the old
//! master key deleted, by a fresh client that only has the new one.
//!
//! The client side keeps unwrapped filesystem keys in a process-wide
//! keyring, so "fresh client" has to be a fresh process: the reads run in
//! a child (this test binary again, test `child_reads_volume`) against the
//! parent's in-process cluster.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_crypt::kms::{fs_kek, FileKms, Kms};
use owfs_meta::access::FsCreateReq;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::fskeys;
use owfs_volume::session::Session;
use owfs_volume::volume::Volumes;
use std::path::Path;
use std::sync::Arc;

const VOLUME: &str = "enc/v1";
const OFFSET: u64 = 4096;
const LEN: usize = 1 << 20;
/// Set in the child: the parent's metadata URL. Absent: the child test is a no-op.
const URL_ENV: &str = "OWFS_E2E_META_URL";
/// Set in the child: "ok" (must read the data back) or "fail" (must not).
const EXPECT_ENV: &str = "OWFS_E2E_EXPECT";

fn data() -> Vec<u8> {
    (0..LEN).map(|i| (i % 251) as u8).collect()
}

fn file_kms(dir: &Path) -> Kms {
    Kms::parse(&format!("file:{}", dir.display()), &|_| None).unwrap()
}

async fn cluster(dir: &Path) -> (Volumes, String) {
    let mut chunkservers = Vec::new();
    for i in 0..6 {
        let store = ChunkStore::create_image(dir.join(format!("cs{i}.img")), 32 << 20, 65536).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        chunkservers.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &chunkservers).await.unwrap();
    svc.raise_level(None).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, owfs_meta::router(Arc::new(svc))).await.unwrap() });
    (Volumes::connect(&url).await.unwrap(), url)
}

/// Run `child_reads_volume` in a new process with `kek_dir` as its only
/// key provider; true if it passed.
async fn child(url: &str, kek_dir: &Path, expect: &str) -> bool {
    let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
    cmd.args(["child_reads_volume", "--exact", "--nocapture", "--test-threads=1"])
        .env(URL_ENV, url)
        .env(EXPECT_ENV, expect)
        .env("OWFS_KMS", format!("file:{}", kek_dir.display()));
    tokio::task::spawn_blocking(move || cmd.status().unwrap().success()).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_volume_survives_master_key_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let kek_dir = dir.path().join("kek");
    let first = FileKms::generate(&kek_dir).unwrap();
    // This process's own client side reads OWFS_KMS once, on first use.
    std::env::set_var("OWFS_KMS", format!("file:{}", kek_dir.display()));
    let (vols, url) = cluster(dir.path()).await;
    let meta = vols.meta();

    // owfsctl fs create enc --encrypt
    let fs = meta.fs_create(&FsCreateReq { name: "enc".into(), ..Default::default() }).await.unwrap().fs.id;
    fskeys::enable(meta, &file_kms(&kek_dir), fs).await.unwrap();

    // A volume created in it is encrypted (encrypt_new), its key wrapped by
    // the filesystem key, not by the master key.
    vols.create(VOLUME, 4 << 20).await.unwrap();
    let before = vols.get(VOLUME).await.unwrap().crypt.expect("encrypted volume");
    assert!(before.keys.iter().all(|k| k.provider == "fs" && k.kek == fs_kek(fs, 1)), "{before:?}");

    let s = Session::open(&vols, VOLUME, 64).await.unwrap();
    s.write(OFFSET, &data(), true).await.unwrap();
    s.flush().await.unwrap();
    s.close().await;
    assert!(child(&url, &kek_dir, "ok").await, "a fresh client reads it before rotation");

    // owfsctl fs rekey enc --kek: new master key, filesystem key rewrapped,
    // old master key deleted.
    let second = FileKms::generate(&kek_dir).unwrap();
    let f = fskeys::rewrap(meta, &file_kms(&kek_dir), fs).await.unwrap();
    assert!(f.fs.crypt.unwrap().keys.iter().all(|k| k.kek == second));
    std::fs::remove_file(kek_dir.join(format!("{first}.key"))).unwrap();

    // The volume's own key material didn't change: one metadata op rotated it.
    assert_eq!(vols.get(VOLUME).await.unwrap().crypt.unwrap(), before);
    assert!(child(&url, &kek_dir, "ok").await, "a fresh client with only the new master key reads it");

    // Without any master key a fresh client can't: the child above really
    // unwrapped the filesystem key through the KMS.
    std::fs::remove_file(kek_dir.join(format!("{second}.key"))).unwrap();
    assert!(child(&url, &kek_dir, "fail").await, "no master key, no data");
}

/// The fresh client of the test above; does nothing in a normal run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_reads_volume() {
    let Ok(url) = std::env::var(URL_ENV) else { return };
    let must_read = std::env::var(EXPECT_ENV).as_deref() == Ok("ok");
    let vols = Volumes::connect(&url).await.unwrap();
    let read = async {
        let s = Session::open(&vols, VOLUME, 64).await.map_err(|e| e.to_string())?;
        let got = s.read(OFFSET, LEN as u64).await.map_err(|e| e.to_string());
        s.close().await;
        got
    };
    match read.await {
        Ok(got) => {
            assert!(must_read, "read the volume without a master key");
            assert!(got == data(), "wrong data");
        }
        Err(e) => assert!(!must_read, "can't read the volume: {e}"),
    }
}
