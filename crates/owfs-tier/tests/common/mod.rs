//! Test harness: an in-process cluster (metadata service + v3 chunk
//! servers on temp files) and an in-process S3 server.
#![allow(dead_code)]

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::seglog::SegVolume;
use owfs_client::Client;
use owfs_meta::fs::{Layout, TierPolicy, TierTarget, ROOT};
use owfs_meta::{MetaService, SetAttrReq};
use owfs_s3::testserver::TestServer;
use owfs_s3::{Config, Credentials, S3};
use owfs_tier::mover::{Mover, MoverConfig};
use std::sync::Arc;
use std::time::Duration;

/// Small shards (16 KiB) so tests make many segments, epochs and stripes.
pub const CS: usize = 16 * 1024;
pub const STRIPE: usize = 4 * CS;
pub const AK: &str = "tier-test";
pub const SK: &str = "tier-secret";

pub struct Cluster {
    _dir: tempfile::TempDir,
    pub meta_url: String,
    pub s3srv: TestServer,
    /// One data client for everything (clones share connection pools).
    data: tokio::sync::OnceCell<Client>,
}

impl Cluster {
    pub async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut urls = Vec::new();
        for i in 0..6 {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, 64 * 1024).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", l.local_addr().unwrap()));
            tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
        }
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 32 << 20).unwrap(), IoOptions::default()).unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_url = format!("http://{}", l.local_addr().unwrap());
        let router = owfs_meta::router(Arc::new(svc));
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        let s3srv = TestServer::start(Some((AK, SK)), &["bkt"]).await.unwrap();
        let c = Self { _dir: dir, meta_url, s3srv, data: Default::default() };
        let t = TierTarget { endpoint: c.s3srv.endpoint(), bucket: "bkt".into(), region: String::new(), prefix: "c1/".into(), virtual_host: false };
        c.meta().tier_target_set("s3", Some(t)).await.unwrap();
        c
    }

    pub fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    pub fn s3(&self) -> S3 {
        S3::new(Config::new(&self.s3srv.endpoint(), "bkt"), Credentials::new(AK, SK)).unwrap()
    }

    pub async fn data(&self) -> Client {
        self.data.get_or_init(|| self.new_data()).await.clone()
    }

    async fn new_data(&self) -> Client {
        let meta = self.meta();
        let d = data_client(&meta.config().await.unwrap()).unwrap();
        let t = Arc::new(owfs_client::tier::TierReader::new(meta));
        t.add_target("s3", self.s3());
        d.set_tier(t);
        d
    }

    pub async fn mover(&self, cfg: MoverConfig) -> Mover {
        let mut m = Mover::new(self.meta(), self.data().await, cfg);
        m.add_target("s3", self.s3());
        m
    }

    pub async fn seg_volume(&self, name: &str, size: u64) -> u64 {
        let meta = self.meta();
        let ino = meta.create(ROOT, name, 0o600).await.unwrap().inode.unwrap().ino;
        meta.seg_init(ino).await.unwrap();
        meta.setattr(SetAttrReq { ino, size: Some(size), ..Default::default() }).await.unwrap();
        ino
    }

    pub async fn open_seg(&self, ino: u64, writer: bool) -> SegVolume {
        let mut v = SegVolume::open(self.meta(), self.data().await, ino).await.unwrap();
        if writer {
            v.reload(true).await.unwrap();
        }
        v
    }

    pub async fn stripes(&self, ino: u64) -> StripeCache {
        StripeCache::open(self.meta(), self.data().await, ino, true, 16).await.unwrap()
    }

    pub async fn policy(&self, ino: u64, copy: u64, release: u64) {
        self.meta().tier_policy_set(ino, Some(TierPolicy { target: "s3".into(), copy_after_secs: copy, release_after_secs: release })).await.unwrap();
    }

    pub fn objects(&self, prefix: &str) -> Vec<String> {
        self.s3srv.keys("bkt").into_iter().filter(|k| k.starts_with(prefix)).collect()
    }
}

pub fn pattern(n: usize, seed: u64) -> Vec<u8> {
    (0..n as u64).map(|i| (i.wrapping_mul(2654435761).wrapping_add(seed * 977) >> 7) as u8).collect()
}

pub fn fast() -> MoverConfig {
    MoverConfig { release_grace: Duration::ZERO, gc_grace: Duration::ZERO, heat: false, part_size: 5 << 20, ..Default::default() }
}

