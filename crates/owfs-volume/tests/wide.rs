//! Volumes with an erasure-coding layout of their own (16+2 next to the
//! cluster's 4+2), through the same `Session` NBD and ublk use: write-ahead
//! log, write-back, snapshots, clones. docs/design-wide-stripes.md.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, VolumeOptions, Volumes};
use std::sync::Arc;
use tempfile::TempDir;

async fn cluster(dir: &TempDir, nodes: usize) -> Volumes {
    let mut chunkservers = Vec::new();
    for i in 0..nodes {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 65536).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        chunkservers.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let layout = Layout { data: 4, parity: 2, chunk_size: 16384 };
    let svc = MetaService::format(io, layout, &chunkservers).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, owfs_meta::router(Arc::new(svc))).await.unwrap() });
    Volumes::connect(&url).await.unwrap()
}

fn sample(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| ((i.wrapping_mul(2654435761) >> 13) as u8) ^ seed).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn volumes_with_their_own_layout() {
    let dir = tempfile::tempdir().unwrap();
    let vols = cluster(&dir, 18).await;
    let wide = Layout { data: 16, parity: 2, chunk_size: 16384 };
    for (name, layout) in [("stripes", VolumeLayout::Stripes), ("segments", VolumeLayout::Segments)] {
        let v = vols.create_opts(name, 16 << 20, VolumeOptions { layout, ec: Some(wide), ..Default::default() }).await.unwrap();
        assert_eq!((v.ec.as_deref(), v.chunk_size, v.layout), (Some("16+2"), Some(16384), layout));
        assert_eq!(vols.info(name).await.unwrap().ec.as_deref(), Some("16+2"));

        // Small synced writes (write-ahead log on stripes), a large one, reads.
        let s = Session::open(&vols, name, 64).await.unwrap();
        let mut image = vec![0u8; 16 << 20];
        for i in 0..40u64 {
            let off = i * 397 * 4096 % (15 << 20);
            let d = sample(4096 + (i as usize % 3) * 1000, i as u8);
            s.write(off, &d, i % 4 == 0).await.unwrap();
            image[off as usize..off as usize + d.len()].copy_from_slice(&d);
        }
        let big = sample(3 << 20, 77);
        s.write(5 << 20, &big, false).await.unwrap();
        image[5 << 20..(5 << 20) + big.len()].copy_from_slice(&big);
        s.flush().await.unwrap();
        assert_eq!(s.read(0, 16 << 20).await.unwrap(), image);
        s.close().await;

        // A fresh session (another host) sees the same bytes.
        let r = Session::open(&vols, name, 64).await.unwrap();
        assert_eq!(r.read(0, 16 << 20).await.unwrap(), image);
        r.close().await;

        // Snapshot + linked clone keep the layout.
        vols.snapshot(name, "s1").await.unwrap();
        let clone = format!("{name}-clone");
        let c = vols.clone_volume(name, "s1", &clone).await.unwrap();
        assert_eq!(c.ec.as_deref(), Some("16+2"));
        let cs = Session::open(&vols, &clone, 64).await.unwrap();
        assert_eq!(cs.read(0, 16 << 20).await.unwrap(), image);
        cs.close().await;
        let snap = Session::open(&vols, &format!("{name}@s1"), 64).await.unwrap();
        assert_eq!(snap.read(5 << 20, 4096).await.unwrap(), &image[5 << 20..(5 << 20) + 4096]);
        snap.close().await;
    }
    // Default volumes are unchanged.
    let d = vols.create("plain", 1 << 20).await.unwrap();
    assert_eq!(d.ec.as_deref(), Some("4+2"));
    // A layout the cluster can't place is refused, and nothing is left behind.
    let e = vols.create_opts("toowide", 1 << 20, VolumeOptions { layout: VolumeLayout::Stripes, ec: Some(Layout { data: 16, parity: 4, chunk_size: 0 }), ..Default::default() }).await;
    assert!(e.is_err());
    assert!(vols.info("toowide").await.is_err());
}
