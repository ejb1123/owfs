//! Stripe volumes: snapshots taken after a rollback capture what was written
//! after it (pvelab's ct-snap-loop: snapshot c1, rollback c1, write s,
//! snapshot c2, write t, rollback c2 must read s).

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

// In a debug build an async fn's poll keeps a stack slot for every future
// it awaits inline, and `Box::pin(f)` still builds `f` in the caller's frame
// first; session and volume futures are big (tens of KiB each), and the
// test once overflowed the 2 MiB test thread. So every session/volume call
// below goes through a helper that builds and boxes the future in a frame
// of its own: the test's own frames hold only pointers.
type Fut<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

fn open<'a>(v: &'a Volumes, name: &'a str) -> Fut<'a, Session> {
    Box::pin(async move { Session::open(v, name, 64).await.unwrap() })
}
fn write<'a>(s: &'a Session, off: u64, data: &'a [u8]) -> Fut<'a, ()> {
    Box::pin(async move { s.write(off, data, false).await.unwrap() })
}
fn flush(s: &Session) -> Fut<'_, ()> {
    Box::pin(async move { s.flush().await.unwrap() })
}
fn close(s: &Session) -> Fut<'_, ()> {
    Box::pin(s.close())
}
fn read(s: &Session, len: usize) -> Fut<'_, Vec<u8>> {
    Box::pin(async move { s.read(0, len as u64).await.unwrap() })
}
fn tick(s: &Session) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
    Box::pin(s.tick())
}
fn snapshot<'a>(v: &'a Volumes, snap: &'a str) -> Fut<'a, ()> {
    Box::pin(async move { v.snapshot("ct", snap).await.unwrap() })
}
fn rollback<'a>(v: &'a Volumes, snap: &'a str) -> Fut<'a, ()> {
    Box::pin(async move { v.rollback("ct", snap).await.unwrap() })
}
fn setup(dir: &tempfile::TempDir, nodes: usize, layout: VolumeLayout) -> Fut<'_, Volumes> {
    Box::pin(async move {
        let meta = cluster(dir, nodes).await;
        let vols = Volumes::connect(&meta).await.unwrap();
        vols.create_with("ct", 4 << 20, layout).await.unwrap();
        vols
    })
}

async fn cluster(dir: &tempfile::TempDir, nodes: usize) -> String {
    let mut urls = Vec::new();
    for i in 0..nodes {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, 16384).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let layout = if nodes >= 6 { Layout { data: 4, parity: 2, chunk_size: 16384 } } else { Layout { data: 3, parity: 2, chunk_size: 16384 } };
    let svc = MetaService::format(io, layout, &urls).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

fn fill(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(29).wrapping_add(seed).wrapping_add((i >> 13) as u8)).collect()
}

const N: usize = 300_000;

/// One session per step: open, write, flush, close (a stopped container).
fn write_detached<'a>(vols: &'a Volumes, off: u64, data: &'a [u8]) -> Fut<'a, ()> {
    Box::pin(async move {
        let s = open(vols, "ct").await;
        write(&s, off, data).await;
        flush(&s).await;
        close(&s).await;
    })
}

fn read_detached(vols: &Volumes) -> Fut<'_, Vec<u8>> {
    Box::pin(async move {
        let s = open(vols, "ct").await;
        let d = read(&s, N).await;
        close(&s).await;
        d
    })
}

fn same(got: &[u8], want: &[u8], what: &str, names: &[(&str, &[u8])]) {
    if got != want {
        let like = names.iter().find(|(_, d)| *d == got).map_or("something else", |(n, _)| n);
        panic!("{what}: read back {like}");
    }
}

/// `small`: s and t are a few KiB inside one stripe (what `echo s > m` on
/// ext4 amounts to), so a flush can make them durable in the write-ahead
/// log without writing them back.
async fn run(nodes: usize, attached: bool, small: bool) {
    run_on(nodes, attached, small, VolumeLayout::Stripes).await
}

async fn run_on(nodes: usize, attached: bool, small: bool, layout: VolumeLayout) {
    let dir = tempfile::tempdir().unwrap();
    let vols = setup(&dir, nodes, layout).await;
    let (a, b) = (fill(N, 1), fill(N, 2));
    let (off, len) = if small { (70_000usize, 3_000usize) } else { (0, N) };
    let (ps, pt) = (fill(len, 3), fill(len, 4));
    let patched = |base: &[u8], p: &[u8]| {
        let mut v = base.to_vec();
        v[off..off + len].copy_from_slice(p);
        v
    };
    let s_img = patched(&a, &ps);
    let t_img = patched(&s_img, &pt);
    let names: [(&str, &[u8]); 4] = [("a", &a), ("b", &b), ("s", &s_img), ("t", &t_img)];

    write_detached(&vols, 0, &a).await;
    snapshot(&vols, "c1").await;
    write_detached(&vols, 0, &b).await;
    rollback(&vols, "c1").await;
    same(&read_detached(&vols).await, &a, "after rollback c1", &names);

    if attached {
        // A running container: one writer across the snapshot (flushed
        // before it, as PVE's freeze/sync does).
        // Its front end ticks it (lease renewal, handover), as NBD does.
        let w = Arc::new(open(&vols, "ct").await);
        let ticker = tokio::spawn({
            let w = w.clone();
            async move {
                loop {
                    tick(&w).await;
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            }
        });
        write(&w, off as u64, &ps).await;
        flush(&w).await;
        snapshot(&vols, "c2").await;
        write(&w, off as u64, &pt).await;
        flush(&w).await;
        ticker.abort();
        close(&w).await;
    } else {
        write_detached(&vols, off as u64, &ps).await;
        snapshot(&vols, "c2").await;
        write_detached(&vols, off as u64, &pt).await;
    }
    same(&read_detached(&vols).await, &t_img, "live after writing t", &names);
    let snap = {
        let r = open(&vols, "ct@c2").await;
        read(&r, N).await
    };
    same(&snap, &s_img, "snapshot c2 itself", &names);
    rollback(&vols, "c2").await;
    same(&read_detached(&vols).await, &s_img, "after rollback c2", &names);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_after_rollback_detached_writers() {
    Box::pin(run(6, false, false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_after_rollback_attached_writer() {
    Box::pin(run(6, true, false)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_after_rollback_detached_small_writes() {
    Box::pin(run(6, false, true)).await;
}

/// The writer still attached, its last flush in the write-ahead log only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_after_rollback_attached_small_writes() {
    Box::pin(run(6, true, true)).await;
}

/// Five chunk servers, as on the shared cluster (3+2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_after_rollback_attached_small_writes_five_nodes() {
    Box::pin(run(5, true, true)).await;
}

/// Segment volumes (Track A: they become the default), same sequences.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_snapshot_after_rollback_detached_writers() {
    Box::pin(run_on(6, false, false, VolumeLayout::Segments)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_snapshot_after_rollback_attached_writer() {
    Box::pin(run_on(6, true, false, VolumeLayout::Segments)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_snapshot_after_rollback_attached_small_writes_five_nodes() {
    Box::pin(run_on(5, true, true, VolumeLayout::Segments)).await;
}
