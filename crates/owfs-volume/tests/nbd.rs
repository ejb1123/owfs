//! NBD server against an in-process cluster (6 chunk servers + metadata
//! service), driven by a minimal NBD client written from the protocol spec.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::nbd::NbdServer;
use owfs_volume::volume::{VolumeError, Volumes};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

async fn serve(router: axum::Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

/// Starts a cluster and an NBD server; returns (volumes handle, socket path).
async fn cluster(dir: &TempDir) -> (Volumes, PathBuf) {
    cluster_with(dir, 6, Layout { data: 4, parity: 2, chunk_size: 16384 }).await
}

async fn cluster_with(dir: &TempDir, nodes: usize, layout: Layout) -> (Volumes, PathBuf) {
    let mut chunkservers = Vec::new();
    for i in 0..nodes {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 16 << 20, 16384).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        chunkservers.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let meta_img = dir.path().join("meta.img");
    let io = IoEngine::start(FileDevice::create_image(&meta_img, 4 << 20).unwrap(), IoOptions::default()).unwrap();
    let meta = serve(owfs_meta::router(Arc::new(MetaService::format(io, layout, &chunkservers).await.unwrap()))).await;

    let vols = Volumes::connect(&meta).await.unwrap();
    let sock = dir.path().join("nbd.sock");
    let server = Arc::new(NbdServer::new(Volumes::connect(&meta).await.unwrap()));
    tokio::spawn(server.serve_unix_owned(sock.clone()));
    for _ in 0..100 {
        if sock.exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    (vols, sock)
}

/// Minimal NBD client: fixed newstyle + OPT_GO, simple replies.
struct Nbd {
    s: UnixStream,
    size: u64,
    next: u64,
}

impl Nbd {
    /// Ok(client) or Err(option reply error code).
    async fn connect(sock: &Path, name: &str) -> Result<Self, u32> {
        let mut s = UnixStream::connect(sock).await.unwrap();
        assert_eq!(s.read_u64().await.unwrap(), 0x4e42444d41474943);
        assert_eq!(s.read_u64().await.unwrap(), 0x49484156454F5054);
        let flags = s.read_u16().await.unwrap();
        assert_eq!(flags & 3, 3, "fixed newstyle + no zeroes");
        s.write_u32(3).await.unwrap();

        // OPT_GO, asking for block size info.
        let mut d = (name.len() as u32).to_be_bytes().to_vec();
        d.extend_from_slice(name.as_bytes());
        d.extend_from_slice(&1u16.to_be_bytes());
        d.extend_from_slice(&3u16.to_be_bytes());
        s.write_u64(0x49484156454F5054).await.unwrap();
        s.write_u32(7).await.unwrap();
        s.write_u32(d.len() as u32).await.unwrap();
        s.write_all(&d).await.unwrap();

        let mut size = None;
        loop {
            assert_eq!(s.read_u64().await.unwrap(), 0x3e889045565a9);
            assert_eq!(s.read_u32().await.unwrap(), 7);
            let typ = s.read_u32().await.unwrap();
            let len = s.read_u32().await.unwrap();
            let mut data = vec![0; len as usize];
            s.read_exact(&mut data).await.unwrap();
            match typ {
                1 => return Ok(Self { s, size: size.expect("INFO_EXPORT before ACK"), next: 1 }),
                3 if u16::from_be_bytes([data[0], data[1]]) == 0 => {
                    size = Some(u64::from_be_bytes(data[2..10].try_into().unwrap()));
                }
                3 => {} // block size info
                e if e & (1 << 31) != 0 => return Err(e),
                other => panic!("unexpected reply {other}"),
            }
        }
    }

    async fn cmd(&mut self, typ: u16, flags: u16, off: u64, len: u32, payload: &[u8]) -> (u32, Vec<u8>) {
        let h = self.next;
        self.next += 1;
        self.s.write_u32(0x25609513).await.unwrap();
        self.s.write_u16(flags).await.unwrap();
        self.s.write_u16(typ).await.unwrap();
        self.s.write_u64(h).await.unwrap();
        self.s.write_u64(off).await.unwrap();
        self.s.write_u32(len).await.unwrap();
        self.s.write_all(payload).await.unwrap();
        assert_eq!(self.s.read_u32().await.unwrap(), 0x67446698);
        let err = self.s.read_u32().await.unwrap();
        assert_eq!(self.s.read_u64().await.unwrap(), h);
        let mut data = vec![];
        if typ == 0 && err == 0 {
            data = vec![0; len as usize];
            self.s.read_exact(&mut data).await.unwrap();
        }
        (err, data)
    }

    async fn read(&mut self, off: u64, len: u32) -> Vec<u8> {
        let (e, d) = self.cmd(0, 0, off, len, &[]).await;
        assert_eq!(e, 0, "read error");
        d
    }
    async fn write(&mut self, off: u64, data: &[u8], fua: bool) {
        let (e, _) = self.cmd(1, fua as u16, off, data.len() as u32, data).await;
        assert_eq!(e, 0, "write error");
    }
    async fn flush(&mut self) {
        assert_eq!(self.cmd(3, 0, 0, 0, &[]).await.0, 0);
    }
    async fn disconnect(mut self) {
        self.s.write_u32(0x25609513).await.unwrap();
        self.s.write_u16(0).await.unwrap();
        self.s.write_u16(2).await.unwrap();
        self.s.write_all(&[0u8; 20]).await.unwrap();
        self.s.flush().await.unwrap();
    }
}

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nbd_block_io_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let (vols, sock) = cluster(&dir).await;
    vols.create("vm-100-disk-0", 8 << 20).await.unwrap();

    assert_eq!(Nbd::connect(&sock, "nope").await.err(), Some((1 << 31) + 6), "unknown export");

    let mut c = Nbd::connect(&sock, "vm-100-disk-0").await.unwrap();
    assert_eq!(c.size, 8 << 20);

    // Fresh volume reads as zeros (sparse).
    assert_eq!(c.read(0, 65536).await, vec![0; 65536]);

    // Unaligned writes spanning stripe boundaries (stripe = 4 x 16 KiB = 64 KiB).
    let a = pattern(100_000, 1);
    c.write(12_345, &a, false).await;
    let b = pattern(4096, 2);
    c.write(3 << 20, &b, true).await; // FUA
    assert_eq!(c.read(12_345, a.len() as u32).await, a, "read-your-writes from cache");
    c.flush().await;
    assert_eq!(c.read(12_345, a.len() as u32).await, a, "after flush");

    // Out of range -> EINVAL, connection stays usable.
    assert_eq!(c.cmd(0, 0, (8 << 20) - 10, 100, &[]).await.0, 22);

    // TRIM a whole stripe -> zeros; WRITE_ZEROES a partial range -> zeros.
    assert_eq!(c.cmd(4, 0, 64 * 1024, 64 * 1024, &[]).await.0, 0);
    assert_eq!(c.read(64 * 1024, 64 * 1024).await, vec![0; 64 * 1024]);
    assert_eq!(c.cmd(6, 0, 20_000, 1000, &[]).await.0, 0);
    let mut want = a.clone();
    want[20_000 - 12_345..21_000 - 12_345].fill(0);
    let first = 64 * 1024 - 12_345; // part of `a` before the trimmed stripe
    assert_eq!(c.read(12_345, first as u32).await, want[..first]);
    c.flush().await; // NBD promises durability at FLUSH (QEMU flushes before closing)
    c.disconnect().await;

    // Reconnect: data persisted.
    let mut c = Nbd::connect(&sock, "vm-100-disk-0").await.unwrap();
    assert_eq!(c.read(3 << 20, 4096).await, b);
    assert_eq!(c.read(12_345, first as u32).await, want[..first]);
    c.disconnect().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn volume_management() {
    let dir = tempfile::tempdir().unwrap();
    let (vols, _) = cluster(&dir).await;
    vols.create("vm-101-disk-0", 1 << 30).await.unwrap(); // 1 GiB on a tiny cluster: sparse
    vols.create("vm-101-disk-1", 4 << 20).await.unwrap();
    assert!(matches!(vols.create("vm-101-disk-1", 1).await, Err(VolumeError::Exists(_))));
    assert!(matches!(vols.create("../etc", 1).await, Err(VolumeError::BadName(_))));

    let names: Vec<_> = vols.list().await.unwrap().into_iter().map(|v| v.name).collect();
    assert_eq!(names, ["vm-101-disk-0", "vm-101-disk-1"]);

    assert_eq!(vols.resize("vm-101-disk-1", 8 << 20).await.unwrap().size, 8 << 20);
    assert!(matches!(vols.resize("vm-101-disk-1", 1 << 20).await, Err(VolumeError::Invalid(_))));

    vols.delete("vm-101-disk-0").await.unwrap();
    assert!(matches!(vols.info("vm-101-disk-0").await, Err(VolumeError::NotFound(_))));

    let cap = vols.capacity().await.unwrap();
    assert_eq!((cap.nodes_up, cap.nodes_total), (6, 6));
    assert!(cap.total > 0 && cap.total < 6 * (16 << 20), "capacity is scaled by the EC ratio");
}

/// Connect, waiting for a previous client's lease to be released.
async fn connect_retry(sock: &Path, name: &str) -> Nbd {
    for _ in 0..200 {
        match Nbd::connect(sock, name).await {
            Ok(c) => return c,
            Err(e) if e == (1 << 31) + 2 => tokio::time::sleep(std::time::Duration::from_millis(25)).await,
            Err(e) => panic!("connect {name}: {e}"),
        }
    }
    panic!("lease on {name} never released");
}

async fn write_all(sock: &Path, name: &str, data: &[u8]) {
    let mut c = connect_retry(sock, name).await;
    c.write(0, data, false).await;
    c.flush().await;
    c.disconnect().await;
}

async fn read_all(sock: &Path, name: &str, len: usize) -> Vec<u8> {
    let mut c = connect_retry(sock, name).await;
    let d = c.read(0, len as u32).await;
    c.disconnect().await;
    d
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshots_and_clones_over_nbd() {
    let dir = tempfile::tempdir().unwrap();
    let (vols, sock) = cluster(&dir).await;
    let n = 300_000;
    let (a, b, c) = (pattern(n, 1), pattern(n, 2), pattern(n, 3));
    vols.create("vol", 4 << 20).await.unwrap();

    write_all(&sock, "vol", &a).await;
    vols.snapshot("vol", "s1").await.unwrap();
    write_all(&sock, "vol", &b).await;

    // The snapshot still has A, is read-only, and the live volume has B.
    let mut s = connect_retry(&sock, "vol@s1").await;
    assert_eq!(s.read(0, n as u32).await, a);
    assert_eq!(s.cmd(1, 0, 0, 4, b"nope").await.0, 1, "EPERM: snapshots are read-only");
    s.disconnect().await;
    assert_eq!(read_all(&sock, "vol", n).await, b);

    // A linked clone starts as the snapshot and diverges independently.
    let info = vols.clone_volume("vol", "s1", "clone").await.unwrap();
    assert_eq!(info.origin.unwrap().volume.as_deref(), Some("vol"));
    assert_eq!(read_all(&sock, "clone", n).await, a);
    write_all(&sock, "clone", &c[..100_000]).await;
    let mut want_clone = a.clone();
    want_clone[..100_000].copy_from_slice(&c[..100_000]);
    assert_eq!(read_all(&sock, "clone", n).await, want_clone);
    assert_eq!(read_all(&sock, "vol", n).await, b, "source unaffected by clone writes");

    // Rollback.
    vols.rollback("vol", "s1").await.unwrap();
    assert_eq!(read_all(&sock, "vol", n).await, a);

    // Deleting the source (and its snapshot) leaves the clone intact.
    vols.delete("vol").await.unwrap();
    assert_eq!(read_all(&sock, "clone", n).await, want_clone);
    assert_eq!(vols.info("clone").await.unwrap().origin.unwrap().volume, None);

    // Last reference gone: no chunks left anywhere.
    vols.delete("clone").await.unwrap();
    assert!(vols.meta().all_stripes().await.unwrap().is_empty(), "nothing leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_clients_hand_over_the_write_lease() {
    // Like a VM live migration: the target connects while the source is
    // still writing; writes move over without either side seeing stale data.
    let dir = tempfile::tempdir().unwrap();
    let (vols, sock) = cluster(&dir).await;
    vols.create("vm", 1 << 20).await.unwrap();
    let mut src = Nbd::connect(&sock, "vm").await.unwrap();
    let mut dst = Nbd::connect(&sock, "vm").await.unwrap(); // connecting doesn't block

    src.write(0, &pattern(70_000, 1), false).await; // src takes the lease
    src.flush().await;

    // dst's first write waits until src (on its next renewal) hands over.
    let t = std::time::Instant::now();
    dst.write(10_000, &pattern(1000, 2), true).await;
    assert!(t.elapsed() < std::time::Duration::from_secs(8), "handover took {:?}", t.elapsed());
    let mut want = pattern(70_000, 1);
    want[10_000..11_000].copy_from_slice(&pattern(1000, 2));
    assert_eq!(dst.read(0, 70_000).await, want, "dst built on src's data, not a stale copy");

    // src is no longer the writer: its reads refresh and see dst's write.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert_eq!(src.read(0, 70_000).await, want);

    // And back again.
    src.write(0, &pattern(10, 3), true).await;
    want[..10].copy_from_slice(&pattern(10, 3));
    dst.disconnect().await;
    assert_eq!(src.read(0, 70_000).await, want);
    src.disconnect().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_ahead_log_survives_a_writer_crash() {
    use owfs_client::cache::StripeCache;
    let dir = tempfile::tempdir().unwrap();
    let (vols, _sock) = cluster(&dir).await;
    let ino = vols.create("db", 4 << 20).await.unwrap().ino;
    let open = || StripeCache::open(vols.meta().clone(), vols.data().clone(), ino, false, 64);

    // Writer: small synced writes go to the log, not to stripes.
    let mut w = open().await.unwrap();
    w.enable_wal();
    w.reload(true).await.unwrap();
    for i in 0..10u64 {
        w.write(i * 100_000 + 7, &pattern(4096, i as u8)).await.unwrap();
        w.flush().await.unwrap(); // durable via the log
    }
    assert!(vols.meta().all_stripes().await.unwrap().is_empty(), "no stripe written back yet");
    let wal = vols.meta().inode(ino).await.unwrap().wal.expect("log started");
    assert_eq!((wal.epoch, wal.applied), (1, 0));
    drop(w); // crash: never wrote back

    // A reader sees the acknowledged writes by overlaying the log.
    let r = open().await.unwrap();
    for i in 0..10u64 {
        assert_eq!(r.read(i * 100_000 + 7, 4096).await.unwrap(), pattern(4096, i as u8), "reader sees write {i}");
    }
    assert!(vols.meta().all_stripes().await.unwrap().is_empty(), "readers never write back");

    // The next writer replays the log into stripes and starts a new epoch.
    let mut w2 = open().await.unwrap();
    w2.enable_wal();
    w2.reload(true).await.unwrap();
    assert!(!vols.meta().all_stripes().await.unwrap().is_empty(), "replayed data written back");
    let wal = vols.meta().inode(ino).await.unwrap().wal.unwrap();
    assert_eq!(wal.applied, 10, "all 10 records folded into stripes atomically");
    w2.write(2_000_000, b"new epoch").await.unwrap();
    w2.flush().await.unwrap();
    assert_eq!(vols.meta().inode(ino).await.unwrap().wal.unwrap().epoch, 2, "new writer, new log epoch");
    w2.destage().await.unwrap();

    // Plain stripes now hold everything (no log needed).
    let fresh = open().await.unwrap();
    assert_eq!(fresh.read(2_000_000, 9).await.unwrap(), b"new epoch");
    for i in 0..10u64 {
        assert_eq!(fresh.read(i * 100_000 + 7, 4096).await.unwrap(), pattern(4096, i as u8));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segment_volume_over_nbd() {
    use owfs_volume::volume::VolumeLayout;
    let dir = tempfile::tempdir().unwrap();
    let (vols, sock) = cluster(&dir).await;
    let v = vols.create_with("seg", 2 << 20, VolumeLayout::Segments).await.unwrap();
    assert_eq!(v.layout, VolumeLayout::Segments);
    assert_eq!(vols.info("seg").await.unwrap().layout, VolumeLayout::Segments);

    let mut n = Nbd::connect(&sock, "seg").await.unwrap();
    assert_eq!(n.size, 2 << 20);
    let mut want = vec![0u8; 2 << 20];
    for i in 0..30u64 {
        let off = (i * 61_441) as usize % ((2 << 20) - 20_000);
        let d = pattern(1 + (i as usize * 997) % 20_000, i as u8);
        n.write(off as u64, &d, i % 7 == 0).await;
        want[off..off + d.len()].copy_from_slice(&d);
    }
    n.flush().await;
    // TRIM and WRITE_ZEROES become holes.
    assert_eq!(n.cmd(4, 0, 65_536, 300_000, &[]).await.0, 0);
    want[65_536..365_536].fill(0);
    assert_eq!(n.cmd(6, 1, 1_000_001, 5_000, &[]).await.0, 0);
    want[1_000_001..1_005_001].fill(0);
    assert_eq!(n.read(0, 2 << 20).await, want);
    n.disconnect().await;

    // Reconnect: everything comes back from the log (replayed).
    let mut n = connect_retry(&sock, "seg").await;
    assert_eq!(n.read(0, 2 << 20).await, want);
    n.disconnect().await;

    // Snapshot while a client is connected and writing: the volume layer
    // takes the write lease over (the client's session hands it over within
    // a tick), pins a checkpoint, and gives it back.
    let mut n = connect_retry(&sock, "seg").await;
    n.write(0, &pattern(8192, 77), false).await;
    n.flush().await;
    want[..8192].copy_from_slice(&pattern(8192, 77));
    let t = std::time::Instant::now();
    vols.snapshot("seg", "s1").await.unwrap();
    assert!(t.elapsed() < std::time::Duration::from_secs(20), "snapshot took {:?}", t.elapsed());
    // The client keeps writing afterwards (re-takes the lease).
    n.write(0, &pattern(8192, 78), true).await;
    let mut now = want.clone();
    now[..8192].copy_from_slice(&pattern(8192, 78));
    assert_eq!(n.read(0, 2 << 20).await, now);
    n.disconnect().await;
    // The snapshot export is read-only and holds the data at snapshot time.
    assert_eq!(read_all(&sock, "seg@s1", 2 << 20).await, want);
    assert_eq!(vols.snapshots("seg").await.unwrap().len(), 1);
    // Rollback (no client connected), then delete the snapshot.
    vols.rollback("seg", "s1").await.unwrap();
    assert_eq!(read_all(&sock, "seg", 2 << 20).await, want);
    vols.delete_snapshot("seg", "s1").await.unwrap();
    assert!(vols.snapshots("seg").await.unwrap().is_empty());

    // Not supported yet: linked clones, shrinking.
    assert!(vols.clone_volume("seg", "s1", "c1").await.is_err());
    assert!(vols.resize("seg", 1 << 20).await.is_err());
    vols.resize("seg", 4 << 20).await.unwrap();
    assert_eq!(read_all(&sock, "seg", 2 << 20).await, want);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segment_volume_hands_over_the_write_lease() {
    use owfs_volume::volume::VolumeLayout;
    let dir = tempfile::tempdir().unwrap();
    let (vols, sock) = cluster(&dir).await;
    vols.create_with("vm", 1 << 20, VolumeLayout::Segments).await.unwrap();
    let mut src = Nbd::connect(&sock, "vm").await.unwrap();
    let mut dst = Nbd::connect(&sock, "vm").await.unwrap();

    src.write(0, &pattern(70_000, 1), false).await;
    src.flush().await;
    let t = std::time::Instant::now();
    dst.write(10_000, &pattern(1000, 2), true).await;
    assert!(t.elapsed() < std::time::Duration::from_secs(8), "handover took {:?}", t.elapsed());
    let mut want = pattern(70_000, 1);
    want[10_000..11_000].copy_from_slice(&pattern(1000, 2));
    assert_eq!(dst.read(0, 70_000).await, want, "dst replayed src's log, not a stale view");

    // src is a reader now: it refreshes from the log and sees dst's write.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    assert_eq!(src.read(0, 70_000).await, want);
    src.write(0, &pattern(10, 3), true).await;
    want[..10].copy_from_slice(&pattern(10, 3));
    dst.disconnect().await;
    assert_eq!(src.read(0, 70_000).await, want);
    src.disconnect().await;
}

/// Online expansion: `owfsctl volume resize` while attached, then the
/// kernel grows the device (NBD_SET_SIZE). The first request past the size
/// the server knew makes it look again, so it serves the grown range; past
/// the new end is still EINVAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grown_volume_is_served_past_its_old_end() {
    let dir = tempfile::tempdir().unwrap();
    let (vols, sock) = cluster(&dir).await;
    vols.create("grow", 1 << 20).await.unwrap();
    let mut c = Nbd::connect(&sock, "grow").await.unwrap();
    c.write(0, &pattern(4096, 7), true).await;
    assert_eq!(c.cmd(0, 0, 1 << 20, 4096, &[]).await.0, 22, "past the end before the resize");

    vols.resize("grow", 2 << 20).await.unwrap();
    let data = pattern(70_000, 9);
    let off = (1 << 20) - 1000; // spans the old end
    c.write(off, &data, true).await;
    assert_eq!(c.read(off, data.len() as u32).await, data);
    assert_eq!(c.read((2 << 20) - 4096, 4096).await, vec![0; 4096], "new range reads as zeros");
    assert_eq!(c.cmd(0, 0, 2 << 20, 4096, &[]).await.0, 22, "past the new end");
    assert_eq!(c.cmd(6, 0, (2 << 20) - 8192, 8192, &[]).await.0, 0, "zeroing in the new range");
    c.flush().await;
    c.disconnect().await;

    let mut c = Nbd::connect(&sock, "grow").await.unwrap();
    assert_eq!(c.size, 2 << 20);
    assert_eq!(c.read(0, 4096).await, pattern(4096, 7));
    assert_eq!(c.read(off, data.len() as u32).await, data);
    c.disconnect().await;
}

/// pvelab ct-snap-loop.sh in process: one long-lived NBD server (owfs-nbd),
/// snapshots/rollbacks from another handle (owfsctl via the PVE plugin),
/// small synced writes over short connections (pct mount/unmount).
/// snapshot c1 (connected) → write b → rollback c1 → read a → write s →
/// snapshot c2 → write t → rollback c2 → read must be s.
async fn snap_after_rollback(first_rollback: bool, nodes: usize, layout: Layout) {
    snap_after_rollback_on(first_rollback, nodes, layout, owfs_volume::volume::VolumeLayout::Stripes).await
}

async fn snap_after_rollback_on(first_rollback: bool, nodes: usize, layout: Layout, vol: owfs_volume::volume::VolumeLayout) {
    let dir = tempfile::tempdir().unwrap();
    let (vols, sock) = cluster_with(&dir, nodes, layout).await;
    vols.create_with("ct", 4 << 20, vol).await.unwrap();
    let base = pattern(1 << 20, 7);
    const M: u64 = 600_000; // "/root/m": one block inside the filesystem
    let block = |b: u8| vec![b; 4096];
    let put = |b: u8| {
        let sock = sock.clone();
        async move {
            let mut c = connect_retry(&sock, "ct").await;
            c.write(M, &block(b), false).await;
            c.flush().await;
            c.disconnect().await;
        }
    };
    let get = || {
        let sock = sock.clone();
        async move {
            let mut c = connect_retry(&sock, "ct").await;
            let d = c.read(M, 4096).await;
            c.disconnect().await;
            d[0]
        }
    };

    // Container running: base data, m = a, snapshot c1 while connected, m = b.
    let mut c = connect_retry(&sock, "ct").await;
    c.write(0, &base, false).await;
    c.write(M, &block(b'a'), false).await;
    c.flush().await;
    vols.snapshot("ct", "c1").await.unwrap();
    c.write(M, &block(b'b'), false).await;
    c.flush().await;
    c.disconnect().await;

    if first_rollback {
        vols.rollback("ct", "c1").await.unwrap();
        assert_eq!(get().await, b'a', "running-snapshot rollback");
    }
    let before = get().await;
    put(b's').await;
    assert_eq!(get().await, b's');
    vols.snapshot("ct", "c2").await.unwrap();
    put(b't').await;
    vols.rollback("ct", "c2").await.unwrap();
    assert_eq!(get().await, b's', "rollback to c2 (taken after writing s; m was {} before)", before as char);
    let mut s = connect_retry(&sock, "ct@c2").await;
    assert_eq!(s.read(M, 4096).await[0], b's', "c2 itself holds s");
    s.disconnect().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_after_rollback_keeps_later_writes() {
    snap_after_rollback(true, 6, Layout { data: 4, parity: 2, chunk_size: 16384 }).await;
}

/// The lab's shared cluster: 5 nodes, too few for a write-ahead log, so
/// every write goes through write-back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_after_rollback_keeps_later_writes_without_wal() {
    snap_after_rollback(true, 5, Layout { data: 3, parity: 2, chunk_size: 16384 }).await;
}

/// The same on segment volumes (Track A: they become the default).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_snapshot_after_rollback_keeps_later_writes() {
    snap_after_rollback_on(true, 6, Layout { data: 4, parity: 2, chunk_size: 16384 }, owfs_volume::volume::VolumeLayout::Segments).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_snapshot_after_rollback_keeps_later_writes_five_nodes() {
    snap_after_rollback_on(true, 5, Layout { data: 3, parity: 2, chunk_size: 16384 }, owfs_volume::volume::VolumeLayout::Segments).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshot_without_rollback_keeps_later_writes() {
    snap_after_rollback(false, 6, Layout { data: 4, parity: 2, chunk_size: 16384 }).await;
}
