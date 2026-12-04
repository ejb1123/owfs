//! Drive health as an operator sees it (D1): a chunk server's drive
//! metrics, the manager's verdicts as events, gauges and UI fields, through
//! a failing drive's suspect → faulty → eject → removal.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::drive::{DriveInfo, DriveState, HealthPoller, IoStats, System};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::WriteQuorum;
use owfs_manager::observe::{parse_prometheus, Observer};
use owfs_manager::{EjectConfig, Manager, ManagerConfig};
use owfs_meta::events::{kind, Event, Severity};
use owfs_meta::fs::{Layout, ROOT};
use owfs_meta::MetaService;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

async fn serve(router: axum::Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

async fn text(url: &str) -> String {
    reqwest::get(url).await.unwrap().text().await.unwrap()
}

/// Events after `since`, of the drive kinds.
async fn drive_events(meta: &MetaClient, since: u64) -> Vec<Event> {
    meta.events(since, 1000).await.unwrap().events.into_iter().filter(|e| e.ev.kind.starts_with("drive_")).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_drive_shows_up_in_metrics_events_and_ui() {
    let dir = tempfile::tempdir().unwrap();
    let mut urls = Vec::new();
    let mut errors = Vec::new();
    for i in 0..8 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 48 << 20, 16384).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", l.local_addr().unwrap()));
        let info = DriveInfo {
            kind: "nvme".into(),
            dev: format!("/dev/nvme{i}n1"),
            model: Some("TESTDRIVE".into()),
            serial: Some(format!("SN{i:04}")),
            slot: Some(format!("{}", 160 + i)),
            ..Default::default()
        };
        let drive = DriveState::with_poller(System::default(), info, HealthPoller::new(None));
        let e = Arc::new(AtomicU64::new(0));
        let e2 = e.clone();
        drive.set_io_source(move || IoStats { io_errors: e2.load(Ordering::SeqCst), window_secs: 60, read_ops: 5000, read_p99_us: 300, ..Default::default() });
        errors.push(e);
        tokio::spawn(async move { owfs_chunkserver::serve_full(l, store, None, None, Some(drive)).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &urls).await.unwrap();
    let meta_url = serve(owfs_meta::app(Arc::new(svc), None)).await;
    let meta = MetaClient::new(&meta_url).unwrap();
    let ino = meta.create(ROOT, "f", 0o644).await.unwrap().inode.unwrap().ino;
    let dc = data_client(&meta.config().await.unwrap()).unwrap().with_quorum(WriteQuorum::All).unwrap();
    let mut f = StripeCache::open(meta.clone(), dc, ino, true, 1000).await.unwrap();
    f.write(0, &vec![7u8; 500_000]).await.unwrap();
    f.flush().await.unwrap();

    let cfg = ManagerConfig { down_out: Duration::from_secs(600), orphan_grace: Duration::ZERO, max_moves: 1000, ..Default::default() };
    let mut m = Manager::connect(&meta_url, cfg).await.unwrap();
    m.set_eject_config(EjectConfig { enabled: true, min_gap: Duration::from_secs(60), ..Default::default() });
    let obs = Observer::new(&meta_url).unwrap();
    let since = meta.events(0, 1).await.unwrap().last_seq;

    // Healthy: identities recorded and shown, no drive events.
    obs.eject_done(&m.eject_pass_at(1000).await.unwrap()).await;
    obs.refresh().await;
    let st = obs.status();
    let n3 = st.nodes.iter().find(|n| n.id == 3).unwrap();
    assert_eq!((n3.verdict.as_str(), n3.eject.clone(), n3.hold), ("healthy", None, false));
    assert_eq!(n3.drive.as_ref().and_then(|d| d.serial.clone()).as_deref(), Some("SN0003"));
    assert!(drive_events(&meta, since).await.is_empty());

    // The chunk server exports its drive.
    let p = parse_prometheus(&text(&format!("{}/metrics", urls[3])).await);
    assert_eq!(p.get("owfs_drive_info", &[("serial", "SN0003"), ("slot", "163"), ("model", "TESTDRIVE")]), 1.0);
    assert_eq!(p.get("owfs_drive_io_errors_total", &[]), 0.0);
    assert_eq!(p.get("owfs_drive_window_ops", &[("op", "read")]), 5000.0);
    assert_eq!(p.get("owfs_drive_smart_ok", &[]), 0.0, "no SMART source in the test");

    // Node 3's drive fails I/O: suspect first (one reading isn't a verdict).
    errors[3].store(50, Ordering::SeqCst);
    let p = parse_prometheus(&text(&format!("{}/metrics", urls[3])).await);
    assert_eq!(p.get("owfs_drive_io_errors_total", &[]), 50.0, "store counters are read fresh");
    obs.eject_done(&m.eject_pass_at(1010).await.unwrap()).await;
    let evs = drive_events(&meta, since).await;
    assert_eq!(evs.iter().map(|e| e.ev.kind.as_str()).collect::<Vec<_>>(), vec![kind::DRIVE_SUSPECT], "{evs:?}");
    assert_eq!((evs[0].ev.node, evs[0].ev.severity), (Some(3), Severity::Warning));
    assert!(evs[0].ev.message.contains("node 3 (TESTDRIVE SN0003, slot 163)"), "{}", evs[0].ev.message);

    // Confirmed: faulty, eject starts.
    let r = m.eject_pass_at(1020).await.unwrap();
    assert_eq!(r.ejected.as_ref().map(|e| e.0), Some(3), "{r:?}");
    obs.eject_done(&r).await;
    obs.refresh().await;
    let st = obs.status();
    let n3 = st.nodes.iter().find(|n| n.id == 3).unwrap();
    assert_eq!(n3.verdict, "faulty");
    assert!(n3.eject.as_ref().is_some_and(|w| w.contains("I/O errors")), "{n3:?}");
    assert!(st.reasons.iter().any(|r| r == "draining ejected node 3"), "{:?}", st.reasons);
    assert!(!st.reasons.iter().any(|r| r.contains("not ejected")), "{:?}", st.reasons);
    let p = parse_prometheus(&owfs_metrics::render(&[&obs.registry]));
    assert_eq!(p.get("owfs_drive_verdict", &[("node", "3"), ("verdict", "faulty")]), 1.0);
    assert_eq!(p.get("owfs_drive_verdict", &[("node", "3"), ("verdict", "healthy")]), 0.0);
    assert_eq!(p.get("owfs_drive_verdict", &[("node", "2"), ("verdict", "healthy")]), 1.0);
    assert_eq!(p.get("owfs_node_ejecting", &[("node", "3")]), 1.0);
    assert_eq!(p.get("owfs_manager_drive_ejects_total", &[]), 1.0);

    // The UI's API carries the same.
    let ui = serve(owfs_manager::ui::router(obs.clone(), None)).await;
    let v: serde_json::Value = serde_json::from_str(&text(&format!("{ui}/api/overview")).await).unwrap();
    let n = v["nodes"].as_array().unwrap().iter().find(|n| n["id"] == 3).unwrap().clone();
    assert_eq!((n["verdict"].as_str(), n["drive"]["slot"].as_str()), (Some("faulty"), Some("163")), "{n}");
    assert!(n["eject"].as_str().is_some(), "{n}");

    // Drained, removed: the event says which drive to pull.
    for _ in 0..10 {
        if m.drain_pass().await.unwrap().remaining == 0 {
            break;
        }
    }
    let r = m.eject_pass_at(1030).await.unwrap();
    assert_eq!(r.removed, vec![3], "{r:?}");
    obs.eject_done(&r).await;
    obs.eject_done(&m.eject_pass_at(1040).await.unwrap()).await;
    obs.refresh().await;
    let evs = drive_events(&meta, since).await;
    let k: Vec<&str> = evs.iter().map(|e| e.ev.kind.as_str()).collect();
    assert_eq!(k, vec![kind::DRIVE_SUSPECT, kind::DRIVE_FAULTY, kind::DRIVE_EJECT_START, kind::DRIVE_EJECTED], "no healthy-again for a removed node");
    let gone = evs.last().unwrap();
    assert_eq!(gone.ev.node, Some(3));
    assert!(gone.ev.message.contains("replace drive in slot 163 (TESTDRIVE SN0003)"), "{}", gone.ev.message);
    let p = parse_prometheus(&owfs_metrics::render(&[&obs.registry]));
    assert_eq!(p.get("owfs_manager_drives_removed_total", &[]), 1.0);
    assert_eq!(p.get("owfs_drive_verdict", &[("node", "3"), ("verdict", "faulty")]), 0.0, "node 3 is gone");
}
