//! Observability against an in-process cluster: chunk server and metadata
//! `/metrics`, the manager's cluster status, the event log through a node
//! failure and rebuild, and the web UI's API.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_manager::observe::{parse_prometheus, Observer, Pass};
use owfs_manager::{Manager, ManagerConfig};
use owfs_meta::events::{kind, NewEvent, Severity, LEVEL_EVENTS};
use owfs_meta::fs::{Layout, ROOT};
use owfs_meta::MetaService;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

struct Cluster {
    _dir: tempfile::TempDir,
    meta_url: String,
    servers: Vec<(String, JoinHandle<()>)>,
}

async fn serve(router: axum::Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

impl Cluster {
    async fn start(n: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut servers = Vec::new();
        for i in 0..n {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 16384).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            servers.push((url, tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() })));
        }
        let urls: Vec<String> = servers.iter().map(|s| s.0.clone()).collect();
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default())
            .unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &urls).await.unwrap();
        let meta_url = serve(owfs_meta::app(Arc::new(svc), None)).await;
        Self { _dir: dir, meta_url, servers }
    }

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    async fn write_file(&self, name: &str, data: &[u8]) {
        let meta = self.meta();
        let ino = meta.create(ROOT, name, 0o644).await.unwrap().inode.unwrap().ino;
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        let mut c = StripeCache::open(meta, dc, ino, true, 1000).await.unwrap();
        c.write(0, data).await.unwrap();
        c.flush().await.unwrap();
    }
}

async fn get(url: &str) -> (u16, String) {
    let r = reqwest::get(url).await.unwrap();
    (r.status().as_u16(), r.text().await.unwrap())
}

fn kinds(evs: &[owfs_meta::events::Event]) -> Vec<String> {
    evs.iter().map(|e| e.ev.kind.clone()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_metrics_events_and_ui_through_a_failure() {
    let mut c = Cluster::start(7).await;
    let meta = c.meta();

    // A new cluster starts at the newest level, so the log is on and its
    // first event is that raise. (Gating below the level: fs.rs unit tests.)
    assert!(meta.level().await.unwrap().level >= LEVEL_EVENTS);
    let page = meta.events(0, 10).await.unwrap();
    assert!(page.enabled);
    assert_eq!(kinds(&page.events), vec![kind::LEVEL_RAISED]);
    let seq = meta.post_event(&NewEvent::new(Severity::Info, "maintenance", "test", "hello")).await.unwrap();
    assert_eq!(seq, page.last_seq + 1);
    let too_big = NewEvent::new(Severity::Info, "x", "t", "m".repeat(owfs_meta::events::MAX_MESSAGE + 1));
    assert!(meta.post_event(&too_big).await.is_err());

    c.write_file("a", &vec![7u8; 600_000]).await;

    // Chunk server /metrics: the writes were counted.
    let (code, text) = get(&format!("{}/metrics", c.servers[0].0)).await;
    assert_eq!(code, 200);
    let p = parse_prometheus(&text);
    let puts = p.get("owfs_chunk_ops_total", &[("op", "put"), ("transport", "tcp")]);
    assert!(puts > 0.0, "{text}");
    assert!(p.get("owfs_chunk_bytes_total", &[("op", "put"), ("transport", "tcp")]) > 0.0);
    assert!(p.get("owfs_chunk_op_seconds_count", &[("op", "put"), ("transport", "tcp")]) == puts);
    assert!(p.get("owfs_chunk_capacity_bytes", &[]) > 0.0);
    assert!(text.contains("# TYPE owfs_chunk_op_seconds histogram"));
    assert!(text.contains("owfs_build_info{"));

    // Metadata /metrics: Raft state, proposals by op, HTTP by route.
    let (code, text) = get(&format!("{}/metrics", c.meta_url)).await;
    assert_eq!(code, 200);
    let p = parse_prometheus(&text);
    assert_eq!(p.get("owfs_raft_is_leader", &[]), 1.0, "{text}");
    assert!(p.get("owfs_meta_proposals_total", &[("op", "commit_stripes")]) >= 1.0);
    assert!(p.get("owfs_meta_proposals_total", &[("op", "create")]) == 1.0);
    assert!(p.get("owfs_meta_http_requests_total", &[("route", "/commit"), ("method", "POST")]) >= 1.0);
    assert_eq!(p.get("owfs_meta_nodes", &[("state", "up")]), 7.0);
    assert!(p.get("owfs_meta_level", &[]) >= LEVEL_EVENTS as f64);

    // The manager's view.
    let obs = Observer::new(&c.meta_url).unwrap();
    obs.refresh().await;
    let st = obs.status();
    assert_eq!(st.health, "ok", "{:?}", st.reasons);
    assert_eq!(st.nodes.len(), 7);
    assert!(st.nodes.iter().all(|n| n.reachable && n.total_bytes > 0));
    assert!(st.used_bytes > 0 && st.stripes > 0 && st.degraded_stripes == 0);
    assert_eq!(st.layout, "4+2");
    assert_eq!(st.meta.len(), 1);
    assert_eq!(st.meta[0].role, "leader");
    // Throughput is a rate between two samples.
    c.write_file("b", &vec![9u8; 600_000]).await;
    obs.refresh().await;
    assert!(obs.status().write_bps > 0.0);
    let lat = obs.node_latency();
    assert_eq!(lat.len(), 7, "{lat:?}");
    assert!(lat.iter().any(|n| n.ops > 0 && n.write_p99.is_some()), "{lat:?}");

    // A node fails: down (event from the metadata service), degraded,
    // rebuild start; then out, repaired, rebuild done.
    let cfg = ManagerConfig { down_out: Duration::ZERO, orphan_grace: Duration::ZERO, max_moves: 1000, ..Default::default() };
    let mut m = Manager::connect(&c.meta_url, cfg).await.unwrap();
    c.servers[3].1.abort();
    let _ = (&mut c.servers[3].1).await;
    m.health_pass().await.unwrap();
    obs.refresh().await;
    let st = obs.status();
    assert_eq!(st.health, "degraded", "{:?}", st.reasons);
    assert!(st.degraded_stripes > 0);
    assert!(st.nodes.iter().any(|n| n.state == "down" && !n.reachable));
    m.health_pass().await.unwrap(); // down_out = 0: out
    // Repair passes as the manager loop runs them. Under load (CI on 4
    // vCPUs, the whole workspace at once) a shard read or put can time out:
    // that stripe counts as stuck and the next pass rebuilds it.
    let (mut rebuilt, mut passes) = (0, 0);
    loop {
        let t = std::time::Instant::now();
        let r = m.repair_pass().await.unwrap();
        obs.pass_done(Pass::Repair, t.elapsed(), true);
        obs.repair_done(&r).await;
        rebuilt += r.shards_rebuilt;
        passes += 1;
        if r.stuck == 0 {
            break;
        }
        assert!(passes < 20, "still stuck after {passes} repair passes: {r:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(rebuilt > 0, "nothing rebuilt in {passes} passes");
    obs.refresh().await;
    let st = obs.status();
    assert_eq!(st.degraded_stripes, 0, "{:?}", st.reasons);

    let evs = meta.events(0, 100).await.unwrap().events;
    let k = kinds(&evs);
    for want in [kind::NODE_DOWN, kind::REBUILD_START, kind::NODE_OUT, kind::REBUILD_DONE] {
        assert!(k.iter().any(|x| x == want), "missing {want} in {k:?}");
    }
    let pos = |w: &str| k.iter().position(|x| x == w).unwrap();
    assert!(pos(kind::NODE_DOWN) < pos(kind::REBUILD_START) && pos(kind::REBUILD_START) < pos(kind::REBUILD_DONE));
    let down = &evs[pos(kind::NODE_DOWN)];
    assert_eq!((down.ev.node, down.ev.severity), (Some(3), Severity::Warning));
    assert!(down.ev.time > 1_700_000_000);
    assert!(evs.windows(2).all(|w| w[1].seq > w[0].seq));

    // Manager metrics.
    let text = owfs_metrics::render(&[&obs.registry]);
    let p = parse_prometheus(&text);
    assert!(p.get("owfs_manager_shards_rebuilt_total", &[]) > 0.0, "{text}");
    assert_eq!(p.get("owfs_manager_pass_runs_total", &[("pass", "repair")]), passes as f64);
    assert_eq!(p.get("owfs_cluster_degraded_stripes", &[]), 0.0);
    assert_eq!(p.get("owfs_cluster_nodes", &[("state", "out")]), 1.0);
    assert_eq!(p.get("owfs_cluster_health", &[("health", "degraded")]), 1.0, "a node is still out");

    // The web UI and its API.
    let ui = serve(owfs_manager::ui::router(obs.clone(), None)).await;
    let (code, html) = get(&format!("{ui}/")).await;
    assert_eq!(code, 200);
    assert!(html.contains("<title>owfs cluster</title>") && html.contains("api/overview"));
    let (code, body) = get(&format!("{ui}/api/overview")).await;
    assert_eq!(code, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["nodes"].as_array().unwrap().len(), 7);
    assert_eq!(v["layout"], "4+2");
    let (code, body) = get(&format!("{ui}/api/events?limit=3")).await;
    assert_eq!(code, 200);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["events"].as_array().unwrap().len(), 3, "the newest 3");
    assert_eq!(v["events"][2]["seq"], v["last_seq"]);
    let (code, body) = get(&format!("{ui}/api/volumes")).await;
    assert_eq!((code, body.as_str()), (200, "[]"), "no /.volumes directory yet");
    let (code, text) = get(&format!("{ui}/metrics")).await;
    assert_eq!(code, 200);
    assert!(text.contains("owfs_manager_pass_seconds_bucket{pass=\"repair\",le=\"+Inf\"} 1"));
    assert!(text.contains("owfs_build_info"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ui_api_requires_the_token() {
    let c = Cluster::start(6).await;
    let obs = Observer::new(&c.meta_url).unwrap();
    let ui = serve(owfs_manager::ui::router(obs, Some("sekrit".into()))).await;
    assert_eq!(get(&format!("{ui}/")).await.0, 200, "the page itself is static");
    assert_eq!(get(&format!("{ui}/health")).await.0, 200);
    assert_eq!(get(&format!("{ui}/api/overview")).await.0, 401);
    assert_eq!(get(&format!("{ui}/metrics")).await.0, 401);
    let r = reqwest::Client::new().get(format!("{ui}/api/overview")).bearer_auth("sekrit").send().await.unwrap();
    assert_eq!(r.status().as_u16(), 200);
}
