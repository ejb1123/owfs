//! A tenant host holds only its tenant token: it gets a capability from the
//! metadata service and does volume I/O in its own filesystems, while the
//! chunk servers refuse its requests for anybody else's chunks
//! (docs/design-tenancy.md, round 4). Own test binary: it sets OWFS_TOKEN.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::meta::MetaClient;
use owfs_core::{ChunkId, StripeId};
use owfs_meta::access::{CredCreateReq, FsCreateReq, TenantCreateReq};
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::Volumes;
use owfs_wire::{Status, WireClient};
use std::sync::Arc;

const CLUSTER: &str = "the-cluster-token";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenants_reach_only_their_own_chunks() {
    std::env::set_var("OWFS_TOKEN", CLUSTER);
    owfs_client::set_write_patience(std::time::Duration::from_secs(3));
    let dir = tempfile::tempdir().unwrap();
    owfs_chunkserver::accept_capabilities(Some(CLUSTER.into()));
    let mut urls = Vec::new();
    for i in 0..6 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 16384).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, Some(CLUSTER.into())).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = Arc::new(MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &urls).await.unwrap());
    svc.raise_level(None).await.unwrap();
    owfs_meta::access::set_capability_key(CLUSTER.into());
    let app = owfs_auth::protect_with(owfs_meta::router(svc.clone()), Some(CLUSTER.into()), owfs_meta::access::verifier(svc));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let meta_url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });

    // Cluster admin: two tenants, a filesystem each, a token for acme, and
    // data in beta's filesystem and in the default one.
    let admin = MetaClient::new(&meta_url).unwrap();
    let mut tokens = Vec::new();
    for name in ["acme", "beta"] {
        let t = admin.tenant_create(&TenantCreateReq { name: name.into(), ..Default::default() }).await.unwrap();
        admin.fs_create(&FsCreateReq { tenant: Some(t.tenant.id), name: "vms".into(), ..Default::default() }).await.unwrap();
        let c = CredCreateReq { tenant: Some(t.tenant.id), name: "host".into(), role: owfs_auth::Role::User };
        tokens.push(admin.cred_create(&c).await.unwrap().token);
    }
    let cluster_vols = Volumes::connect_fs(&meta_url, None).await.unwrap();
    let mut foreign = Vec::new();
    for name in ["plain", "beta/vms/secret"] {
        let v = cluster_vols.create_with(name, 1 << 20, owfs_volume::volume::VolumeLayout::Stripes).await.unwrap();
        let s = Session::open(&cluster_vols, name, 16).await.unwrap();
        s.write(0, &[9u8; 65536], true).await.unwrap();
        s.flush().await.unwrap();
        drop(s);
        let (_, loc) = admin.stripes(v.ino).await.unwrap().into_iter().next().expect("a written stripe");
        foreign.push((ChunkId { stripe: StripeId { inode: loc.ino, stripe: 0 }, version: loc.version, index: 0 }, loc.nodes[0]));
    }

    // From here on this process is an acme host.
    std::env::set_var("OWFS_TOKEN", &tokens[0]);
    let vols = Volumes::connect_fs(&meta_url, Some("vms")).await.unwrap();
    vols.create("disk", 4 << 20).await.unwrap();
    let s = Session::open(&vols, "disk", 16).await.unwrap();
    s.write(8192, &[5u8; 65536], true).await.unwrap();
    s.flush().await.unwrap();
    assert_eq!(s.read(8192, 65536).await.unwrap(), vec![5u8; 65536]);
    drop(s);

    // Its tenant token alone gets nothing from a chunk server...
    let plain = WireClient::from_url(&urls[0], Some(tokens[0].clone()));
    assert!(plain.get(&foreign[0].0).await.is_err(), "tenant token refused at the handshake");
    // ...and its capability only reaches its own filesystems' chunks.
    let src = vols.meta().capability_source().await.unwrap();
    for (chunk, node) in &foreign {
        let w = WireClient::from_url(&urls[*node as usize], None).with_token_source(src.clone());
        assert_eq!(w.get(chunk).await.unwrap(), Err(Status::Denied), "{chunk:?}");
        assert_eq!(w.delete(chunk).await.unwrap(), Status::Denied, "{chunk:?}");
    }
    // A forged capability (other filesystems, wrong key) is refused outright.
    let forged = owfs_auth::Capability { tenant: 1, filesystems: vec![0, 1, 2, 3], read_only: false, expires: u64::MAX }.sign("guess");
    let w = WireClient::from_url(&urls[0], Some(forged));
    assert!(w.get(&foreign[0].0).await.is_err());
    // And the metadata service doesn't show it beta's or the default volumes.
    assert!(vols.get("plain").await.is_err());
    assert!(vols.get("beta/vms/secret").await.is_err());
}
