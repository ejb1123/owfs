//! owfs-csi: Kubernetes CSI driver for owfs volumes (`csi.owfs.io`).
//!
//! ```text
//! owfs-csi --mode controller --endpoint unix:///csi/csi.sock --meta http://m0:7000,...
//! owfs-csi --mode node --node-id $(NODE_NAME) --endpoint unix:///csi/csi.sock --launcher systemd
//! owfs-csi --mode all ...     # both (csi-sanity, single-node setups)
//! ```

use clap::{Parser, ValueEnum};
use owfs_csi::attach::{Attacher, Kind, Launcher};
use owfs_csi::controller::ControllerService;
use owfs_csi::identity::IdentityService;
use owfs_csi::node::NodeService;
use owfs_csi::server::Endpoint;
use owfs_csi::store::Store;
use owfs_volume::volume::Volumes;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Mode {
    Controller,
    Node,
    All,
}

#[derive(Parser)]
#[command(about = "Kubernetes CSI driver for owfs volumes (csi.owfs.io)", version)]
struct Args {
    #[arg(long, value_enum, env = "OWFS_CSI_MODE")]
    mode: Mode,
    /// gRPC endpoint: unix:///path or tcp://host:port.
    #[arg(long, env = "CSI_ENDPOINT", default_value = "unix:///csi/csi.sock")]
    endpoint: Endpoint,
    /// Metadata service URL(s), comma-separated.
    #[arg(long, default_value_t = owfs_client::meta::default_meta_url())]
    meta: String,
    /// This node's id (the Kubernetes node name). Node mode only.
    #[arg(long, env = "NODE_ID")]
    node_id: Option<String>,
    /// Name of this owfs cluster: the topology value volumes are reachable in.
    #[arg(long, env = "OWFS_CSI_CLUSTER", default_value = "owfs")]
    cluster: String,
    /// Optional zone label reported by the node.
    #[arg(long, env = "OWFS_CSI_ZONE")]
    zone: Option<String>,
    /// How volumes become block devices (StorageClass parameter `attach` overrides).
    #[arg(long, default_value = "ublk")]
    attach: Kind,
    /// Run device servers as children (direct) or as host systemd units
    /// that outlive the plugin (systemd; needs hostPID and nsenter).
    #[arg(long, default_value = "direct")]
    launcher: Launcher,
    /// Node state: what is staged where. Must survive plugin restarts.
    #[arg(long, default_value = "/var/lib/owfs-csi")]
    state_dir: PathBuf,
    /// Directory holding owfs-ublk and owfs-nbd (default: next to this binary).
    #[arg(long)]
    bin_dir: Option<PathBuf>,
}

fn main() {
    // `owfs-csi nbd-connect|nbd-disconnect ...`: the node plugin's NBD
    // helper (forks, so it runs before any runtime starts).
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.first().is_some_and(|c| c.starts_with("nbd-")) {
        if let Err(e) = owfs_csi::nbd::main(&argv) {
            eprintln!("{e}");
            std::process::exit(1);
        }
        return;
    }
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let a = Args::parse();
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().expect("tokio runtime");
    if let Err(e) = rt.block_on(run(a)) {
        tracing::error!("{e}");
        std::process::exit(1);
    }
}

async fn run(a: Args) -> Result<(), String> {
    // The metadata service may come up after us: keep trying.
    let vols = loop {
        match Volumes::connect(&a.meta).await {
            Ok(v) => break v,
            Err(e) => {
                tracing::warn!(meta = %a.meta, "metadata service unreachable ({e}); retrying");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    };
    let store = Store::new(vols.clone());
    let with_controller = a.mode != Mode::Node;
    let controller = with_controller.then(|| ControllerService::new(store.clone(), a.cluster.clone()));
    let node = if a.mode != Mode::Controller {
        let node_id = a.node_id.clone().ok_or("--node-id (or NODE_ID) is required in node mode")?;
        let bin_dir = match a.bin_dir.clone() {
            Some(d) => d,
            None => std::env::current_exe().map_err(|e| e.to_string())?.parent().unwrap().to_path_buf(),
        };
        let attacher = Attacher::new(a.meta.clone(), a.launcher, bin_dir, a.state_dir.clone());
        let n = NodeService::new(node_id, a.cluster.clone(), a.zone.clone(), a.attach, attacher, a.state_dir.join("state"), store.clone());
        n.start().await?;
        Some(n)
    } else {
        None
    };
    if with_controller {
        // Trash collection also runs after every delete; this catches
        // volumes freed by deletions made outside the driver.
        let c = ControllerService::new(store.clone(), a.cluster.clone());
        tokio::spawn(async move {
            let mut t = tokio::time::interval(Duration::from_secs(600));
            loop {
                t.tick().await;
                if let Err(e) = c.collect_trash().await {
                    tracing::warn!("trash collection: {e}");
                }
            }
        });
    }
    let shutdown = async {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        tracing::info!("shutting down (mapped volumes stay mapped)");
    };
    owfs_csi::server::serve(&a.endpoint, IdentityService::new(vols, with_controller), controller, node, shutdown).await
}
