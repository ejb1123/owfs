//! owfs-nbd: export owfs volumes over NBD.
//!
//!   owfs-nbd --meta http://10.0.0.1:7000 --socket /run/owfs/nbd.sock
//!   qemu ... -drive file=nbd+unix:///vm-100-disk-0?socket=/run/owfs/nbd.sock
//!   nbd-client -unix /run/owfs/nbd.sock -N vm-100-disk-0 /dev/nbd0

use clap::Parser;
use owfs_volume::nbd::NbdServer;
use owfs_volume::volume::Volumes;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(about = "Export owfs volumes as NBD block devices")]
struct Args {
    #[arg(long, default_value_t = owfs_client::meta::default_meta_url())]
    meta: String,
    /// Unix socket to listen on (local QEMU / nbd-client).
    #[arg(long, default_value = "/run/owfs/nbd.sock")]
    socket: PathBuf,
    /// Also listen on TCP (e.g. 127.0.0.1:10809). No authentication: keep it private.
    #[arg(long)]
    tcp: Option<String>,
    /// Serve Prometheus `/metrics` on this address (or `$OWFS_METRICS_ADDR`).
    #[arg(long)]
    metrics_addr: Option<String>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    owfs_core::cpus::init_process();
    let workers = owfs_core::worker_threads(8);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .on_thread_start(owfs_core::cpus::worker_hook(workers))
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();
    owfs_auth::tls::init().await?; // OWFS_TLS: fail now on a bad configuration
    // The metadata service may be on another host and not up yet (boot
    // ordering across a cluster): wait for it rather than exiting.
    let vols = loop {
        match Volumes::connect(&args.meta).await {
            Ok(v) => break v,
            Err(e) => {
                tracing::warn!(meta = %args.meta, error = %e, "metadata service unreachable; retrying");
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
            }
        }
    };
    owfs_metrics::process::set_build(env!("CARGO_PKG_VERSION"), owfs_core::format::BUILD);
    let _metrics = owfs_volume::metrics::export_from_env("nbd", args.metrics_addr.as_deref());
    let server = Arc::new(NbdServer::new(vols));
    if let Some(dir) = args.socket.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let unix = tokio::spawn(server.clone().serve_unix_owned(args.socket.clone()));
    if let Some(addr) = args.tcp {
        tokio::spawn(async move { server.serve_tcp(&addr).await });
    }
    tokio::select! {
        r = unix => r??,
        _ = tokio::signal::ctrl_c() => {}
    }
    let _ = std::fs::remove_file(&args.socket);
    Ok(())
}
