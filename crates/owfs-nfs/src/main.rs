//! `owfs-nfsd`: the NFS gateway daemon.

use clap::Parser;
use owfs_nfs::{ExportConfig, NfsServer};
use owfs_vfs::MemFs;
use std::sync::Arc;

#[derive(Parser)]
#[command(about = "NFS v3/v4 gateway for owfs")]
struct Args {
    /// Address to listen on (NFS, MOUNT and NLM share it).
    #[arg(long, default_value = "127.0.0.1:2049")]
    listen: String,
    /// Export: `path[:opts]`, opts = ro|rw|root_squash|no_root_squash|all_squash|
    /// anonuid=N|anongid=N|clients=CIDR+CIDR. Repeatable.
    #[arg(long = "export", default_value = "/")]
    exports: Vec<String>,
    /// Backend. `mem` serves an in-memory filesystem (testing).
    #[arg(long, default_value = "mem")]
    backend: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();
    let threads = std::env::var("OWFS_THREADS").ok().and_then(|v| v.parse().ok()).unwrap_or(4);
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build()?;
    rt.block_on(async {
        let exports = args.exports.iter().map(|e| ExportConfig::parse(e)).collect::<Result<Vec<_>, _>>()?;
        let listener = tokio::net::TcpListener::bind(&args.listen).await?;
        tracing::info!(listen = %listener.local_addr()?, backend = %args.backend, "owfs-nfsd serving");
        match args.backend.as_str() {
            "mem" => {
                let srv = Arc::new(NfsServer::new(Arc::new(MemFs::new()), exports).await?);
                tokio::select! {
                    r = owfs_nfs::rpc::serve(srv, listener) => r?,
                    _ = tokio::signal::ctrl_c() => tracing::info!("shutting down"),
                }
            }
            other => return Err(format!("unknown backend {other:?}").into()),
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
}
