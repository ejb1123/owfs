//! `owfs-nfsd`: the NFS gateway daemon.

use clap::Parser;
use owfs_nfs::{ExportConfig, NfsServer, Options};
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
    /// Without --export or --exports-file, `/` is exported read-write.
    #[arg(long = "export")]
    exports: Vec<String>,
    /// File with one export per line (same syntax as --export); `#` starts
    /// a comment. Combined with any --export flags.
    #[arg(long)]
    exports_file: Option<std::path::PathBuf>,
    /// Serve a portmapper here too (e.g. 127.0.0.1:111) when no system
    /// rpcbind runs, so clients need no port= options and NFSv3 locking works.
    #[arg(long)]
    portmap: Option<String>,
    /// Register with the system rpcbind at this address (e.g. 127.0.0.1:111).
    #[arg(long)]
    register: Option<String>,
    /// State directory: NFSv4 client records, NLM hosts, NSM state (lock
    /// recovery after a restart).
    #[arg(long)]
    state_dir: Option<std::path::PathBuf>,
    /// Backend: `owfs:<meta urls>[#filesystem]` (a cluster) or `mem` (an
    /// in-memory filesystem, for testing).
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
        let exports = export_specs(&args)?.iter().map(|e| ExportConfig::parse(e)).collect::<Result<Vec<_>, _>>()?;
        let listener = tokio::net::TcpListener::bind(&args.listen).await?;
        tracing::info!(listen = %listener.local_addr()?, backend = %args.backend, "owfs-nfsd serving");
        match args.backend.as_str() {
            "mem" => run(Arc::new(MemFs::new()), exports, &args, listener).await,
            spec => run(owfs_posixvfs::connect(spec).await?, exports, &args, listener).await,
        }
    })
}

async fn run<V: owfs_vfs::Vfs>(
    vfs: Arc<V>,
    exports: Vec<ExportConfig>,
    args: &Args,
    listener: tokio::net::TcpListener,
) -> Result<(), Box<dyn std::error::Error>> {
    let opts = Options { state_dir: args.state_dir.clone(), ..Default::default() };
    let srv = Arc::new(NfsServer::with_options(vfs, exports, opts).await?);
    srv.set_addr(listener.local_addr()?);
    owfs_nfs::nlm::spawn_tasks(&srv);
    if let Some(pm) = &args.portmap {
        let l = tokio::net::TcpListener::bind(pm).await?;
        tracing::info!(listen = %l.local_addr()?, "portmapper serving");
        tokio::spawn(owfs_nfs::rpc::serve(srv.clone(), l));
    }
    if let Some(rb) = &args.register {
        owfs_nfs::portmap::register(rb.parse()?, listener.local_addr()?.port()).await?;
        tracing::info!(rpcbind = %rb, "registered with rpcbind");
    }
    let port = listener.local_addr()?.port();
    tokio::select! {
        r = owfs_nfs::rpc::serve(srv, listener) => r?,
        _ = owfs_nfs::portmap::shutdown_signal() => tracing::info!("shutting down"),
    }
    if let Some(rb) = &args.register {
        if let Err(e) = owfs_nfs::portmap::unregister(rb.parse()?, port).await {
            tracing::warn!(rpcbind = %rb, error = %e, "rpcbind unregister failed");
        }
    }
    Ok(())
}

/// The export specs from --export and --exports-file, or `/` when neither
/// names one.
fn export_specs(args: &Args) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let mut specs = args.exports.clone();
    if let Some(path) = &args.exports_file {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            if !line.is_empty() {
                specs.push(line.to_string());
            }
        }
    }
    if specs.is_empty() {
        specs.push("/".to_string());
    }
    Ok(specs)
}
