//! `owfs-s3d`: the S3 gateway daemon.

use clap::Parser;
use owfs_s3gw::{Gateway, Users};
use owfs_vfs::{Caller, MemFs};
use std::sync::Arc;

#[derive(Parser)]
#[command(about = "S3 gateway for owfs")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:9000")]
    listen: String,
    /// Directory (in the filesystem) whose subdirectories are the buckets.
    #[arg(long, default_value = "/s3")]
    root: String,
    /// Users file: `<access> <secret> <uid> <gid> [groups]` per line.
    #[arg(long)]
    credentials: Option<String>,
    /// Without --credentials: accept unsigned requests as this uid:gid.
    #[arg(long)]
    anonymous: Option<String>,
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
    let users = match &args.credentials {
        Some(p) => Users::load(p)?,
        None => Users::new(),
    };
    let anonymous = match &args.anonymous {
        Some(s) => {
            let (u, g) = s.split_once(':').ok_or("--anonymous wants uid:gid")?;
            Some(Caller::new(u.parse()?, g.parse()?))
        }
        None => None,
    };
    if users.is_empty() && anonymous.is_none() {
        return Err("give --credentials or --anonymous uid:gid".into());
    }
    let threads = std::env::var("OWFS_THREADS").ok().and_then(|v| v.parse().ok()).unwrap_or(4);
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build()?;
    rt.block_on(async {
        let listener = tokio::net::TcpListener::bind(&args.listen).await?;
        tracing::info!(listen = %listener.local_addr()?, root = %args.root, "owfs-s3d serving");
        match args.backend.as_str() {
            "mem" => {
                let gw = Gateway::new(Arc::new(MemFs::with_capacity(16 << 30)), &args.root, users, anonymous).await?;
                serve(gw, listener).await?;
            }
            spec => {
                let gw = Gateway::new(owfs_posixvfs::connect(spec).await?, &args.root, users, anonymous).await?;
                serve(gw, listener).await?;
            }
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    })
}

async fn serve<V: owfs_vfs::Vfs>(gw: Gateway<V>, listener: tokio::net::TcpListener) -> Result<(), Box<dyn std::error::Error>> {
    tokio::select! {
        r = owfs_s3gw::serve(gw, listener) => r?,
        _ = shutdown_signal() => tracing::info!("shutting down"),
    }
    Ok(())
}

/// Resolve on SIGINT or SIGTERM (systemd stops services with SIGTERM).
async fn shutdown_signal() {
    #[cfg(unix)]
    if let Ok(mut term) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        return;
    }
    let _ = tokio::signal::ctrl_c().await;
}
