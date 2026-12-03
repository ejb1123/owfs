//! owfs-tier: the tier mover daemon. One per cluster (like the manager).
//! Every `--interval` it polls chunk servers for read heat, copies cold
//! units of volumes with a tiering policy to their object store, releases
//! SSD copies past the policy's release age, compacts and collects objects.

use clap::Parser;
use owfs_client::meta::{data_client, MetaClient};
use owfs_tier::mover::{Mover, MoverConfig};
use std::time::Duration;

#[derive(Parser)]
#[command(about = "owfs tier mover", version)]
struct Args {
    /// Metadata service URL(s), comma separated.
    #[arg(long, default_value_t = owfs_client::meta::default_meta_url())]
    meta: String,
    /// Seconds between passes.
    #[arg(long, default_value_t = 600)]
    interval: u64,
    /// Run one pass and exit.
    #[arg(long)]
    once: bool,
    /// Heat/age state file.
    #[arg(long, default_value = "/var/lib/owfs-tier/state.json")]
    state: std::path::PathBuf,
    /// Most bytes copied per pass (e.g. 64G).
    #[arg(long, default_value = "64G")]
    max_bytes: String,
    /// Seconds before released chunks are deleted from SSD.
    #[arg(long, default_value_t = 300)]
    release_grace: u64,
    /// Seconds an object must be unreferenced before it is deleted.
    #[arg(long, default_value_t = 3600)]
    gc_grace: u64,
    /// Don't poll chunk servers for read heat (write age only).
    #[arg(long)]
    no_heat: bool,
    /// Policies are hints: above this fraction of chunk-server capacity
    /// used, release cold data of volumes with a policy early (1 = never).
    #[arg(long, default_value_t = 0.85)]
    evict_above: f64,
    /// ... until usage is under this fraction.
    #[arg(long, default_value_t = 0.75)]
    evict_to: f64,
}

fn parse_bytes(s: &str) -> u64 {
    let (n, m) = match s.chars().last() {
        Some('K' | 'k') => (&s[..s.len() - 1], 1u64 << 10),
        Some('M' | 'm') => (&s[..s.len() - 1], 1 << 20),
        Some('G' | 'g') => (&s[..s.len() - 1], 1 << 30),
        Some('T' | 't') => (&s[..s.len() - 1], 1 << 40),
        _ => (s, 1),
    };
    n.parse::<u64>().map(|v| v * m).unwrap_or(64 << 30)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into())).init();
    let a = Args::parse();
    if let Some(dir) = a.state.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let meta = MetaClient::new(&a.meta).expect("metadata URL");
    let data = loop {
        match meta.config().await.and_then(|c| data_client(&c)) {
            Ok(d) => break d,
            Err(e) => {
                tracing::warn!(error = %e, "metadata service not reachable; retrying");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    };
    let cfg = MoverConfig {
        release_grace: Duration::from_secs(a.release_grace),
        gc_grace: Duration::from_secs(a.gc_grace),
        max_bytes_per_pass: parse_bytes(&a.max_bytes),
        state_path: Some(a.state.clone()),
        heat: !a.no_heat,
        evict_above: a.evict_above,
        evict_to: a.evict_to,
        ..Default::default()
    };
    let mut mover = Mover::new(meta, data, cfg);
    loop {
        match mover.pass().await {
            Ok(r) if !r.errors.is_empty() => tracing::warn!(errors = ?r.errors, "tier pass finished with errors"),
            Ok(_) => {}
            Err(e) => tracing::warn!(error = %e, "tier pass failed"),
        }
        if a.once {
            break;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(a.interval)) => {}
            _ = tokio::signal::ctrl_c() => break,
        }
    }
}
