//! owfs-manager: health checks, repair, rebalance and scrub for a cluster.
//!
//!   owfs-manager --meta http://10.0.0.1:7000

use clap::Parser;
use owfs_manager::observe::{Observer, Pass};
use owfs_manager::{Manager, ManagerConfig};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

#[derive(Parser)]
#[command(about = "Keep an owfs cluster healthy: detect failures, rebuild, rebalance, scrub")]
struct Args {
    #[arg(long, default_value_t = owfs_client::meta::default_meta_url())]
    meta: String,
    /// Seconds a node may be down before it's marked out and rebuilt away.
    #[arg(long, default_value_t = 600)]
    down_out_secs: u64,
    /// Seconds between health checks (repair runs after each).
    #[arg(long, default_value_t = 2)]
    interval_secs: u64,
    /// Seconds between rebalance passes.
    #[arg(long, default_value_t = 30)]
    rebalance_secs: u64,
    /// Seconds between scrub passes (full checksum verification).
    #[arg(long, default_value_t = 86_400)]
    scrub_secs: u64,
    /// Seconds an unreferenced chunk must stay unreferenced before deletion.
    #[arg(long, default_value_t = 3600)]
    orphan_grace_secs: u64,
    /// Stripes / segment epochs rebuilt at once.
    #[arg(long, default_value_t = 4)]
    repair_parallel: usize,
    /// Segments in flight per epoch being rebuilt.
    #[arg(long, default_value_t = 8)]
    segment_window: usize,
    /// Cap on rebuild writes in MiB/s, all repairs together (0 = unlimited).
    #[arg(long, default_value_t = 0)]
    rebuild_mib_s: u64,
    /// Run every pass once and exit (cron / testing).
    #[arg(long)]
    once: bool,
    /// Web UI, JSON API and /metrics: `ip:port`, or `off`.
    #[arg(long, default_value = "127.0.0.1:7300")]
    http: String,
    /// Seconds between cluster status samples (UI, metrics, rebuild events).
    #[arg(long, default_value_t = 5)]
    status_secs: u64,
    /// Seconds between drive-health passes (SMART, errors, latency vs peers).
    #[arg(long, default_value_t = 10)]
    eject_secs: u64,
    /// Act on drive-health verdicts: drain (eject) faulty drives, and slow
    /// ones if the cluster policy allows (`owfsctl cluster eject-policy`).
    /// Without it the manager only judges and logs.
    #[arg(long)]
    auto_eject: bool,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    owfs_core::cpus::init_process();
    let workers = owfs_core::worker_threads(2);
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
    let cfg = ManagerConfig {
        down_out: Duration::from_secs(args.down_out_secs),
        orphan_grace: Duration::from_secs(args.orphan_grace_secs),
        repair_parallel: args.repair_parallel,
        segment_window: args.segment_window,
        rebuild_rate: args.rebuild_mib_s << 20,
        ..Default::default()
    };
    let mut m = loop {
        match Manager::connect(&args.meta, cfg.clone()).await {
            Ok(mut m) => {
                m.set_eject_config(owfs_manager::EjectConfig { enabled: args.auto_eject, ..Default::default() });
                break m;
            }
            Err(e) => {
                tracing::warn!(meta = %args.meta, error = %e, "metadata service unreachable; retrying");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    };

    if args.once {
        let health = m.health_pass().await?;
        let scrub = m.scrub_pass().await?;
        let repair = m.repair_pass().await?;
        let drain = m.drain_pass().await?;
        let eject = m.eject_pass().await?;
        println!("drive health: {eject:?}");
        let moves = m.rebalance_pass().await?;
        println!("health changes: {health:?}\nscrub: {scrub:?}\nrepair: {repair:?}\ndrain: {drain:?}\nrebalance moves: {moves}");
        return Ok(());
    }

    let obs = Observer::new(&args.meta)?;
    owfs_metrics::process::set_build(env!("CARGO_PKG_VERSION"), owfs_core::format::BUILD);
    if args.http != "off" {
        let listener = tokio::net::TcpListener::bind(&args.http).await?;
        tracing::info!(http = %args.http, "web UI and /metrics");
        let app = owfs_manager::ui::router(obs.clone(), owfs_auth::token());
        tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, app).await {
                tracing::error!(error = %e, "manager HTTP server stopped");
            }
        });
    }
    {
        let (obs, every) = (obs.clone(), Duration::from_secs(args.status_secs.max(1)));
        tokio::spawn(async move {
            let mut t = tokio::time::interval(every);
            loop {
                t.tick().await;
                obs.refresh().await;
            }
        });
    }
    obs.started().await;
    tracing::info!(meta = %args.meta, "manager running");
    let mut tick = tokio::time::interval(Duration::from_secs(args.interval_secs));
    let mut last_rebalance = tokio::time::Instant::now();
    let mut last_scrub = tokio::time::Instant::now();
    let mut last_eject = tokio::time::Instant::now() - Duration::from_secs(args.eject_secs);
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = tokio::signal::ctrl_c() => return Ok(()),
        }
        let result: Result<(), owfs_client::ClientError> = async {
            timed(&obs, Pass::Health, m.health_pass()).await?;
            if last_scrub.elapsed() >= Duration::from_secs(args.scrub_secs) {
                let r = timed(&obs, Pass::Scrub, m.scrub_pass()).await?;
                obs.scrub_done(&r).await;
                last_scrub = tokio::time::Instant::now();
            }
            let r = timed(&obs, Pass::Repair, m.repair_pass()).await?;
            obs.repair_done(&r).await;
            if r.stripes_repaired > 0 || r.epochs_repaired > 0 || r.epochs_stale > 0 || r.stuck > 0 {
                tracing::info!(?r, "repair");
            }
            timed(&obs, Pass::Drain, m.drain_pass()).await?;
            if last_eject.elapsed() >= Duration::from_secs(args.eject_secs) {
                // Drive health never blocks the passes after it.
                match timed(&obs, Pass::Eject, m.eject_pass()).await {
                    Ok(e) => {
                        obs.eject_done(&e).await;
                        if e.ejected.is_some() || !e.removed.is_empty() || !e.swapped.is_empty() {
                            tracing::warn!(?e, "drive health");
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "drive health pass failed"),
                }
                last_eject = tokio::time::Instant::now();
            }
            if last_rebalance.elapsed() >= Duration::from_secs(args.rebalance_secs) {
                let moves = timed(&obs, Pass::Rebalance, m.rebalance_pass()).await?;
                obs.rebalance_done(moves).await;
                last_rebalance = tokio::time::Instant::now();
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            tracing::warn!(error = %e, "manager pass failed; retrying next tick");
        }
    }
}

/// Run a pass, recording its duration and outcome.
async fn timed<T, E>(obs: &Arc<Observer>, p: Pass, f: impl Future<Output = Result<T, E>>) -> Result<T, E> {
    let t = std::time::Instant::now();
    let r = f.await;
    obs.pass_done(p, t.elapsed(), r.is_ok());
    r
}
