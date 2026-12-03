//! The nemesis: a seeded schedule of faults against a [`ChaosCluster`]
//! while a workload runs. Each fault holds for a random interval, then is
//! healed (dead nodes restarted, links restored).

use crate::check::History;
use crate::cluster::ChaosCluster;
use crate::net::Mode;
use crate::workload::{Rng, Workload};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Crash up to `max_cs_down` chunk servers.
    KillChunkServers,
    /// Crash the metadata leader.
    KillMetaLeader,
    /// Crash a random metadata server.
    KillMeta,
    /// Cut the leader off from the other metadata servers (Down or
    /// Blackhole, at random); clients still reach everyone.
    IsolateLeader,
    /// Clients can't reach the leader (it still leads).
    CutClientFromLeader,
    /// Slow links to some chunk servers.
    SlowChunkServers,
    /// Crash the writer process (a new one takes over).
    CrashWriter,
    /// Servers topology only: split the servers into two sides, witness
    /// and clients on random sides.
    PartitionServers,
    /// Servers topology only: crash a whole server.
    KillServer,
}

#[derive(Clone, Debug)]
pub struct NemesisConfig {
    pub faults: Vec<Fault>,
    /// Quiet time between faults.
    pub between: (Duration, Duration),
    /// How long a fault holds.
    pub hold: (Duration, Duration),
    pub max_cs_down: usize,
    pub seed: u64,
}

impl Default for NemesisConfig {
    fn default() -> Self {
        Self {
            faults: vec![
                Fault::KillChunkServers,
                Fault::KillMetaLeader,
                Fault::KillMeta,
                Fault::IsolateLeader,
                Fault::CutClientFromLeader,
                Fault::SlowChunkServers,
                Fault::CrashWriter,
            ],
            between: (Duration::from_millis(500), Duration::from_secs(3)),
            hold: (Duration::from_secs(1), Duration::from_secs(8)),
            max_cs_down: 2,
            seed: 1,
        }
    }
}

pub struct Nemesis {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Nemesis {
    pub fn start(cluster: ChaosCluster, cfg: NemesisConfig, history: Arc<History>, workload: Arc<Workload>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let s = stop.clone();
        let task = tokio::spawn(async move { run(cluster, cfg, history, workload, s).await });
        Self { stop, task }
    }

    /// Stop after the current fault and heal everything.
    pub async fn stop(self) {
        self.stop.store(true, Ordering::Release);
        let _ = self.task.await;
    }
}

async fn sleep_unless(stop: &AtomicBool, d: Duration) {
    let end = tokio::time::Instant::now() + d;
    while tokio::time::Instant::now() < end && !stop.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Restart every dead node and restore every link.
pub async fn heal_all(c: &ChaosCluster) {
    let cfg = c.config().clone();
    for i in 0..cfg.chunkservers {
        if !c.cs_alive(i) {
            c.restart_cs(i).await;
        }
    }
    for i in 0..cfg.metas {
        if !c.meta_alive(i) {
            if let Err(e) = c.restart_meta(i).await {
                panic!("meta{i} failed to restart: {e}");
            }
        }
    }
    c.heal();
    for i in 0..cfg.chunkservers {
        c.cs_proxy(i).set(Mode::Up);
    }
}

async fn run(c: ChaosCluster, cfg: NemesisConfig, h: Arc<History>, w: Arc<Workload>, stop: Arc<AtomicBool>) {
    let mut rng = Rng::new(cfg.seed);
    let n = c.config().metas;
    let ncs = c.config().chunkservers;
    while !stop.load(Ordering::Acquire) {
        sleep_unless(&stop, rng.range(cfg.between.0, cfg.between.1)).await;
        if stop.load(Ordering::Acquire) || cfg.faults.is_empty() {
            break;
        }
        let f = cfg.faults[rng.below(cfg.faults.len() as u64) as usize];
        let what = match f {
            Fault::KillChunkServers => {
                let k = 1 + rng.below(cfg.max_cs_down as u64) as usize;
                let mut killed = Vec::new();
                while killed.len() < k {
                    let i = rng.below(ncs as u64) as usize;
                    if !killed.contains(&i) {
                        c.kill_cs(i);
                        killed.push(i);
                    }
                }
                format!("kill chunk servers {killed:?}")
            }
            Fault::KillMetaLeader => match c.leader().await {
                Some(l) => {
                    c.kill_meta(l);
                    format!("kill meta leader {l}")
                }
                None => "kill meta leader: none".into(),
            },
            Fault::KillMeta => {
                let i = rng.below(n as u64) as usize;
                c.kill_meta(i);
                format!("kill meta {i}")
            }
            Fault::IsolateLeader => match c.leader().await {
                Some(l) => {
                    let mode = if rng.below(2) == 0 { Mode::Down } else { Mode::Blackhole };
                    c.partition(&[&[l]], mode);
                    format!("isolate meta leader {l} ({mode:?})")
                }
                None => "isolate leader: none".into(),
            },
            Fault::CutClientFromLeader => match c.leader().await {
                Some(l) => {
                    c.client_meta_proxy(l).set(Mode::Blackhole);
                    format!("clients cut from meta leader {l}")
                }
                None => "cut clients from leader: none".into(),
            },
            Fault::SlowChunkServers => {
                let i = rng.below(ncs as u64) as usize;
                let d = Duration::from_millis(5 + rng.below(200));
                c.cs_proxy(i).set(Mode::Delay(d));
                format!("slow chunk server {i} by {d:?}")
            }
            Fault::CrashWriter => {
                w.crash_writer();
                "crash writer".into()
            }
            Fault::PartitionServers => {
                let nsrv = c.config().servers.len();
                let a: Vec<usize> = (0..nsrv).filter(|_| rng.below(2) == 0).collect();
                let (wa, ca) = (rng.below(2) == 0, rng.below(2) == 0);
                let mode = if rng.below(2) == 0 { Mode::Down } else { Mode::Blackhole };
                c.partition_servers(&a, wa, ca, mode);
                format!("partition servers {a:?} | rest, witness on {}, clients on {} ({mode:?})", side(wa), side(ca))
            }
            Fault::KillServer => {
                let srv = rng.below(c.config().servers.len() as u64) as usize;
                c.kill_server(srv);
                format!("kill server {srv}")
            }
        };
        tracing::info!(fault = %what, "nemesis");
        h.note(what);
        sleep_unless(&stop, rng.range(cfg.hold.0, cfg.hold.1)).await;
        heal_all(&c).await;
        h.note("heal");
    }
    heal_all(&c).await;
}

fn side(a: bool) -> &'static str {
    if a {
        "A"
    } else {
        "B"
    }
}
