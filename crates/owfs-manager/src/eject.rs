//! Drive health and auto-eject (docs/design-drive-health.md, D1).
//!
//! Every pass the manager reads each Up node's `/drive/health`, keeps a
//! short history, and judges each drive:
//!
//! - **faulty**: SMART critical warning (failure bits), media errors
//!   growing, spare below threshold, worn out, or classified drive errors /
//!   store I/O errors / checksum mismatches over a rate. Confirmed over
//!   `confirm_polls` readings, then auto-ejected (if the policy allows).
//! - **slow**: p99 latency persistently above its same-model peers' median
//!   under real load (idle windows don't count). Suspect only unless the
//!   policy turns slow ejects on.
//! - **warn** (temperature): suspect only.
//!
//! Ejecting is draining with a reason (metadata `EjectNode`): protection
//! never drops. Once nothing references an ejected node it is removed and
//! its bay's locate LED turned on. Safety: metadata's `keep` rule, one
//! eject at a time, none while the cluster is degraded, a minimum gap
//! between auto-ejects, free space for the drive's data, operator holds.
//!
//! The judging (`EjectState`) is pure and clock-free (callers pass `now`
//! in seconds), so tests feed it fake readings.

use crate::Manager;
use owfs_client::ClientError;
use owfs_core::drive::{DriveHealth, DriveInfo, CRIT_FAILING, CRIT_TEMPERATURE};
use owfs_meta::fs::{DriveIdent, NodeInfo, NodeState, NO_NODE};
use std::collections::{HashMap, VecDeque};
use std::time::Duration;

#[derive(serde::Serialize)]
struct LocateReq {
    on: bool,
}

/// Tunables. Defaults follow the design; tests shrink the windows.
#[derive(Debug, Clone)]
pub struct EjectConfig {
    /// Consecutive readings a faulty trigger must persist before ejecting.
    pub confirm_polls: u32,
    /// Window for error rates (and the history kept).
    pub error_window: Duration,
    /// More than this many new errors in `error_window` is faulty:
    pub drive_error_limit: u64,
    pub io_error_limit: u64,
    pub checksum_limit: u64,
    /// Slow: p99 above `slow_factor` × the peers' median p99 …
    pub slow_factor: f64,
    /// … and above this many microseconds …
    pub slow_min_us: u32,
    /// … in windows with at least this many ops (idle windows don't count),
    pub slow_min_ops: u64,
    /// for at least `slow_fraction` of the samples over `slow_window`,
    pub slow_window: Duration,
    pub slow_fraction: f64,
    /// with at least this many samples.
    pub slow_min_samples: usize,
    /// Minimum time between two auto-ejects.
    pub min_gap: Duration,
    /// Remove an ejected node once nothing references it (and light its LED).
    pub auto_remove: bool,
    /// Act on verdicts at all (false: judge, log, never eject). The
    /// cluster's `EjectPolicy` is applied on top.
    pub enabled: bool,
}

impl Default for EjectConfig {
    fn default() -> Self {
        Self {
            confirm_polls: 2,
            error_window: Duration::from_secs(600),
            drive_error_limit: 10,
            io_error_limit: 5,
            checksum_limit: 5,
            slow_factor: 3.0,
            slow_min_us: 2000,
            slow_min_ops: 1000,
            slow_window: Duration::from_secs(600),
            slow_fraction: 0.8,
            slow_min_samples: 10,
            min_gap: Duration::from_secs(1800),
            auto_remove: true,
            enabled: true,
        }
    }
}

/// What a drive looks like right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Healthy,
    /// Worth an alert, not an eject (temperature, early slow samples, a
    /// faulty trigger not yet confirmed).
    Suspect(String),
    /// Confirmed failing.
    Faulty(String),
    /// Confirmed persistently slower than its peers.
    Slow(String),
}

#[derive(Default)]
struct Track {
    /// (unix secs, reading), oldest first, within the error window.
    readings: VecDeque<(u64, DriveHealth)>,
    /// (unix secs, slow?) for loaded windows, within the slow window.
    slow: VecDeque<(u64, bool)>,
    /// Consecutive passes with a faulty trigger.
    faulty_polls: u32,
    model: Option<String>,
}

/// Per-node history and verdicts.
#[derive(Default)]
pub struct EjectState {
    tracks: HashMap<u32, Track>,
    /// Unix secs of the last auto-eject this manager started.
    pub last_eject: Option<u64>,
    /// Last verdict per node (to log changes once).
    pub verdicts: HashMap<u32, Verdict>,
    /// Last reason an eject was deferred (logged once per change).
    last_deferred: Option<String>,
}

fn delta(old: &DriveHealth, new: &DriveHealth, f: impl Fn(&DriveHealth) -> Option<u64>) -> u64 {
    match (f(old), f(new)) {
        (Some(a), Some(b)) => b.saturating_sub(a),
        _ => 0,
    }
}

fn median(mut v: Vec<u32>) -> Option<u32> {
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    Some(v[v.len() / 2])
}

impl EjectState {
    /// Forget nodes that are gone.
    pub fn retain(&mut self, live: impl Fn(u32) -> bool) {
        self.tracks.retain(|id, _| live(*id));
        self.verdicts.retain(|id, _| live(*id));
    }

    /// Record one reading per node (all nodes of one pass together: slow
    /// samples compare each drive with its peers in the same pass).
    pub fn observe(&mut self, cfg: &EjectConfig, now: u64, readings: &[(u32, Option<String>, DriveHealth)]) {
        let keep = cfg.error_window.as_secs().max(cfg.slow_window.as_secs());
        // Peer latencies by model for this pass (loaded drives only).
        let loaded = |h: &DriveHealth| h.io.as_ref().filter(|io| io.read_ops + io.write_ops >= cfg.slow_min_ops).cloned();
        for (id, model, h) in readings {
            let t = self.tracks.entry(*id).or_default();
            t.model = model.clone();
            t.readings.push_back((now, h.clone()));
            while t.readings.front().is_some_and(|(at, _)| at + keep < now) {
                t.readings.pop_front();
            }
            let Some(io) = loaded(h) else { continue };
            // Same-model peers when there are enough; else every loaded
            // drive. Model strings differ within one product line (this
            // server's slow KIOXIA reports KCD61LUL7T68, its peers
            // KCD6XLUL7T68), and a drive without peers must still be judged.
            let others = || readings.iter().filter(|(pid, _, _)| pid != id);
            let mut peers: Vec<_> =
                others().filter(|(_, pm, _)| pm == model && model.is_some()).filter_map(|(_, _, ph)| loaded(ph)).collect();
            if peers.len() < 2 {
                peers = others().filter_map(|(_, _, ph)| loaded(ph)).collect();
            }
            if peers.len() < 2 {
                continue; // no peer verdict with fewer than 3 comparable drives
            }
            let slow_metric = |mine: u32, ops: u64, theirs: Vec<u32>| {
                ops > 0
                    && median(theirs).is_some_and(|m| mine as f64 > cfg.slow_factor * m.max(1) as f64)
                    && mine > cfg.slow_min_us
            };
            let read_slow = slow_metric(io.read_p99_us, io.read_ops, peers.iter().filter(|p| p.read_ops > 0).map(|p| p.read_p99_us).collect());
            let write_slow =
                slow_metric(io.write_p99_us, io.write_ops, peers.iter().filter(|p| p.write_ops > 0).map(|p| p.write_p99_us).collect());
            t.slow.push_back((now, read_slow || write_slow));
            while t.slow.front().is_some_and(|(at, _)| at + cfg.slow_window.as_secs() < now) {
                t.slow.pop_front();
            }
        }
    }

    /// Faulty triggers in a node's current history (None: none).
    fn faulty_trigger(cfg: &EjectConfig, t: &Track) -> Option<String> {
        let (_, new) = t.readings.back()?;
        let (_, old) = t.readings.front()?;
        if let Some(s) = &new.smart {
            if s.critical_warning & CRIT_FAILING != 0 {
                return Some(format!("SMART critical warning {:#04x}", s.critical_warning));
            }
            if s.spare_threshold > 0 && s.available_spare < s.spare_threshold {
                return Some(format!("spare {}% below threshold {}%", s.available_spare, s.spare_threshold));
            }
            if s.percentage_used >= 100 {
                return Some(format!("worn out ({}% used)", s.percentage_used));
            }
        }
        let media = delta(old, new, |h| h.smart.as_ref().map(|s| s.media_errors));
        if media > 0 {
            return Some(format!("media errors +{media}"));
        }
        let drive = new.drive_errors.saturating_sub(old.drive_errors);
        if drive > cfg.drive_error_limit {
            return Some(format!("{drive} drive errors in the error log"));
        }
        let io = delta(old, new, |h| h.io.as_ref().map(|i| i.io_errors));
        if io > cfg.io_error_limit {
            return Some(format!("{io} I/O errors"));
        }
        let crc = delta(old, new, |h| h.io.as_ref().map(|i| i.checksum_errors));
        if crc > cfg.checksum_limit {
            return Some(format!("{crc} checksum mismatches"));
        }
        None
    }

    /// Judge every node seen in the last `observe`.
    pub fn assess(&mut self, cfg: &EjectConfig) -> HashMap<u32, Verdict> {
        let mut out = HashMap::new();
        for (id, t) in self.tracks.iter_mut() {
            let faulty = Self::faulty_trigger(cfg, t);
            t.faulty_polls = if faulty.is_some() { t.faulty_polls + 1 } else { 0 };
            let samples = t.slow.len();
            let slow_n = t.slow.iter().filter(|(_, s)| *s).count();
            let v = if let Some(why) = faulty {
                if t.faulty_polls >= cfg.confirm_polls {
                    Verdict::Faulty(why)
                } else {
                    Verdict::Suspect(format!("{why} (confirming)"))
                }
            } else if samples >= cfg.slow_min_samples && slow_n as f64 >= cfg.slow_fraction * samples as f64 {
                Verdict::Slow(format!("p99 > {}x its peers in {slow_n} of {samples} loaded windows", cfg.slow_factor))
            } else if slow_n > 0 && slow_n * 2 >= samples {
                Verdict::Suspect(format!("slower than its peers in {slow_n} of {samples} loaded windows"))
            } else if t.readings.back().and_then(|(_, h)| h.smart.as_ref()).is_some_and(|s| s.critical_warning & CRIT_TEMPERATURE != 0) {
                Verdict::Suspect("temperature above its warning threshold".into())
            } else {
                Verdict::Healthy
            };
            out.insert(*id, v);
        }
        out
    }
}

/// Everything about the cluster the eject decision depends on.
#[derive(Debug, Clone)]
pub struct Facts {
    pub nodes: Vec<NodeInfo>,
    pub policy: owfs_meta::fs::EjectPolicy,
    /// Some stripe or epoch has a shard on a node that isn't Up, or unplaced.
    pub degraded: bool,
    /// Free bytes on the other placeable nodes, and used bytes per node.
    pub free_elsewhere: HashMap<u32, u64>,
    pub used: HashMap<u32, u64>,
}

/// Which node to start ejecting now, and why (or why not, for the log).
pub fn decide(cfg: &EjectConfig, now: u64, last_eject: Option<u64>, verdicts: &HashMap<u32, Verdict>, f: &Facts) -> Result<Option<(u32, String)>, String> {
    let mut candidates: Vec<(u32, String)> = verdicts
        .iter()
        .filter_map(|(id, v)| match v {
            Verdict::Faulty(why) if f.policy.faulty => Some((*id, why.clone())),
            Verdict::Slow(why) if f.policy.slow => Some((*id, why.clone())),
            _ => None,
        })
        // Already being ejected: that is the action, nothing is held back.
        .filter(|(id, _)| !f.nodes.iter().any(|n| n.id == *id && n.eject.is_some()))
        .collect();
    if candidates.is_empty() {
        return Ok(None);
    }
    candidates.sort();
    if !cfg.enabled {
        return Err(format!("auto-eject disabled in this manager: would eject node {} ({})", candidates[0].0, candidates[0].1));
    }
    if let Some(n) = f.nodes.iter().find(|n| n.eject.is_some()) {
        return Err(format!("node {} is still being ejected: one at a time", n.id));
    }
    if f.nodes.iter().any(|n| n.state != NodeState::Up) || f.degraded {
        return Err("cluster degraded (a node is down/out or data isn't fully protected): repair first".into());
    }
    if let Some(at) = last_eject {
        if now < at + cfg.min_gap.as_secs() {
            return Err(format!("last auto-eject {}s ago (minimum gap {}s)", now - at, cfg.min_gap.as_secs()));
        }
    }
    for (id, why) in candidates {
        let Some(n) = f.nodes.iter().find(|n| n.id == id) else { continue };
        if n.hold || n.draining {
            continue;
        }
        let used = f.used.get(&id).copied().unwrap_or(0);
        let free = f.free_elsewhere.get(&id).copied().unwrap_or(0);
        if used > free {
            return Err(format!("node {id}: its {used} bytes don't fit in the others' {free} free bytes"));
        }
        return Ok(Some((id, why)));
    }
    Ok(None)
}

/// What one `eject_pass` saw and did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EjectReport {
    /// Nodes whose health was read.
    pub read: usize,
    pub suspect: Vec<(u32, String)>,
    pub faulty: Vec<(u32, String)>,
    pub slow: Vec<(u32, String)>,
    /// Ejection started this pass.
    pub ejected: Option<(u32, String)>,
    /// Why a wanted eject didn't happen (safety rule), if one was wanted.
    pub deferred: Option<String>,
    /// Ejected nodes removed this pass (drained), LED turned on.
    pub removed: Vec<u32>,
    /// A node whose drive changed serial behind the same URL.
    pub swapped: Vec<u32>,
}

fn ident(d: &DriveInfo) -> Option<DriveIdent> {
    (d.kind != "file").then(|| DriveIdent { model: d.model.clone(), serial: d.serial.clone(), wwid: d.wwid.clone(), slot: d.slot.clone() })
}

fn unix_now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

impl Manager {
    pub fn set_eject_config(&mut self, cfg: EjectConfig) {
        self.eject_cfg = cfg;
    }

    /// One drive-health pass: read every Up node's health, judge, eject at
    /// most one drive (safety rules permitting), remove drained ejected
    /// nodes and light their LEDs.
    pub async fn eject_pass(&mut self) -> Result<EjectReport, ClientError> {
        self.eject_pass_at(unix_now()).await
    }

    /// `eject_pass` with an explicit clock (tests).
    pub async fn eject_pass_at(&mut self, now: u64) -> Result<EjectReport, ClientError> {
        let cfg = self.refresh().await?;
        let mut report = EjectReport::default();
        // Below LEVEL_DRIVE metadata refuses the drive ops: judge only.
        let level = self.meta.level().await.map(|l| l.level).unwrap_or(0);
        let drive_ops = level >= owfs_meta::fs::LEVEL_DRIVE;
        let ids: Vec<u32> = cfg.nodes.iter().map(|n| n.id).collect();
        self.eject.retain(|id| ids.contains(&id));

        // 1. Read health and identity.
        let mut readings = Vec::new();
        for n in cfg.nodes.iter().filter(|n| n.state == NodeState::Up) {
            let base = n.url.trim_end_matches('/');
            let Ok(r) = self.http.get(format!("{base}/drive/health")).timeout(Duration::from_secs(5)).send().await else { continue };
            let Ok(h) = r.error_for_status().map(|r| r.json::<DriveHealth>()) else { continue };
            let Ok(h) = h.await else { continue };
            if let Ok(Ok(d)) = self.http.get(format!("{base}/drive")).timeout(Duration::from_secs(5)).send().await.map(|r| r.error_for_status()) {
                if let Ok(info) = d.json::<DriveInfo>().await {
                    let id = ident(&info);
                    if id != n.drive && id.is_some() {
                        let was = n.drive.as_ref().and_then(|d| d.serial.clone());
                        if was.is_some() && was != id.as_ref().and_then(|d| d.serial.clone()) {
                            tracing::error!(node = n.id, was = ?was, now = ?id.as_ref().and_then(|d| d.serial.clone()), "drive swapped behind a registered node: its old shards are gone, repair rebuilds them");
                            report.swapped.push(n.id);
                        }
                        if drive_ops {
                            let _ = self.meta.set_node_drive(n.id, id).await;
                        }
                    }
                }
            }
            let model = n.drive.as_ref().and_then(|d| d.model.clone());
            readings.push((n.id, model, h));
        }
        report.read = readings.len();
        self.eject.observe(&self.eject_cfg, now, &readings);
        let verdicts = self.eject.assess(&self.eject_cfg);
        for (id, v) in &verdicts {
            let prev = self.eject.verdicts.get(id);
            if prev != Some(v) {
                match v {
                    // Only after a real non-healthy verdict, not on first sight.
                    Verdict::Healthy if prev.is_some() => tracing::info!(node = id, "drive healthy again"),
                    Verdict::Healthy => {}
                    v => tracing::warn!(node = id, verdict = ?v, "drive health"),
                }
            }
            match v {
                Verdict::Suspect(w) => report.suspect.push((*id, w.clone())),
                Verdict::Faulty(w) => report.faulty.push((*id, w.clone())),
                Verdict::Slow(w) => report.slow.push((*id, w.clone())),
                Verdict::Healthy => {}
            }
        }
        self.eject.verdicts = verdicts.clone();
        for v in [&mut report.suspect, &mut report.faulty, &mut report.slow] {
            v.sort();
        }

        // 2. Finish ejects: drained → remove, LED on.
        if self.eject_cfg.auto_remove {
            let refs: HashMap<u32, u64> = self.meta.node_refs().await?.into_iter().map(|(id, r)| (id, r.total())).collect();
            for n in cfg.nodes.iter().filter(|n| n.eject.is_some() && refs.get(&n.id) == Some(&0)) {
                match self.meta.remove_node(n.id).await {
                    Ok(()) => {
                        let slot = n.drive.as_ref().and_then(|d| d.slot.clone());
                        let serial = n.drive.as_ref().and_then(|d| d.serial.clone());
                        tracing::warn!(node = n.id, ?slot, ?serial, reason = %n.eject.as_ref().unwrap().reason, "ejected drive drained and removed: replace it");
                        let led = self.http.post(format!("{}/drive/locate", n.url.trim_end_matches('/'))).json(&LocateReq { on: true }).send().await;
                        if !matches!(led, Ok(r) if r.status().is_success()) {
                            tracing::info!(node = n.id, "no locate LED to light");
                        }
                        report.removed.push(n.id);
                    }
                    Err(e) => tracing::warn!(node = n.id, error = %e, "removing ejected node failed"),
                }
            }
        }

        // 3. Maybe start one eject.
        let wanted = verdicts.values().any(|v| matches!(v, Verdict::Faulty(_) | Verdict::Slow(_)));
        if !wanted {
            return Ok(report);
        }
        if !drive_ops {
            let why = format!("cluster level {level} is below LEVEL_DRIVE ({}): judging only", owfs_meta::fs::LEVEL_DRIVE);
            self.defer(&mut report, why);
            return Ok(report);
        }
        let policy = self.meta.eject_policy().await.unwrap_or_default();
        let facts = self.eject_facts(&cfg.nodes, policy).await?;
        match decide(&self.eject_cfg, now, self.eject.last_eject, &verdicts, &facts) {
            Ok(Some((id, why))) => match self.meta.eject_node(id, Some(why.clone())).await {
                Ok(()) => {
                    tracing::warn!(node = id, reason = %why, "auto-eject: draining the drive");
                    self.eject.last_eject = Some(now);
                    report.ejected = Some((id, why));
                }
                Err(ClientError::Fs(owfs_meta::fs::FsError::Busy)) => {
                    self.defer(&mut report, format!("node {id}: too few other nodes would take new data"));
                }
                // A refused eject must not stop the manager's other passes.
                Err(e) => self.defer(&mut report, format!("node {id}: metadata refused the eject: {e}")),
            },
            Ok(None) => {}
            Err(why) => self.defer(&mut report, why),
        }
        Ok(report)
    }

    /// Record why no eject started (logged once per distinct reason).
    fn defer(&mut self, report: &mut EjectReport, why: String) {
        if self.eject.last_deferred.as_ref() != Some(&why) {
            tracing::warn!(reason = %why, "auto-eject deferred");
            self.eject.last_deferred = Some(why.clone());
        }
        report.deferred = Some(why);
    }

    async fn eject_facts(&self, nodes: &[NodeInfo], policy: owfs_meta::fs::EjectPolicy) -> Result<Facts, ClientError> {
        let up: std::collections::HashSet<u32> = nodes.iter().filter(|n| n.state == NodeState::Up).map(|n| n.id).collect();
        let bad = |list: &[u32]| list.iter().any(|n| *n == NO_NODE || !up.contains(n));
        let mut degraded = self.meta.all_stripes().await?.iter().any(|(_, _, l)| bad(&l.nodes));
        if !degraded {
            degraded = self.meta.seglogs().await?.iter().any(|(_, s)| s.epochs.iter().any(|(_, n)| bad(n)));
        }
        let mut usage: HashMap<u32, (u64, u64)> = HashMap::new();
        for n in nodes.iter().filter(|n| n.state == NodeState::Up) {
            #[derive(serde::Deserialize)]
            struct U {
                used_bytes: u64,
                total_bytes: u64,
            }
            if let Ok(r) = self.http.get(format!("{}/usage", n.url.trim_end_matches('/'))).timeout(Duration::from_secs(5)).send().await {
                if let Ok(u) = r.json::<U>().await {
                    usage.insert(n.id, (u.used_bytes, u.total_bytes));
                }
            }
        }
        let placeable: Vec<u32> = nodes.iter().filter(|n| n.placeable()).map(|n| n.id).collect();
        let free_elsewhere = nodes
            .iter()
            .map(|n| {
                let free: u64 = placeable.iter().filter(|&&p| p != n.id).filter_map(|p| usage.get(p)).map(|(u, t)| t.saturating_sub(*u)).sum();
                (n.id, free)
            })
            .collect();
        let used = usage.iter().map(|(id, (u, _))| (*id, *u)).collect();
        Ok(Facts { nodes: nodes.to_vec(), policy, degraded, free_elsewhere, used })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use owfs_core::drive::{IoStats, Smart};

    fn cfg() -> EjectConfig {
        EjectConfig { slow_min_samples: 3, ..Default::default() }
    }

    fn healthy() -> DriveHealth {
        DriveHealth {
            smart: Some(Smart { available_spare: 100, spare_threshold: 10, ..Default::default() }),
            io: Some(IoStats { read_ops: 5000, read_p50_us: 80, read_p99_us: 300, write_ops: 2000, write_p99_us: 500, ..Default::default() }),
            ..Default::default()
        }
    }

    fn feed(s: &mut EjectState, now: u64, hs: Vec<DriveHealth>) -> HashMap<u32, Verdict> {
        let r: Vec<_> = hs.into_iter().enumerate().map(|(i, h)| (i as u32, Some("KCD6".to_string()), h)).collect();
        s.observe(&cfg(), now, &r);
        s.assess(&cfg())
    }

    #[test]
    fn healthy_drives_stay_healthy_and_idle_windows_mean_nothing() {
        let mut s = EjectState::default();
        for t in 0..20 {
            let mut hs = vec![healthy(); 6];
            // Drive 5 is idle (few ops) and has a terrible p99: no verdict.
            hs[5].io = Some(IoStats { read_ops: 3, read_p99_us: 900_000, ..Default::default() });
            let v = feed(&mut s, t * 10, hs);
            assert!(v.values().all(|v| *v == Verdict::Healthy), "{v:?}");
        }
    }

    #[test]
    fn faulty_triggers_confirm_then_fire() {
        for (what, f) in [
            ("critical", Box::new(|h: &mut DriveHealth| h.smart.as_mut().unwrap().critical_warning = 0x04) as Box<dyn Fn(&mut DriveHealth)>),
            ("spare", Box::new(|h: &mut DriveHealth| h.smart.as_mut().unwrap().available_spare = 5)),
            ("worn", Box::new(|h: &mut DriveHealth| h.smart.as_mut().unwrap().percentage_used = 100)),
            ("media", Box::new(|h: &mut DriveHealth| h.smart.as_mut().unwrap().media_errors = 3)),
            ("drive-errors", Box::new(|h: &mut DriveHealth| h.drive_errors = 11)),
            ("io", Box::new(|h: &mut DriveHealth| h.io.as_mut().unwrap().io_errors = 6)),
            ("crc", Box::new(|h: &mut DriveHealth| h.io.as_mut().unwrap().checksum_errors = 6)),
        ] {
            let mut s = EjectState::default();
            feed(&mut s, 0, vec![healthy(); 4]);
            let mut bad = healthy();
            f(&mut bad);
            let v = feed(&mut s, 10, vec![healthy(), healthy(), bad.clone(), healthy()]);
            assert!(matches!(&v[&2], Verdict::Suspect(w) if w.contains("confirming")), "{what}: {v:?}");
            let v = feed(&mut s, 20, vec![healthy(), healthy(), bad, healthy()]);
            assert!(matches!(&v[&2], Verdict::Faulty(_)), "{what}: {v:?}");
            assert!(v.iter().filter(|(id, _)| **id != 2).all(|(_, v)| *v == Verdict::Healthy));
        }
    }

    #[test]
    fn old_errors_and_slow_growth_below_the_rate_dont_fire() {
        let mut s = EjectState::default();
        let mut h = healthy();
        h.io.as_mut().unwrap().io_errors = 1000; // from long ago: a baseline
        h.drive_errors = 500;
        for t in 0..5 {
            h.io.as_mut().unwrap().io_errors += 1; // 1 per poll: 5 in the window = limit, not above
            let v = feed(&mut s, t * 10, vec![healthy(), healthy(), h.clone()]);
            assert_eq!(v[&2], Verdict::Healthy, "t={t}");
        }
    }

    #[test]
    fn slow_drive_is_found_against_its_peers() {
        let mut s = EjectState::default();
        let mut slow = healthy();
        slow.io.as_mut().unwrap().read_p99_us = 40_000; // 130x like nvme0
        let v = feed(&mut s, 0, vec![healthy(), healthy(), healthy(), slow.clone()]);
        assert!(matches!(&v[&3], Verdict::Suspect(w) if w.contains("slower")), "{v:?}");
        feed(&mut s, 10, vec![healthy(), healthy(), healthy(), slow.clone()]);
        let v = feed(&mut s, 20, vec![healthy(), healthy(), healthy(), slow.clone()]);
        assert!(matches!(&v[&3], Verdict::Slow(_)), "{v:?}");
        // Only two drives: no peer verdict at all.
        let mut s = EjectState::default();
        for t in 0..5 {
            let v = feed(&mut s, t * 10, vec![healthy(), slow.clone()]);
            assert_eq!(v[&1], Verdict::Healthy);
        }
        // Slow but under the absolute floor (fast drives, small spread): fine.
        let mut s = EjectState::default();
        let mut quick = healthy();
        quick.io.as_mut().unwrap().read_p99_us = 1500;
        for t in 0..5 {
            let mut hs = vec![healthy(); 3];
            for h in hs.iter_mut() {
                h.io.as_mut().unwrap().read_p99_us = 100;
            }
            hs.push(quick.clone());
            assert_eq!(feed(&mut s, t * 10, hs)[&3], Verdict::Healthy);
        }
    }

    /// This server's real mix: the slow KIOXIA reports a different model
    /// string (KCD61LUL7T68) from its five peers (KCD6XLUL7T68), next to two
    /// Microns. Without same-model peers it is judged against all drives.
    #[test]
    fn a_drive_without_same_model_peers_is_judged_against_all() {
        let models = ["KCD61LUL7T68", "KCD6XLUL7T68", "KCD6XLUL7T68", "KCD6XLUL7T68", "Micron_9300", "Micron_9300"];
        let mut slow = healthy();
        slow.io.as_mut().unwrap().read_p99_us = 40_000;
        let mut s = EjectState::default();
        let mut v = HashMap::new();
        for t in 0..3 {
            let mut hs = vec![slow.clone()];
            hs.extend(std::iter::repeat_n(healthy(), 5));
            let r: Vec<_> = hs.into_iter().enumerate().map(|(i, h)| (i as u32, Some(models[i].to_string()), h)).collect();
            s.observe(&cfg(), t * 10, &r);
            v = s.assess(&cfg());
        }
        assert!(matches!(&v[&0], Verdict::Slow(_)), "{v:?}");
        assert!(v.iter().filter(|(id, _)| **id != 0).all(|(_, v)| *v == Verdict::Healthy), "{v:?}");
    }

    fn node(id: u32) -> NodeInfo {
        NodeInfo { id, url: format!("http://n{id}"), state: NodeState::Up, domain: String::new(), draining: false, drive: None, eject: None, hold: false }
    }

    fn facts(n: usize) -> Facts {
        Facts {
            nodes: (0..n as u32).map(node).collect(),
            policy: Default::default(),
            degraded: false,
            free_elsewhere: (0..n as u32).map(|i| (i, 1 << 40)).collect(),
            used: (0..n as u32).map(|i| (i, 1 << 30)).collect(),
        }
    }

    #[test]
    fn decide_applies_every_safety_rule() {
        let c = cfg();
        let v: HashMap<u32, Verdict> = [(2, Verdict::Faulty("media errors +3".into())), (3, Verdict::Slow("slow".into()))].into();
        assert_eq!(decide(&c, 10_000, None, &v, &facts(7)).unwrap(), Some((2, "media errors +3".into())), "faulty ejects; slow is off by default");

        let mut f = facts(7);
        f.policy.faulty = false;
        assert_eq!(decide(&c, 10_000, None, &v, &f).unwrap(), None, "policy off");
        f.policy.slow = true;
        assert_eq!(decide(&c, 10_000, None, &v, &f).unwrap(), Some((3, "slow".into())), "slow on");

        let mut f = facts(7);
        f.nodes[5].eject = Some(owfs_meta::fs::EjectInfo { reason: "x".into(), since: 0 });
        assert!(decide(&c, 10_000, None, &v, &f).unwrap_err().contains("one at a time"));
        // The faulty drive's own eject in progress isn't a reason to report a block.
        let mut f = facts(7);
        f.nodes[2].eject = Some(owfs_meta::fs::EjectInfo { reason: "media errors +3".into(), since: 0 });
        let only2: HashMap<u32, Verdict> = [(2, Verdict::Faulty("media errors +3".into()))].into();
        assert_eq!(decide(&c, 10_000, None, &only2, &f).unwrap(), None);

        let mut f = facts(7);
        f.nodes[6].state = NodeState::Down;
        assert!(decide(&c, 10_000, None, &v, &f).unwrap_err().contains("degraded"));
        let mut f = facts(7);
        f.degraded = true;
        assert!(decide(&c, 10_000, None, &v, &f).unwrap_err().contains("degraded"));

        assert!(decide(&c, 10_000, Some(9_000), &v, &facts(7)).unwrap_err().contains("minimum gap"));
        assert!(decide(&c, 10_000, Some(10_000 - 1800), &v, &facts(7)).unwrap().is_some());

        let mut f = facts(7);
        f.nodes[2].hold = true;
        assert_eq!(decide(&c, 10_000, None, &v, &f).unwrap(), None, "held");

        let mut f = facts(7);
        f.free_elsewhere.insert(2, 100);
        assert!(decide(&c, 10_000, None, &v, &f).unwrap_err().contains("don't fit"));

        let off = EjectConfig { enabled: false, ..cfg() };
        assert!(decide(&off, 10_000, None, &v, &facts(7)).unwrap_err().contains("disabled"));
        assert_eq!(decide(&c, 10_000, None, &HashMap::new(), &facts(7)).unwrap(), None);
    }
}
