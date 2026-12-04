//! Raft replication of the metadata log across 3 or 5 metadata servers.
//!
//! The journal *is* the Raft log (record seq == log index) and every
//! namespace change is a deterministic `Op`, so a replica's state machine is
//! just "apply committed entries in order". Implemented from the Raft paper:
//!
//! - leader election with randomized timeouts, votes persisted before
//!   replying (hard state lives outside the log, see `journal`);
//! - log replication with the consistency check and conflicting-suffix
//!   truncation; followers fsync before acknowledging;
//! - commit = highest index stored on a majority *from the current term*
//!   (a new leader commits a `Noop` to commit earlier entries);
//! - linearizable reads from the leader under a leader lease (it heard from
//!   a majority within the minimum election timeout, so no other leader can
//!   exist), plus "leader stickiness": servers ignore vote requests while
//!   they hear from a live leader, so a rejoining node can't disrupt.
//!
//! Not yet: membership changes, log compaction (snapshots), pre-vote.

use crate::fs::Op;
use crate::{MetaError, MetaService};
use crate::journal::HardState;
use serde::{Deserialize, Serialize};
use std::sync::Weak;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct RaftConfig {
    /// This server's index in `peers`.
    pub id: u32,
    /// Base URLs of all metadata servers (same order on every server).
    /// Empty = standalone (no replication).
    pub peers: Vec<String>,
    pub election_timeout: (Duration, Duration),
    pub heartbeat: Duration,
    /// Compact the log (snapshot the namespace) every this many applied entries.
    pub compact_after: u64,
    /// Highest cluster feature level to report and accept. Always
    /// `fs::MAX_LEVEL` in production; tests lower it to play an old binary.
    pub max_level: u32,
}

impl RaftConfig {
    pub fn standalone() -> Self {
        Self::cluster(0, vec![])
    }

    pub fn cluster(id: u32, peers: Vec<String>) -> Self {
        Self {
            id,
            peers: peers.into_iter().map(|p| p.trim_end_matches('/').to_string()).collect(),
            election_timeout: (Duration::from_millis(300), Duration::from_millis(600)),
            heartbeat: Duration::from_millis(75),
            compact_after: 50_000,
            max_level: crate::fs::MAX_LEVEL,
        }
    }

    pub(crate) fn size(&self) -> usize {
        self.peers.len().max(1)
    }

    fn majority(&self) -> usize {
        self.size() / 2 + 1
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub term: u64,
    pub op: Op,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

pub(crate) struct Core {
    pub role: Role,
    pub term: u64,
    pub voted_for: Option<u32>,
    pub leader: Option<u32>,
    /// Everything up to `snap_index` lives in the snapshot; log[i] holds
    /// index snap_index + i + 1.
    pub log: Vec<Entry>,
    pub snap_index: u64,
    pub snap_term: u64,
    pub commit: u64,
    pub applied: u64,
    /// Leader: highest index durable on its own disk.
    pub persisted: u64,
    pub next_index: Vec<u64>,
    pub match_index: Vec<u64>,
    /// Leader: last successful contact with each peer.
    pub contact: Vec<Option<Instant>>,
    /// Follower: last time we heard from a valid leader.
    pub last_heard: Option<Instant>,
    /// Leader: when this term's leadership began.
    pub leader_since: Instant,
    pub election_deadline: Instant,
}

impl Core {
    pub fn new(cfg: &RaftConfig, snap_index: u64, snap_term: u64, log: Vec<Entry>, hs: HardState) -> Self {
        let standalone = cfg.peers.len() <= 1;
        let n = cfg.size();
        let last = snap_index + log.len() as u64;
        Self {
            role: if standalone { Role::Leader } else { Role::Follower },
            term: hs.term,
            voted_for: hs.voted_for,
            leader: standalone.then_some(cfg.id),
            commit: if standalone { last } else { hs.commit.clamp(snap_index, last) },
            applied: snap_index,
            persisted: last,
            next_index: vec![last + 1; n],
            match_index: vec![0; n],
            contact: vec![None; n],
            last_heard: None,
            leader_since: Instant::now(),
            election_deadline: Instant::now() + random_timeout(cfg),
            log,
            snap_index,
            snap_term,
        }
    }

    pub fn last_index(&self) -> u64 {
        self.snap_index + self.log.len() as u64
    }

    /// Term of the entry at `index` (the snapshot's term for anything it
    /// covers; such entries are committed, so only the boundary is asked).
    pub fn term_at(&self, index: u64) -> u64 {
        if index == 0 {
            0
        } else if index <= self.snap_index {
            self.snap_term
        } else {
            self.log[(index - self.snap_index - 1) as usize].term
        }
    }

    pub fn entry(&self, index: u64) -> &Entry {
        &self.log[(index - self.snap_index - 1) as usize]
    }

    pub fn hard_state(&self) -> HardState {
        HardState { term: self.term, voted_for: self.voted_for, commit: self.commit }
    }

    fn step_down(&mut self, term: u64, cfg: &RaftConfig) {
        if term > self.term {
            self.term = term;
            self.voted_for = None;
        }
        self.role = Role::Follower;
        self.election_deadline = Instant::now() + random_timeout(cfg);
    }
}

fn random_timeout(cfg: &RaftConfig) -> Duration {
    use rand::Rng;
    let (lo, hi) = cfg.election_timeout;
    rand::thread_rng().gen_range(lo..=hi)
}

// ------------------------------------------------------------------ RPCs

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoteReq {
    pub term: u64,
    pub candidate: u32,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VoteResp {
    pub term: u64,
    pub granted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendReq {
    pub term: u64,
    pub leader: u32,
    pub prev_index: u64,
    pub prev_term: u64,
    pub entries: Vec<Entry>,
    pub leader_commit: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendResp {
    pub term: u64,
    pub success: bool,
    /// On success: highest index now matching the leader. On failure: where
    /// the leader should retry from.
    pub index: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftStatus {
    pub id: u32,
    pub role: Role,
    pub term: u64,
    pub leader: Option<String>,
    pub last_index: u64,
    pub commit: u64,
    pub applied: u64,
    /// Highest index folded into the latest snapshot (log compaction).
    pub snapshot_index: u64,
    /// Highest cluster feature level this server's binary supports.
    #[serde(default = "one")]
    pub max_level: u32,
    /// owfs release of this server's binary.
    #[serde(default)]
    pub build: Option<String>,
}

fn one() -> u32 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstallSnapshotReq {
    pub term: u64,
    pub leader: u32,
    pub last_index: u64,
    pub last_term: u64,
    /// Snapshot blob (JSON of `SnapshotBlob`).
    pub data: String,
}

/// Snapshot record payload: the namespace at some index, and that index's term.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotBlob {
    pub term: u64,
    pub fs: crate::fs::FsSnapshot,
}

/// Max entries per AppendEntries request.
const MAX_BATCH: usize = 256;

impl MetaService {
    fn leader_url(&self, c: &Core) -> Option<String> {
        c.leader.and_then(|l| self.raft.peers.get(l as usize).cloned())
    }

    pub(crate) fn not_leader(&self) -> MetaError {
        let c = self.core.lock().unwrap();
        MetaError::NotLeader(if c.role == Role::Leader { None } else { self.leader_url(&c) })
    }

    pub fn status(&self) -> RaftStatus {
        let c = self.core.lock().unwrap();
        RaftStatus {
            id: self.raft.id,
            role: c.role,
            term: c.term,
            leader: self.leader_url(&c),
            last_index: c.last_index(),
            commit: c.commit,
            applied: c.applied,
            snapshot_index: c.snap_index,
            max_level: self.raft.max_level,
            build: Some(owfs_core::format::BUILD.into()),
        }
    }

    /// Has a majority (counting ourselves) acknowledged us within `within`,
    /// and (if `since` is given) after that instant?
    fn has_quorum_contact(&self, c: &Core, within: Duration, since: Option<Instant>) -> bool {
        if self.raft.size() == 1 {
            return true;
        }
        let acks = 1 + c
            .contact
            .iter()
            .enumerate()
            .filter(|(i, t)| {
                *i as u32 != self.raft.id && t.is_some_and(|t| t.elapsed() < within && since.is_none_or(|s| t > s))
            })
            .count();
        acks >= self.raft.majority()
    }

    /// Linearizable reads: only a leader that has heard from a majority
    /// within the minimum election timeout (so no newer leader can exist).
    pub(crate) fn check_read(&self) -> Result<(), MetaError> {
        if let Some(m) = self.halted() {
            return Err(MetaError::Upgrade(m));
        }
        let c = self.core.lock().unwrap();
        if c.role != Role::Leader {
            return Err(MetaError::NotLeader(self.leader_url(&c)));
        }
        // A new leader may hold committed entries it hasn't learned are
        // committed yet (the old leader died before saying so). Until it has
        // applied an entry from its own term (its Noop), its state could be
        // missing acknowledged writes (Raft §8).
        if self.raft.size() > 1 && c.term_at(c.applied) != c.term {
            return Err(MetaError::NotLeader(None));
        }
        // Only heartbeat acks from *this* leadership count: a vote doesn't
        // stop the voter from electing someone newer right after.
        if self.has_quorum_contact(&c, self.raft.election_timeout.0, Some(c.leader_since)) {
            Ok(())
        } else {
            Err(MetaError::NotLeader(None))
        }
    }

    /// Leader: append `op`, replicate, wait until committed and applied.
    pub(crate) async fn propose(&self, op: Op) -> Result<crate::Mutated, MetaError> {
        if let Some(m) = self.halted() {
            return Err(MetaError::Upgrade(m));
        }
        let (index, term, rx) = {
            let _append = self.append_lock.lock().await;
            let term = {
                let c = self.core.lock().unwrap();
                if c.role != Role::Leader {
                    return Err(MetaError::NotLeader(self.leader_url(&c)));
                }
                c.term
            };
            let entry = Entry { term, op };
            let index = self.journal.write(&serde_json::to_vec(&entry).expect("entry serializes")).await?;
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.waiters.lock().unwrap().insert(index, (term, tx));
            let mut c = self.core.lock().unwrap();
            debug_assert_eq!(index, c.last_index() + 1);
            c.log.push(entry);
            (index, term, rx)
        };
        self.replicate.notify_waiters();
        self.journal.sync().await?; // shared with concurrent proposals (group commit)
        {
            let mut c = self.core.lock().unwrap();
            if c.role == Role::Leader && c.term == term {
                c.persisted = c.persisted.max(index);
                self.advance_commit(&mut c);
            }
        }
        self.apply_committed().await;
        self.maybe_compact().await;
        match tokio::time::timeout(Duration::from_secs(15), rx).await {
            Ok(Ok(result)) => result.map_err(MetaError::Fs),
            // Lost leadership before it committed (it may still commit under
            // the next leader; clients retry).
            _ => Err(self.not_leader()),
        }
    }

    /// Leader: commit = highest current-term index stored on a majority.
    fn advance_commit(&self, c: &mut Core) {
        if c.role != Role::Leader {
            return;
        }
        let me = self.raft.id as usize;
        let mut n = c.last_index();
        while n > c.commit {
            if c.term_at(n) == c.term {
                let stored = (0..self.raft.size())
                    .filter(|&p| if p == me { c.persisted >= n } else { c.match_index[p] >= n })
                    .count();
                if stored >= self.raft.majority() {
                    c.commit = n;
                    return;
                }
            }
            n -= 1;
        }
    }

    /// Apply committed entries to the namespace, in order, exactly once.
    pub(crate) async fn apply_committed(&self) {
        let mut fs = self.fs.lock().await;
        loop {
            let (index, entry) = {
                let c = self.core.lock().unwrap();
                if c.applied >= c.commit {
                    return;
                }
                (c.applied + 1, c.entry(c.applied + 1).clone())
            };
            if let Op::SetLevel { level } = entry.op {
                if level > self.raft.max_level {
                    // Applying anything past this point could misread ops
                    // this build doesn't know. Stop here, loudly.
                    let msg = format!(
                        "metadata was raised to cluster level {level}, this owfs-meta supports up to {}: install a newer owfs",
                        self.raft.max_level
                    );
                    tracing::error!(index, "{msg}; halting");
                    *self.halted.lock().unwrap() = Some(msg);
                    return;
                }
            }
            let result = crate::apply_op(&mut fs, entry.op);
            self.core.lock().unwrap().applied = index;
            if let Some((term, tx)) = self.waiters.lock().unwrap().remove(&index) {
                // Only answer if it's the very entry that was proposed.
                if term == entry.term {
                    let _ = tx.send(result);
                }
            }
        }
    }

    async fn persist_hard_state(&self) {
        let hs = self.core.lock().unwrap().hard_state();
        if let Err(e) = self.journal.save_hard_state(hs).await {
            tracing::error!(error = %e, "failed to persist raft hard state");
        }
    }

    fn fail_waiters(&self) {
        self.waiters.lock().unwrap().clear(); // dropped senders -> NotLeader
    }

    pub async fn handle_vote(&self, req: VoteReq) -> VoteResp {
        let (resp, changed) = {
            let mut c = self.core.lock().unwrap();
            // Leader stickiness: ignore candidates while a leader is alive.
            let leader_alive = c.role == Role::Leader
                || c.last_heard.is_some_and(|t| t.elapsed() < self.raft.election_timeout.0);
            if leader_alive && req.term > c.term {
                return VoteResp { term: c.term, granted: false };
            }
            let mut changed = false;
            if req.term > c.term {
                let was_leader = c.role == Role::Leader;
                c.step_down(req.term, &self.raft);
                changed = true;
                if was_leader {
                    self.fail_waiters();
                }
            }
            let up_to_date = req.last_log_term > c.term_at(c.last_index())
                || (req.last_log_term == c.term_at(c.last_index()) && req.last_log_index >= c.last_index());
            let granted =
                req.term == c.term && c.voted_for.is_none_or(|v| v == req.candidate) && up_to_date;
            if granted && c.voted_for.is_none() {
                c.voted_for = Some(req.candidate);
                changed = true;
            }
            if granted {
                c.election_deadline = Instant::now() + random_timeout(&self.raft);
            }
            (VoteResp { term: c.term, granted }, changed)
        };
        if changed {
            self.persist_hard_state().await; // durable before we answer
        }
        resp
    }

    pub async fn handle_append(&self, req: AppendReq) -> AppendResp {
        let term_changed = {
            let mut c = self.core.lock().unwrap();
            if req.term < c.term {
                return AppendResp { term: c.term, success: false, index: c.last_index() + 1 };
            }
            let changed = req.term > c.term;
            if changed || c.role != Role::Follower {
                if c.role == Role::Leader {
                    self.fail_waiters();
                }
                c.step_down(req.term, &self.raft);
            }
            c.leader = Some(req.leader);
            c.last_heard = Some(Instant::now());
            c.election_deadline = Instant::now() + random_timeout(&self.raft);
            changed
        };
        if term_changed {
            self.persist_hard_state().await;
        }

        let _append = self.append_lock.lock().await;
        let (truncate_from, to_append) = {
            let c = self.core.lock().unwrap();
            if c.term != req.term {
                return AppendResp { term: c.term, success: false, index: c.last_index() + 1 };
            }
            if req.prev_index > c.last_index() {
                return AppendResp { term: c.term, success: false, index: c.last_index() + 1 };
            }
            // Entries the snapshot covers are committed, hence consistent.
            if req.prev_index > c.snap_index && c.term_at(req.prev_index) != req.prev_term {
                // Back up past the whole conflicting term in one step.
                let bad = c.term_at(req.prev_index);
                let mut i = req.prev_index;
                while i > c.commit + 1 && c.term_at(i - 1) == bad {
                    i -= 1;
                }
                return AppendResp { term: c.term, success: false, index: i.max(1) };
            }
            let mut truncate_from = None;
            let mut to_append = Vec::new();
            for (k, e) in req.entries.iter().enumerate() {
                let index = req.prev_index + 1 + k as u64;
                if index <= c.snap_index {
                    continue; // already in our snapshot
                }
                if truncate_from.is_none() && index <= c.last_index() {
                    if c.term_at(index) == e.term {
                        continue; // already have it
                    }
                    truncate_from = Some(index);
                }
                to_append.push(e.clone());
            }
            (truncate_from, to_append)
        };
        if let Some(from) = truncate_from {
            if let Err(e) = self.journal.truncate(from).await {
                tracing::error!(error = %e, "journal truncate failed");
                return AppendResp { term: req.term, success: false, index: from };
            }
            let mut c = self.core.lock().unwrap();
            let keep = (from - c.snap_index - 1) as usize;
            c.log.truncate(keep);
        }
        for e in to_append {
            match self.journal.write(&serde_json::to_vec(&e).expect("entry serializes")).await {
                Ok(_) => self.core.lock().unwrap().log.push(e),
                Err(err) => {
                    tracing::error!(error = %err, "journal append failed");
                    let c = self.core.lock().unwrap();
                    return AppendResp { term: c.term, success: false, index: c.last_index() + 1 };
                }
            }
        }
        if let Err(e) = self.journal.sync().await {
            tracing::error!(error = %e, "journal sync failed");
            return AppendResp { term: req.term, success: false, index: req.prev_index + 1 };
        }
        let last_new = req.prev_index + req.entries.len() as u64;
        let commit_moved = {
            let mut c = self.core.lock().unwrap();
            if req.leader_commit > c.commit {
                c.commit = req.leader_commit.min(last_new).max(c.commit);
                true
            } else {
                false
            }
        };
        drop(_append);
        if commit_moved {
            self.apply_committed().await;
            self.maybe_compact().await;
        }
        AppendResp { term: req.term, success: true, index: last_new }
    }
}

impl MetaService {
    /// Compact the log once enough entries have been applied since the last
    /// snapshot: snapshot the namespace at the applied index and rewrite the
    /// journal as [snapshot, entries after it].
    pub(crate) async fn maybe_compact(&self) {
        {
            let c = self.core.lock().unwrap();
            if c.applied.saturating_sub(c.snap_index) < self.raft.compact_after {
                return;
            }
        }
        let Ok(_one) = self.compact_lock.try_lock() else { return };
        let _append = self.append_lock.lock().await; // no appends meanwhile
        let fs = self.fs.lock().await; // applied index is stable under this lock
        let (index, term, keep) = {
            let c = self.core.lock().unwrap();
            let index = c.applied;
            if index <= c.snap_index {
                return;
            }
            let keep: Vec<Vec<u8>> =
                ((index + 1)..=c.last_index()).map(|i| serde_json::to_vec(c.entry(i)).expect("entry serializes")).collect();
            (index, c.term_at(index), keep)
        };
        let blob = serde_json::to_string(&SnapshotBlob { term, fs: fs.snapshot() }).expect("snapshot serializes");
        drop(fs);
        if let Err(e) = self.journal.compact(blob.as_bytes(), index, &keep).await {
            tracing::error!(error = %e, "log compaction failed");
            return;
        }
        let mut c = self.core.lock().unwrap();
        let drop_n = (index - c.snap_index) as usize;
        c.log.drain(..drop_n);
        c.snap_index = index;
        c.snap_term = term;
        *self.snapshot_blob.lock().unwrap() = Some((index, term, std::sync::Arc::new(blob)));
    }

    /// Follower: replace everything with the leader's snapshot.
    pub async fn handle_snapshot(&self, req: InstallSnapshotReq) -> AppendResp {
        let term_changed = {
            let mut c = self.core.lock().unwrap();
            if req.term < c.term {
                return AppendResp { term: c.term, success: false, index: 0 };
            }
            let changed = req.term > c.term;
            if changed || c.role != Role::Follower {
                if c.role == Role::Leader {
                    self.fail_waiters();
                }
                c.step_down(req.term, &self.raft);
            }
            c.leader = Some(req.leader);
            c.last_heard = Some(Instant::now());
            c.election_deadline = Instant::now() + random_timeout(&self.raft);
            changed
        };
        if term_changed {
            self.persist_hard_state().await;
        }
        let _append = self.append_lock.lock().await;
        let mut fs = self.fs.lock().await;
        if self.core.lock().unwrap().commit >= req.last_index {
            return AppendResp { term: req.term, success: true, index: req.last_index }; // already have it
        }
        let blob: SnapshotBlob = match serde_json::from_str(&req.data) {
            Ok(b) => b,
            Err(e) => {
                tracing::error!(error = %e, "bad snapshot from leader");
                return AppendResp { term: req.term, success: false, index: 0 };
            }
        };
        if let Err(e) = self.journal.compact(req.data.as_bytes(), req.last_index, &[]).await {
            tracing::error!(error = %e, "installing snapshot failed");
            return AppendResp { term: req.term, success: false, index: 0 };
        }
        *fs = crate::fs::Fs::restore(blob.fs);
        let mut c = self.core.lock().unwrap();
        c.log.clear();
        c.snap_index = req.last_index;
        c.snap_term = req.last_term;
        c.commit = req.last_index;
        c.applied = req.last_index;
        c.persisted = req.last_index;
        *self.snapshot_blob.lock().unwrap() = Some((req.last_index, req.last_term, std::sync::Arc::new(req.data)));
        tracing::info!(index = req.last_index, "installed snapshot from leader");
        AppendResp { term: req.term, success: true, index: req.last_index }
    }
}

/// Background driver: elections and heartbeats. Holds only a `Weak`, so
/// dropping the service stops it.
pub(crate) async fn ticker(svc: Weak<MetaService>) {
    let mut tick = tokio::time::interval(Duration::from_millis(15));
    loop {
        tick.tick().await;
        let Some(s) = svc.upgrade() else { return };
        let (start, lost_quorum) = {
            let mut c = s.core.lock().unwrap();
            let lost = c.role == Role::Leader && !s.has_quorum_contact(&c, s.raft.election_timeout.1 * 2, None);
            if lost {
                // Can't reach a majority: stop accepting proposals that can
                // never commit, so clients move on to the new leader.
                tracing::warn!(id = s.raft.id, term = c.term, "lost contact with a majority; stepping down");
                let term = c.term;
                c.step_down(term, &s.raft);
                c.leader = None;
            }
            (c.role != Role::Leader && Instant::now() >= c.election_deadline, lost)
        };
        if lost_quorum {
            s.fail_waiters();
        }
        // A halted server (binary too old for the cluster level) must not
        // lead: it can't apply the log.
        if start && s.halted().is_none() {
            election(&s).await;
        }
    }
}

async fn election(s: &MetaService) {
    let req = {
        let mut c = s.core.lock().unwrap();
        c.term += 1;
        c.role = Role::Candidate;
        c.voted_for = Some(s.raft.id);
        c.leader = None;
        c.election_deadline = Instant::now() + random_timeout(&s.raft);
        VoteReq { term: c.term, candidate: s.raft.id, last_log_index: c.last_index(), last_log_term: c.term_at(c.last_index()) }
    };
    s.persist_hard_state().await;
    tracing::debug!(term = req.term, "starting election");

    let mut votes = 1;
    let mut asks = tokio::task::JoinSet::new();
    for (i, url) in s.raft.peers.iter().enumerate() {
        if i as u32 == s.raft.id {
            continue;
        }
        let (http, url, req) = (s.http.clone(), format!("{url}/raft/vote"), req.clone());
        asks.spawn(async move {
            let r = http.post(url).json(&req).timeout(Duration::from_millis(250)).send().await.ok()?;
            r.json::<VoteResp>().await.ok()
        });
    }
    enum Outcome {
        Continue,
        SteppedDown,
        Over,
        Won,
    }
    while let Some(r) = asks.join_next().await {
        let Some(resp) = r.ok().flatten() else { continue };
        let outcome = {
            let mut c = s.core.lock().unwrap();
            if resp.term > c.term {
                c.step_down(resp.term, &s.raft);
                Outcome::SteppedDown
            } else if c.role != Role::Candidate || c.term != req.term {
                Outcome::Over
            } else if resp.granted {
                votes += 1;
                if votes >= s.raft.majority() {
                    become_leader(s, &mut c);
                    Outcome::Won
                } else {
                    Outcome::Continue
                }
            } else {
                Outcome::Continue
            }
        };
        match outcome {
            Outcome::Continue => {}
            Outcome::Over => return,
            Outcome::SteppedDown => {
                s.persist_hard_state().await;
                return;
            }
            Outcome::Won => {
                tracing::info!(id = s.raft.id, term = req.term, "elected leader");
                s.replicate.notify_waiters();
                // Commit everything from earlier terms by committing an
                // entry from ours (Raft §5.4.2).
                let _ = s.propose(Op::Noop).await;
                s.on_elected(req.term).await;
                return;
            }
        }
    }
}

fn become_leader(s: &MetaService, c: &mut Core) {
    c.role = Role::Leader;
    c.leader = Some(s.raft.id);
    let next = c.last_index() + 1;
    c.next_index = vec![next; s.raft.size()];
    c.match_index = vec![0; s.raft.size()];
    // Votes just came from a majority: count that as contact so the
    // quorum check doesn't fire before the first heartbeat round.
    c.contact = vec![Some(Instant::now()); s.raft.size()];
    c.leader_since = Instant::now();
    c.persisted = c.last_index();
    // Soft state from a previous leader is gone: start a lease grace period
    // so holders can re-claim before anyone new is granted one. Skipped if no
    // earlier leader can have granted leases: granting requires having
    // applied an entry from that leader's own term, which (being committed)
    // would be in our log. A freshly formatted cluster has none.
    s.leases.lock().unwrap().clear();
    let earlier_leader = c.snap_index > 0 || c.log.iter().any(|e| e.term < c.term);
    *s.started.lock().unwrap() = if earlier_leader { Instant::now() } else { Instant::now() - crate::LEASE_TTL };
}

/// Background driver: keeps one follower's log in sync with the leader's
/// (and doubles as the heartbeat).
pub(crate) async fn replicator(svc: Weak<MetaService>, peer: usize) {
    loop {
        let Some(s) = svc.upgrade() else { return };
        let notify = s.replicate.clone();
        let notified = notify.notified();
        enum Send {
            Append(AppendReq),
            Snapshot(u64), // term
        }
        let req = {
            let c = s.core.lock().unwrap();
            if c.role != Role::Leader {
                None
            } else if c.next_index[peer] <= c.snap_index {
                // The entries this follower needs were compacted away.
                Some(Send::Snapshot(c.term))
            } else {
                let next = c.next_index[peer].clamp(c.snap_index + 1, c.last_index() + 1);
                let end = c.last_index().min(next - 1 + MAX_BATCH as u64);
                let (a, b) = ((next - c.snap_index - 1) as usize, (end - c.snap_index) as usize);
                Some(Send::Append(AppendReq {
                    term: c.term,
                    leader: s.raft.id,
                    prev_index: next - 1,
                    prev_term: c.term_at(next - 1),
                    entries: c.log[a..b].to_vec(),
                    leader_commit: c.commit,
                }))
            }
        };
        let req = match req {
            Some(Send::Snapshot(term)) => {
                let blob = s.snapshot_blob.lock().unwrap().clone();
                let http = s.http.clone();
                let url = format!("{}/raft/snapshot", s.raft.peers[peer]);
                let leader = s.raft.id;
                drop(s);
                if let Some((index, sterm, data)) = blob {
                    let body = InstallSnapshotReq { term, leader, last_index: index, last_term: sterm, data: (*data).clone() };
                    let resp = async {
                        http.post(url).json(&body).timeout(Duration::from_secs(60)).send().await.ok()?.json::<AppendResp>().await.ok()
                    }
                    .await;
                    let Some(s) = svc.upgrade() else { return };
                    if let Some(r) = resp {
                        let mut c = s.core.lock().unwrap();
                        if r.term > c.term {
                            c.step_down(r.term, &s.raft);
                        } else if r.success && c.role == Role::Leader && c.term == term {
                            c.match_index[peer] = c.match_index[peer].max(index);
                            c.next_index[peer] = c.match_index[peer] + 1;
                            c.contact[peer] = Some(Instant::now());
                        }
                    }
                }
                continue;
            }
            Some(Send::Append(r)) => Some(r),
            None => None,
        };
        let heartbeat = s.raft.heartbeat;
        let Some(req) = req else {
            drop(s);
            let _ = tokio::time::timeout(heartbeat, notified).await;
            continue;
        };
        let url = format!("{}/raft/append", s.raft.peers[peer]);
        let sent = req.entries.len();
        let http = s.http.clone();
        drop(s); // don't keep the service alive across the network call
        let resp = async { http.post(url).json(&req).timeout(Duration::from_secs(2)).send().await.ok()?.json::<AppendResp>().await.ok() }.await;

        let Some(s) = svc.upgrade() else { return };
        let mut more = false;
        let mut stepped_down = false;
        if let Some(resp) = resp {
            let mut c = s.core.lock().unwrap();
            if resp.term > c.term {
                c.step_down(resp.term, &s.raft);
                s.fail_waiters();
                stepped_down = true;
            } else if c.role == Role::Leader && c.term == req.term {
                c.contact[peer] = Some(Instant::now());
                if resp.success {
                    c.match_index[peer] = c.match_index[peer].max(resp.index);
                    c.next_index[peer] = c.match_index[peer] + 1;
                    s.advance_commit(&mut c);
                    more = c.next_index[peer] <= c.last_index();
                } else {
                    c.next_index[peer] = resp.index.clamp(1, c.next_index[peer].saturating_sub(1).max(1));
                    more = true;
                }
            }
        }
        if stepped_down {
            s.persist_hard_state().await;
            continue;
        }
        if sent > 0 || more {
            s.apply_committed().await;
        }
        if !more {
            drop(s);
            let _ = tokio::time::timeout(heartbeat, notified).await;
        }
    }
}
