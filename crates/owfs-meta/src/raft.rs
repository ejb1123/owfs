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
//! - membership changes, one voter at a time (Raft thesis §4.1): the
//!   configuration travels in the log as `Op::ConfChange`, and a server uses
//!   the latest one in its log, committed or not. New servers join as
//!   learners (replicated to, not counted) and are promoted once caught up.
//!   Members have stable ids; the `--peer` list is only the bootstrap
//!   configuration (ids = positions). See docs/design-metashard.md.
//! - leadership transfer (`TimeoutNow`).
//!
//! Not yet: pre-vote.

use crate::fs::Op;
use crate::{MetaError, MetaService};
use crate::journal::HardState;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Weak;
use std::time::{Duration, Instant};

/// One replica in a group's configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    /// Stable for the group's lifetime (not a position).
    pub id: u32,
    /// Base URL of the server (for group 0, the server's URL).
    pub url: String,
    /// Voters elect and count toward commit; learners only receive the log.
    #[serde(default = "yes")]
    pub voter: bool,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone)]
pub struct RaftConfig {
    /// This server's index in `peers` (its member id in the bootstrap
    /// configuration).
    pub id: u32,
    /// Bootstrap configuration: base URLs of the metadata servers (same
    /// order on every server), all voters, ids = positions. Used until the
    /// log or a snapshot holds a `ConfChange`. Empty = standalone.
    pub peers: Vec<String>,
    /// This server's own URL (its identity in the configuration). Default:
    /// `peers[id]`.
    pub url: Option<String>,
    /// Start with an empty configuration, waiting to be added to an
    /// existing group (`owfsctl meta add`) instead of bootstrapping.
    pub join: bool,
    /// Which metadata group this replica belongs to (0 = the root group).
    pub group: crate::shard::GroupId,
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
            url: None,
            join: false,
            group: crate::shard::ROOT_GROUP,
            election_timeout: (Duration::from_millis(300), Duration::from_millis(600)),
            heartbeat: Duration::from_millis(75),
            compact_after: 50_000,
            max_level: crate::fs::MAX_LEVEL,
        }
    }

    /// This server's URL: its identity in the configuration.
    pub fn my_url(&self) -> String {
        match &self.url {
            Some(u) => u.trim_end_matches('/').to_string(),
            None => self.peers.get(self.id as usize).cloned().unwrap_or_default(),
        }
    }

    /// The configuration to use when neither the log nor a snapshot has one.
    pub fn bootstrap(&self) -> Vec<Member> {
        if self.join {
            vec![]
        } else if self.peers.is_empty() {
            vec![Member { id: self.id, url: self.my_url(), voter: true }]
        } else {
            self.peers.iter().enumerate().map(|(i, u)| Member { id: i as u32, url: u.clone(), voter: true }).collect()
        }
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
    /// Leader, per member id.
    pub next_index: HashMap<u32, u64>,
    pub match_index: HashMap<u32, u64>,
    /// Leader: last successful contact with each member.
    pub contact: HashMap<u32, Instant>,
    /// Configuration in effect: the latest `ConfChange` in the log, else
    /// `snap_config`.
    pub config: Vec<Member>,
    /// Log index of the entry that set `config` (0: from the snapshot or
    /// the bootstrap configuration).
    pub config_index: u64,
    /// Configuration as of the snapshot.
    pub snap_config: Vec<Member>,
    /// This server's URL (identity in the configuration).
    pub my_url: String,
    /// Leader URL from the last AppendEntries (when the leader isn't in
    /// our configuration yet, e.g. while joining).
    pub leader_hint: Option<String>,
    /// Follower: last time we heard from a valid leader.
    pub last_heard: Option<Instant>,
    /// Leader: when this term's leadership began.
    pub leader_since: Instant,
    pub election_deadline: Instant,
}

impl Core {
    pub fn new(
        cfg: &RaftConfig,
        snap_index: u64,
        snap_term: u64,
        snap_config: Option<Vec<Member>>,
        log: Vec<Entry>,
        hs: HardState,
    ) -> Self {
        let last = snap_index + log.len() as u64;
        let mut c = Self {
            role: Role::Follower,
            term: hs.term,
            voted_for: hs.voted_for,
            leader: None,
            commit: hs.commit.clamp(snap_index, last),
            applied: snap_index,
            persisted: last,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            contact: HashMap::new(),
            config: vec![],
            config_index: 0,
            snap_config: snap_config.unwrap_or_else(|| cfg.bootstrap()),
            my_url: cfg.my_url(),
            leader_hint: None,
            last_heard: None,
            leader_since: Instant::now(),
            election_deadline: Instant::now() + random_timeout(cfg),
            log,
            snap_index,
            snap_term,
        };
        c.recompute_config();
        // The only voter: lead right away, everything in the log is committed.
        if c.sole_voter() {
            c.role = Role::Leader;
            c.leader = c.me();
            c.commit = last;
        }
        c
    }

    /// Our member id in the current configuration.
    pub fn me(&self) -> Option<u32> {
        self.config.iter().find(|m| m.url == self.my_url).map(|m| m.id)
    }

    pub fn is_voter(&self) -> bool {
        self.config.iter().any(|m| m.url == self.my_url && m.voter)
    }

    fn sole_voter(&self) -> bool {
        let voters: Vec<_> = self.config.iter().filter(|m| m.voter).collect();
        voters.len() == 1 && voters[0].url == self.my_url
    }

    pub fn voters(&self) -> impl Iterator<Item = &Member> {
        self.config.iter().filter(|m| m.voter)
    }

    pub fn majority(&self) -> usize {
        self.voters().count() / 2 + 1
    }

    pub fn member(&self, id: u32) -> Option<&Member> {
        self.config.iter().find(|m| m.id == id)
    }

    /// The configuration in effect after the entry at `index`: the latest
    /// `ConfChange` at or before it, else the snapshot's.
    pub fn config_at(&self, index: u64) -> Vec<Member> {
        let upto = index.min(self.last_index());
        for i in (self.snap_index + 1..=upto).rev() {
            if let Op::ConfChange { members } = &self.entry(i).op {
                return members.clone();
            }
        }
        self.snap_config.clone()
    }

    /// Re-derive `config` after the log changed (append, truncate, snapshot).
    pub fn recompute_config(&mut self) {
        for i in (self.snap_index + 1..=self.last_index()).rev() {
            if let Op::ConfChange { members } = &self.entry(i).op {
                self.config = members.clone();
                self.config_index = i;
                return;
            }
        }
        self.config = self.snap_config.clone();
        self.config_index = 0;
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
    /// Leadership transfer: the old leader asked for this election, so
    /// voters don't ignore it for having heard from a live leader.
    #[serde(default)]
    pub transfer: bool,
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
    /// The leader's URL, for followers whose configuration doesn't list it
    /// yet (a server joining the group).
    #[serde(default)]
    pub leader_url: Option<String>,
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
    /// Configuration in effect (latest in the log).
    #[serde(default)]
    pub members: Vec<Member>,
    /// Index of the entry that set it (0: bootstrap or snapshot) and
    /// whether it has committed.
    #[serde(default)]
    pub config_index: u64,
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
    /// Configuration as of the snapshot (absent in snapshots from before
    /// membership changes: the bootstrap configuration).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub members: Option<Vec<Member>>,
}

/// `POST /raft/timeout_now`: the leader hands over; start an election now.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeoutNowReq {
    pub term: u64,
}

/// Membership of a group, with each member's replication state as the
/// leader sees it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MembersInfo {
    pub leader: Option<u32>,
    pub term: u64,
    pub commit: u64,
    pub config_index: u64,
    /// The latest configuration change has committed.
    pub committed: bool,
    pub members: Vec<MemberStatus>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberStatus {
    pub id: u32,
    pub url: String,
    pub voter: bool,
    /// Highest log index known stored there (leader's view).
    pub match_index: u64,
    /// Milliseconds since the leader last heard from it.
    pub last_contact_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddMemberReq {
    pub url: String,
    /// Leave it a learner (don't promote to voter).
    #[serde(default)]
    pub learner: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemberReq {
    pub id: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TransferReq {
    /// Target member id; default: the most up-to-date other voter.
    #[serde(default)]
    pub id: Option<u32>,
}

/// Max entries per AppendEntries request.
const MAX_BATCH: usize = 256;

impl MetaService {
    fn leader_url(&self, c: &Core) -> Option<String> {
        let l = c.leader?;
        c.member(l).map(|m| m.url.clone()).or_else(|| c.leader_hint.clone())
    }

    pub(crate) fn not_leader(&self) -> MetaError {
        let c = self.core.lock().unwrap();
        MetaError::NotLeader(if c.role == Role::Leader { None } else { self.leader_url(&c) })
    }

    pub fn status(&self) -> RaftStatus {
        let c = self.core.lock().unwrap();
        RaftStatus {
            id: c.me().unwrap_or(self.raft.id),
            role: c.role,
            term: c.term,
            leader: self.leader_url(&c),
            last_index: c.last_index(),
            commit: c.commit,
            applied: c.applied,
            snapshot_index: c.snap_index,
            max_level: self.raft.max_level,
            build: Some(owfs_core::format::BUILD.into()),
            members: c.config.clone(),
            config_index: c.config_index,
        }
    }

    /// Has a majority (counting ourselves) acknowledged us within `within`,
    /// and (if `since` is given) after that instant?
    fn has_quorum_contact(&self, c: &Core, within: Duration, since: Option<Instant>) -> bool {
        let me = c.me();
        let acks = c
            .voters()
            .filter(|m| {
                Some(m.id) == me
                    || c.contact.get(&m.id).is_some_and(|t| t.elapsed() < within && since.is_none_or(|s| *t > s))
            })
            .count();
        acks >= c.majority()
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
        if c.voters().count() > 1 && c.term_at(c.applied) != c.term {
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
        let home = op.home_ino();
        let r = self.propose_entry(op).await;
        if let (Some(ino), Ok(_)) = (home, &r) {
            self.note_write(ino);
        }
        r
    }

    async fn propose_entry(&self, op: Op) -> Result<crate::Mutated, MetaError> {
        let (index, term, rx) = {
            let _append = self.append_lock.lock().await;
            let term = {
                let c = self.core.lock().unwrap();
                if c.role != Role::Leader {
                    return Err(MetaError::NotLeader(self.leader_url(&c)));
                }
                c.term
            };
            let conf = match &op {
                Op::ConfChange { members } => Some(members.clone()),
                _ => None,
            };
            let entry = Entry { term, op };
            let index = self.journal.write(&serde_json::to_vec(&entry).expect("entry serializes")).await?;
            let (tx, rx) = tokio::sync::oneshot::channel();
            self.waiters.lock().unwrap().insert(index, (term, tx));
            let mut c = self.core.lock().unwrap();
            debug_assert_eq!(index, c.last_index() + 1);
            c.log.push(entry);
            if let Some(members) = conf {
                // A configuration takes effect as soon as it's in the log.
                c.config = members;
                c.config_index = index;
            }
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
        let me = c.me();
        let mut n = c.last_index();
        while n > c.commit {
            if c.term_at(n) == c.term {
                let stored = c
                    .voters()
                    .filter(|m| if Some(m.id) == me { c.persisted >= n } else { c.match_index.get(&m.id).is_some_and(|&x| x >= n) })
                    .count();
                if stored >= c.majority() {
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
            let raised = match &entry.op {
                Op::SetLevel { level } => Some(*level),
                Op::GlobalSync { global } => Some(global.level),
                _ => None,
            };
            if let Some(level) = raised {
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
            if let Op::BucketActivate { fs: f, buckets } = &entry.op {
                self.moved_in.lock().unwrap().push((*f, buckets.clone(), Instant::now()));
                self.moved_in.lock().unwrap().retain(|(_, _, t)| t.elapsed() < crate::LEASE_TTL * 2);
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
            if leader_alive && req.term > c.term && !req.transfer {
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
            if req.leader_url.is_some() {
                c.leader_hint = req.leader_url.clone();
            }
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
            c.recompute_config();
        }
        for e in to_append {
            match self.journal.write(&serde_json::to_vec(&e).expect("entry serializes")).await {
                Ok(_) => {
                    let mut c = self.core.lock().unwrap();
                    let conf = matches!(e.op, Op::ConfChange { .. });
                    c.log.push(e);
                    if conf {
                        c.recompute_config();
                    }
                }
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
        let (index, term, keep, members) = {
            let c = self.core.lock().unwrap();
            let index = c.applied;
            if index <= c.snap_index {
                return;
            }
            let keep: Vec<Vec<u8>> =
                ((index + 1)..=c.last_index()).map(|i| serde_json::to_vec(c.entry(i)).expect("entry serializes")).collect();
            (index, c.term_at(index), keep, c.config_at(index))
        };
        let blob = serde_json::to_string(&SnapshotBlob { term, fs: fs.snapshot(), members: Some(members.clone()) })
            .expect("snapshot serializes");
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
        c.snap_config = members;
        c.recompute_config();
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
        c.snap_config = blob.members.unwrap_or_else(|| self.raft.bootstrap());
        c.recompute_config();
        c.commit = req.last_index;
        c.applied = req.last_index;
        c.persisted = req.last_index;
        *self.snapshot_blob.lock().unwrap() = Some((req.last_index, req.last_term, std::sync::Arc::new(req.data)));
        tracing::info!(index = req.last_index, "installed snapshot from leader");
        AppendResp { term: req.term, success: true, index: req.last_index }
    }
}

/// Background driver: elections, heartbeats, and starting a replicator for
/// every other member of the configuration. Holds only a `Weak`, so dropping
/// the service stops it.
pub(crate) async fn ticker(svc: Weak<MetaService>) {
    let mut tick = tokio::time::interval(Duration::from_millis(15));
    loop {
        tick.tick().await;
        let Some(s) = svc.upgrade() else { return };
        let (start, lost_quorum, removed, spawn) = {
            let mut c = s.core.lock().unwrap();
            let lost = c.role == Role::Leader && !s.has_quorum_contact(&c, s.raft.election_timeout.1 * 2, None);
            if lost {
                // Can't reach a majority: stop accepting proposals that can
                // never commit, so clients move on to the new leader.
                tracing::warn!(group = s.raft.group, term = c.term, "lost contact with a majority; stepping down");
                let term = c.term;
                c.step_down(term, &s.raft);
                c.leader = None;
            }
            // A leader that removed itself (or demoted itself to learner)
            // leads until that configuration commits, then steps down.
            let removed = c.role == Role::Leader && !c.is_voter() && c.commit >= c.config_index;
            if removed {
                tracing::info!(term = c.term, "removed from the configuration; stepping down");
                let term = c.term;
                c.step_down(term, &s.raft);
                c.leader = None;
            }
            let me = c.me();
            let mut running = s.replicators.lock().unwrap();
            let spawn: Vec<u32> = c.config.iter().map(|m| m.id).filter(|&id| Some(id) != me && running.insert(id)).collect();
            drop(running);
            // Only voters campaign: learners and removed servers never do.
            (c.role != Role::Leader && c.is_voter() && Instant::now() >= c.election_deadline, lost, removed, spawn)
        };
        for id in spawn {
            tokio::spawn(replicator(svc.clone(), id));
        }
        if lost_quorum || removed {
            s.fail_waiters();
        }
        // A halted server (binary too old for the cluster level) must not
        // lead: it can't apply the log.
        if start && s.halted().is_none() {
            election(&s, false).await;
        }
    }
}

pub(crate) async fn election(s: &MetaService, transfer: bool) {
    let (req, peers) = {
        let mut c = s.core.lock().unwrap();
        let Some(me) = c.me().filter(|_| c.is_voter()) else { return };
        c.term += 1;
        c.role = Role::Candidate;
        c.voted_for = Some(me);
        c.leader = None;
        c.election_deadline = Instant::now() + random_timeout(&s.raft);
        let req = VoteReq {
            term: c.term,
            candidate: me,
            last_log_index: c.last_index(),
            last_log_term: c.term_at(c.last_index()),
            transfer,
        };
        let peers: Vec<String> = c.voters().filter(|m| m.id != me).map(|m| m.url.clone()).collect();
        (req, peers)
    };
    s.persist_hard_state().await;
    tracing::debug!(group = s.raft.group, term = req.term, "starting election");

    let mut votes = 1;
    enum Outcome {
        Continue,
        SteppedDown,
        Over,
        Won,
    }
    let mut outcome = Outcome::Continue;
    {
        let mut c = s.core.lock().unwrap();
        if votes >= c.majority() && c.role == Role::Candidate && c.term == req.term {
            become_leader(s, &mut c);
            outcome = Outcome::Won;
        }
    }
    let mut asks = tokio::task::JoinSet::new();
    if matches!(outcome, Outcome::Continue) {
        for url in peers {
            let (http, url, req) = (s.http.clone(), format!("{url}/raft/vote"), req.clone());
            asks.spawn(async move {
                let r = http.post(url).json(&req).timeout(Duration::from_millis(250)).send().await.ok()?;
                r.json::<VoteResp>().await.ok()
            });
        }
    }
    while matches!(outcome, Outcome::Continue) {
        let Some(r) = asks.join_next().await else { break };
        let Some(resp) = r.ok().flatten() else { continue };
        let mut c = s.core.lock().unwrap();
        outcome = if resp.term > c.term {
            c.step_down(resp.term, &s.raft);
            Outcome::SteppedDown
        } else if c.role != Role::Candidate || c.term != req.term {
            Outcome::Over
        } else if resp.granted {
            votes += 1;
            if votes >= c.majority() {
                become_leader(s, &mut c);
                Outcome::Won
            } else {
                Outcome::Continue
            }
        } else {
            Outcome::Continue
        };
    }
    match outcome {
        Outcome::Continue | Outcome::Over => {}
        Outcome::SteppedDown => s.persist_hard_state().await,
        Outcome::Won => {
            tracing::info!(group = s.raft.group, term = req.term, transfer, "elected leader");
            s.replicate.notify_waiters();
            // Commit everything from earlier terms by committing an
            // entry from ours (Raft §5.4.2).
            let _ = s.propose(Op::Noop).await;
            s.on_elected(req.term).await;
        }
    }
}

fn become_leader(s: &MetaService, c: &mut Core) {
    c.role = Role::Leader;
    c.leader = c.me();
    let next = c.last_index() + 1;
    let ids: Vec<u32> = c.config.iter().map(|m| m.id).collect();
    c.next_index = ids.iter().map(|&id| (id, next)).collect();
    c.match_index = ids.iter().map(|&id| (id, 0)).collect();
    // Votes just came from a majority: count that as contact so the
    // quorum check doesn't fire before the first heartbeat round.
    c.contact = ids.iter().map(|&id| (id, Instant::now())).collect();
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

/// Background driver: keeps one member's log in sync with the leader's (and
/// doubles as the heartbeat). Ends when the member leaves the configuration.
pub(crate) async fn replicator(svc: Weak<MetaService>, peer: u32) {
    loop {
        let Some(s) = svc.upgrade() else { return };
        let notify = s.replicate.clone();
        let notified = notify.notified();
        enum Send {
            Append(AppendReq),
            Snapshot(u64), // term
        }
        let (req, url) = {
            let mut c = s.core.lock().unwrap();
            let Some(url) = c.member(peer).map(|m| m.url.clone()) else {
                s.replicators.lock().unwrap().remove(&peer);
                return;
            };
            if c.role != Role::Leader {
                (None, url)
            } else {
                let last = c.last_index();
                let next = *c.next_index.entry(peer).or_insert(last + 1);
                if next <= c.snap_index {
                    // The entries this member needs were compacted away.
                    (Some(Send::Snapshot(c.term)), url)
                } else {
                    let next = next.clamp(c.snap_index + 1, last + 1);
                    let end = last.min(next - 1 + MAX_BATCH as u64);
                    let (a, b) = ((next - c.snap_index - 1) as usize, (end - c.snap_index) as usize);
                    let leader_url = Some(c.my_url.clone()).filter(|u| !u.is_empty());
                    let req = AppendReq {
                        term: c.term,
                        leader: c.me().unwrap_or(s.raft.id),
                        prev_index: next - 1,
                        prev_term: c.term_at(next - 1),
                        entries: c.log[a..b].to_vec(),
                        leader_commit: c.commit,
                        leader_url,
                    };
                    (Some(Send::Append(req)), url)
                }
            }
        };
        let req = match req {
            Some(Send::Snapshot(term)) => {
                let blob = s.snapshot_blob.lock().unwrap().clone();
                let http = s.http.clone();
                let leader = s.core.lock().unwrap().me().unwrap_or(s.raft.id);
                let heartbeat = s.raft.heartbeat;
                drop(s);
                let Some((index, sterm, data)) = blob else {
                    let _ = tokio::time::timeout(heartbeat, notified).await;
                    continue;
                };
                let body = InstallSnapshotReq { term, leader, last_index: index, last_term: sterm, data: (*data).clone() };
                let resp = async {
                    http.post(format!("{url}/raft/snapshot"))
                        .json(&body)
                        .timeout(Duration::from_secs(60))
                        .send()
                        .await
                        .ok()?
                        .json::<AppendResp>()
                        .await
                        .ok()
                }
                .await;
                let Some(s) = svc.upgrade() else { return };
                match resp {
                    Some(r) => {
                        let mut c = s.core.lock().unwrap();
                        if r.term > c.term {
                            c.step_down(r.term, &s.raft);
                        } else if r.success && c.role == Role::Leader && c.term == term {
                            let m = c.match_index.entry(peer).or_insert(0);
                            *m = (*m).max(index);
                            let m = *m;
                            c.next_index.insert(peer, m + 1);
                            c.contact.insert(peer, Instant::now());
                        }
                    }
                    None => {
                        drop(s);
                        let _ = tokio::time::timeout(heartbeat, notify.notified()).await;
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
        let sent = req.entries.len();
        let http = s.http.clone();
        drop(s); // don't keep the service alive across the network call
        let resp = async {
            http.post(format!("{url}/raft/append")).json(&req).timeout(Duration::from_secs(2)).send().await.ok()?.json::<AppendResp>().await.ok()
        }
        .await;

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
                c.contact.insert(peer, Instant::now());
                if resp.success {
                    let m = c.match_index.entry(peer).or_insert(0);
                    *m = (*m).max(resp.index);
                    let m = *m;
                    c.next_index.insert(peer, m + 1);
                    s.advance_commit(&mut c);
                    more = m < c.last_index();
                } else {
                    let cur = c.next_index.get(&peer).copied().unwrap_or(1);
                    c.next_index.insert(peer, resp.index.clamp(1, cur.saturating_sub(1).max(1)));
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

// ------------------------------------------------------------ membership

impl MetaService {
    /// The group's configuration and each member's replication state.
    pub fn members(&self) -> MembersInfo {
        let c = self.core.lock().unwrap();
        let leader = c.role == Role::Leader;
        let me = c.me();
        MembersInfo {
            leader: c.leader,
            term: c.term,
            commit: c.commit,
            config_index: c.config_index,
            committed: c.config_index <= c.commit,
            members: c
                .config
                .iter()
                .map(|m| MemberStatus {
                    id: m.id,
                    url: m.url.clone(),
                    voter: m.voter,
                    match_index: if Some(m.id) == me {
                        c.persisted.max(c.last_index().min(c.commit))
                    } else if leader {
                        c.match_index.get(&m.id).copied().unwrap_or(0)
                    } else {
                        0
                    },
                    last_contact_ms: if Some(m.id) == me {
                        Some(0)
                    } else if leader {
                        c.contact.get(&m.id).map(|t| t.elapsed().as_millis() as u64)
                    } else {
                        None
                    },
                })
                .collect(),
        }
    }

    /// Propose a new configuration (leader only). Enforces the single-server
    /// rules: the previous change has committed, this leader has committed
    /// an entry of its own term, and at most one voter is added or removed.
    async fn change_config(&self, members: Vec<Member>) -> Result<(), MetaError> {
        if self.fs.lock().await.level() < crate::fs::LEVEL_MEMBERSHIP {
            return Err(MetaError::Fs(crate::fs::FsError::NotSupported));
        }
        {
            let c = self.core.lock().unwrap();
            if c.role != Role::Leader {
                return Err(MetaError::NotLeader(self.leader_url(&c)));
            }
            if c.config_index > c.commit {
                return Err(MetaError::Membership("the previous membership change hasn't committed yet".into()));
            }
            if c.term_at(c.commit) != c.term {
                return Err(MetaError::Membership("new leader: retry once it has committed an entry".into()));
            }
            let old: std::collections::HashSet<u32> = c.voters().map(|m| m.id).collect();
            let new: std::collections::HashSet<u32> = members.iter().filter(|m| m.voter).map(|m| m.id).collect();
            if old.symmetric_difference(&new).count() > 1 {
                return Err(MetaError::Membership("change at most one voter at a time".into()));
            }
            if new.is_empty() {
                return Err(MetaError::Membership("a group needs at least one voter".into()));
            }
            let mut ids = std::collections::HashSet::new();
            let mut urls = std::collections::HashSet::new();
            if members.iter().any(|m| m.url.is_empty() || !ids.insert(m.id) || !urls.insert(m.url.clone())) {
                return Err(MetaError::Membership("member ids and urls must be unique and non-empty".into()));
            }
        }
        self.propose(Op::ConfChange { members }).await.map(|_| ())
    }

    /// Add a server: as a learner, then (unless `learner`) promote it once
    /// it has caught up with the commit index. Idempotent.
    pub async fn add_member(&self, url: &str, learner: bool) -> Result<MembersInfo, MetaError> {
        let url = url.trim_end_matches('/').to_string();
        let _one = self.conf_lock.lock().await;
        let (config, existing) = {
            let c = self.core.lock().unwrap();
            (c.config.clone(), c.config.iter().find(|m| m.url == url).cloned())
        };
        let id = match existing {
            Some(m) if m.voter || learner => return Ok(self.members()),
            Some(m) => m.id,
            None => {
                let id = config.iter().map(|m| m.id + 1).max().unwrap_or(0).max(self.raft.peers.len() as u32);
                let mut members = config.clone();
                members.push(Member { id, url: url.clone(), voter: false });
                self.change_config(members).await?;
                tracing::info!(id, %url, "added learner");
                if learner {
                    return Ok(self.members());
                }
                id
            }
        };
        // Wait until the learner holds everything committed so far (it then
        // can't stall commits when it starts counting).
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let (caught_up, leader) = {
                let c = self.core.lock().unwrap();
                (c.match_index.get(&id).is_some_and(|&m| m >= c.commit), c.role == Role::Leader)
            };
            if !leader {
                return Err(self.not_leader());
            }
            if caught_up {
                break;
            }
            if Instant::now() > deadline {
                return Err(MetaError::Membership(format!(
                    "{url} (member {id}) hasn't caught up; it stays a learner (is it running with --join?)"
                )));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let members: Vec<Member> = self
            .core
            .lock()
            .unwrap()
            .config
            .iter()
            .map(|m| Member { voter: m.voter || m.id == id, ..m.clone() })
            .collect();
        self.change_config(members).await?;
        tracing::info!(id, %url, "promoted to voter");
        Ok(self.members())
    }

    /// Remove a member (voter or learner). Removing the leader itself is
    /// allowed: it steps down once the change commits. Idempotent.
    pub async fn remove_member(&self, id: u32) -> Result<MembersInfo, MetaError> {
        let _one = self.conf_lock.lock().await;
        let config = self.core.lock().unwrap().config.clone();
        if !config.iter().any(|m| m.id == id) {
            return Ok(self.members());
        }
        let members: Vec<Member> = config.into_iter().filter(|m| m.id != id).collect();
        self.change_config(members).await?;
        tracing::info!(id, "removed member");
        Ok(self.members())
    }

    /// Hand leadership to `target` (default: the most up-to-date other
    /// voter): wait until it has our whole log, then tell it to campaign.
    pub async fn transfer_leadership(&self, target: Option<u32>) -> Result<MembersInfo, MetaError> {
        let deadline = Instant::now() + self.raft.election_timeout.1 * 4;
        let (id, url, term) = {
            let c = self.core.lock().unwrap();
            if c.role != Role::Leader {
                return Err(MetaError::NotLeader(self.leader_url(&c)));
            }
            let me = c.me();
            let pick = match target {
                Some(t) => c.voters().find(|m| m.id == t && Some(t) != me),
                None => c.voters().filter(|m| Some(m.id) != me).max_by_key(|m| c.match_index.get(&m.id).copied().unwrap_or(0)),
            };
            let Some(m) = pick else {
                return Err(MetaError::Membership("no other voter to hand leadership to".into()));
            };
            (m.id, m.url.clone(), c.term)
        };
        loop {
            let ready = {
                let c = self.core.lock().unwrap();
                if c.role != Role::Leader || c.term != term {
                    return Ok(self.members());
                }
                c.match_index.get(&id).is_some_and(|&m| m >= c.last_index())
            };
            if ready {
                break;
            }
            if Instant::now() > deadline {
                return Err(MetaError::Membership(format!("member {id} didn't catch up in time")));
            }
            self.replicate.notify_waiters();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = self
            .http
            .post(format!("{url}/raft/timeout_now"))
            .json(&TimeoutNowReq { term })
            .timeout(Duration::from_secs(2))
            .send()
            .await;
        while Instant::now() < deadline {
            {
                let c = self.core.lock().unwrap();
                if c.term > term || c.role != Role::Leader {
                    drop(c);
                    return Ok(self.members());
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Err(MetaError::Membership(format!("member {id} didn't take over")))
    }

    /// The leader asks us to take over: campaign now (if we're a voter and
    /// at least as current as its term).
    pub async fn handle_timeout_now(&self, req: TimeoutNowReq) {
        {
            let c = self.core.lock().unwrap();
            if req.term < c.term || !c.is_voter() || self.halted().is_some() {
                return;
            }
        }
        election(self, true).await;
    }
}
