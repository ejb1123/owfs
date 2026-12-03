//! Cluster event log: what happened (node down, rebuild finished, leader
//! elected...), durable in the replicated metadata state and bounded to the
//! newest [`EVENT_CAP`] events. Appended with `Op::Event` (cluster feature
//! level [`LEVEL_EVENTS`]); read with `GET /events` and `owfsctl events`.
//! Design: `docs/design-observability.md`.

use serde::{Deserialize, Serialize};

/// Cluster feature level that adds `Op::Event` (placeholder: the main
/// session assigns the real number at merge time; see LEVELS.md).
pub const LEVEL_EVENTS: u32 = 11;

/// Events kept; older ones are dropped as new ones arrive.
pub const EVENT_CAP: usize = 10_000;

/// Limits that keep one event small (checked at apply time).
pub const MAX_KIND: usize = 64;
pub const MAX_SOURCE: usize = 128;
pub const MAX_MESSAGE: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    #[default]
    Info,
    Warning,
    Critical,
}

impl Severity {
    pub fn as_str(self) -> &'static str {
        match self {
            Severity::Info => "info",
            Severity::Warning => "warning",
            Severity::Critical => "critical",
        }
    }
}

impl std::str::FromStr for Severity {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "info" => Ok(Severity::Info),
            "warning" | "warn" => Ok(Severity::Warning),
            "critical" | "crit" => Ok(Severity::Critical),
            _ => Err(format!("unknown severity {s:?} (info, warning, critical)")),
        }
    }
}

/// An event as proposed (`POST /events` body and `Op::Event` payload).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewEvent {
    /// Unix time in seconds. 0 = filled in by the metadata leader.
    #[serde(default)]
    pub time: i64,
    #[serde(default)]
    pub severity: Severity,
    /// Machine-readable kind, see [`kind`].
    pub kind: String,
    /// Who reported it: "manager", "meta-0", "owfs-ublk@host"...
    #[serde(default)]
    pub source: String,
    /// The node (chunk server id) it is about, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<u32>,
    /// The volume/file (inode) it is about, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ino: Option<u64>,
    #[serde(default)]
    pub message: String,
}

impl NewEvent {
    pub fn new(severity: Severity, kind: &str, source: &str, message: impl Into<String>) -> Self {
        Self { time: 0, severity, kind: kind.into(), source: source.into(), node: None, ino: None, message: message.into() }
    }
    pub fn node(mut self, id: u32) -> Self {
        self.node = Some(id);
        self
    }
    pub fn ino(mut self, ino: u64) -> Self {
        self.ino = Some(ino);
        self
    }
    /// Within the size limits?
    pub fn valid(&self) -> bool {
        !self.kind.is_empty()
            && self.kind.len() <= MAX_KIND
            && self.source.len() <= MAX_SOURCE
            && self.message.len() <= MAX_MESSAGE
    }
}

/// A recorded event: [`NewEvent`] plus its sequence number in the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    /// Position in the log, from 1, increasing, never reused.
    pub seq: u64,
    #[serde(flatten)]
    pub ev: NewEvent,
}

/// `GET /events` answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventPage {
    pub events: Vec<Event>,
    /// Sequence number of the newest event (0 = none yet): pass it as
    /// `since` to get only newer events next time.
    pub last_seq: u64,
    /// The log is enabled (cluster at `LEVEL_EVENTS` or above).
    pub enabled: bool,
}

/// Well-known event kinds. Others are allowed; keep them snake_case.
pub mod kind {
    pub const NODE_ADDED: &str = "node_added";
    pub const NODE_UP: &str = "node_up";
    pub const NODE_DOWN: &str = "node_down";
    pub const NODE_OUT: &str = "node_out";
    pub const NODE_DOMAIN: &str = "node_domain";
    pub const DRIVE_FAILED: &str = "drive_failed";
    pub const DRIVE_ADDED: &str = "drive_added";
    pub const DRIVE_REMOVED: &str = "drive_removed";
    pub const REBUILD_START: &str = "rebuild_start";
    pub const REBUILD_DONE: &str = "rebuild_done";
    pub const REPAIR_STUCK: &str = "repair_stuck";
    pub const REBALANCE: &str = "rebalance";
    pub const SCRUB_DONE: &str = "scrub_done";
    pub const CORRUPTION: &str = "corruption";
    pub const LEADER_ELECTED: &str = "leader_elected";
    pub const LEVEL_RAISED: &str = "level_raised";
    pub const LEASE_TAKEOVER: &str = "lease_takeover";
    pub const MANAGER_STARTED: &str = "manager_started";
}
