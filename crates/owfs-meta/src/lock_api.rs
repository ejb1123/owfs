//! Client sessions and file locks, served by the metadata leader
//! (docs/design-posixfs.md §2). Soft state: nothing here is journaled.
//!
//! - A **session** is one client (a FUSE mount, a gateway). It's renewed
//!   every `LEASE_TTL / 3`; when it expires its locks go.
//! - **Leader change**: the new leader starts empty and in a **grace
//!   period** (`LEASE_TTL`, the same one write leases use). During grace,
//!   sessions renew themselves back into existence and re-send their locks
//!   with `reclaim`; new lock requests wait for grace to end. Every reply
//!   carries the leader's term, so clients know when to reclaim.
//! - Blocking requests (`wait`) wait here up to `MAX_WAIT`, then report the
//!   conflict and the client asks again.

use crate::access::Access::Read;
use crate::Caller;
use crate::fs::FsError;
use crate::locks::{would_deadlock, Lock, LockKind, LockTable, LockType, Owner, EOF};
use crate::{MetaError, MetaService, LEASE_TTL};
use axum::extract::State;
use axum::routing::post;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Longest a blocking lock request waits server-side before the client re-asks.
pub const MAX_WAIT: Duration = Duration::from_secs(12);

#[derive(Default)]
struct Inner {
    /// Leader term this state belongs to (reset when it changes).
    term: u64,
    /// session id -> expiry.
    sessions: HashMap<u64, Instant>,
    /// session id -> tenant, for sessions opened with a tenant token
    /// (tenancy): only that tenant may use them.
    tenants: HashMap<u64, u32>,
    locks: LockTable,
    /// Owners blocked in a waiting request -> owners they wait for.
    waiting: HashMap<Owner, Vec<Owner>>,
    /// Open references: ino -> session -> count. Unlinking an open file
    /// keeps it as an orphan until the last reference goes.
    opens: HashMap<u64, HashMap<u64, u32>>,
    /// Inodes whose last reference went: reap them if they're orphans.
    reap: Vec<u64>,
    /// After grace, orphans nobody reclaimed were queued for reaping.
    orphans_checked: bool,
    /// Cache grants (W7): ino -> session -> kind.
    grants: HashMap<u64, HashMap<u64, Grant>>,
    /// Revokes waiting for a session to pick them up: session -> inodes.
    revokes: HashMap<u64, std::collections::BTreeSet<u64>>,
}

impl Inner {
    /// Forget a session's open references; queue inodes nobody has open now.
    fn drop_grants(&mut self, session: u64) {
        self.grants.retain(|_, by| {
            by.remove(&session);
            !by.is_empty()
        });
        self.revokes.remove(&session);
    }

    fn drop_opens(&mut self, session: u64) {
        let mut gone = Vec::new();
        for (&ino, by) in self.opens.iter_mut() {
            if by.remove(&session).is_some() && by.is_empty() {
                gone.push(ino);
            }
        }
        for ino in gone {
            self.opens.remove(&ino);
            self.reap.push(ino);
        }
    }
}

/// The leader's session and lock state.
#[derive(Default)]
pub struct LockService {
    inner: Mutex<Inner>,
    /// Locks or grants were released (wakes waiting requests).
    changed: Notify,
    /// Revokes were queued (wakes `/session/events` long polls).
    events: Notify,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionReq {
    /// 0 to open a new session.
    #[serde(default)]
    pub id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionResp {
    pub id: u64,
    /// Renew at least this often (ms).
    pub renew_ms: u64,
    /// Leader term: when it changes, re-send locks with `reclaim`.
    pub term: u64,
    /// The leader is in its grace period (only reclaims are granted).
    pub grace: bool,
}

/// An open reference to an inode (a client has it open).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenReq {
    pub session: u64,
    pub ino: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockReq {
    pub ino: u64,
    pub owner: Owner,
    pub kind: LockKind,
    pub typ: LockType,
    pub start: u64,
    /// Last byte, inclusive (`u64::MAX`: to end of file).
    pub end: u64,
    #[serde(default)]
    pub pid: u32,
    /// F_SETLKW: wait (up to `MAX_WAIT` per request) for conflicts to go.
    #[serde(default)]
    pub wait: bool,
    /// Re-establishing a lock held before a leader change.
    #[serde(default)]
    pub reclaim: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockResp {
    pub granted: bool,
    /// The lock in the way (F_GETLK, NLM/NFSv4 "denied" replies).
    pub conflict: Option<Lock>,
    pub term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnlockReq {
    pub ino: u64,
    pub owner: Owner,
    pub kind: LockKind,
    #[serde(default)]
    pub start: u64,
    #[serde(default = "eof")]
    pub end: u64,
    /// Drop every lock of `owner` on the inode, both kinds (close).
    #[serde(default)]
    pub all: bool,
}

fn eof() -> u64 {
    EOF
}

impl LockService {
    /// Lock the state for the current leader term, resetting it if the term
    /// changed, and expiring dead sessions.
    fn state(&self, term: u64) -> std::sync::MutexGuard<'_, Inner> {
        let mut s = self.inner.lock().unwrap();
        if s.term != term {
            *s = Inner { term, ..Default::default() };
        }
        let now = Instant::now();
        let dead: Vec<u64> = s.sessions.iter().filter(|(_, &t)| t <= now).map(|(&id, _)| id).collect();
        let mut woke = false;
        for id in dead {
            s.sessions.remove(&id);
            s.tenants.remove(&id);
            woke |= !s.locks.remove_session(id).is_empty();
            woke |= s.grants.values().any(|by| by.contains_key(&id));
            s.drop_opens(id);
            s.drop_grants(id);
        }
        if woke {
            self.changed.notify_waiters();
        }
        s
    }
}

/// A cache grant (W7, docs/design-posixfs.md §2.4): what a client may
/// cache of a file. Read grants coexist; a write grant is exclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Grant {
    /// Data and attributes may be cached.
    Read,
    /// The only client with the file cached; may also buffer writes.
    Write,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrantReq {
    pub session: u64,
    pub ino: u64,
    pub want: Grant,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrantResp {
    /// False: holders haven't given theirs back yet (or the leader is in
    /// grace); ask again (they've been asked to).
    pub granted: bool,
    pub term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventsResp {
    /// Inodes whose grant this session must give back: flush, drop cached
    /// data, then `/grant/release`.
    pub revoke: Vec<u64>,
    pub term: u64,
}

/// How long `/session/events` waits for something to report.
pub const EVENTS_WAIT: Duration = Duration::from_secs(8);

impl MetaService {
    fn lock_term_grace(&self) -> Result<(u64, bool), MetaError> {
        self.check_read()?;
        let term = self.core.lock().unwrap().term;
        let started = *self.started.lock().unwrap();
        Ok((term, started.elapsed() < LEASE_TTL))
    }

    /// Is `ino` open on any client?
    pub(crate) fn is_open(&self, ino: u64) -> bool {
        let Ok((term, _)) = self.lock_term_grace() else { return true };
        self.locks.state(term).opens.contains_key(&ino)
    }

    /// Free orphans nobody has open any more (queued by closes and session
    /// expiry; after a new leader's grace, every unclaimed orphan).
    /// Returns the stripes they held, for the caller to delete (anything
    /// not deleted is collected by the scrub).
    async fn reap_orphans(&self) -> Vec<crate::fs::FreedStripe> {
        let mut freed = Vec::new();
        let Ok((term, grace)) = self.lock_term_grace() else { return freed };
        let mut queue = {
            let mut s = self.locks.state(term);
            std::mem::take(&mut s.reap)
        };
        if !grace {
            let check = {
                let mut s = self.locks.state(term);
                !std::mem::replace(&mut s.orphans_checked, true)
            };
            if check {
                queue.extend(self.fs.lock().await.orphans());
            }
        }
        for ino in queue {
            let orphan = self.fs.lock().await.get(ino).is_ok_and(|i| i.nlink == 0);
            if !orphan || self.is_open(ino) {
                continue;
            }
            match self.propose(crate::fs::Op::Reap { ino }).await {
                Ok(m) => freed.extend(m.freed),
                Err(e) => tracing::warn!(ino, error = %e, "reaping orphan failed (retried after the next close or leader change)"),
            }
        }
        freed
    }

    /// Register an open reference (also used to reclaim after a leader change).
    pub async fn open_ref(&self, req: &OpenReq) -> Result<(), MetaError> {
        let (term, _) = self.lock_term_grace()?;
        let mut s = self.locks.state(term);
        if !s.sessions.contains_key(&req.session) {
            return Err(FsError::Stale.into());
        }
        *s.opens.entry(req.ino).or_default().entry(req.session).or_default() += 1;
        Ok(())
    }

    /// Drop an open reference; an orphan with no references left is freed
    /// (returns its stripes for the client to delete).
    pub async fn close_ref(&self, req: &OpenReq) -> Result<Vec<crate::fs::FreedStripe>, MetaError> {
        let (term, _) = self.lock_term_grace()?;
        {
            let mut s = self.locks.state(term);
            if let Some(by) = s.opens.get_mut(&req.ino) {
                if let Some(n) = by.get_mut(&req.session) {
                    *n -= 1;
                    if *n == 0 {
                        by.remove(&req.session);
                    }
                }
                if by.is_empty() {
                    s.opens.remove(&req.ino);
                    s.reap.push(req.ino);
                }
            }
        }
        Ok(self.reap_orphans().await)
    }

    /// Open (id 0) or renew a session. Unknown ids are recreated during
    /// grace (reclaim after a leader change), refused (ESTALE) after it.
    pub async fn session_renew(&self, req: &SessionReq) -> Result<SessionResp, MetaError> {
        let r = self.session_renew_inner(req)?;
        self.reap_orphans().await;
        Ok(r)
    }

    fn session_renew_inner(&self, req: &SessionReq) -> Result<SessionResp, MetaError> {
        let (term, grace) = self.lock_term_grace()?;
        let mut s = self.locks.state(term);
        let id = match req.id {
            0 => loop {
                let id = rand::random::<u64>() >> 1;
                if id != 0 && !s.sessions.contains_key(&id) {
                    break id;
                }
            },
            id if s.sessions.contains_key(&id) || grace => id,
            _ => return Err(FsError::Stale.into()),
        };
        s.sessions.insert(id, Instant::now() + LEASE_TTL);
        Ok(SessionResp { id, renew_ms: (LEASE_TTL / 3).as_millis() as u64, term, grace })
    }

    /// Renew a session the root group handed out, creating it here if this
    /// group hasn't seen it (sharded metadata: a session's opens and locks
    /// live with each inode's group). Ids are random and bearer-like, so
    /// adopting one grants nothing a renewal wouldn't.
    pub async fn session_adopt(&self, req: &SessionReq) -> Result<SessionResp, MetaError> {
        if req.id == 0 {
            return Err(FsError::Invalid.into());
        }
        let r = {
            let (term, grace) = self.lock_term_grace()?;
            let mut s = self.locks.state(term);
            s.sessions.insert(req.id, Instant::now() + LEASE_TTL);
            SessionResp { id: req.id, renew_ms: (LEASE_TTL / 3).as_millis() as u64, term, grace }
        };
        self.reap_orphans().await;
        Ok(r)
    }

    /// Refuse (EACCES) a tenant using a session another tenant (or the
    /// cluster) opened. Unknown sessions pass: the request itself reports
    /// them (ESTALE).
    pub fn session_allowed(&self, c: &Caller, session: u64) -> Result<(), MetaError> {
        let Some(me) = c.0.tenant() else { return Ok(()) };
        let (term, _) = self.lock_term_grace()?;
        let s = self.locks.state(term);
        if !s.sessions.contains_key(&session) || s.tenants.get(&session) == Some(&me) {
            Ok(())
        } else {
            Err(FsError::Access.into())
        }
    }

    /// Record which tenant a session belongs to (on first renewal).
    fn tag_session(&self, c: &Caller, session: u64) -> Result<(), MetaError> {
        if let Some(me) = c.0.tenant() {
            let (term, _) = self.lock_term_grace()?;
            self.locks.state(term).tenants.entry(session).or_insert(me);
        }
        Ok(())
    }

    pub async fn session_close(&self, req: &SessionReq) -> Result<(), MetaError> {
        let (term, _) = self.lock_term_grace()?;
        {
            let mut s = self.locks.state(term);
            s.sessions.remove(&req.id);
            s.tenants.remove(&req.id);
            s.drop_opens(req.id);
            s.drop_grants(req.id);
            if !s.locks.remove_session(req.id).is_empty() {
                self.locks.changed.notify_waiters();
            }
        }
        self.reap_orphans().await;
        Ok(())
    }

    fn check_lock_req(r: &LockReq) -> Result<(), MetaError> {
        if r.start > r.end {
            return Err(FsError::Invalid.into());
        }
        Ok(())
    }

    /// F_GETLK: the lock that would block `req`, if any.
    pub fn lock_test(&self, req: &LockReq) -> Result<LockResp, MetaError> {
        Self::check_lock_req(req)?;
        let (term, _) = self.lock_term_grace()?;
        let s = self.locks.state(term);
        let conflict = s.locks.test(req.ino, &lock_of(req));
        Ok(LockResp { granted: conflict.is_none(), conflict, term })
    }

    /// F_SETLK / F_SETLKW / flock.
    pub async fn lock(&self, req: &LockReq) -> Result<LockResp, MetaError> {
        Self::check_lock_req(req)?;
        let deadline = Instant::now() + MAX_WAIT;
        let want = lock_of(req);
        loop {
            let (term, grace) = self.lock_term_grace()?;
            let notified = self.locks.changed.notified();
            {
                let mut s = self.locks.state(term);
                if !s.sessions.contains_key(&req.owner.session) {
                    return Err(FsError::Stale.into()); // session expired: its locks are gone
                }
                if !grace || req.reclaim {
                    match s.locks.set(req.ino, want.clone()) {
                        Ok(()) => {
                            s.waiting.remove(&req.owner);
                            return Ok(LockResp { granted: true, conflict: None, term });
                        }
                        Err(c) if !req.wait || Instant::now() >= deadline => {
                            s.waiting.remove(&req.owner);
                            return Ok(LockResp { granted: false, conflict: Some(c), term });
                        }
                        Err(_) => {
                            let holders: Vec<Owner> = s.locks.conflicts(req.ino, &want).into_iter().map(|l| l.owner).collect();
                            if req.kind == LockKind::Posix {
                                let waiting = &s.waiting;
                                if would_deadlock(&req.owner, &holders, |o| waiting.get(o).cloned().unwrap_or_default()) {
                                    s.waiting.remove(&req.owner);
                                    return Err(FsError::Deadlock.into());
                                }
                            }
                            s.waiting.insert(req.owner.clone(), holders);
                        }
                    }
                } else if !req.wait {
                    // Grace: new locks wait for reclaims; a non-blocking
                    // request is told "try again" like any conflict.
                    return Ok(LockResp { granted: false, conflict: None, term });
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            // Wake on any unlock, or periodically for grace end / expiries.
            let _ = tokio::time::timeout(left.min(Duration::from_secs(1)), notified).await;
        }
    }

    pub fn unlock(&self, req: &UnlockReq) -> Result<(), MetaError> {
        let (term, _) = self.lock_term_grace()?;
        let mut s = self.locks.state(term);
        let changed = if req.all {
            s.locks.remove_owner(req.ino, &req.owner)
        } else {
            if req.start > req.end {
                return Err(FsError::Invalid.into());
            }
            s.locks.remove(req.ino, &req.owner, req.kind, req.start, req.end)
        };
        if changed {
            self.locks.changed.notify_waiters();
        }
        Ok(())
    }

    /// Locks held on an inode (debugging, `owfsctl`).
    pub fn locks_of(&self, ino: u64) -> Result<Vec<Lock>, MetaError> {
        let (term, _) = self.lock_term_grace()?;
        Ok(self.locks.state(term).locks.locks(ino).to_vec())
    }
}

impl MetaService {
    /// Ask for a cache grant. Conflicting holders get a revoke; the request
    /// waits (up to `MAX_WAIT`) for them to release, or for their session
    /// to expire, so an unreachable reader delays a writer by at most the
    /// lease TTL. Write grants also wait out the grace period after a leader
    /// change, so every client has seen the new term (and dropped grants it
    /// held from the old leader) first.
    pub async fn grant(&self, req: &GrantReq) -> Result<GrantResp, MetaError> {
        let deadline = Instant::now() + MAX_WAIT;
        loop {
            let (term, grace) = self.lock_term_grace()?;
            let notified = self.locks.changed.notified();
            {
                let mut s = self.locks.state(term);
                if !s.sessions.contains_key(&req.session) {
                    return Err(FsError::Stale.into());
                }
                let others: Vec<(u64, Grant)> = s
                    .grants
                    .get(&req.ino)
                    .map(|by| by.iter().filter(|(&o, _)| o != req.session).map(|(&o, &g)| (o, g)).collect())
                    .unwrap_or_default();
                let blockers: Vec<u64> = others
                    .iter()
                    .filter(|(_, g)| req.want == Grant::Write || *g == Grant::Write)
                    .map(|(o, _)| *o)
                    .collect();
                let may = blockers.is_empty() && !(grace && req.want == Grant::Write);
                if may {
                    let by = s.grants.entry(req.ino).or_default();
                    let cur = by.get(&req.session).copied();
                    // Never downgrade a write grant by asking for read.
                    if cur != Some(Grant::Write) {
                        by.insert(req.session, req.want);
                    }
                    return Ok(GrantResp { granted: true, term });
                }
                let mut queued = false;
                for o in blockers {
                    queued |= s.revokes.entry(o).or_default().insert(req.ino);
                }
                if queued {
                    self.locks.events.notify_waiters();
                }
                if Instant::now() >= deadline {
                    return Ok(GrantResp { granted: false, term });
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            let _ = tokio::time::timeout(left.min(Duration::from_secs(1)), notified).await;
        }
    }

    /// Give a grant back (after a revoke, or on last close).
    pub fn grant_release(&self, req: &GrantReq) -> Result<(), MetaError> {
        let (term, _) = self.lock_term_grace()?;
        let mut s = self.locks.state(term);
        if let Some(by) = s.grants.get_mut(&req.ino) {
            by.remove(&req.session);
            if by.is_empty() {
                s.grants.remove(&req.ino);
            }
        }
        if let Some(r) = s.revokes.get_mut(&req.session) {
            r.remove(&req.ino);
        }
        self.locks.changed.notify_waiters();
        Ok(())
    }

    /// Long poll: revokes for this session (waits up to `EVENTS_WAIT`).
    /// Doubles as a renewal: a client polling here keeps its session alive.
    pub async fn session_events(&self, req: &SessionReq) -> Result<EventsResp, MetaError> {
        let deadline = Instant::now() + EVENTS_WAIT;
        loop {
            let (term, _) = self.lock_term_grace()?;
            let notified = self.locks.events.notified();
            {
                let mut s = self.locks.state(term);
                if !s.sessions.contains_key(&req.id) {
                    return Err(FsError::Stale.into());
                }
                s.sessions.insert(req.id, Instant::now() + LEASE_TTL);
                let revoke: Vec<u64> = s.revokes.get(&req.id).map(|r| r.iter().copied().collect()).unwrap_or_default();
                if !revoke.is_empty() || Instant::now() >= deadline {
                    return Ok(EventsResp { revoke, term });
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            let _ = tokio::time::timeout(left, notified).await;
        }
    }

    /// Current grants on an inode (tests, debugging).
    pub fn grants_of(&self, ino: u64) -> Result<Vec<(u64, Grant)>, MetaError> {
        let (term, _) = self.lock_term_grace()?;
        let s = self.locks.state(term);
        let mut v: Vec<(u64, Grant)> = s.grants.get(&ino).map(|by| by.iter().map(|(&o, &g)| (o, g)).collect()).unwrap_or_default();
        v.sort_by_key(|x| x.0);
        Ok(v)
    }
}

fn lock_of(r: &LockReq) -> Lock {
    let (start, end) = if r.kind == LockKind::Flock { (0, EOF) } else { (r.start, r.end) };
    Lock { owner: r.owner.clone(), kind: r.kind, typ: r.typ, start, end, pid: r.pid }
}

type Svc = State<Arc<MetaService>>;

pub(crate) fn routes() -> Router<Arc<MetaService>> {
    Router::new()
        .route(
            "/session",
            post(|State(s): Svc, c: Caller, Json(r): Json<SessionReq>| async move {
                s.session_allowed(&c, r.id)?;
                let resp = s.session_renew(&r).await?;
                s.tag_session(&c, resp.id)?;
                Ok::<_, MetaError>(Json(resp))
            }),
        )
        .route(
            "/session/adopt",
            post(|State(s): Svc, c: Caller, Json(r): Json<SessionReq>| async move {
                s.session_allowed(&c, r.id)?;
                let resp = s.session_adopt(&r).await?;
                s.tag_session(&c, resp.id)?;
                Ok::<_, MetaError>(Json(resp))
            }),
        )
        .route(
            "/session/close",
            post(|State(s): Svc, c: Caller, Json(r): Json<SessionReq>| async move {
                s.session_allowed(&c, r.id)?;
                s.session_close(&r).await.map(Json)
            }),
        )
        // Sessions are random 63-bit ids (bearer-like); everything naming an
        // inode is checked against the caller's tenant.
        .route(
            "/open",
            post(|State(s): Svc, c: Caller, Json(r): Json<OpenReq>| async move {
                s.allow(&c, Read(r.ino)).await?;
                s.session_allowed(&c, r.session)?;
                s.open_ref(&r).await.map(Json)
            }),
        )
        .route(
            "/close",
            post(|State(s): Svc, c: Caller, Json(r): Json<OpenReq>| async move {
                s.allow(&c, Read(r.ino)).await?;
                s.session_allowed(&c, r.session)?;
                s.close_ref(&r).await.map(Json)
            }),
        )
        .route(
            "/lock",
            post(|State(s): Svc, c: Caller, Json(r): Json<LockReq>| async move {
                s.allow(&c, Read(r.ino)).await?;
                s.session_allowed(&c, r.owner.session)?;
                s.lock(&r).await.map(Json)
            }),
        )
        .route(
            "/lock/test",
            post(|State(s): Svc, c: Caller, Json(r): Json<LockReq>| async move {
                s.allow(&c, Read(r.ino)).await?;
                s.session_allowed(&c, r.owner.session)?;
                s.lock_test(&r).map(Json)
            }),
        )
        .route(
            "/grant",
            post(|State(s): Svc, c: Caller, Json(r): Json<GrantReq>| async move {
                match r.want {
                    Grant::Read => s.allow(&c, Read(r.ino)).await?,
                    Grant::Write => s.allow(&c, crate::access::Access::Write(r.ino)).await?,
                }
                s.session_allowed(&c, r.session)?;
                s.grant(&r).await.map(Json)
            }),
        )
        .route(
            "/grant/release",
            post(|State(s): Svc, c: Caller, Json(r): Json<GrantReq>| async move {
                s.allow(&c, Read(r.ino)).await?;
                s.session_allowed(&c, r.session)?;
                s.grant_release(&r).map(Json)
            }),
        )
        .route(
            "/session/events",
            post(|State(s): Svc, c: Caller, Json(r): Json<SessionReq>| async move {
                s.session_allowed(&c, r.id)?;
                s.session_events(&r).await.map(Json)
            }),
        )
        .route(
            "/unlock",
            post(|State(s): Svc, c: Caller, Json(r): Json<UnlockReq>| async move {
                s.allow(&c, Read(r.ino)).await?;
                s.session_allowed(&c, r.owner.session)?;
                s.unlock(&r).map(Json)
            }),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::Layout;
    use crate::locks::Opaque;
    use owfs_blockio::blockdev::FileDevice;
    use owfs_blockio::ioq::{IoEngine, IoOptions};

    async fn svc(dir: &tempfile::TempDir) -> Arc<MetaService> {
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());
        let io = IoEngine::start(FileDevice::open(&p).unwrap(), IoOptions::default()).unwrap();
        Arc::new(MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 65536 }, &[]).await.unwrap())
    }

    fn req(session: u64, o: u8, typ: LockType, start: u64, end: u64, wait: bool) -> LockReq {
        LockReq { ino: 5, owner: Owner { session, owner: Opaque(vec![o]) }, kind: LockKind::Posix, typ, start, end, pid: o as u32, wait, reclaim: false }
    }

    #[tokio::test]
    async fn sessions_locks_and_waiting() {
        let dir = tempfile::tempdir().unwrap();
        let s = svc(&dir).await;
        let a = s.session_renew(&SessionReq { id: 0 }).await.unwrap();
        let b = s.session_renew(&SessionReq { id: 0 }).await.unwrap();
        assert!(!a.grace, "fresh cluster: no grace");
        assert!(s.lock(&req(a.id, 1, LockType::Write, 0, 99, false)).await.unwrap().granted);
        let r = s.lock(&req(b.id, 2, LockType::Read, 50, 60, false)).await.unwrap();
        assert!(!r.granted);
        assert_eq!(r.conflict.unwrap().pid, 1);
        assert_eq!(s.lock_test(&req(b.id, 2, LockType::Read, 100, 200, false)).unwrap().conflict, None);
        // A blocked waiter gets the lock as soon as it's released.
        let s2 = s.clone();
        let w = tokio::spawn(async move { s2.lock(&req(b.id, 2, LockType::Write, 0, 9, true)).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!w.is_finished());
        s.unlock(&UnlockReq { ino: 5, owner: req(a.id, 1, LockType::Write, 0, 0, false).owner, kind: LockKind::Posix, start: 0, end: 9, all: false }).unwrap();
        assert!(w.await.unwrap().unwrap().granted);
        // Deadlock: a holds 10-19 and waits for b's 0-9; b asking for 10-19 is EDEADLK.
        let s3 = s.clone();
        let wa = tokio::spawn(async move { s3.lock(&req(a.id, 1, LockType::Write, 0, 9, true)).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let r = s.lock(&req(b.id, 2, LockType::Write, 10, 19, true)).await;
        assert!(matches!(r, Err(MetaError::Fs(FsError::Deadlock))), "{r:?}");
        // Closing b's session releases its locks and wakes a.
        s.session_close(&SessionReq { id: b.id }).await.unwrap();
        assert!(wa.await.unwrap().unwrap().granted);
        assert!(matches!(s.lock(&req(b.id, 2, LockType::Read, 0, 0, false)).await, Err(MetaError::Fs(FsError::Stale))));
        assert!(matches!(s.session_renew(&SessionReq { id: b.id }).await, Err(MetaError::Fs(FsError::Stale))), "expired session can't come back after grace");
    }

    #[tokio::test]
    async fn adopted_sessions_renew() {
        let dir = tempfile::tempdir().unwrap();
        let s = svc(&dir).await;
        let id = 0x1234_5678_9abc;
        assert!(matches!(s.session_renew(&SessionReq { id }).await, Err(MetaError::Fs(FsError::Stale))), "unknown here");
        assert_eq!(s.session_adopt(&SessionReq { id }).await.unwrap().id, id);
        assert_eq!(s.session_renew(&SessionReq { id }).await.unwrap().id, id, "known once adopted");
        assert!(matches!(s.session_adopt(&SessionReq { id: 0 }).await, Err(MetaError::Fs(FsError::Invalid))));
    }

    #[tokio::test]
    async fn cache_grants_revoke_on_write() {
        let dir = tempfile::tempdir().unwrap();
        let s = svc(&dir).await;
        let a = s.session_renew(&SessionReq { id: 0 }).await.unwrap().id;
        let b = s.session_renew(&SessionReq { id: 0 }).await.unwrap().id;
        let c = s.session_renew(&SessionReq { id: 0 }).await.unwrap().id;
        let g = |session, want| GrantReq { session, ino: 9, want };
        // Readers share.
        assert!(s.grant(&g(a, Grant::Read)).await.unwrap().granted);
        assert!(s.grant(&g(b, Grant::Read)).await.unwrap().granted);
        // A writer waits until both readers have given theirs back.
        let s2 = s.clone();
        let w = tokio::spawn(async move { s2.grant(&g(c, Grant::Write)).await });
        let ev = s.session_events(&SessionReq { id: a }).await.unwrap();
        assert_eq!(ev.revoke, vec![9]);
        s.grant_release(&g(a, Grant::Read)).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!w.is_finished(), "b still holds a read grant");
        // b never answers: closing (or expiry of) its session drops it.
        assert_eq!(s.session_events(&SessionReq { id: b }).await.unwrap().revoke, vec![9]);
        s.session_close(&SessionReq { id: b }).await.unwrap();
        assert!(w.await.unwrap().unwrap().granted);
        assert_eq!(s.grants_of(9).unwrap(), vec![(c, Grant::Write)]);
        // A reader now revokes the writer.
        let s3 = s.clone();
        let r = tokio::spawn(async move { s3.grant(&g(a, Grant::Read)).await });
        assert_eq!(s.session_events(&SessionReq { id: c }).await.unwrap().revoke, vec![9]);
        s.grant_release(&g(c, Grant::Write)).unwrap();
        assert!(r.await.unwrap().unwrap().granted);
        // The revoke is gone once handled.
        let s4 = s.clone();
        let quiet = tokio::spawn(async move { s4.session_events(&SessionReq { id: c }).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!quiet.is_finished(), "nothing to report: the poll waits");
        quiet.abort();
    }

    #[tokio::test]
    async fn flock_and_close_release() {
        let dir = tempfile::tempdir().unwrap();
        let s = svc(&dir).await;
        let a = s.session_renew(&SessionReq { id: 0 }).await.unwrap().id;
        let mut f = req(a, 1, LockType::Write, 7, 8, false);
        f.kind = LockKind::Flock;
        assert!(s.lock(&f).await.unwrap().granted);
        assert_eq!(s.locks_of(5).unwrap()[0].end, EOF, "flock covers the file");
        assert!(s.lock(&req(a, 2, LockType::Write, 0, EOF, false)).await.unwrap().granted, "POSIX locks don't see flocks");
        s.unlock(&UnlockReq { ino: 5, owner: f.owner.clone(), kind: LockKind::Posix, start: 0, end: 0, all: true }).unwrap();
        assert_eq!(s.locks_of(5).unwrap().len(), 1);
    }
}
