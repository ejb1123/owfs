//! Client sessions and file locks (docs/design-posixfs.md §2).
//!
//! A `PosixFs` holds one session with the metadata leader, renewed in the
//! background. It mirrors the locks it holds, so when the leader changes
//! (the term in a renewal reply moves) it re-sends them with `reclaim`
//! during the new leader's grace period. Locks it can't get back (the
//! session expired while partitioned, or a reclaim was refused) mark their
//! inode **lost**: the next lock call there fails with EIO, since the file
//! may have changed under a lock the application thought it held.

use crate::{Errno, PosixFs, Result};
use owfs_client::meta::MetaClient;
use owfs_client::ClientError;
use owfs_meta::fs::FsError;
use owfs_meta::lock_api::{LockReq, UnlockReq};
pub use owfs_meta::locks::{Lock, LockKind, LockType, Opaque, Owner, EOF};
use owfs_meta::locks::LockTable;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

/// Outcome of a lock request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockOutcome {
    pub granted: bool,
    /// The lock in the way (None while the leader is in its grace period).
    pub conflict: Option<Lock>,
}

pub(crate) struct Session {
    meta: MetaClient,
    id: AtomicU64,
    term: AtomicU64,
    held: Mutex<LockTable>,
    /// (ino) whose locks were lost.
    lost: Mutex<HashSet<u64>>,
    /// Every inode we hold or held locks on (to walk the mirror).
    inos: Mutex<HashSet<u64>>,
    /// Inodes this client has open (re-registered after a leader change).
    pub(crate) opened: Mutex<HashSet<u64>>,
}

impl Session {
    pub(crate) async fn open(meta: MetaClient) -> std::result::Result<Arc<Self>, ClientError> {
        let r = meta.session(0).await?;
        let s = Arc::new(Self {
            meta,
            id: AtomicU64::new(r.id),
            term: AtomicU64::new(r.term),
            held: Default::default(),
            lost: Default::default(),
            inos: Default::default(),
            opened: Default::default(),
        });
        tokio::spawn(renew(Arc::downgrade(&s), Duration::from_millis(r.renew_ms.max(100))));
        Ok(s)
    }

    pub(crate) fn id(&self) -> u64 {
        self.id.load(Ordering::Relaxed)
    }

    fn owner(&self, owner: &[u8]) -> Owner {
        Owner { session: self.id(), owner: Opaque(owner.to_vec()) }
    }

    pub(crate) async fn close(&self) {
        let _ = self.meta.session_close(self.id()).await;
    }

    /// Every lock we hold, as reclaim requests.
    fn mirror(&self) -> Vec<(u64, Lock)> {
        let held = self.held.lock().unwrap();
        let inos: Vec<u64> = self.inos.lock().unwrap().iter().copied().collect();
        inos.into_iter().flat_map(|i| held.locks(i).iter().cloned().map(move |l| (i, l))).collect()
    }

    fn lose_all(&self) {
        let inos: Vec<u64> = self.inos.lock().unwrap().drain().collect();
        let mut held = self.held.lock().unwrap();
        for i in &inos {
            for l in held.locks(*i).to_vec() {
                held.remove_owner(*i, &l.owner);
            }
        }
        self.lost.lock().unwrap().extend(inos);
    }
}

/// Renew the session; reclaim after a leader change; start over (locks
/// lost) if it expired.
async fn renew(s: Weak<Session>, every: Duration) {
    loop {
        tokio::time::sleep(every).await;
        let Some(s) = s.upgrade() else { return };
        match s.meta.session(s.id()).await {
            Ok(r) => {
                if r.term != s.term.swap(r.term, Ordering::Relaxed) {
                    reclaim(&s).await;
                }
            }
            Err(ClientError::Fs(FsError::Stale)) => {
                tracing::warn!(session = s.id(), "metadata session expired: file locks lost");
                s.lose_all();
                if let Ok(r) = s.meta.session(0).await {
                    s.id.store(r.id, Ordering::Relaxed);
                    s.term.store(r.term, Ordering::Relaxed);
                    // Open files stay registered under the new session (an
                    // orphan reaped in between is gone: reads give ESTALE).
                    let opened: Vec<u64> = s.opened.lock().unwrap().iter().copied().collect();
                    for ino in opened {
                        let _ = s.meta.open_ref(s.id(), ino).await;
                    }
                }
            }
            Err(e) => tracing::debug!(error = %e, "session renewal failed (will retry)"),
        }
    }
}

async fn reclaim(s: &Session) {
    let opened: Vec<u64> = s.opened.lock().unwrap().iter().copied().collect();
    for ino in opened {
        if let Err(e) = s.meta.open_ref(s.id(), ino).await {
            tracing::warn!(ino, error = %e, "re-registering an open file failed");
        }
    }
    for (ino, l) in s.mirror() {
        let req = LockReq { ino, owner: l.owner.clone(), kind: l.kind, typ: l.typ, start: l.start, end: l.end, pid: l.pid, wait: false, reclaim: true };
        let ok = matches!(s.meta.lock(&req).await, Ok(r) if r.granted);
        if !ok {
            tracing::warn!(ino, "lock reclaim failed: lock lost");
            s.held.lock().unwrap().remove_owner(ino, &l.owner);
            s.lost.lock().unwrap().insert(ino);
        }
    }
}

impl PosixFs {
    fn session(&self) -> Result<&Arc<Session>> {
        self.session.as_ref().ok_or(Errno::ENOLCK)
    }

    fn check_lost(&self, ino: u64) -> Result<()> {
        let s = self.session()?;
        if s.lost.lock().unwrap().remove(&ino) {
            return Err(Errno::EIO);
        }
        Ok(())
    }

    /// Take a lock. `owner` is opaque (FUSE lock_owner, NFSv4 lock-owner,
    /// SMB handle). With `wait`, blocks until granted (F_SETLKW); without,
    /// returns the conflict (F_SETLK -> EAGAIN). EDEADLK if waiting would
    /// deadlock (POSIX locks).
    #[allow(clippy::too_many_arguments)]
    pub async fn lock(&self, ino: u64, owner: &[u8], kind: LockKind, typ: LockType, start: u64, end: u64, pid: u32, wait: bool) -> Result<LockOutcome> {
        self.check_lost(ino)?;
        let s = self.session()?;
        let req = LockReq { ino, owner: s.owner(owner), kind, typ, start, end, pid, wait, reclaim: false };
        loop {
            let r = self.meta.lock(&req).await?;
            if r.granted {
                {
                let mut held = s.held.lock().unwrap();
                let lock = Lock { owner: req.owner.clone(), kind, typ, start: if kind == LockKind::Flock { 0 } else { start }, end: if kind == LockKind::Flock { EOF } else { end }, pid };
                // Our mirror never conflicts with itself across owners
                // the server allowed; remove then set keeps it exact.
                held.remove(ino, &req.owner, kind, lock.start, lock.end);
                let _ = held.set(ino, lock);
                s.inos.lock().unwrap().insert(ino);
                }
                // Coherence: data cached before the lock may be stale.
                self.revalidate(ino).await;
                return Ok(LockOutcome { granted: true, conflict: None });
            }
            if !wait {
                return Ok(LockOutcome { granted: false, conflict: r.conflict });
            }
        }
    }

    /// F_GETLK: the lock that would block this request, if any.
    #[allow(clippy::too_many_arguments)]
    pub async fn test_lock(&self, ino: u64, owner: &[u8], kind: LockKind, typ: LockType, start: u64, end: u64, pid: u32) -> Result<Option<Lock>> {
        let s = self.session()?;
        let req = LockReq { ino, owner: s.owner(owner), kind, typ, start, end, pid, wait: false, reclaim: false };
        Ok(self.meta.lock_test(&req).await?.conflict)
    }

    /// Unlock a range (POSIX) or the flock. Buffered writes go out first,
    /// so whoever takes the lock next sees them.
    pub async fn unlock(&self, ino: u64, owner: &[u8], kind: LockKind, start: u64, end: u64) -> Result<()> {
        self.check_lost(ino)?;
        let s = self.session()?;
        self.flush_file(ino).await?;
        let o = s.owner(owner);
        self.meta.unlock(&UnlockReq { ino, owner: o.clone(), kind, start, end, all: false }).await?;
        s.held.lock().unwrap().remove(ino, &o, kind, start, end);
        Ok(())
    }

    /// Drop every lock `owner` holds on `ino` (close). Cheap when it holds none.
    pub async fn unlock_all(&self, ino: u64, owner: &[u8]) -> Result<()> {
        let Some(s) = self.session.as_ref() else { return Ok(()) };
        let o = s.owner(owner);
        let holds = s.held.lock().unwrap().locks(ino).iter().any(|l| l.owner == o);
        if !holds {
            return Ok(());
        }
        self.flush_file(ino).await?;
        self.meta.unlock(&UnlockReq { ino, owner: o.clone(), kind: LockKind::Posix, start: 0, end: EOF, all: true }).await?;
        s.held.lock().unwrap().remove_owner(ino, &o);
        Ok(())
    }

    /// First open of `ino` on this client: register it with the leader.
    pub(crate) async fn register_open(&self, ino: u64) -> Result<()> {
        if let Some(s) = &self.session {
            self.meta.open_ref(s.id(), ino).await?;
            s.opened.lock().unwrap().insert(ino);
        }
        Ok(())
    }

    /// Last close of `ino` on this client. If it was an orphan, it's freed now.
    pub(crate) async fn unregister_open(&self, ino: u64) {
        if let Some(s) = &self.session {
            s.opened.lock().unwrap().remove(&ino);
            match self.meta.close_ref(s.id(), ino).await {
                Ok(freed) if !freed.is_empty() => {
                    if let Err(e) = self.data.delete_freed(&freed).await {
                        tracing::warn!(error = %e, "failed to free a reaped file's stripes (scrub collects them)");
                    }
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(ino, error = %e, "close reference failed (reaped at session end)"),
            }
        }
    }

    /// The client's session id (gateways log it; tests use it).
    pub fn session_id(&self) -> Option<u64> {
        self.session.as_ref().map(|s| s.id())
    }

    /// Close the session: every lock this client holds is released.
    pub async fn shutdown(&self) {
        if let Some(p) = &self.packer {
            p.close().await;
        }
        if let Some(s) = &self.session {
            s.close().await;
        }
    }
}
