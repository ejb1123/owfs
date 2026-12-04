//! Reader caching with revoke on first write (W7, docs/design-posixfs.md
//! §2.4).
//!
//! With caching started (`PosixFs::start_caching`), every first open of a
//! file asks the leader for a **read grant**: while it's held, cached data
//! (our stripe cache and the kernel's page cache, FUSE `keep_cache`) stays
//! valid across opens. The first write asks for a **write grant**, which the
//! leader gives only after every other client gave its grant back. A client
//! gives one back when told to (a revoke, picked up by the long poll below):
//! flush buffered writes, drop cached data, tell the front end to drop its
//! page cache (`set_invalidator`), release.
//!
//! Without a grant (caching not started, a grant that timed out, a leader in
//! grace) everything works as close-to-open: cached data is revalidated by
//! the change counter on open.

use crate::{PosixFs, Result};
use owfs_client::ClientError;
use owfs_meta::fs::FsError;
use owfs_meta::lock_api::GrantReq;
pub use owfs_meta::lock_api::Grant;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

/// Called with an inode whose cached data must go (FUSE: inval_inode).
pub type Invalidator = Arc<dyn Fn(u64) + Send + Sync>;

impl PosixFs {
    /// Use cache grants (needs the `Arc` for the background revoke poll).
    /// Idempotent. A no-op on clusters without sessions.
    pub fn start_caching(self: &Arc<Self>) {
        if self.session.is_none() || self.caching.swap(true, Ordering::SeqCst) {
            return;
        }
        tokio::spawn(events_loop(Arc::downgrade(self)));
    }

    /// Register the front end's page-cache invalidation.
    pub fn set_invalidator(&self, f: Invalidator) {
        *self.invalidator.lock().unwrap() = Some(f);
    }

    /// May the front end keep `ino`'s cached pages across opens?
    pub async fn keep_cache(&self, ino: u64) -> bool {
        self.files.lock().await.get(&ino).is_some_and(|f| f.grant.is_some())
    }

    fn grant_req(&self, ino: u64, want: Grant) -> Option<GrantReq> {
        let s = self.session.as_ref()?;
        self.caching.load(Ordering::Relaxed).then(|| GrantReq { session: s.id(), ino, want })
    }

    /// First open on this client: try for a read grant (one bounded wait).
    pub(crate) async fn acquire_read_grant(&self, ino: u64) -> Option<Grant> {
        let req = self.grant_req(ino, Grant::Read)?;
        match self.meta.grant(&req).await {
            Ok(r) if r.granted => Some(Grant::Read),
            _ => None,
        }
    }

    /// Before the first write: the write grant (waits until every other
    /// client dropped its cache, or its session expired).
    pub(crate) async fn ensure_write_grant(&self, ino: u64) -> Result<()> {
        let Some(req) = self.grant_req(ino, Grant::Write) else { return Ok(()) };
        if self.files.lock().await.get(&ino).is_some_and(|f| f.grant == Some(Grant::Write)) {
            return Ok(());
        }
        loop {
            match self.meta.grant(&req).await {
                Ok(r) if r.granted => break,
                Ok(_) => continue, // holders asked; ask again
                Err(ClientError::Fs(FsError::Stale)) => {
                    // Session lost: no caching for this write, close-to-open.
                    return Ok(());
                }
                Err(e) => return Err(e.into()),
            }
        }
        if let Some(f) = self.files.lock().await.get_mut(&ino) {
            f.grant = Some(Grant::Write);
        }
        Ok(())
    }

    /// Give a grant back without being asked (cache full): the front end's
    /// pages go too, since nothing would tell it when they turn stale.
    pub(crate) async fn forget_cached(&self, ino: u64, had: Option<Grant>) {
        let inval = self.invalidator.lock().unwrap().clone();
        if let Some(f) = inval {
            f(ino);
        }
        if let (Some(g), Some(req)) = (had, self.grant_req(ino, Grant::Read)) {
            let _ = self.meta.grant_release(&GrantReq { want: g, ..req }).await;
        }
    }

    /// A revoke: flush, drop every cached byte of `ino`, release. With a
    /// kernel writeback cache, first make the kernel write its dirty pages
    /// back to us (invalidating does), while we still hold the grant, so
    /// they're in the flush rather than landing after the other client's
    /// write.
    pub(crate) async fn revoke(&self, ino: u64) {
        if self.opts.writeback {
            let inval = self.invalidator.lock().unwrap().clone();
            if let Some(f) = inval {
                // The kernel answers with WRITE requests that other workers
                // serve while this one waits.
                tokio::task::block_in_place(|| f(ino));
            }
        }
        let entry = self.files.lock().await.get(&ino).map(|f| (f.cache.clone(), f.grant));
        if let Some((cache, _)) = &entry {
            let mut c = cache.lock().await;
            if let Err(e) = c.flush().await {
                tracing::warn!(ino, error = %e, "flush on revoke failed; keeping the grant until it succeeds");
                return;
            }
            match self.open_data(ino).await {
                Ok(mut fresh) => {
                    fresh.set_refetch(self.ungranted(false));
                    *c = fresh;
                }
                Err(e) => tracing::debug!(ino, error = %e, "reopen after revoke (file gone?)"),
            }
        }
        {
            let mut files = self.files.lock().await;
            if let Some(f) = files.get_mut(&ino) {
                f.grant = None;
                if f.opens == 0 {
                    files.remove(&ino); // an idle cached file: nothing left to keep
                }
            }
        }
        let inval = self.invalidator.lock().unwrap().clone();
        if let Some(f) = inval {
            f(ino);
        }
        if let Some(req) = self.grant_req(ino, Grant::Read) {
            let _ = self.meta.grant_release(&req).await;
        }
    }

    /// The leader changed: grants from the old one are void. Drop every
    /// grant (and its cached data); the next open/write asks the new leader.
    async fn drop_all_grants(&self) {
        let inos: Vec<u64> = self.files.lock().await.iter().filter(|(_, f)| f.grant.is_some()).map(|(&i, _)| i).collect();
        for ino in inos {
            self.revoke(ino).await;
        }
    }
}

async fn events_loop(fs: Weak<PosixFs>) {
    let mut term = None;
    loop {
        // Hold only the metadata client while waiting, so dropping the
        // PosixFs ends this loop (and stops answering for it).
        let (meta, id) = {
            let Some(f) = fs.upgrade() else { return };
            let Some(id) = f.session.as_ref().map(|s| s.id()) else { return };
            (f.meta.clone(), id)
        };
        let polled = meta.session_events(id).await;
        let Some(f) = fs.upgrade() else { return };
        match polled {
            Ok(ev) => {
                if term.is_some_and(|t| t != ev.term) {
                    f.drop_all_grants().await;
                }
                term = Some(ev.term);
                for ino in ev.revoke {
                    f.revoke(ino).await;
                }
            }
            Err(e) => {
                tracing::debug!(error = %e, "revoke poll failed (retrying)");
                drop(f);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}
