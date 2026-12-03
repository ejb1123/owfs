//! Limited (tenant) data-path connections. See docs/design-tenancy.md,
//! "Round 4: data path in detail".
//!
//! A connection whose handshake token isn't the cluster token may still be
//! accepted if the process installed a [`Verifier`] (the chunk server does,
//! checking `owfs_auth::Capability` signatures) and it accepts the token.
//! Such a connection is limited to chunks of some filesystems (a chunk's
//! filesystem is `ChunkId.inode >> 40`), maybe read-only, until an expiry.
//! Connections with the cluster token are never limited and take exactly
//! the old path.
//!
//! RDMA connect requests carry only a digest of the token, so a TCP
//! handshake that verifies a capability also records it by that digest;
//! the RDMA connect that follows (clients learn the RDMA endpoint from the
//! TCP handshake) is matched against those records.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

/// What a verified token allows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grant {
    /// Filesystem ids (`inode >> 40`) whose chunks may be touched.
    pub filesystems: Vec<u32>,
    pub read_only: bool,
    /// How much longer the grant is valid.
    pub ttl: Duration,
}

/// Decides whether a presented (non-cluster) token grants limited access.
pub type Verifier = Box<dyn Fn(&str) -> Option<Grant> + Send + Sync>;

static VERIFIER: OnceLock<Verifier> = OnceLock::new();

/// Install the process-wide verifier (once; later calls are ignored).
pub fn set_verifier(v: Verifier) {
    let _ = VERIFIER.set(v);
}

/// A limited connection's rights, fixed at its handshake.
#[derive(Debug, Clone)]
pub struct Limit {
    filesystems: Vec<u32>,
    read_only: bool,
    expires: Instant,
}

/// Verdict for one request on a limited connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Allow,
    Deny,
    /// The grant ran out: close the connection (the client reconnects with
    /// a fresh capability).
    Expired,
}

impl Limit {
    fn new(g: Grant) -> Self {
        Self { filesystems: g.filesystems, read_only: g.read_only, expires: Instant::now() + g.ttl }
    }

    /// May request `op` (1 PUT, 2 GET, 3 DELETE, 4 GET_RANGE) touch a chunk
    /// of `inode`?
    pub fn check(&self, op: u8, inode: u64) -> Verdict {
        if Instant::now() >= self.expires {
            return Verdict::Expired;
        }
        let writes = matches!(op, 1 | 3);
        if (writes && self.read_only) || !self.filesystems.contains(&((inode >> 40) as u32)) {
            Verdict::Deny
        } else {
            Verdict::Allow
        }
    }

    pub fn expired(&self) -> bool {
        Instant::now() >= self.expires
    }
}

/// Grants seen on TCP handshakes, by RDMA token digest.
fn by_digest() -> &'static Mutex<HashMap<[u8; 32], Limit>> {
    static M: OnceLock<Mutex<HashMap<[u8; 32], Limit>>> = OnceLock::new();
    M.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Verify a TCP handshake token that isn't the cluster token.
pub(crate) fn verify(presented: &[u8]) -> Option<Limit> {
    let v = VERIFIER.get()?;
    let token = std::str::from_utf8(presented).ok()?;
    let limit = Limit::new(v(token)?);
    let mut m = by_digest().lock().unwrap();
    m.retain(|_, l| !l.expired());
    m.insert(crate::rdma::proto::token_digest(Some(token)), limit.clone());
    Some(limit)
}

/// The grant behind an RDMA connect's token digest, if a TCP handshake
/// verified that token and it hasn't expired.
pub fn for_digest(digest: &[u8; 32]) -> Option<Limit> {
    by_digest().lock().unwrap().get(digest).filter(|l| !l.expired()).cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_confine_and_expire() {
        let l = Limit::new(Grant { filesystems: vec![3], read_only: false, ttl: Duration::from_secs(60) });
        assert_eq!(l.check(1, (3 << 40) | 9), Verdict::Allow);
        assert_eq!(l.check(2, 9), Verdict::Deny, "default filesystem");
        assert_eq!(l.check(4, (4 << 40) | 9), Verdict::Deny);
        let ro = Limit::new(Grant { filesystems: vec![3], read_only: true, ttl: Duration::from_secs(60) });
        assert_eq!(ro.check(2, (3 << 40) | 9), Verdict::Allow);
        assert_eq!(ro.check(4, (3 << 40) | 9), Verdict::Allow);
        assert_eq!(ro.check(1, (3 << 40) | 9), Verdict::Deny);
        assert_eq!(ro.check(3, (3 << 40) | 9), Verdict::Deny);
        let old = Limit::new(Grant { filesystems: vec![3], read_only: false, ttl: Duration::ZERO });
        assert_eq!(old.check(2, (3 << 40) | 9), Verdict::Expired);
    }
}
