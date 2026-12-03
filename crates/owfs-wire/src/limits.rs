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

/// Tokens that may be capabilities start with this (`owfs_auth::Capability`
/// format: `cap1.<tenant>.<fs-fs-...>.<ro>.<expires unix s>.<mac>`; a
/// chunk server test checks the two crates agree). Others are refused
/// without calling the verifier.
pub const CAPABILITY_PREFIX: &str = "cap1.";

/// Expiry (unix seconds) of a capability token, read without verifying
/// it: the client uses it to retire connections before the server would
/// close them.
pub fn capability_expiry(token: &str) -> Option<u64> {
    token.strip_prefix(CAPABILITY_PREFIX)?.split('.').nth(3)?.parse().ok()
}

/// When a client connection presenting `token` should stop taking new
/// requests: 3/4 of a capability's remaining life (None: never).
pub fn retire_at(token: Option<&str>) -> Option<Instant> {
    let exp = capability_expiry(token?)?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    Some(Instant::now() + Duration::from_secs(exp).saturating_sub(now) * 3 / 4)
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

    /// Time left until the grant runs out.
    pub fn remaining(&self) -> Duration {
        self.expires.saturating_duration_since(Instant::now())
    }
}

/// Grants seen on TCP handshakes, by RDMA token digest.
fn by_digest() -> &'static Mutex<HashMap<[u8; 32], Limit>> {
    static M: OnceLock<Mutex<HashMap<[u8; 32], Limit>>> = OnceLock::new();
    M.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Forget every recorded grant (tests: what a chunk server restart does).
#[cfg(test)]
pub(crate) fn forget_all() {
    by_digest().lock().unwrap().clear();
}

/// Verify a TCP handshake token that isn't the cluster token.
pub(crate) fn verify(presented: &[u8]) -> Option<Limit> {
    let v = VERIFIER.get()?;
    let token = std::str::from_utf8(presented).ok()?;
    if !token.starts_with(CAPABILITY_PREFIX) {
        return None;
    }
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

/// Tests: a verifier that trusts capability-shaped tokens without a MAC
/// (`cap1.<tenant>.<fs-fs|none>.<ro 0/1>.<expires unix s>.x`), and makes them.
#[cfg(test)]
pub(crate) mod test_caps {
    use super::*;

    fn now() -> u64 {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
    }

    pub(crate) fn install() {
        set_verifier(Box::new(|t: &str| {
            let mut f = t.strip_prefix(CAPABILITY_PREFIX)?.split('.');
            let _tenant = f.next()?;
            let fs = f.next()?;
            let filesystems = if fs == "none" { vec![] } else { fs.split('-').map(|x| x.parse().ok()).collect::<Option<Vec<u32>>>()? };
            let read_only = f.next()? == "1";
            let expires: u64 = f.next()?.parse().ok()?;
            (expires > now()).then(|| Grant { filesystems, read_only, ttl: Duration::from_secs(expires - now()) })
        }));
    }

    /// A token for filesystem `fs` valid for `secs` more seconds.
    pub(crate) fn token(fs: u32, read_only: bool, secs: u64) -> String {
        format!("{CAPABILITY_PREFIX}1.{fs}.{}.{}.x", read_only as u8, now() + secs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_is_readable_without_verifying() {
        assert_eq!(capability_expiry("cap1.3.1-5.0.1000.abcd"), Some(1000));
        assert_eq!(capability_expiry("cap1.3.none.1.77.x"), Some(77));
        assert_eq!(capability_expiry("the-cluster-token"), None);
        assert_eq!(capability_expiry("owfs1.4.secret"), None);
    }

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
