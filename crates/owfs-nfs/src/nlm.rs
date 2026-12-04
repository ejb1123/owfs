//! NFSv3 locking: NLM v4 (program 100021) and the NSM status monitor
//! (program 100024) on the NFS port.
//!
//! Locks go to `Vfs` byte-range locks, owned by `nlm:<caller_name>` /
//! `oh + svid`, so NLM, NFSv4 and SMB clients see each other's locks.
//! Blocking requests that conflict are answered BLOCKED and retried; when
//! one is granted the client is told with an NLM GRANTED callback (found
//! through its portmapper). If the callback fails the lock is dropped
//! again and the client's own retransmission picks it up.
//!
//! Restarts: with a state directory, the server remembers the hosts that
//! hold locks and its NSM state number. On start it bumps the state,
//! sends SM_NOTIFY to every remembered host (their lockd then reclaims),
//! and only accepts reclaims for one grace period. A client that reboots
//! sends us SM_NOTIFY, which drops its locks.

use crate::fh::Fh;
use crate::portmap;
use crate::rpc::{Call, Client, Cred, Reply};
use crate::xdr::{Reader, Writer, XResult, XdrError};
use crate::NfsServer;
use owfs_vfs::{Lock, LockKind, LockOwner, Vfs, VfsError};
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const PROGRAM: u32 = 100021;
pub const NSM_PROGRAM: u32 = 100024;

const GRANTED: u32 = 0;
const DENIED: u32 = 1;
const BLOCKED: u32 = 3;
const DENIED_GRACE_PERIOD: u32 = 4;
const ROFS: u32 = 6;
const STALE_FH: u32 = 7;
const FAILED: u32 = 9;

const GRACE: Duration = Duration::from_secs(90);
/// How often blocked locks are retried.
pub const RETRY: Duration = Duration::from_millis(500);
/// Blocked requests the client stopped asking about are forgotten.
const PENDING_TTL: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, PartialEq, Eq)]
struct NlmLock {
    caller: String,
    fh: Vec<u8>,
    oh: Vec<u8>,
    svid: i32,
    offset: u64,
    len: u64,
}

impl NlmLock {
    fn read(r: &mut Reader) -> XResult<Self> {
        Ok(NlmLock {
            caller: r.string_max(1024)?.to_string(),
            fh: r.opaque_max(64)?.to_vec(),
            oh: r.opaque_max(1024)?.to_vec(),
            svid: r.i32()?,
            offset: r.u64()?,
            len: r.u64()?,
        })
    }
    fn write(&self, w: &mut Writer) {
        w.string(&self.caller).opaque(&self.fh).opaque(&self.oh).i32(self.svid).u64(self.offset).u64(self.len);
    }
    fn owner(&self) -> LockOwner {
        let mut owner = self.oh.clone();
        owner.extend_from_slice(&self.svid.to_be_bytes());
        LockOwner { client: client_id(&self.caller), owner }
    }
    fn lock(&self, exclusive: bool) -> Lock {
        Lock { owner: self.owner(), kind: if exclusive { LockKind::Write } else { LockKind::Read }, start: self.offset, len: self.len }
    }
}

pub fn client_id(host: &str) -> Vec<u8> {
    format!("nlm:{host}").into_bytes()
}

struct Pending {
    peer: IpAddr,
    cookie: Vec<u8>,
    exclusive: bool,
    alock: NlmLock,
    ino: u64,
    last_asked: Instant,
}

#[derive(Default)]
struct State {
    pending: Vec<Pending>,
    /// caller_name → address, for SM_NOTIFY after our restart.
    hosts: BTreeMap<String, IpAddr>,
    grace_until: Option<Instant>,
}

pub struct Nlm {
    st: Mutex<State>,
    state_dir: Option<PathBuf>,
    /// Our NSM state number (odd while up).
    nsm_state: i32,
    hostname: String,
    /// Hosts to notify of our restart.
    to_notify: Mutex<Vec<(String, IpAddr)>>,
    /// Clients' portmapper port (111).
    pm_port: u16,
}

impl Nlm {
    pub fn new(state_dir: Option<PathBuf>, pm_port: u16) -> Self {
        let mut st = State::default();
        let mut nsm_state = 1;
        let mut to_notify = Vec::new();
        if let Some(d) = &state_dir {
            let prev: i32 = std::fs::read_to_string(d.join("nsm-state")).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0);
            nsm_state = if prev % 2 == 1 { prev + 2 } else { prev + 1 };
            let _ = std::fs::create_dir_all(d);
            let _ = std::fs::write(d.join("nsm-state"), format!("{nsm_state}\n"));
            if let Ok(text) = std::fs::read_to_string(d.join("nlm-hosts")) {
                for l in text.lines() {
                    if let Some((name, ip)) = l.split_once(' ') {
                        if let Ok(ip) = ip.trim().parse() {
                            to_notify.push((name.to_string(), ip));
                        }
                    }
                }
            }
            if !to_notify.is_empty() {
                st.grace_until = Some(Instant::now() + GRACE);
                tracing::info!(hosts = to_notify.len(), "NLM grace period: waiting for lock reclaims");
            }
        }
        let hostname = std::fs::read_to_string("/etc/hostname").map(|s| s.trim().to_string()).unwrap_or_else(|_| "owfs-nfs".into());
        Nlm { st: Mutex::new(st), state_dir, nsm_state, hostname, to_notify: Mutex::new(to_notify), pm_port }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn in_grace(&self) -> bool {
        let mut st = self.lock();
        match st.grace_until {
            Some(t) if Instant::now() < t => true,
            Some(_) => {
                st.grace_until = None;
                false
            }
            None => false,
        }
    }

    fn remember(&self, caller: &str, ip: IpAddr) {
        let mut st = self.lock();
        if st.hosts.get(caller) == Some(&ip) {
            return;
        }
        st.hosts.insert(caller.to_string(), ip);
        self.persist(&st);
    }

    fn forget(&self, caller: &str) {
        let mut st = self.lock();
        if st.hosts.remove(caller).is_some() {
            self.persist(&st);
        }
        st.pending.retain(|p| p.alock.caller != caller);
    }

    fn persist(&self, st: &State) {
        let Some(d) = &self.state_dir else { return };
        let text: String = st.hosts.iter().map(|(n, ip)| format!("{n} {ip}\n")).collect();
        let tmp = d.join("nlm-hosts.tmp");
        if let Err(e) = std::fs::write(&tmp, text).and_then(|_| std::fs::rename(&tmp, d.join("nlm-hosts"))) {
            tracing::warn!(error = %e, "can't save NLM host list");
        }
    }
}

fn res(cookie: &[u8], stat: u32) -> Vec<u8> {
    let mut w = Writer::new();
    w.opaque(cookie).u32(stat);
    w.into_inner()
}

impl<V: Vfs> NfsServer<V> {
    /// The file and the export it is in, checked for this client.
    async fn nlm_target(&self, call: &Call, fh: &[u8], write: bool) -> Result<u64, u32> {
        let fh = Fh::decode(fh).ok_or(STALE_FH)?;
        let ex = self.export(fh.export).ok_or(STALE_FH)?;
        if !ex.allows(call.peer.ip()) {
            return Err(FAILED);
        }
        if write && ex.cfg.read_only {
            return Err(ROFS);
        }
        let a = self.vfs.getattr(fh.ino).await.map_err(|_| STALE_FH)?;
        if a.generation != fh.generation {
            return Err(STALE_FH);
        }
        Ok(fh.ino)
    }

    pub(crate) async fn nlm4(&self, call: &Call) -> Reply {
        let r = match call.proc_ {
            0 => Ok(Vec::new()),
            1 => self.nlm_test(call).await,
            2 | 22 => self.nlm_lock(call, call.proc_ == 22).await,
            3 => self.nlm_cancel(call).await,
            4 => self.nlm_unlock(call).await,
            // GRANTED from a client: we're not a client.
            5 => {
                let mut a = call.args();
                a.opaque_max(1024).map(|c| res(c, DENIED))
            }
            // DOS share reservations: smbd enforces its own; accept.
            20 | 21 => {
                let mut a = call.args();
                (|| -> XResult<Vec<u8>> {
                    let cookie = a.opaque_max(1024)?.to_vec();
                    let mut w = Writer::new();
                    w.opaque(&cookie).u32(GRANTED).i32(0);
                    Ok(w.into_inner())
                })()
            }
            23 => {
                let mut a = call.args();
                (|| -> XResult<String> {
                    let name = a.string_max(1024)?.to_string();
                    a.i32()?;
                    Ok(name)
                })()
                .map(|name| {
                    self.nlm_free_all(name);
                    Vec::new()
                })
            }
            // The asynchronous _MSG/_RES variants aren't used over TCP by
            // Linux, FreeBSD or macOS clients.
            _ => return Reply::ProcUnavail,
        };
        match r {
            Ok(b) => Reply::Success(b),
            Err(XdrError) => Reply::GarbageArgs,
        }
    }

    fn nlm_free_all(&self, name: String) {
        tracing::info!(host = %name, "NLM: releasing all locks of a client");
        self.nlm.forget(&name);
        let vfs = self.vfs.clone();
        tokio::spawn(async move {
            let _ = vfs.unlock_client(&client_id(&name)).await;
        });
    }

    async fn nlm_test(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let cookie = a.opaque_max(1024)?.to_vec();
        let exclusive = a.bool()?;
        let alock = NlmLock::read(&mut a)?;
        if self.nlm.in_grace() {
            return Ok(res(&cookie, DENIED_GRACE_PERIOD));
        }
        let ino = match self.nlm_target(call, &alock.fh, false).await {
            Ok(i) => i,
            Err(s) => return Ok(res(&cookie, s)),
        };
        match self.vfs.test_lock(ino, alock.lock(exclusive)).await {
            Ok(None) => Ok(res(&cookie, GRANTED)),
            Ok(Some(h)) => {
                let mut w = Writer::new();
                w.opaque(&cookie).u32(DENIED).bool(h.kind == LockKind::Write);
                // svid: the last 4 bytes of an NLM owner; otherwise 0.
                let (oh, svid) = if h.owner.client.starts_with(b"nlm:") && h.owner.owner.len() >= 4 {
                    let n = h.owner.owner.len() - 4;
                    (h.owner.owner[..n].to_vec(), i32::from_be_bytes(h.owner.owner[n..].try_into().unwrap()))
                } else {
                    (h.owner.owner.clone(), 0)
                };
                w.i32(svid).opaque(&oh).u64(h.start).u64(h.len);
                Ok(w.into_inner())
            }
            Err(_) => Ok(res(&cookie, FAILED)),
        }
    }

    async fn nlm_lock(&self, call: &Call, nm: bool) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let cookie = a.opaque_max(1024)?.to_vec();
        let block = a.bool()? && !nm;
        let exclusive = a.bool()?;
        let alock = NlmLock::read(&mut a)?;
        let reclaim = a.bool()?;
        let _state = a.i32()?;
        let grace = self.nlm.in_grace();
        if grace && !reclaim {
            return Ok(res(&cookie, DENIED_GRACE_PERIOD));
        }
        let ino = match self.nlm_target(call, &alock.fh, exclusive).await {
            Ok(i) => i,
            Err(s) => return Ok(res(&cookie, s)),
        };
        if !nm {
            self.nlm.remember(&alock.caller, call.peer.ip());
        }
        match self.vfs.lock(ino, alock.lock(exclusive)).await {
            Ok(()) => {
                // A retransmitted request we had queued is done.
                self.nlm.lock().pending.retain(|p| !(p.alock == alock && p.ino == ino));
                Ok(res(&cookie, GRANTED))
            }
            Err(VfsError::LockConflict(_)) if block => {
                let mut st = self.nlm.lock();
                match st.pending.iter_mut().find(|p| p.alock == alock && p.ino == ino) {
                    Some(p) => {
                        p.last_asked = Instant::now();
                        p.cookie = cookie.clone();
                    }
                    None => st.pending.push(Pending {
                        peer: call.peer.ip(),
                        cookie: cookie.clone(),
                        exclusive,
                        alock,
                        ino,
                        last_asked: Instant::now(),
                    }),
                }
                Ok(res(&cookie, BLOCKED))
            }
            Err(VfsError::LockConflict(_)) => Ok(res(&cookie, DENIED)),
            Err(VfsError::Grace) => Ok(res(&cookie, DENIED_GRACE_PERIOD)),
            Err(_) => Ok(res(&cookie, FAILED)),
        }
    }

    async fn nlm_cancel(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let cookie = a.opaque_max(1024)?.to_vec();
        let _block = a.bool()?;
        let _exclusive = a.bool()?;
        let alock = NlmLock::read(&mut a)?;
        let mut st = self.nlm.lock();
        let before = st.pending.len();
        st.pending.retain(|p| p.alock != alock);
        Ok(res(&cookie, if st.pending.len() < before { GRANTED } else { DENIED }))
    }

    async fn nlm_unlock(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let cookie = a.opaque_max(1024)?.to_vec();
        let alock = NlmLock::read(&mut a)?;
        if self.nlm.in_grace() {
            return Ok(res(&cookie, DENIED_GRACE_PERIOD));
        }
        let ino = match self.nlm_target(call, &alock.fh, false).await {
            Ok(i) => i,
            Err(s) => return Ok(res(&cookie, s)),
        };
        let st = match self.vfs.unlock(ino, &alock.owner(), alock.offset, alock.len).await {
            Ok(()) => GRANTED,
            Err(_) => FAILED,
        };
        Ok(res(&cookie, st))
    }

    /// NSM: SM_NOTIFY from a client that rebooted drops its locks. The
    /// other procedures answer for a monitor that monitors nothing.
    pub(crate) async fn nsm1(&self, call: &Call) -> Reply {
        let mut a = call.args();
        let r: XResult<Vec<u8>> = match call.proc_ {
            0 => Ok(Vec::new()),
            // SM_STAT, SM_MON: stat_succ with our state.
            1 | 2 => {
                let mut w = Writer::new();
                w.u32(0).i32(self.nlm.nsm_state);
                Ok(w.into_inner())
            }
            3 | 4 => {
                let mut w = Writer::new();
                w.i32(self.nlm.nsm_state);
                Ok(w.into_inner())
            }
            5 => Ok(Vec::new()),
            6 => (|| -> XResult<String> {
                let name = a.string_max(1024)?.to_string();
                a.i32()?;
                Ok(name)
            })()
            .map(|name| {
                tracing::info!(host = %name, "NSM: client rebooted");
                self.nlm_free_all(name);
                Vec::new()
            }),
            _ => return Reply::ProcUnavail,
        };
        match r {
            Ok(b) => Reply::Success(b),
            Err(XdrError) => Reply::GarbageArgs,
        }
    }
}

/// Background work: retry blocked locks (GRANTED callbacks) and tell the
/// clients of a previous instance that we restarted.
pub fn spawn_tasks<V: Vfs>(srv: &Arc<NfsServer<V>>) {
    let weak = Arc::downgrade(srv);
    tokio::spawn(async move {
        let notify = match weak.upgrade() {
            Some(s) => std::mem::take(&mut *s.nlm.to_notify.lock().unwrap()),
            None => return,
        };
        if let Some(s) = weak.upgrade() {
            for (name, ip) in notify {
                let (me, state, pm) = (s.nlm.hostname.clone(), s.nlm.nsm_state, s.nlm.pm_port);
                tokio::spawn(async move {
                    match sm_notify(ip, pm, &me, state).await {
                        Ok(()) => tracing::info!(host = %name, "sent SM_NOTIFY"),
                        Err(e) => tracing::warn!(host = %name, error = %e, "SM_NOTIFY failed"),
                    }
                });
            }
        }
        loop {
            tokio::time::sleep(RETRY).await;
            let Some(s) = weak.upgrade() else { return };
            s.retry_blocked().await;
        }
    });
}

async fn sm_notify(host: IpAddr, pm: u16, me: &str, state: i32) -> std::io::Result<()> {
    let port = portmap::getport(host, pm, NSM_PROGRAM, 1).await?;
    let mut c = Client::connect(SocketAddr::new(host, port)).await?;
    let mut w = Writer::new();
    w.string(me).i32(state);
    c.call(NSM_PROGRAM, 1, 6, &Cred::None, &w.buf).await?;
    Ok(())
}

async fn granted_callback(p: &Pending, pm: u16) -> std::io::Result<u32> {
    let port = portmap::getport(p.peer, pm, PROGRAM, 4).await?;
    let mut c = tokio::time::timeout(Duration::from_secs(5), Client::connect(SocketAddr::new(p.peer, port)))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "callback connect"))??;
    let mut w = Writer::new();
    w.opaque(&p.cookie).bool(p.exclusive);
    p.alock.write(&mut w);
    let b = tokio::time::timeout(Duration::from_secs(5), c.call(PROGRAM, 4, 5, &Cred::None, &w.buf))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "callback"))??;
    let mut r = Reader::new(&b);
    r.opaque().map_err(|_| std::io::Error::other("bad GRANTED reply"))?;
    r.u32().map_err(|_| std::io::Error::other("bad GRANTED reply"))
}

impl<V: Vfs> NfsServer<V> {
    async fn retry_blocked(&self) {
        let now = Instant::now();
        let candidates: Vec<Pending> = {
            let mut st = self.nlm.lock();
            st.pending.retain(|p| now - p.last_asked < PENDING_TTL);
            st.pending
                .iter()
                .map(|p| Pending {
                    peer: p.peer,
                    cookie: p.cookie.clone(),
                    exclusive: p.exclusive,
                    alock: p.alock.clone(),
                    ino: p.ino,
                    last_asked: p.last_asked,
                })
                .collect()
        };
        for p in candidates {
            if self.vfs.lock(p.ino, p.alock.lock(p.exclusive)).await.is_err() {
                continue;
            }
            self.nlm.lock().pending.retain(|x| !(x.alock == p.alock && x.ino == p.ino));
            match granted_callback(&p, self.nlm.pm_port).await {
                Ok(GRANTED) => tracing::debug!(host = %p.alock.caller, "NLM GRANTED delivered"),
                other => {
                    // The client didn't take it: release, and let its
                    // retransmitted LOCK find the range free.
                    tracing::info!(host = %p.alock.caller, result = ?other.map_err(|e| e.to_string()), "NLM GRANTED not accepted");
                    let _ = self.vfs.unlock(p.ino, &p.alock.owner(), p.alock.offset, p.alock.len).await;
                }
            }
        }
    }
}
