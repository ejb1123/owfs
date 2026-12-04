//! Portmapper / rpcbind (program 100000): versions 2 (GETPORT) and 3/4
//! (GETADDR). `owfs-nfsd --portmap ADDR:111` answers for its own programs
//! when no system rpcbind runs, so stock clients (and the kernel's lockd)
//! find MOUNT, NFS, NLM and NSM without `port=` options. Also the client
//! side used for NLM callbacks and NSM notifications.

use crate::rpc::{Call, Client, Cred, Reply};
use crate::xdr::{Reader, Writer, XResult, XdrError};
use std::net::{IpAddr, SocketAddr};

pub const PROGRAM: u32 = 100000;
pub const IPPROTO_TCP: u32 = 6;

/// (program, version) pairs this server serves over TCP.
pub const SERVED: &[(u32, u32)] = &[
    (100003, 3),
    (100003, 4),
    (100005, 3),
    (100021, 4),
    (100024, 1),
];

fn served(prog: u32, vers: u32) -> bool {
    SERVED.iter().any(|&(p, v)| p == prog && (v == vers || vers == 0))
}

/// "h1.h2.h3.h4.p1.p2" (IPv4) or "addr.p1.p2" (IPv6).
pub fn uaddr(ip: IpAddr, port: u16) -> String {
    format!("{ip}.{}.{}", port >> 8, port & 0xff)
}

/// Answer one portmapper call for programs served on `port` at `ip`.
pub fn answer(call: &Call, ip: IpAddr, port: u16) -> Reply {
    let r: XResult<Vec<u8>> = (|| {
        let mut a = call.args();
        let mut w = Writer::new();
        match (call.vers, call.proc_) {
            (_, 0) => {}
            // SET / UNSET: we only answer for ourselves; refuse others.
            (2, 1) | (2, 2) | (3, 1) | (3, 2) | (4, 1) | (4, 2) => {
                w.bool(false);
            }
            (2, 3) => {
                let prog = a.u32()?;
                let vers = a.u32()?;
                let prot = a.u32()?;
                let _port = a.u32()?;
                w.u32(if prot == IPPROTO_TCP && served(prog, vers) { port as u32 } else { 0 });
            }
            (2, 4) => {
                for &(p, v) in SERVED {
                    w.bool(true).u32(p).u32(v).u32(IPPROTO_TCP).u32(port as u32);
                }
                w.bool(false);
            }
            // rpcbind GETADDR (3) and v4 GETVERSADDR (9).
            (3, 3) | (4, 3) | (4, 9) => {
                let prog = a.u32()?;
                let vers = a.u32()?;
                let netid = a.string_max(64)?;
                let _addr = a.string_max(256)?;
                let _owner = a.string_max(256)?;
                let ok = (netid == "tcp" || netid == "tcp6") && served(prog, vers);
                w.string(&if ok { uaddr(ip, port) } else { String::new() });
            }
            // rpcbind DUMP (4)
            (3, 4) | (4, 4) => {
                for &(p, v) in SERVED {
                    w.bool(true).u32(p).u32(v).string("tcp").string(&uaddr(ip, port)).string("owfs");
                }
                w.bool(false);
            }
            // GETTIME
            (3, 6) | (4, 6) => {
                let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
                w.u32(t as u32);
            }
            _ => return Err(XdrError),
        }
        Ok(w.into_inner())
    })();
    match r {
        Ok(b) => Reply::Success(b),
        Err(_) if matches!((call.vers, call.proc_), (2..=4, 0..=9)) => Reply::GarbageArgs,
        Err(_) => Reply::ProcUnavail,
    }
}

/// Ask `host`'s portmapper (TCP, normally port 111) where `prog`/`vers` listens.
pub async fn getport(host: IpAddr, pm_port: u16, prog: u32, vers: u32) -> std::io::Result<u16> {
    let mut c = tokio::time::timeout(std::time::Duration::from_secs(5), Client::connect(SocketAddr::new(host, pm_port)))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "portmapper connect"))??;
    let mut w = Writer::new();
    w.u32(prog).u32(vers).u32(IPPROTO_TCP).u32(0);
    let b = tokio::time::timeout(std::time::Duration::from_secs(5), c.call(PROGRAM, 2, 3, &Cred::None, &w.buf))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "portmapper call"))??;
    let port = Reader::new(&b).u32().map_err(|_| std::io::Error::other("bad GETPORT reply"))?;
    if port == 0 || port > u16::MAX as u32 {
        return Err(std::io::Error::new(std::io::ErrorKind::NotFound, format!("program {prog} v{vers} not registered on {host}")));
    }
    Ok(port as u16)
}

/// Register our programs with a system rpcbind at `rpcbind` (v2 SET), so
/// stock clients find us when rpcbind owns port 111.
pub async fn register(rpcbind: SocketAddr, port: u16) -> std::io::Result<()> {
    let mut c = Client::connect(rpcbind).await?;
    for &(p, v) in SERVED {
        let mut w = Writer::new();
        w.u32(p).u32(v).u32(IPPROTO_TCP).u32(port as u32);
        // Replace a stale registration from an earlier run.
        c.call(PROGRAM, 2, 2, &Cred::None, &w.buf).await?;
        let b = c.call(PROGRAM, 2, 1, &Cred::None, &w.buf).await?;
        if !Reader::new(&b).bool().unwrap_or(false) {
            return Err(std::io::Error::other(format!("rpcbind refused program {p} v{v}")));
        }
    }
    Ok(())
}

/// Remove our registrations from the system rpcbind (v2 UNSET), on
/// shutdown, so clients don't find a dead port.
pub async fn unregister(rpcbind: SocketAddr, port: u16) -> std::io::Result<()> {
    let mut c = Client::connect(rpcbind).await?;
    for &(p, v) in SERVED {
        let mut w = Writer::new();
        w.u32(p).u32(v).u32(IPPROTO_TCP).u32(port as u32);
        c.call(PROGRAM, 2, 2, &Cred::None, &w.buf).await?;
    }
    Ok(())
}

/// Resolve on SIGINT or SIGTERM (systemd stops services with SIGTERM).
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = term.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uaddrs() {
        assert_eq!(uaddr("127.0.0.1".parse().unwrap(), 2049), "127.0.0.1.8.1");
        assert!(served(100021, 4) && served(100003, 0) && !served(100003, 2));
    }
}
