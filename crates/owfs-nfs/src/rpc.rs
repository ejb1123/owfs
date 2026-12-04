//! ONC RPC v2 (RFC 5531) over TCP with record marking. Calls on one
//! connection run concurrently; replies go out as they finish.

use crate::xdr::{Reader, Writer, XResult};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Semaphore};

pub const AUTH_NONE: u32 = 0;
pub const AUTH_SYS: u32 = 1;

/// Largest record we accept (a 1 MiB WRITE plus headers, with room).
pub const MAX_RECORD: usize = 4 << 20;
/// Calls in flight per connection.
const MAX_INFLIGHT: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cred {
    None,
    Sys { stamp: u32, machine: String, uid: u32, gid: u32, gids: Vec<u32> },
    /// A flavor we don't speak (RPCSEC_GSS, ...).
    Other(u32),
}

#[derive(Debug)]
pub struct Call {
    pub xid: u32,
    pub prog: u32,
    pub vers: u32,
    pub proc_: u32,
    pub cred: Cred,
    pub peer: SocketAddr,
    /// Our end of the connection.
    pub local: Option<SocketAddr>,
    body: Vec<u8>,
    args_at: usize,
}

impl Call {
    /// The procedure's arguments.
    pub fn args(&self) -> Reader<'_> {
        Reader::new(&self.body[self.args_at..])
    }
}

#[derive(Debug)]
pub enum Reply {
    Success(Vec<u8>),
    ProgUnavail,
    ProgMismatch(u32, u32),
    ProcUnavail,
    GarbageArgs,
    SystemErr,
    /// MSG_DENIED / AUTH_ERROR with this auth_stat.
    AuthError(u32),
    /// Drop the call without answering (a duplicate in progress).
    Drop,
}

pub mod auth_stat {
    pub const BADCRED: u32 = 1;
    pub const REJECTEDCRED: u32 = 2;
    pub const TOOWEAK: u32 = 5;
}

/// Something that answers RPC calls.
pub trait Service: Send + Sync + 'static {
    fn call(&self, call: Call) -> impl Future<Output = Reply> + Send;
}

pub fn parse_call(body: Vec<u8>, peer: SocketAddr) -> XResult<Result<Call, (u32, Reply)>> {
    let mut r = Reader::new(&body);
    let xid = r.u32()?;
    if r.u32()? != 0 {
        return Err(crate::xdr::XdrError); // not a CALL: ignore
    }
    if r.u32()? != 2 {
        return Ok(Err((xid, Reply::AuthError(u32::MAX)))); // RPC_MISMATCH, see encode
    }
    let prog = r.u32()?;
    let vers = r.u32()?;
    let proc_ = r.u32()?;
    let flavor = r.u32()?;
    let cred_body = r.opaque_max(400)?;
    let cred = match flavor {
        AUTH_NONE => Cred::None,
        AUTH_SYS => {
            let mut c = Reader::new(cred_body);
            let parsed = (|| -> XResult<Cred> {
                let stamp = c.u32()?;
                let machine = c.string_max(255)?.to_string();
                let uid = c.u32()?;
                let gid = c.u32()?;
                let n = c.u32()?;
                if n > 16 {
                    return Err(crate::xdr::XdrError);
                }
                let gids = (0..n).map(|_| c.u32()).collect::<XResult<Vec<_>>>()?;
                Ok(Cred::Sys { stamp, machine, uid, gid, gids })
            })();
            match parsed {
                Ok(c) => c,
                Err(_) => return Ok(Err((xid, Reply::AuthError(auth_stat::BADCRED)))),
            }
        }
        other => Cred::Other(other),
    };
    let _verf_flavor = r.u32()?;
    let _verf = r.opaque_max(400)?;
    let args_at = r.pos();
    Ok(Ok(Call { xid, prog, vers, proc_, cred, peer, local: None, body, args_at }))
}

pub fn encode_reply(xid: u32, reply: &Reply) -> Vec<u8> {
    let mut w = Writer::with_capacity(match reply {
        Reply::Success(b) => b.len() + 32,
        _ => 40,
    });
    w.u32(0); // record mark, patched by the writer
    w.u32(xid).u32(1);
    match reply {
        Reply::AuthError(u32::MAX) => {
            w.u32(1).u32(0).u32(2).u32(2); // MSG_DENIED, RPC_MISMATCH, low 2, high 2
        }
        Reply::AuthError(stat) => {
            w.u32(1).u32(1).u32(*stat);
        }
        _ => {
            w.u32(0).u32(AUTH_NONE).u32(0); // MSG_ACCEPTED, null verifier
            match reply {
                Reply::Success(body) => {
                    w.u32(0);
                    w.buf.extend_from_slice(body);
                }
                Reply::ProgUnavail => {
                    w.u32(1);
                }
                Reply::ProgMismatch(lo, hi) => {
                    w.u32(2).u32(*lo).u32(*hi);
                }
                Reply::ProcUnavail => {
                    w.u32(3);
                }
                Reply::GarbageArgs => {
                    w.u32(4);
                }
                Reply::SystemErr | Reply::Drop | Reply::AuthError(_) => {
                    w.u32(5);
                }
            }
        }
    }
    let mut out = w.into_inner();
    let len = (out.len() - 4) as u32 | 0x8000_0000;
    out[..4].copy_from_slice(&len.to_be_bytes());
    out
}

/// Read one record (all fragments). `None` on a clean EOF.
pub async fn read_record(s: &mut (impl AsyncReadExt + Unpin)) -> std::io::Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    loop {
        let mut h = [0u8; 4];
        match s.read_exact(&mut h).await {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof && out.is_empty() => return Ok(None),
            Err(e) => return Err(e),
        }
        let h = u32::from_be_bytes(h);
        let len = (h & 0x7fff_ffff) as usize;
        if out.len() + len > MAX_RECORD {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "RPC record too large"));
        }
        let at = out.len();
        out.resize(at + len, 0);
        s.read_exact(&mut out[at..]).await?;
        if h & 0x8000_0000 != 0 {
            return Ok(Some(out));
        }
    }
}

/// Serve one connection until it closes.
pub async fn serve_conn<S: Service>(svc: Arc<S>, stream: TcpStream, peer: SocketAddr) {
    let _ = stream.set_nodelay(true);
    let local = stream.local_addr().ok();
    let (mut rd, mut wr) = stream.into_split();
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(MAX_INFLIGHT);
    let writer = tokio::spawn(async move {
        while let Some(buf) = rx.recv().await {
            if wr.write_all(&buf).await.is_err() {
                break;
            }
        }
    });
    let sem = Arc::new(Semaphore::new(MAX_INFLIGHT));
    loop {
        let rec = match read_record(&mut rd).await {
            Ok(Some(r)) => r,
            Ok(None) => break,
            Err(e) => {
                tracing::debug!(%peer, error = %e, "RPC connection closed");
                break;
            }
        };
        let call = match parse_call(rec, peer) {
            Ok(Ok(mut c)) => {
                c.local = local;
                c
            }
            Ok(Err((xid, reply))) => {
                let _ = tx.send(encode_reply(xid, &reply)).await;
                continue;
            }
            Err(_) => continue, // garbage header or a reply: ignore
        };
        let permit = sem.clone().acquire_owned().await.expect("semaphore closed");
        let svc = svc.clone();
        let tx = tx.clone();
        tokio::spawn(async move {
            let xid = call.xid;
            let reply = svc.call(call).await;
            if !matches!(reply, Reply::Drop) {
                let _ = tx.send(encode_reply(xid, &reply)).await;
            }
            drop(permit);
        });
    }
    drop(tx);
    let _ = writer.await;
}

/// Accept connections forever.
pub async fn serve<S: Service>(svc: Arc<S>, listener: TcpListener) -> std::io::Result<()> {
    loop {
        let (stream, peer) = listener.accept().await?;
        tokio::spawn(serve_conn(svc.clone(), stream, peer));
    }
}

/// A minimal RPC client (tests, NLM GRANTED callbacks, rpcbind registration).
pub struct Client {
    stream: TcpStream,
    xid: u32,
}

impl Client {
    pub async fn connect(addr: SocketAddr) -> std::io::Result<Self> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Client { stream, xid: rand::random() })
    }

    /// One call with the given credential; returns the reply body after
    /// the accept_stat (SUCCESS), or an error describing the rejection.
    pub async fn call(&mut self, prog: u32, vers: u32, proc_: u32, cred: &Cred, args: &[u8]) -> std::io::Result<Vec<u8>> {
        self.xid = self.xid.wrapping_add(1);
        let xid = self.xid;
        let mut w = Writer::with_capacity(args.len() + 128);
        w.u32(0).u32(xid).u32(0).u32(2).u32(prog).u32(vers).u32(proc_);
        match cred {
            Cred::None => {
                w.u32(AUTH_NONE).u32(0);
            }
            Cred::Sys { stamp, machine, uid, gid, gids } => {
                let mut c = Writer::new();
                c.u32(*stamp).string(machine).u32(*uid).u32(*gid).u32(gids.len() as u32);
                for g in gids {
                    c.u32(*g);
                }
                w.u32(AUTH_SYS).opaque(&c.buf);
            }
            Cred::Other(f) => {
                w.u32(*f).u32(0);
            }
        }
        w.u32(AUTH_NONE).u32(0);
        w.buf.extend_from_slice(args);
        let mut buf = w.into_inner();
        let len = (buf.len() - 4) as u32 | 0x8000_0000;
        buf[..4].copy_from_slice(&len.to_be_bytes());
        self.stream.write_all(&buf).await?;
        loop {
            let rec = read_record(&mut self.stream)
                .await?
                .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "connection closed"))?;
            let bad = |m: &str| std::io::Error::new(std::io::ErrorKind::InvalidData, m.to_string());
            let mut r = Reader::new(&rec);
            if r.u32().map_err(|_| bad("short reply"))? != xid {
                continue;
            }
            let parsed = (|| -> XResult<Result<usize, String>> {
                if r.u32()? != 1 {
                    return Ok(Err("not a reply".into()));
                }
                if r.u32()? != 0 {
                    let rs = r.u32()?;
                    let v = r.u32()?;
                    return Ok(Err(format!("denied: reject_stat {rs} {v}")));
                }
                r.u32()?;
                r.opaque()?;
                match r.u32()? {
                    0 => Ok(Ok(r.pos())),
                    s => Ok(Err(format!("accept_stat {s}"))),
                }
            })();
            return match parsed {
                Ok(Ok(at)) => Ok(rec[at..].to_vec()),
                Ok(Err(m)) => Err(bad(&m)),
                Err(_) => Err(bad("malformed reply")),
            };
        }
    }
}
