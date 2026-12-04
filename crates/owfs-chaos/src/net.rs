//! Network faults: a TCP forwarder in front of a node, with a mode.
//!
//! - `Up`: forward both ways.
//! - `Down`: refuse new connections and reset open ones (crashed or
//!   unreachable host).
//! - `Blackhole`: accept, forward nothing, keep connections open (a silent
//!   partition: the peer only notices through its own timeouts). When the
//!   mode returns to `Up`, held data flows again, like TCP after a healed
//!   partition.
//! - `Delay(d)`: every forwarded read waits `d` first.
//! - `HoldReplies`: client-to-server bytes flow, server-to-client bytes are
//!   held (the request is acted on, the outcome never arrives).

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Up,
    Down,
    Blackhole,
    Delay(Duration),
    /// Requests go through, replies are held (a half partition: the server
    /// acts on a request but the client never learns the outcome). Held
    /// replies flow again once the mode changes back to `Up`.
    HoldReplies,
}

/// A forwarder from a local port to a target address. Cheap to clone; the
/// accept loop lives on the runtime it was started on and stops when every
/// handle is dropped.
#[derive(Clone)]
pub struct FaultProxy {
    inner: Arc<Inner>,
}

struct Inner {
    addr: SocketAddr,
    mode: watch::Sender<Mode>,
    target: Mutex<SocketAddr>,
    /// Dropped with the last handle: ends the accept loop.
    _stop: tokio::sync::oneshot::Sender<()>,
}

impl FaultProxy {
    /// Listen on 127.0.0.1:0 and forward to `target`. Must be called on the
    /// runtime that should run the proxy.
    pub async fn start(target: SocketAddr) -> std::io::Result<Self> {
        Self::start_at(([127, 0, 0, 1], 0).into(), target).await
    }

    /// Listen on `listen` (port 0: any free port).
    pub async fn start_at(listen: SocketAddr, target: SocketAddr) -> std::io::Result<Self> {
        let listener = TcpListener::bind(listen).await?;
        let addr = listener.local_addr()?;
        let (mode, _) = watch::channel(Mode::Up);
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let inner = Arc::new(Inner { addr, mode, target: Mutex::new(target), _stop: stop });
        let weak = Arc::downgrade(&inner);
        tokio::spawn(async move {
            loop {
                let accepted = tokio::select! {
                    a = listener.accept() => a,
                    _ = &mut stopped => return,
                };
                let Ok((sock, _)) = accepted else { continue };
                let Some(inner) = weak.upgrade() else { return };
                let rx = inner.mode.subscribe();
                let target = *inner.target.lock().unwrap();
                drop(inner);
                tokio::spawn(conn(sock, target, rx));
            }
        });
        Ok(Self { inner })
    }

    pub fn addr(&self) -> SocketAddr {
        self.inner.addr
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.inner.addr)
    }

    pub fn mode(&self) -> Mode {
        *self.inner.mode.borrow()
    }

    pub fn set(&self, mode: Mode) {
        self.inner.mode.send_replace(mode);
    }

    /// Point new connections at another address (a restarted node).
    pub fn retarget(&self, target: SocketAddr) {
        *self.inner.target.lock().unwrap() = target;
    }
}

fn reset(s: &TcpStream) {
    // SO_LINGER 0: close sends RST, like a dead host's kernel would.
    #[allow(deprecated)]
    let _ = s.set_linger(Some(Duration::ZERO));
}

async fn conn(client: TcpStream, target: SocketAddr, mut mode: watch::Receiver<Mode>) {
    // Wait out a blackhole before even connecting onward.
    loop {
        let m = *mode.borrow_and_update();
        match m {
            Mode::Down => return reset(&client),
            Mode::Blackhole => {
                if mode.changed().await.is_err() {
                    return;
                }
            }
            _ => break,
        }
    }
    let server = match TcpStream::connect(target).await {
        Ok(s) => s,
        Err(_) => return reset(&client),
    };
    let _ = client.set_nodelay(true);
    let _ = server.set_nodelay(true);
    let (mut client, mut server) = (client, server);
    let killed = {
        let (cr, cw) = client.split();
        let (sr, sw) = server.split();
        let up = pump(cr, sw, mode.clone(), false);
        let down = pump(sr, cw, mode.clone(), true);
        tokio::pin!(up, down);
        // Both directions closed cleanly, or either failed (or mode Down).
        let (mut up_done, mut down_done) = (false, false);
        loop {
            let r = tokio::select! {
                r = &mut up, if !up_done => { up_done = true; r }
                r = &mut down, if !down_done => { down_done = true; r }
            };
            if r.is_err() {
                break Err(());
            }
            if up_done && down_done {
                break Ok(());
            }
        }
    };
    if killed.is_err() {
        reset(&client);
        reset(&server);
    } else {
        let _ = client.shutdown().await;
        let _ = server.shutdown().await;
    }
}

/// Copy `r` to `w` under the mode. `Err` = reset the connection.
/// `reply`: this pump carries server-to-client bytes.
async fn pump<R, W>(mut r: R, mut w: W, mut mode: watch::Receiver<Mode>, reply: bool) -> Result<(), ()>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut buf = vec![0u8; 64 << 10];
    loop {
        let n = tokio::select! {
            n = r.read(&mut buf) => match n {
                Ok(0) => {
                    // Half close: pass it on; the other direction goes on.
                    let _ = w.shutdown().await;
                    return Ok(());
                }
                Ok(n) => n,
                Err(_) => return Err(()),
            },
            changed = mode.changed() => {
                if changed.is_err() || *mode.borrow() == Mode::Down {
                    return Err(());
                }
                continue;
            }
        };
        // Hold the data while blackholed; drop the connection when down.
        loop {
            let m = *mode.borrow_and_update();
            match m {
                Mode::Down => return Err(()),
                Mode::Blackhole => {
                    if mode.changed().await.is_err() {
                        return Err(());
                    }
                }
                Mode::HoldReplies if reply => {
                    if mode.changed().await.is_err() {
                        return Err(());
                    }
                }
                Mode::Delay(d) => {
                    tokio::time::sleep(d).await;
                    break;
                }
                Mode::Up | Mode::HoldReplies => break,
            }
        }
        if w.write_all(&buf[..n]).await.is_err() {
            return Err(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn echo_server() -> SocketAddr {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = l.accept().await.unwrap();
                tokio::spawn(async move {
                    let mut b = [0u8; 1024];
                    loop {
                        match s.read(&mut b).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => {
                                if s.write_all(&b[..n]).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                });
            }
        });
        addr
    }

    async fn roundtrip(s: &mut TcpStream, msg: &[u8]) -> std::io::Result<Vec<u8>> {
        s.write_all(msg).await?;
        let mut b = vec![0u8; msg.len()];
        s.read_exact(&mut b).await?;
        Ok(b)
    }

    #[tokio::test]
    async fn modes() {
        let p = FaultProxy::start(echo_server().await).await.unwrap();
        let mut s = TcpStream::connect(p.addr()).await.unwrap();
        assert_eq!(roundtrip(&mut s, b"hello").await.unwrap(), b"hello");

        // Blackhole: nothing comes back, then everything does after healing.
        p.set(Mode::Blackhole);
        let mut s2 = TcpStream::connect(p.addr()).await.unwrap();
        s.write_all(b"held").await.unwrap();
        let mut b = [0u8; 4];
        assert!(tokio::time::timeout(Duration::from_millis(200), s.read_exact(&mut b)).await.is_err());
        p.set(Mode::Up);
        s.read_exact(&mut b).await.unwrap();
        assert_eq!(&b, b"held");
        assert_eq!(roundtrip(&mut s2, b"new").await.unwrap(), b"new", "connection made during blackhole works");

        // Delay.
        p.set(Mode::Delay(Duration::from_millis(100)));
        let t = std::time::Instant::now();
        roundtrip(&mut s, b"slow").await.unwrap();
        assert!(t.elapsed() >= Duration::from_millis(200), "both directions delayed");

        // Down: open connections reset, new ones fail.
        p.set(Mode::Down);
        assert!(roundtrip(&mut s, b"x").await.is_err());
        let mut s3 = TcpStream::connect(p.addr()).await.unwrap();
        assert!(roundtrip(&mut s3, b"x").await.is_err());
        p.set(Mode::Up);
        let mut s4 = TcpStream::connect(p.addr()).await.unwrap();
        assert_eq!(roundtrip(&mut s4, b"back").await.unwrap(), b"back");

        // Half partition: the request reaches the server, the reply waits.
        p.set(Mode::HoldReplies);
        let mut s6 = TcpStream::connect(p.addr()).await.unwrap();
        s6.write_all(b"half").await.unwrap();
        let mut b4 = [0u8; 4];
        assert!(tokio::time::timeout(Duration::from_millis(200), s6.read_exact(&mut b4)).await.is_err());
        p.set(Mode::Up);
        s6.read_exact(&mut b4).await.unwrap();
        assert_eq!(&b4, b"half");

        // Retarget.
        p.retarget(echo_server().await);
        let mut s5 = TcpStream::connect(p.addr()).await.unwrap();
        assert_eq!(roundtrip(&mut s5, b"other").await.unwrap(), b"other");
    }
}
