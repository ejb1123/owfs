//! Kernel TLS: run the handshake in rustls, then hand the traffic keys to
//! the socket. Afterwards the `TcpStream` reads and writes plaintext and the
//! kernel does the record layer (and a NIC with TLS offload, if any).
//!
//! The handshake reads **one TLS record at a time** straight from the
//! socket, so nothing the peer sends after its last handshake record
//! (a client's first request right behind its Finished) is consumed by
//! userspace: it is still in the socket for the kernel to decrypt. Our
//! servers send no session tickets, which would otherwise arrive as
//! post-handshake records the kernel won't hand to `read()`.

use rustls::{Connection, ConnectionTrafficSecrets, ExtractedSecrets};
use std::io;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Longest a handshake may take (a peer that stalls can't hold a task).
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// TLSCiphertext.length may not exceed 2^14 + 256.
const MAX_RECORD: usize = 16384 + 256;

fn tls_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("TLS: {e}"))
}

async fn flush(stream: &mut TcpStream, conn: &mut Connection) -> io::Result<()> {
    while conn.wants_write() {
        let mut out = Vec::new();
        conn.write_tls(&mut out)?;
        stream.write_all(&out).await?;
    }
    Ok(())
}

/// Drive `conn` through its handshake on `stream`.
pub(crate) async fn handshake(stream: &mut TcpStream, conn: &mut Connection) -> io::Result<()> {
    let run = async {
        loop {
            flush(stream, conn).await?;
            if !conn.is_handshaking() {
                return Ok(());
            }
            let mut hdr = [0u8; 5];
            stream.read_exact(&mut hdr).await?;
            let len = u16::from_be_bytes([hdr[3], hdr[4]]) as usize;
            if len > MAX_RECORD {
                // Not TLS at all (or garbage): don't allocate for it.
                return Err(tls_err(format!("record of {len} bytes")));
            }
            let mut rec = vec![0u8; 5 + len];
            rec[..5].copy_from_slice(&hdr);
            stream.read_exact(&mut rec[5..]).await?;
            let mut rd = &rec[..];
            while !rd.is_empty() {
                conn.read_tls(&mut rd)?;
            }
            match conn.process_new_packets() {
                Ok(st) if st.plaintext_bytes_to_read() > 0 => {
                    return Err(tls_err("application data during the handshake"));
                }
                Ok(_) => {}
                Err(e) => {
                    let _ = flush(stream, conn).await; // tell the peer why
                    return Err(tls_err(e));
                }
            }
        }
    };
    tokio::time::timeout(HANDSHAKE_TIMEOUT, run)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timed out"))?
}

/// Extract the keys of a finished handshake and give them to the kernel.
pub(crate) fn install(stream: &TcpStream, conn: Connection) -> io::Result<()> {
    let secrets = match conn {
        Connection::Client(c) => c.dangerous_extract_secrets(),
        Connection::Server(s) => s.dangerous_extract_secrets(),
    }
    .map_err(tls_err)?;
    install_secrets(stream, secrets)
}

#[cfg(target_os = "linux")]
mod sys {
    pub const SOL_TCP: libc::c_int = 6;
    pub const TCP_ULP: libc::c_int = 31;
    pub const SOL_TLS: libc::c_int = 282;
    pub const TLS_TX: libc::c_int = 1;
    pub const TLS_RX: libc::c_int = 2;
    pub const TLS_RX_EXPECT_NO_PAD: libc::c_int = 4;
    pub const TLS_1_3_VERSION: u16 = 0x0304;
    pub const TLS_CIPHER_AES_GCM_128: u16 = 51;
    pub const TLS_CIPHER_AES_GCM_256: u16 = 52;
    pub const TLS_CIPHER_CHACHA20_POLY1305: u16 = 54;

    #[repr(C)]
    pub struct Info {
        pub version: u16,
        pub cipher_type: u16,
    }
    #[repr(C)]
    pub struct AesGcm128 {
        pub info: Info,
        pub iv: [u8; 8],
        pub key: [u8; 16],
        pub salt: [u8; 4],
        pub rec_seq: [u8; 8],
    }
    #[repr(C)]
    pub struct AesGcm256 {
        pub info: Info,
        pub iv: [u8; 8],
        pub key: [u8; 32],
        pub salt: [u8; 4],
        pub rec_seq: [u8; 8],
    }
    #[repr(C)]
    pub struct Chacha20Poly1305 {
        pub info: Info,
        pub iv: [u8; 12],
        pub key: [u8; 32],
        pub rec_seq: [u8; 8],
    }
}

#[cfg(target_os = "linux")]
fn setsockopt<T>(fd: std::os::fd::RawFd, level: libc::c_int, name: libc::c_int, val: &T, len: usize) -> io::Result<()> {
    // SAFETY: `val` points to `len` readable bytes for the duration of the call.
    let r = unsafe { libc::setsockopt(fd, level, name, val as *const T as *const libc::c_void, len as libc::socklen_t) };
    if r == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(target_os = "linux")]
fn direction(fd: std::os::fd::RawFd, dir: libc::c_int, seq: u64, s: &ConnectionTrafficSecrets) -> io::Result<()> {
    use sys::*;
    let rec_seq = seq.to_be_bytes();
    // TLS 1.3 nonce = 12-byte IV: the kernel wants it as salt (first 4) + iv (last 8)
    // for AES-GCM, and whole for ChaCha20.
    match s {
        ConnectionTrafficSecrets::Aes128Gcm { key, iv } => {
            let (k, iv) = (key.as_ref(), iv.as_ref());
            let mut ci = AesGcm128 {
                info: Info { version: TLS_1_3_VERSION, cipher_type: TLS_CIPHER_AES_GCM_128 },
                iv: [0; 8],
                key: [0; 16],
                salt: [0; 4],
                rec_seq,
            };
            ci.key.copy_from_slice(k);
            ci.salt.copy_from_slice(&iv[..4]);
            ci.iv.copy_from_slice(&iv[4..12]);
            setsockopt(fd, SOL_TLS, dir, &ci, std::mem::size_of::<AesGcm128>())
        }
        ConnectionTrafficSecrets::Aes256Gcm { key, iv } => {
            let (k, iv) = (key.as_ref(), iv.as_ref());
            let mut ci = AesGcm256 {
                info: Info { version: TLS_1_3_VERSION, cipher_type: TLS_CIPHER_AES_GCM_256 },
                iv: [0; 8],
                key: [0; 32],
                salt: [0; 4],
                rec_seq,
            };
            ci.key.copy_from_slice(k);
            ci.salt.copy_from_slice(&iv[..4]);
            ci.iv.copy_from_slice(&iv[4..12]);
            setsockopt(fd, SOL_TLS, dir, &ci, std::mem::size_of::<AesGcm256>())
        }
        ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => {
            let mut ci = Chacha20Poly1305 {
                info: Info { version: TLS_1_3_VERSION, cipher_type: TLS_CIPHER_CHACHA20_POLY1305 },
                iv: [0; 12],
                key: [0; 32],
                rec_seq,
            };
            ci.key.copy_from_slice(key.as_ref());
            ci.iv.copy_from_slice(iv.as_ref());
            setsockopt(fd, SOL_TLS, dir, &ci, std::mem::size_of::<Chacha20Poly1305>())
        }
        _ => Err(io::Error::new(io::ErrorKind::Unsupported, "TLS: cipher suite not supported by kernel TLS")),
    }
}

#[cfg(target_os = "linux")]
fn install_secrets(stream: &TcpStream, s: ExtractedSecrets) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let fd = stream.as_raw_fd();
    setsockopt(fd, sys::SOL_TCP, sys::TCP_ULP, b"tls", 3).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("kernel TLS unavailable ({e}): load the module with `modprobe tls` (packaging: /etc/modules-load.d/owfs.conf)"),
        )
    })?;
    direction(fd, sys::TLS_TX, s.tx.0, &s.tx.1)?;
    direction(fd, sys::TLS_RX, s.rx.0, &s.rx.1)?;
    // TLS 1.3 records from owfs peers carry no padding: lets the kernel
    // decrypt in place (Linux 6.0+; harmless if refused).
    let one: libc::c_int = 1;
    let _ = setsockopt(fd, sys::SOL_TLS, sys::TLS_RX_EXPECT_NO_PAD, &one, std::mem::size_of::<libc::c_int>());
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn install_secrets(_stream: &TcpStream, _s: ExtractedSecrets) -> io::Result<()> {
    Err(io::Error::new(io::ErrorKind::Unsupported, "owfs TLS needs Linux kernel TLS"))
}

/// Can this host do kernel TLS? (Tries it on a loopback socket pair.)
pub async fn probe() -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let c = TcpStream::connect(l.local_addr()?).await?;
        let _s = l.accept().await?;
        setsockopt(c.as_raw_fd(), sys::SOL_TCP, sys::TCP_ULP, b"tls", 3)
            .map_err(|e| io::Error::new(e.kind(), format!("kernel TLS unavailable ({e}): modprobe tls")))
    }
    #[cfg(not(target_os = "linux"))]
    {
        Err(io::Error::new(io::ErrorKind::Unsupported, "owfs TLS needs Linux kernel TLS"))
    }
}
