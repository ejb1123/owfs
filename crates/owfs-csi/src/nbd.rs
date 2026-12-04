//! NBD client side for the node plugin: connect a kernel `/dev/nbdN` to the
//! node's owfs-nbd server through the ioctl interface, so a connected device
//! can grow live with `NBD_SET_SIZE` (the kernel refuses ioctls on devices
//! set up through netlink, which is what `nbd-client` uses by default).
//!
//! In the ioctl interface a process has to stay in `NBD_DO_IT` for as long
//! as the device is connected. `owfs-csi nbd-connect` does the handshake and
//! the setup, then forks: the child stays in `NBD_DO_IT`, the parent exits
//! once the device is live (so it fits a `Type=forking` host unit, like the
//! ublk servers). Runs without a tokio runtime.

use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

const NBDMAGIC: u64 = 0x4e42_444d_4147_4943;
const IHAVEOPT: u64 = 0x4948_4156_454F_5054;
const REPLY_MAGIC: u64 = 0x0003_e889_0455_65a9;
const FLAG_FIXED_NEWSTYLE: u16 = 1;
const FLAG_NO_ZEROES: u16 = 2;
const OPT_GO: u32 = 7;
const REP_ACK: u32 = 1;
const REP_INFO: u32 = 3;
const INFO_EXPORT: u16 = 0;

// <linux/nbd.h>: _IO(0xab, n)
const NBD_SET_SOCK: libc::c_ulong = 0xab00;
const NBD_SET_BLKSIZE: libc::c_ulong = 0xab01;
const NBD_SET_SIZE: libc::c_ulong = 0xab02;
const NBD_DO_IT: libc::c_ulong = 0xab03;
const NBD_CLEAR_SOCK: libc::c_ulong = 0xab04;
const NBD_CLEAR_QUE: libc::c_ulong = 0xab05;
const NBD_DISCONNECT: libc::c_ulong = 0xab08;
const NBD_SET_TIMEOUT: libc::c_ulong = 0xab09;
const NBD_SET_FLAGS: libc::c_ulong = 0xab0a;

/// I/O timeout the kernel applies to requests (seconds). owfs-nbd answers
/// within its own retry budget; this only catches a wedged server.
const IO_TIMEOUT: u64 = 120;

/// Fixed-newstyle handshake with `NBD_OPT_GO`: (size, transmission flags).
pub fn handshake(s: &mut UnixStream, export: &str) -> Result<(u64, u16), String> {
    let e = |what: &'static str| move |err: std::io::Error| format!("nbd handshake ({what}): {err}");
    let mut b8 = [0u8; 8];
    s.read_exact(&mut b8).map_err(e("magic"))?;
    if u64::from_be_bytes(b8) != NBDMAGIC {
        return Err("nbd handshake: not an NBD server".into());
    }
    s.read_exact(&mut b8).map_err(e("magic"))?;
    if u64::from_be_bytes(b8) != IHAVEOPT {
        return Err("nbd handshake: server doesn't speak newstyle".into());
    }
    let mut b2 = [0u8; 2];
    s.read_exact(&mut b2).map_err(e("flags"))?;
    let sflags = u16::from_be_bytes(b2);
    if sflags & FLAG_FIXED_NEWSTYLE == 0 {
        return Err("nbd handshake: server doesn't speak fixed newstyle".into());
    }
    let cflags = (FLAG_FIXED_NEWSTYLE | (sflags & FLAG_NO_ZEROES)) as u32;
    // GO: name length, name, no information requests.
    let mut data = (export.len() as u32).to_be_bytes().to_vec();
    data.extend_from_slice(export.as_bytes());
    data.extend_from_slice(&0u16.to_be_bytes());
    let mut msg = cflags.to_be_bytes().to_vec();
    msg.extend_from_slice(&IHAVEOPT.to_be_bytes());
    msg.extend_from_slice(&OPT_GO.to_be_bytes());
    msg.extend_from_slice(&(data.len() as u32).to_be_bytes());
    msg.extend_from_slice(&data);
    s.write_all(&msg).map_err(e("option"))?;

    let mut export_info = None;
    loop {
        let mut h = [0u8; 20];
        s.read_exact(&mut h).map_err(e("reply"))?;
        let magic = u64::from_be_bytes(h[0..8].try_into().unwrap());
        let typ = u32::from_be_bytes(h[12..16].try_into().unwrap());
        let len = u32::from_be_bytes(h[16..20].try_into().unwrap());
        if magic != REPLY_MAGIC || len > 64 * 1024 {
            return Err("nbd handshake: bad option reply".into());
        }
        let mut d = vec![0u8; len as usize];
        s.read_exact(&mut d).map_err(e("reply data"))?;
        match typ {
            REP_INFO if d.len() >= 12 && u16::from_be_bytes([d[0], d[1]]) == INFO_EXPORT => {
                let size = u64::from_be_bytes(d[2..10].try_into().unwrap());
                let flags = u16::from_be_bytes([d[10], d[11]]);
                export_info = Some((size, flags));
            }
            REP_INFO => {}
            REP_ACK => return export_info.ok_or_else(|| "nbd handshake: no export information".to_string()),
            t if t & (1 << 31) != 0 => {
                return Err(format!("nbd: export {export}: {} (error {:#x})", String::from_utf8_lossy(&d), t));
            }
            _ => {}
        }
    }
}

fn ioctl(fd: i32, req: libc::c_ulong, arg: libc::c_ulong) -> Result<(), String> {
    if unsafe { libc::ioctl(fd, req as _, arg) } != 0 {
        return Err(format!("ioctl {req:#x}: {}", std::io::Error::last_os_error()));
    }
    Ok(())
}

fn connected(dev: &Path) -> bool {
    let name = dev.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    Path::new(&format!("/sys/block/{name}/pid")).exists()
}

/// `owfs-csi nbd-connect <socket> <export> <device>`: returns (in the
/// parent) once the device is connected; the forked child serves it.
pub fn connect(socket: &Path, export: &str, dev: &Path) -> Result<(), String> {
    if connected(dev) {
        return Err(format!("{} is busy", dev.display()));
    }
    let mut s = UnixStream::connect(socket).map_err(|e| format!("{}: {e}", socket.display()))?;
    s.set_read_timeout(Some(Duration::from_secs(60))).ok();
    let (size, flags) = handshake(&mut s, export)?;
    s.set_read_timeout(None).ok();
    let f = std::fs::OpenOptions::new().read(true).write(true).open(dev).map_err(|e| format!("{}: {e}", dev.display()))?;
    let fd = f.as_raw_fd();
    let setup = || -> Result<(), String> {
        ioctl(fd, NBD_SET_BLKSIZE, 4096)?;
        ioctl(fd, NBD_SET_SIZE, size as libc::c_ulong)?;
        ioctl(fd, NBD_SET_TIMEOUT, IO_TIMEOUT as libc::c_ulong)?;
        ioctl(fd, NBD_SET_FLAGS, flags as libc::c_ulong)?;
        ioctl(fd, NBD_SET_SOCK, s.as_raw_fd() as libc::c_ulong)
    };
    if let Err(e) = setup() {
        let _ = ioctl(fd, NBD_CLEAR_SOCK, 0);
        // EBUSY: another client got the device first.
        return Err(format!("{}: {e}", dev.display()));
    }
    match unsafe { libc::fork() } {
        -1 => {
            let err = std::io::Error::last_os_error();
            let _ = ioctl(fd, NBD_CLEAR_SOCK, 0);
            Err(format!("fork: {err}"))
        }
        0 => {
            // Child: serve until disconnected. Only async-signal-safe calls.
            // Let go of the parent's stdio: whoever waits for the parent's
            // output (the plugin's direct launcher) must see EOF.
            unsafe {
                libc::setsid();
                let null = libc::open(c"/dev/null".as_ptr(), libc::O_RDWR);
                if null >= 0 {
                    for std_fd in 0..3 {
                        libc::dup2(null, std_fd);
                    }
                }
                libc::ioctl(fd, NBD_DO_IT as _, 0);
                libc::ioctl(fd, NBD_CLEAR_QUE as _, 0);
                libc::ioctl(fd, NBD_CLEAR_SOCK as _, 0);
                libc::_exit(0);
            }
        }
        child => {
            for _ in 0..100 {
                if connected(dev) {
                    return Ok(());
                }
                let mut st = 0;
                if unsafe { libc::waitpid(child, &mut st, libc::WNOHANG) } == child {
                    return Err(format!("{}: NBD_DO_IT returned at once", dev.display()));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(format!("{} did not connect", dev.display()))
        }
    }
}

/// Disconnect: the kernel flushes, sends NBD_CMD_DISC, and the process in
/// `NBD_DO_IT` returns and exits.
pub fn disconnect(dev: &Path) -> Result<(), String> {
    if !connected(dev) {
        return Ok(());
    }
    let f = std::fs::File::open(dev).map_err(|e| format!("{}: {e}", dev.display()))?;
    ioctl(f.as_raw_fd(), NBD_DISCONNECT, 0).map_err(|e| format!("{}: {e}", dev.display()))
}

/// Grow a connected device (ioctl-set-up devices only).
pub fn set_size(dev: &Path, size: u64) -> Result<(), String> {
    let f = std::fs::File::open(dev).map_err(|e| format!("{}: {e}", dev.display()))?;
    ioctl(f.as_raw_fd(), NBD_SET_SIZE, size as libc::c_ulong).map_err(|e| {
        format!("{}: {e} (devices connected by an older plugin through netlink grow when restaged)", dev.display())
    })
}

/// Entry point for `owfs-csi nbd-connect|nbd-disconnect ...` (before any
/// runtime starts: `connect` forks).
pub fn main(args: &[String]) -> Result<(), String> {
    match args {
        [cmd, sock, export, dev] if cmd == "nbd-connect" => connect(Path::new(sock), export, Path::new(dev)),
        [cmd, dev] if cmd == "nbd-disconnect" => disconnect(Path::new(dev)),
        _ => Err("usage: owfs-csi nbd-connect <socket> <export> </dev/nbdN> | nbd-disconnect </dev/nbdN>".into()),
    }
}
