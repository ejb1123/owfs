//! The owx XDP program (owx.bpf.c, compiled by build.rs): loaded and
//! attached with aya, detached when dropped.

use aya::maps::{Array, XskMap};
use aya::programs::{Xdp, XdpFlags};
use aya::Ebpf;
use std::io;
use std::os::fd::AsRawFd;

static OBJECT: &[u8] = aya::include_bytes_aligned!(concat!(env!("OUT_DIR"), "/owx.bpf.o"));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Native (driver) mode, falling back to generic when the driver
    /// doesn't support XDP.
    Auto,
    Native,
    /// Generic (skb) mode: works on every device, slower.
    Generic,
}

pub struct Program {
    bpf: Ebpf,
    pub ifname: String,
    pub native: bool,
}

fn err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

impl Program {
    /// Attach to `ifname`, steering IPv4/UDP to `port` into the sockets
    /// added with `add_socket`. Never use on a routed host port without an
    /// OK (docs/design-afxdp.md, NIC rules).
    pub fn attach(ifname: &str, port: u16, mode: Mode) -> io::Result<Program> {
        let mut bpf = Ebpf::load(OBJECT).map_err(err)?;
        let prog: &mut Xdp = bpf.program_mut("owx").ok_or_else(|| err("owx program missing"))?.try_into().map_err(err)?;
        prog.load().map_err(err)?;
        let native = match mode {
            Mode::Generic => false,
            Mode::Native => true,
            Mode::Auto => prog.attach(ifname, XdpFlags::DRV_MODE).is_ok(),
        };
        if mode != Mode::Auto {
            prog.attach(ifname, if native { XdpFlags::DRV_MODE } else { XdpFlags::SKB_MODE }).map_err(err)?;
        } else if !native {
            prog.attach(ifname, XdpFlags::SKB_MODE).map_err(err)?;
        }
        let mut ports: Array<_, u32> = Array::try_from(bpf.map_mut("owx_port").ok_or_else(|| err("owx_port map missing"))?).map_err(err)?;
        ports.set(0, port.to_be() as u32, 0).map_err(err)?;
        Ok(Program { bpf, ifname: ifname.into(), native })
    }

    /// Frames for the owx port arriving on `queue` go to `sock`.
    pub fn add_socket(&mut self, queue: u32, sock: &impl AsRawFd) -> io::Result<()> {
        let mut m: XskMap<_> = XskMap::try_from(self.bpf.map_mut("xsks_map").ok_or_else(|| err("xsks_map missing"))?).map_err(err)?;
        m.set(queue, sock.as_raw_fd(), 0).map_err(err)
    }
}
