//! AF_XDP sockets for the owx transport (docs/design-afxdp.md, step 2):
//! a UMEM, the four rings shared with the kernel, and the XDP program that
//! steers owx's UDP port to the socket (`prog`). Frames are built and parsed
//! by `frame`; reliability is `crate::owx::conn::Conn`.
//!
//! One `Xsk` owns its UMEM: half the frames are lent to the kernel for
//! receiving (FILL ring → RX ring → back to FILL), half are ours for sending
//! (TX ring → COMPLETION ring → free list). `XDP_USE_NEED_WAKEUP`: while
//! traffic flows no syscalls are made; the kernel flags a ring when it went
//! idle and needs a kick.

pub mod client;
#[cfg(feature = "dpdk")]
pub mod dpdk;
pub mod endpoint;
pub mod frame;
pub mod prog;
pub mod server;

#[cfg(test)]
mod tests;

use std::io;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicU32, Ordering};

#[derive(Clone, Debug)]
pub struct XskConfig {
    /// UMEM frame size (one Ethernet frame each): 2048 or 4096.
    pub frame_size: u32,
    /// UMEM frames; half receive, half send.
    pub frames: u32,
    /// Entries per ring (power of two, ≤ frames / 2).
    pub ring: u32,
    /// Bind flags: 0 lets the kernel choose zero-copy when the driver can,
    /// `XDP_COPY` forces copy mode, `XDP_ZEROCOPY` requires zero-copy.
    pub bind_flags: u16,
}

impl Default for XskConfig {
    fn default() -> Self {
        XskConfig { frame_size: 4096, frames: 4096, ring: 2048, bind_flags: 0 }
    }
}

/// An anonymous mapping, unmapped on drop.
struct Mmap {
    ptr: *mut u8,
    len: usize,
}

impl Mmap {
    fn anon(len: usize) -> io::Result<Mmap> {
        let p = unsafe {
            libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ | libc::PROT_WRITE, libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE, -1, 0)
        };
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Mmap { ptr: p as *mut u8, len })
    }

    fn ring(fd: RawFd, len: usize, pgoff: u64) -> io::Result<Mmap> {
        let p = unsafe {
            libc::mmap(std::ptr::null_mut(), len, libc::PROT_READ | libc::PROT_WRITE, libc::MAP_SHARED | libc::MAP_POPULATE, fd, pgoff as libc::off_t)
        };
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Mmap { ptr: p as *mut u8, len })
    }
}

impl Drop for Mmap {
    fn drop(&mut self) {
        unsafe { libc::munmap(self.ptr as *mut libc::c_void, self.len) };
    }
}

/// One ring shared with the kernel: `T` is u64 (FILL/COMPLETION: frame
/// addresses) or `xdp_desc` (RX/TX). Indexes only grow; slot = index & mask.
struct Ring<T> {
    _map: Mmap,
    producer: *const AtomicU32,
    consumer: *const AtomicU32,
    flags: *const AtomicU32,
    desc: *mut T,
    mask: u32,
    size: u32,
    /// Our side's index (producer for FILL/TX, consumer for RX/COMPLETION).
    local: u32,
}

impl<T: Copy> Ring<T> {
    fn map(fd: RawFd, off: &libc::xdp_ring_offset, size: u32, pgoff: u64) -> io::Result<Ring<T>> {
        let len = off.desc as usize + size as usize * std::mem::size_of::<T>();
        let map = Mmap::ring(fd, len, pgoff)?;
        let at = |o: u64| unsafe { map.ptr.add(o as usize) };
        let r = Ring {
            producer: at(off.producer) as *const AtomicU32,
            consumer: at(off.consumer) as *const AtomicU32,
            flags: at(off.flags) as *const AtomicU32,
            desc: at(off.desc) as *mut T,
            mask: size - 1,
            size,
            local: 0,
            _map: map,
        };
        Ok(r)
    }

    fn producer(&self) -> &AtomicU32 {
        unsafe { &*self.producer }
    }
    fn consumer(&self) -> &AtomicU32 {
        unsafe { &*self.consumer }
    }

    fn needs_wakeup(&self) -> bool {
        unsafe { &*self.flags }.load(Ordering::Relaxed) & libc::XDP_RING_NEED_WAKEUP != 0
    }

    // Producer side (FILL, TX).
    fn free(&self) -> u32 {
        self.size - self.local.wrapping_sub(self.consumer().load(Ordering::Acquire))
    }
    fn push(&mut self, v: T) {
        unsafe { self.desc.add((self.local & self.mask) as usize).write(v) };
        self.local = self.local.wrapping_add(1);
    }
    fn publish(&self) {
        self.producer().store(self.local, Ordering::Release);
    }

    // Consumer side (RX, COMPLETION).
    fn available(&self) -> u32 {
        self.producer().load(Ordering::Acquire).wrapping_sub(self.local)
    }
    fn peek(&self, i: u32) -> T {
        unsafe { self.desc.add((self.local.wrapping_add(i) & self.mask) as usize).read() }
    }
    fn release(&mut self, n: u32) {
        self.local = self.local.wrapping_add(n);
        self.consumer().store(self.local, Ordering::Release);
    }
}

#[derive(Clone, Debug, Default)]
pub struct XskStats {
    pub rx_frames: u64,
    pub tx_frames: u64,
    pub tx_full: u64,
    pub wakeups: u64,
}

pub struct Xsk {
    fd: OwnedFd,
    umem: Mmap,
    frame_size: u32,
    fill: Ring<u64>,
    comp: Ring<u64>,
    rx: Ring<libc::xdp_desc>,
    tx: Ring<libc::xdp_desc>,
    /// Send frames not in the TX ring.
    free: Vec<u64>,
    pub ifindex: u32,
    pub queue: u32,
    stats: XskStats,
}

// The rings and UMEM are owned by this socket alone.
unsafe impl Send for Xsk {}

fn setsockopt<T>(fd: RawFd, opt: libc::c_int, v: &T) -> io::Result<()> {
    let r = unsafe { libc::setsockopt(fd, libc::SOL_XDP, opt, v as *const T as *const libc::c_void, std::mem::size_of::<T>() as libc::socklen_t) };
    if r != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub fn ifindex(name: &str) -> io::Result<u32> {
    let c = std::ffi::CString::new(name).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
    match unsafe { libc::if_nametoindex(c.as_ptr()) } {
        0 => Err(io::Error::last_os_error()),
        i => Ok(i),
    }
}

impl Xsk {
    /// An AF_XDP socket on `ifname`'s receive queue `queue`.
    pub fn open(ifname: &str, queue: u32, cfg: &XskConfig) -> io::Result<Xsk> {
        assert!(cfg.ring.is_power_of_two() && cfg.ring * 2 <= cfg.frames);
        let ifindex = ifindex(ifname)?;
        let raw = unsafe { libc::socket(libc::AF_XDP, libc::SOCK_RAW | libc::SOCK_CLOEXEC, 0) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let umem = Mmap::anon(cfg.frames as usize * cfg.frame_size as usize)?;
        let reg = libc::xdp_umem_reg { addr: umem.ptr as u64, len: umem.len as u64, chunk_size: cfg.frame_size, headroom: 0, flags: 0, tx_metadata_len: 0 };
        setsockopt(raw, libc::XDP_UMEM_REG, &reg)?;
        for opt in [libc::XDP_UMEM_FILL_RING, libc::XDP_UMEM_COMPLETION_RING, libc::XDP_RX_RING, libc::XDP_TX_RING] {
            setsockopt(raw, opt, &cfg.ring)?;
        }
        let mut off: libc::xdp_mmap_offsets = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::xdp_mmap_offsets>() as libc::socklen_t;
        if unsafe { libc::getsockopt(raw, libc::SOL_XDP, libc::XDP_MMAP_OFFSETS, &mut off as *mut _ as *mut libc::c_void, &mut len) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let mut fill = Ring::<u64>::map(raw, &off.fr, cfg.ring, libc::XDP_UMEM_PGOFF_FILL_RING)?;
        let comp = Ring::<u64>::map(raw, &off.cr, cfg.ring, libc::XDP_UMEM_PGOFF_COMPLETION_RING)?;
        let rx = Ring::map(raw, &off.rx, cfg.ring, libc::XDP_PGOFF_RX_RING as u64)?;
        let tx = Ring::map(raw, &off.tx, cfg.ring, libc::XDP_PGOFF_TX_RING as u32 as u64)?;
        // First half of the frames: lent to the kernel for receiving.
        let half = cfg.frames / 2;
        for i in 0..cfg.ring.min(half) {
            fill.push(i as u64 * cfg.frame_size as u64);
        }
        fill.publish();
        let free = (half..cfg.frames).map(|i| i as u64 * cfg.frame_size as u64).collect();
        let sa = libc::sockaddr_xdp {
            sxdp_family: libc::AF_XDP as u16,
            sxdp_flags: libc::XDP_USE_NEED_WAKEUP | cfg.bind_flags,
            sxdp_ifindex: ifindex,
            sxdp_queue_id: queue,
            sxdp_shared_umem_fd: 0,
        };
        if unsafe { libc::bind(raw, &sa as *const _ as *const libc::sockaddr, std::mem::size_of::<libc::sockaddr_xdp>() as libc::socklen_t) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Xsk { fd, umem, frame_size: cfg.frame_size, fill, comp, rx, tx, free, ifindex, queue, stats: XskStats::default() })
    }

    pub fn stats(&self) -> &XskStats {
        &self.stats
    }

    /// Largest frame `send_with` can build.
    pub fn frame_size(&self) -> usize {
        self.frame_size as usize
    }

    fn frame_mut(&mut self, addr: u64, len: usize) -> &mut [u8] {
        assert!(addr as usize + len <= self.umem.len);
        unsafe { std::slice::from_raw_parts_mut(self.umem.ptr.add(addr as usize), len) }
    }

    fn frame(&self, addr: u64, len: usize) -> &[u8] {
        assert!(addr as usize + len <= self.umem.len);
        unsafe { std::slice::from_raw_parts(self.umem.ptr.add(addr as usize), len) }
    }

    /// Reclaim sent frames from the COMPLETION ring.
    pub fn complete(&mut self) -> u32 {
        let n = self.comp.available();
        for i in 0..n {
            let addr = self.comp.peek(i);
            self.free.push(addr);
        }
        if n > 0 {
            self.comp.release(n);
        }
        n
    }

    /// Build one frame in place (`build` writes it and returns its length,
    /// or 0 for nothing) and queue it on the TX ring. False when no frame
    /// or ring slot is free right now (call `complete`/`flush` and retry).
    pub fn send_with(&mut self, build: impl FnOnce(&mut [u8]) -> usize) -> bool {
        if self.free.is_empty() {
            self.complete();
        }
        if self.free.is_empty() || self.tx.free() == 0 {
            self.stats.tx_full += 1;
            return false;
        }
        let addr = self.free.pop().unwrap();
        let fs = self.frame_size as usize;
        let len = build(self.frame_mut(addr, fs));
        if len == 0 {
            self.free.push(addr);
            return true;
        }
        assert!(len <= fs);
        self.tx.push(libc::xdp_desc { addr, len: len as u32, options: 0 });
        self.stats.tx_frames += 1;
        true
    }

    /// Hand queued frames to the kernel (a syscall only if it asked).
    pub fn flush(&mut self) {
        self.tx.publish();
        if self.tx.needs_wakeup() {
            self.stats.wakeups += 1;
            unsafe { libc::sendto(self.fd.as_raw_fd(), std::ptr::null(), 0, libc::MSG_DONTWAIT, std::ptr::null(), 0) };
        }
        self.complete();
    }

    /// Received frames, each handed to `f`, then recycled to the kernel.
    pub fn recv(&mut self, mut f: impl FnMut(&[u8])) -> u32 {
        let n = self.rx.available();
        for i in 0..n {
            let d = self.rx.peek(i);
            f(self.frame(d.addr, d.len as usize));
        }
        if n > 0 {
            // Same frames back to FILL (it has room: they came out of it).
            for i in 0..n {
                let d = self.rx.peek(i);
                // Aligned mode: the frame's start, whatever offset the kernel used.
                let base = d.addr - d.addr % self.frame_size as u64;
                self.fill.push(base);
            }
            self.rx.release(n);
            self.fill.publish();
            self.stats.rx_frames += n as u64;
        }
        if self.fill.needs_wakeup() {
            self.stats.wakeups += 1;
            unsafe { libc::recvfrom(self.fd.as_raw_fd(), std::ptr::null_mut(), 0, libc::MSG_DONTWAIT, std::ptr::null_mut(), std::ptr::null_mut()) };
        }
        n
    }

    /// Block up to `timeout_ms` until frames arrive (poll(2)).
    pub fn wait(&self, timeout_ms: i32) -> bool {
        let mut p = libc::pollfd { fd: self.fd.as_raw_fd(), events: libc::POLLIN, revents: 0 };
        unsafe { libc::poll(&mut p, 1, timeout_ms) > 0 }
    }
}

impl AsRawFd for Xsk {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

impl AsFd for Xsk {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}
