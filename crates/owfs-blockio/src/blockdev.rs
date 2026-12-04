//! Raw block device access, bypassing the kernel page cache.
//!
//! `BlockDevice` is the only thing the storage engine sees: aligned reads and
//! writes at byte offsets plus a durability barrier. No filesystem.
//!
//! Backends:
//! - `FileDevice` opens a block device (`/dev/nvme0n1`) or an image file.
//!   On Linux it uses `O_DIRECT` (DMA straight to/from our buffers, no page
//!   cache); on macOS it uses `F_NOCACHE`, the closest equivalent.
//! - Later: an io_uring backend (async, batched) and an SPDK backend
//!   (user-space NVMe driver, polling, no kernel at all).

use std::alloc::{alloc_zeroed, dealloc, handle_alloc_error, Layout};
use std::fs::{File, OpenOptions};
use std::io::{self, Seek, SeekFrom};
use std::ops::{Deref, DerefMut};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::ptr::NonNull;

/// I/O alignment and granularity. 4 KiB matches NVMe LBA formats and the
/// O_DIRECT requirements of every Linux filesystem/device we care about.
pub const BLOCK: usize = 4096;

pub trait BlockDevice: Send + Sync {
    /// Usable size in bytes.
    fn len(&self) -> u64;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Read `buf.len()` bytes at `off`. `off`, `buf.len()` and the buffer
    /// address must all be multiples of `BLOCK`.
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<()>;
    /// Write `buf` at `off`. Same alignment rules as `read_at`.
    fn write_at(&self, buf: &[u8], off: u64) -> io::Result<()>;
    /// Durability barrier: every write that completed before this call is on
    /// stable media when it returns (including the drive's volatile cache).
    fn flush(&self) -> io::Result<()>;
}

pub(crate) fn check_aligned(ptr: *const u8, len: usize, off: u64) -> io::Result<()> {
    if !(ptr as usize).is_multiple_of(BLOCK) || !len.is_multiple_of(BLOCK) || !off.is_multiple_of(BLOCK as u64) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unaligned I/O: ptr={ptr:p} len={len} off={off}"),
        ));
    }
    Ok(())
}

/// Heap buffer aligned to `BLOCK`, as direct I/O requires.
pub struct AlignedBuf {
    ptr: NonNull<u8>,
    len: usize,
}

// The buffer is uniquely owned plain memory.
unsafe impl Send for AlignedBuf {}
unsafe impl Sync for AlignedBuf {}

impl AlignedBuf {
    /// Zeroed buffer; `len` is rounded up to a whole number of blocks.
    pub fn zeroed(len: usize) -> Self {
        let len = round_up(len.max(1), BLOCK);
        let layout = Layout::from_size_align(len, BLOCK).expect("valid layout");
        // SAFETY: layout has non-zero size.
        let raw = unsafe { alloc_zeroed(layout) };
        let ptr = NonNull::new(raw).unwrap_or_else(|| handle_alloc_error(layout));
        Self { ptr, len }
    }

    /// A buffer of at least `len` bytes (rounded up to whole blocks) holding
    /// `data` at offset `at`, zeros everywhere else. Each byte is written
    /// once (no zero-fill under the copy).
    pub fn with_data(len: usize, at: usize, data: &[u8]) -> Self {
        let len = round_up(len.max(at + data.len()).max(1), BLOCK);
        let layout = Layout::from_size_align(len, BLOCK).expect("valid layout");
        // SAFETY: layout has non-zero size. Every byte is initialized below
        // before the buffer is used.
        let raw = unsafe { std::alloc::alloc(layout) };
        let ptr = NonNull::new(raw).unwrap_or_else(|| handle_alloc_error(layout));
        // SAFETY: ptr is valid for len bytes; the three ranges cover it.
        unsafe {
            std::ptr::write_bytes(raw, 0, at);
            std::ptr::copy_nonoverlapping(data.as_ptr(), raw.add(at), data.len());
            std::ptr::write_bytes(raw.add(at + data.len()), 0, len - at - data.len());
        }
        Self { ptr, len }
    }
}

/// Part of an `AlignedBuf`, owned (e.g. the data of a read sent on as is).
pub struct AlignedSlice {
    buf: AlignedBuf,
    start: usize,
    end: usize,
}

impl AlignedSlice {
    pub fn new(buf: AlignedBuf, start: usize, end: usize) -> Self {
        assert!(start <= end && end <= buf.len());
        Self { buf, start, end }
    }
}

impl AsRef<[u8]> for AlignedSlice {
    fn as_ref(&self) -> &[u8] {
        &self.buf[self.start..self.end]
    }
}

impl Deref for AlignedSlice {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.buf[self.start..self.end]
    }
}

impl Deref for AlignedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: ptr is valid for len bytes for the buffer's lifetime.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl DerefMut for AlignedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as above, and we hold &mut self.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        let layout = Layout::from_size_align(self.len, BLOCK).expect("valid layout");
        // SAFETY: allocated in `zeroed` with this exact layout.
        unsafe { dealloc(self.ptr.as_ptr(), layout) }
    }
}

pub fn round_up(n: usize, to: usize) -> usize {
    n.div_ceil(to) * to
}

/// A block device node or an image file, opened for direct I/O.
pub struct FileDevice {
    file: File,
    len: u64,
}

impl FileDevice {
    /// Create a new image file of `size` bytes (rounded down to whole blocks).
    /// Handy for development; production points at a real NVMe device.
    pub fn create_image(path: impl AsRef<Path>, size: u64) -> io::Result<Self> {
        let f = OpenOptions::new().read(true).write(true).create_new(true).open(&path)?;
        f.set_len(size / BLOCK as u64 * BLOCK as u64)?;
        drop(f);
        Self::open(path)
    }

    /// Open for exclusive use, waiting up to 5 s for a previous owner to let
    /// go. A crashed process's io_uring is torn down asynchronously by the
    /// kernel, so its file (and lock) can outlive the process by a moment.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_wait(path, std::time::Duration::from_secs(5))
    }

    pub fn open_with_wait(path: impl AsRef<Path>, wait: std::time::Duration) -> io::Result<Self> {
        let path = path.as_ref();
        let mut file = open_direct(path)?;
        let deadline = std::time::Instant::now() + wait;
        loop {
            match lock_exclusive(&file, path) {
                Err(e) if e.kind() == io::ErrorKind::ResourceBusy && std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                r => break r?,
            }
        }
        // `metadata().len()` is 0 for block devices; seeking to the end works
        // for both devices and regular files.
        let len = file.seek(SeekFrom::End(0))? / BLOCK as u64 * BLOCK as u64;
        Ok(Self { file, len })
    }
}

/// Two engines writing one device would corrupt it (each has its own idea of
/// which slots are free). Take an exclusive advisory lock on the device node
/// or image; it's released automatically when the fd closes, even on crash.
fn lock_exclusive(f: &File, path: &Path) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: valid fd.
    if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == -1 {
        let e = io::Error::last_os_error();
        if e.raw_os_error() == Some(libc::EWOULDBLOCK) {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                format!("{} is already in use by another owfs process", path.display()),
            ));
        }
        return Err(e);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn open_direct(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    match OpenOptions::new().read(true).write(true).custom_flags(libc::O_DIRECT).open(path) {
        Ok(f) => Ok(f),
        // tmpfs and a few others reject O_DIRECT. Fall back so dev/test
        // images still work there; real devices always support it.
        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
            tracing::warn!(path = %path.display(), "O_DIRECT unsupported here; using buffered I/O");
            OpenOptions::new().read(true).write(true).open(path)
        }
        Err(e) => Err(e),
    }
}

#[cfg(target_os = "macos")]
fn open_direct(path: &Path) -> io::Result<File> {
    use std::os::fd::AsRawFd;
    let f = OpenOptions::new().read(true).write(true).open(path)?;
    // SAFETY: valid fd; F_NOCACHE takes an int argument.
    if unsafe { libc::fcntl(f.as_raw_fd(), libc::F_NOCACHE, 1) } == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(f)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn open_direct(path: &Path) -> io::Result<File> {
    OpenOptions::new().read(true).write(true).open(path)
}

impl std::os::fd::AsRawFd for FileDevice {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.file.as_raw_fd()
    }
}

impl BlockDevice for FileDevice {
    fn len(&self) -> u64 {
        self.len
    }

    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<()> {
        check_aligned(buf.as_ptr(), buf.len(), off)?;
        self.file.read_exact_at(buf, off)
    }

    fn write_at(&self, buf: &[u8], off: u64) -> io::Result<()> {
        check_aligned(buf.as_ptr(), buf.len(), off)?;
        if off + buf.len() as u64 > self.len {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "write past end of device"));
        }
        self.file.write_all_at(buf, off)
    }

    fn flush(&self) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        {
            use std::os::fd::AsRawFd;
            // Plain fsync on macOS does not flush the drive's write cache.
            // SAFETY: valid fd.
            if unsafe { libc::fcntl(self.file.as_raw_fd(), libc::F_FULLFSYNC) } == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        #[cfg(not(target_os = "macos"))]
        {
            self.file.sync_data()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_roundtrip_and_rejects_unaligned() {
        let dir = tempfile::tempdir().unwrap();
        let dev = FileDevice::create_image(dir.path().join("img"), 1 << 20).unwrap();
        assert_eq!(dev.len(), 1 << 20);

        let mut w = AlignedBuf::zeroed(BLOCK);
        w[..5].copy_from_slice(b"hello");
        dev.write_at(&w, 8 * BLOCK as u64).unwrap();
        dev.flush().unwrap();

        let mut r = AlignedBuf::zeroed(BLOCK);
        dev.read_at(&mut r, 8 * BLOCK as u64).unwrap();
        assert_eq!(&r[..5], b"hello");

        assert!(dev.write_at(&w, 100).is_err(), "unaligned offset must be rejected");
        assert!(dev.write_at(&w[..512], 0).is_err(), "unaligned length must be rejected");
    }

    #[test]
    fn device_is_exclusive() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("img");
        let first = FileDevice::create_image(&p, 1 << 20).unwrap();
        let err = FileDevice::open_with_wait(&p, std::time::Duration::ZERO).err().expect("second open must fail");
        assert_eq!(err.kind(), io::ErrorKind::ResourceBusy);
        drop(first);
        FileDevice::open(&p).expect("lock released when the owner closes");
    }
}
