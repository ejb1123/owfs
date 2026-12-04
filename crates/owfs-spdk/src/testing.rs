//! Running tests written against image files on an SPDK namespace instead.
//!
//! Set `OWFS_TEST_SPDK` to a device spec (`scripts/spdk-target.sh start`
//! prints one for a malloc bdev served over NVMe/TCP on 127.0.0.1). Each
//! image path a test uses gets its own window of that namespace, as large as
//! the image file, zeroed when first handed out, and reused when the test
//! reopens the same path (crash recovery tests). Windows of images whose
//! files are gone (finished tests' temp dirs) are reclaimed.
//!
//! `read_image`/`write_image` stand in for `std::fs::read`/`write` of the
//! image (tests that corrupt bytes on purpose).

use crate::driver::{open, SpdkDevice, SpdkQueue};
use crate::spec::Spec;
use owfs_blockio::blockdev::AlignedBuf;
use owfs_blockio::ioq::{Completion, IoEngine, IoOptions, IoQueue, Op};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

/// Window granularity.
const ALIGN: u64 = 1 << 20;

/// The test namespace, if `OWFS_TEST_SPDK` is set.
pub fn target() -> Option<&'static Spec> {
    static T: OnceLock<Option<Spec>> = OnceLock::new();
    T.get_or_init(|| {
        let v = std::env::var("OWFS_TEST_SPDK").ok().filter(|v| !v.trim().is_empty())?;
        let v = if Spec::is_spdk(&v) { v } else { format!("spdk:{v}") };
        Some(Spec::parse(&v).expect("OWFS_TEST_SPDK"))
    })
    .as_ref()
}

struct Win {
    path: PathBuf,
    off: u64,
    len: u64,
}

struct Windows {
    dev: Arc<SpdkDevice>,
    base: u64,
    end: u64,
    list: Vec<Win>,
}

static WINDOWS: Mutex<Option<Windows>> = Mutex::new(None);

fn bad(m: String) -> io::Error {
    io::Error::other(m)
}

/// The window for `path` (allocating and zeroing it on first use).
fn window(path: &Path) -> io::Result<(Arc<SpdkDevice>, u64, u64)> {
    let spec = target().ok_or_else(|| bad("OWFS_TEST_SPDK is not set".into()))?;
    let mut g = WINDOWS.lock().unwrap();
    if g.is_none() {
        let dev = open(spec)?;
        let end = spec.len.map_or(dev.info().ns_bytes, |l| spec.off + l);
        *g = Some(Windows { dev, base: spec.off, end, list: Vec::new() });
    }
    let w = g.as_mut().unwrap();
    if let Some(x) = w.list.iter().find(|x| x.path == path) {
        return Ok((w.dev.clone(), x.off, x.len));
    }
    let len = std::fs::metadata(path)?.len();
    if len == 0 || !len.is_multiple_of(4096) {
        return Err(bad(format!("{}: image size {len} is not a positive multiple of 4096", path.display())));
    }
    let need = len.div_ceil(ALIGN) * ALIGN;
    let fit = |w: &Windows| {
        let mut at = w.base.div_ceil(ALIGN) * ALIGN;
        for x in &w.list {
            if x.off >= at + need {
                break;
            }
            at = at.max((x.off + x.len).div_ceil(ALIGN) * ALIGN);
        }
        (at + need <= w.end).then_some(at)
    };
    let off = match fit(w) {
        Some(o) => o,
        None => {
            w.list.retain(|x| x.path.exists());
            fit(w).ok_or_else(|| bad(format!("SPDK test namespace full: no room for {}", path.display())))?
        }
    };
    let dev = w.dev.clone();
    w.list.push(Win { path: path.to_path_buf(), off, len });
    w.list.sort_by_key(|x| x.off);
    drop(g);
    // A fresh image file reads as zeros: so must its window.
    let mut q = dev.queue(off, len, Some(32))?;
    let chunk = ALIGN.min(len) as usize;
    let ops = (0..len).step_by(chunk).map(|o| Op::Write { off: o, buf: AlignedBuf::zeroed(chunk.min((len - o) as usize)) });
    run(&mut q, ops.collect())?;
    run(&mut q, vec![Op::Flush])?;
    Ok((dev, off, len))
}

/// Run ops to completion on a queue, synchronously, failing on the first error.
fn run(q: &mut SpdkQueue, ops: Vec<Op>) -> io::Result<Vec<Completion>> {
    let n = ops.len();
    let mut out = Vec::with_capacity(n);
    let mut ops = ops.into_iter().enumerate();
    let mut next = ops.next();
    while out.len() < n {
        while q.inflight() < q.capacity() {
            let Some((tag, op)) = next.take() else { break };
            q.submit(tag as u64, op)?;
            next = ops.next();
        }
        q.poll(&mut out, 1)?;
    }
    out.sort_by_key(|c| c.tag);
    for c in &out {
        if let Err(e) = &c.result {
            return Err(io::Error::new(e.kind(), e.to_string()));
        }
    }
    Ok(out)
}

/// An engine on `path`'s window of the test namespace.
pub fn image_engine(path: &Path, opts: IoOptions) -> io::Result<IoEngine> {
    let (dev, off, len) = window(path)?;
    let q = dev.queue(off, len, None)?;
    IoEngine::start_queue(Box::new(q), len, opts)
}

/// The whole image, like `std::fs::read(path)` on a file image.
pub fn read_image(path: &Path) -> io::Result<Vec<u8>> {
    let (dev, off, len) = window(path)?;
    let mut q = dev.queue(off, len, Some(32))?;
    let chunk = ALIGN.min(len) as usize;
    let ops = (0..len).step_by(chunk).map(|o| Op::Read { off: o, buf: AlignedBuf::zeroed(chunk.min((len - o) as usize)) }).collect();
    let mut data = Vec::with_capacity(len as usize);
    for c in run(&mut q, ops)? {
        data.extend_from_slice(&c.buf.expect("read buffer"));
    }
    Ok(data)
}

/// Replace the image's contents, like `std::fs::write(path, data)` with
/// data of the image's size.
pub fn write_image(path: &Path, data: &[u8]) -> io::Result<()> {
    let (dev, off, len) = window(path)?;
    if data.len() as u64 != len {
        return Err(bad(format!("write_image: {} bytes for an image of {len}", data.len())));
    }
    let mut q = dev.queue(off, len, Some(32))?;
    let chunk = ALIGN.min(len) as usize;
    let ops = data
        .chunks(chunk)
        .enumerate()
        .map(|(i, part)| {
            let mut buf = AlignedBuf::zeroed(part.len());
            buf.copy_from_slice(part);
            Op::Write { off: (i * chunk) as u64, buf }
        })
        .collect();
    run(&mut q, ops)?;
    run(&mut q, vec![Op::Flush])?;
    Ok(())
}
