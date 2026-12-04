//! Reader/replayer for the Linux `dm-log-writes` log format
//! (drivers/md/dm-log-writes.c): a super block at sector 0, then one entry
//! per logged bio. Each entry is one logical block holding
//! `{sector, nr_sectors, flags, data_len}` (little endian; a mark's name
//! inline after it), followed by `nr_sectors` blocks of data (none for
//! flushes, marks and discards). Sectors and counts are in units of the
//! device's logical block size (`sectorsize` in the super block).

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

pub const MAGIC: u64 = 0x006a_7366_7773_6872;
pub const FLUSH: u64 = 1 << 0;
pub const FUA: u64 = 1 << 1;
pub const DISCARD: u64 = 1 << 2;
pub const MARK: u64 = 1 << 3;
pub const METADATA: u64 = 1 << 4;

#[derive(Debug, Clone)]
pub struct Entry {
    /// In units of `sectorsize`.
    pub sector: u64,
    pub nr_sectors: u64,
    pub flags: u64,
    /// Mark name (marks only).
    pub mark: Option<String>,
    /// Byte offset of the data in the log.
    pub data_at: u64,
}

impl Entry {
    pub fn is_write(&self) -> bool {
        self.nr_sectors > 0 && self.flags & (DISCARD | MARK) == 0
    }
}

pub struct Log {
    file: File,
    pub sectorsize: u64,
    pub entries: Vec<Entry>,
}

fn le64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

impl Log {
    pub fn open(path: &str) -> io::Result<Self> {
        let file = File::open(path)?;
        let mut sb = [0u8; 28];
        file.read_exact_at(&mut sb, 0)?;
        if le64(&sb, 0) != MAGIC {
            return Err(io::Error::other(format!("{path}: not a dm-log-writes log")));
        }
        let nr = le64(&sb, 16);
        let sectorsize = u32::from_le_bytes(sb[24..28].try_into().unwrap()) as u64;
        if !(512..=65536).contains(&sectorsize) || !sectorsize.is_power_of_two() {
            return Err(io::Error::other(format!("{path}: bad sector size {sectorsize}")));
        }
        let mut entries = Vec::with_capacity(nr as usize);
        let mut pos = sectorsize;
        let mut hdr = vec![0u8; sectorsize as usize];
        let len = file.metadata()?.len().max(if path.starts_with("/dev/") { u64::MAX } else { 0 });
        // The kernel rewrites the super block (and its entry count) only on
        // a flush and at teardown; past the count, keep going while entries
        // look valid (the log device starts zeroed: an all-zero header ends
        // it).
        loop {
            if pos + sectorsize > len || file.read_exact_at(&mut hdr, pos).is_err() {
                break;
            }
            let (sector, nr_sectors, flags, data_len) = (le64(&hdr, 0), le64(&hdr, 8), le64(&hdr, 16), le64(&hdr, 24));
            if entries.len() as u64 >= nr {
                let known = FLUSH | FUA | DISCARD | MARK | METADATA;
                if (flags == 0 && nr_sectors == 0) || flags & !known != 0 || data_len > sectorsize {
                    break;
                }
                if entries.len() as u64 == nr {
                    eprintln!("{path}: super block says {nr} entries; reading on (log not finalized)");
                }
            }
            let mark = (flags & MARK != 0).then(|| {
                let end = (32 + data_len as usize).min(hdr.len());
                String::from_utf8_lossy(&hdr[32..end]).trim_end_matches('\0').to_string()
            });
            pos += sectorsize;
            let data_at = pos;
            if flags & DISCARD == 0 {
                pos += nr_sectors * sectorsize;
            }
            entries.push(Entry { sector, nr_sectors, flags, mark, data_at });
        }
        Ok(Self { file, sectorsize, entries })
    }

    /// Index of the mark entry named `name`.
    pub fn mark(&self, name: &str) -> Option<usize> {
        self.entries.iter().position(|e| e.mark.as_deref() == Some(name))
    }

    /// Apply entries `0..end` to `target`, skipping writes for which
    /// `keep(index)` is false. Discards are applied as zeroes.
    pub fn replay(&self, target: &File, end: usize, mut keep: impl FnMut(usize) -> bool) -> io::Result<()> {
        let mut buf = Vec::new();
        for (i, e) in self.entries[..end].iter().enumerate() {
            if e.flags & MARK != 0 || e.nr_sectors == 0 {
                continue;
            }
            let len = (e.nr_sectors * self.sectorsize) as usize;
            buf.resize(len, 0);
            if e.flags & DISCARD != 0 {
                buf.fill(0);
            } else {
                if !keep(i) {
                    continue;
                }
                self.file.read_exact_at(&mut buf, e.data_at)?;
            }
            target.write_all_at(&buf, e.sector * self.sectorsize)?;
        }
        target.sync_all()
    }

    /// Writes in `from..end` that a volatile write cache could still lose
    /// at `end`: not FUA, and no FLUSH entry after them before `end`.
    pub fn unflushed(&self, from: usize, end: usize) -> Vec<usize> {
        let last_flush = self.entries[..end].iter().rposition(|e| e.flags & FLUSH != 0).map_or(0, |i| i + 1);
        (from.max(last_flush)..end).filter(|&i| self.entries[i].is_write() && self.entries[i].flags & FUA == 0).collect()
    }
}
