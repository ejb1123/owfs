//! Host plumbing for the node plugin: external commands, mounts, devices.

use std::path::{Path, PathBuf};
use tokio::process::Command;

/// Run a command; Ok(stdout) on success, Err(message with stderr) otherwise.
pub async fn run(cmd: &str, args: &[&str]) -> Result<String, String> {
    let out = Command::new(cmd).args(args).output().await.map_err(|e| format!("{cmd}: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).into_owned())
    } else {
        let err = String::from_utf8_lossy(&out.stderr);
        let msg = if err.trim().is_empty() { String::from_utf8_lossy(&out.stdout).into_owned() } else { err.into_owned() };
        Err(format!("{cmd} {}: {} ({})", args.join(" "), msg.trim(), out.status))
    }
}

/// Exit code and stdout, without treating failure as an error.
pub async fn probe(cmd: &str, args: &[&str]) -> Result<(i32, String), String> {
    let out = Command::new(cmd).args(args).output().await.map_err(|e| format!("{cmd}: {e}"))?;
    Ok((out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stdout).into_owned()))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MountInfo {
    pub target: PathBuf,
    pub source: String,
    pub fs_type: String,
    pub options: String,
}

/// `\040` style escapes in /proc/self/mountinfo.
fn unescape(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\\' && i + 3 < b.len() && b[i + 1..i + 4].iter().all(|c| (b'0'..=b'7').contains(c)) {
            out.push((b[i + 1] - b'0') * 64 + (b[i + 2] - b'0') * 8 + (b[i + 3] - b'0'));
            i += 4;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub fn parse_mountinfo(text: &str) -> Vec<MountInfo> {
    text.lines()
        .filter_map(|l| {
            let (pre, post) = l.split_once(" - ")?;
            let pre: Vec<&str> = pre.split(' ').collect();
            let post: Vec<&str> = post.split(' ').collect();
            Some(MountInfo {
                target: PathBuf::from(unescape(pre.get(4)?)),
                source: unescape(post.get(1)?),
                fs_type: post.first()?.to_string(),
                options: pre.get(5)?.to_string(),
            })
        })
        .collect()
}

/// The topmost mount exactly at `path`, if any.
pub fn mounted_at(path: &Path) -> Option<MountInfo> {
    let text = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    parse_mountinfo(&text).into_iter().rev().find(|m| m.target == path)
}

/// Filesystem on a device: Some(type), or None if it has none.
pub async fn fs_type(dev: &Path) -> Result<Option<String>, String> {
    let d = dev.to_string_lossy();
    // -p: low-level probe, bypassing the cache. Exit 2: nothing found.
    match probe("blkid", &["-p", "-s", "TYPE", "-o", "value", &d]).await? {
        (0, out) => Ok(Some(out.trim().to_string()).filter(|t| !t.is_empty())),
        (2, _) => Ok(None),
        (c, _) => Err(format!("blkid {d} failed (exit {c})")),
    }
}

pub async fn mkfs(dev: &Path, fs: &str) -> Result<(), String> {
    let d = dev.to_string_lossy();
    // No discard pass: owfs volumes are thin, a new one reads as zeroes.
    match fs {
        "ext4" => run("mkfs.ext4", &["-F", "-q", "-E", "nodiscard,lazy_itable_init=1,lazy_journal_init=1", &d]).await?,
        "xfs" => run("mkfs.xfs", &["-f", "-q", "-K", &d]).await?,
        other => return Err(format!("unsupported filesystem {other}")),
    };
    Ok(())
}

/// Mount options for a filesystem volume.
pub fn fs_options(fs: &str, flags: &[String], readonly: bool) -> Vec<String> {
    let mut o: Vec<String> = flags.to_vec();
    if fs == "xfs" {
        // Clones and snapshots share their source's XFS UUID.
        o.push("nouuid".into());
    }
    if readonly {
        o.push("ro".into());
        // Don't replay a journal on a read-only device.
        o.push(if fs == "xfs" { "norecovery" } else { "noload" }.into());
    }
    o
}

pub async fn mount(src: &Path, target: &Path, fs: &str, opts: &[String]) -> Result<(), String> {
    let (s, t) = (src.to_string_lossy(), target.to_string_lossy());
    let o = opts.join(",");
    let mut args = vec!["-t", fs];
    if !o.is_empty() {
        args.extend(["-o", o.as_str()]);
    }
    args.extend([&*s, &*t]);
    run("mount", &args).await.map(|_| ())
}

pub async fn bind(src: &Path, target: &Path, readonly: bool) -> Result<(), String> {
    let (s, t) = (src.to_string_lossy(), target.to_string_lossy());
    run("mount", &["--bind", &s, &t]).await?;
    if readonly {
        if let Err(e) = run("mount", &["-o", "remount,bind,ro", &t]).await {
            let _ = run("umount", &[&t]).await;
            return Err(e);
        }
    }
    Ok(())
}

/// Unmount everything stacked at `target`.
pub async fn umount_all(target: &Path) -> Result<(), String> {
    let t = target.to_string_lossy();
    for _ in 0..16 {
        if mounted_at(target).is_none() {
            return Ok(());
        }
        run("umount", &[&t]).await?;
    }
    Err(format!("{t} is still mounted"))
}

/// Size of a block device in bytes (from sysfs: no open, no udev event).
pub fn device_size(dev: &Path) -> std::io::Result<u64> {
    let real = std::fs::canonicalize(dev)?;
    let name = real.file_name().ok_or(std::io::ErrorKind::InvalidInput)?.to_string_lossy().into_owned();
    let sectors = std::fs::read_to_string(format!("/sys/class/block/{name}/size"))?;
    sectors.trim().parse::<u64>().map(|s| s * 512).map_err(|_| std::io::ErrorKind::InvalidData.into())
}

pub fn is_block_device(p: &Path) -> bool {
    use std::os::unix::fs::FileTypeExt;
    std::fs::metadata(p).is_ok_and(|m| m.file_type().is_block_device())
}

pub struct FsStats {
    pub total: u64,
    pub available: u64,
    pub used: u64,
    pub inodes: u64,
    pub inodes_free: u64,
}

pub fn statvfs(p: &Path) -> std::io::Result<FsStats> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(p.as_os_str().as_bytes()).map_err(|_| std::io::ErrorKind::InvalidInput)?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let f = s.f_frsize as u64;
    Ok(FsStats {
        total: s.f_blocks as u64 * f,
        available: s.f_bavail as u64 * f,
        used: (s.f_blocks as u64 - s.f_bfree as u64) * f,
        inodes: s.f_files as u64,
        inodes_free: s.f_ffree as u64,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mountinfo() {
        let text = "36 35 98:0 /mnt1 /mnt/with\\040space rw,noatime master:1 - ext3 /dev/root rw,errors=continue\n\
                    40 36 0:5 / /var/lib/kubelet/pods/x/volumes/kubernetes.io~csi/pvc-1/mount ro shared:2 - ext4 /dev/ublkb3 ro\n";
        let m = parse_mountinfo(text);
        assert_eq!(m.len(), 2);
        assert_eq!(m[0].target, PathBuf::from("/mnt/with space"));
        assert_eq!(m[1].source, "/dev/ublkb3");
        assert_eq!(m[1].fs_type, "ext4");
        assert_eq!(m[1].options, "ro");
    }

    #[test]
    fn options() {
        assert_eq!(fs_options("ext4", &[], false), Vec::<String>::new());
        assert_eq!(fs_options("ext4", &["noatime".into()], true), vec!["noatime", "ro", "noload"]);
        assert_eq!(fs_options("xfs", &[], true), vec!["nouuid", "ro", "norecovery"]);
    }
}
