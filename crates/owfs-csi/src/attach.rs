//! Volumes to local block devices: `owfs-ublk` (default) or the kernel NBD
//! client talking to an `owfs-nbd` server. The device servers are started
//! either as children (`Launcher::Direct`: tests, csi-sanity) or as
//! transient systemd units on the host (`Launcher::Systemd`: the DaemonSet),
//! so that restarting or upgrading the plugin pod never kills a server
//! under a mounted device. See docs/design-csi.md ("Device servers must
//! outlive the plugin pod").

use crate::sys::run;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    Ublk,
    Nbd,
}

impl std::str::FromStr for Kind {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "ublk" => Ok(Self::Ublk),
            "nbd" => Ok(Self::Nbd),
            _ => Err(format!("unknown attach method {s:?} (ublk, nbd)")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Launcher {
    Direct,
    Systemd,
}

impl std::str::FromStr for Launcher {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "direct" => Ok(Self::Direct),
            "systemd" => Ok(Self::Systemd),
            _ => Err(format!("unknown launcher {s:?} (direct, systemd)")),
        }
    }
}

pub struct Attacher {
    pub meta: String,
    pub launcher: Launcher,
    /// Where our own copies of owfs-ublk/owfs-nbd live (the plugin image).
    pub bin_dir: PathBuf,
    /// Shared with the host (hostPath, same path inside and out): binaries
    /// and token for host-side servers, the NBD socket.
    pub host_dir: PathBuf,
    /// Serializes NBD device selection.
    nbd_lock: tokio::sync::Mutex<()>,
}

const NBD_UNIT: &str = "owfs-csi-nbd";
const UNIT_PREFIX: &str = "owfs-csi-ublk-";
/// nbd-client per mapped NBD volume (ioctl mode keeps it running).
const NBDC_PREFIX: &str = "owfs-csi-nbdc-";
const HOST_PATH: &str = "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";

impl Attacher {
    pub fn new(meta: String, launcher: Launcher, bin_dir: PathBuf, host_dir: PathBuf) -> Self {
        Self { meta, launcher, bin_dir, host_dir, nbd_lock: Default::default() }
    }

    fn own_bin(&self, name: &str) -> String {
        self.bin_dir.join(name).to_string_lossy().into_owned()
    }

    /// This binary (its `nbd-connect` helper) as the launcher sees it.
    fn csi_bin(&self) -> String {
        match self.launcher {
            Launcher::Direct => std::env::current_exe().map(|p| p.to_string_lossy().into_owned()).unwrap_or_else(|_| "owfs-csi".into()),
            Launcher::Systemd => self.host_dir.join("bin").join("owfs-csi").to_string_lossy().into_owned(),
        }
    }

    /// The binary as the server's launcher sees it.
    fn server_bin(&self, name: &str) -> String {
        match self.launcher {
            Launcher::Direct => self.own_bin(name),
            Launcher::Systemd => self.host_dir.join("bin").join(name).to_string_lossy().into_owned(),
        }
    }

    fn host_token(&self) -> PathBuf {
        self.host_dir.join("token")
    }

    fn nbd_socket(&self) -> PathBuf {
        self.host_dir.join("nbd.sock")
    }

    /// Token for servers we start: a file (mode 0600), never an argument or
    /// a unit property.
    fn token_env(&self) -> Option<String> {
        match self.launcher {
            Launcher::Systemd => self.host_token().exists().then(|| format!("OWFS_TOKEN_FILE={}", self.host_token().display())),
            Launcher::Direct => None, // children inherit our environment
        }
    }

    /// Start-up: for host-side servers, install the server binaries and the
    /// token where the host sees them (atomically: running servers keep the
    /// old files). For NBD, start the node's owfs-nbd server.
    pub async fn setup(&self, nbd: bool) -> Result<(), String> {
        if self.launcher == Launcher::Systemd {
            let bin = self.host_dir.join("bin");
            std::fs::create_dir_all(&bin).map_err(|e| format!("{}: {e}", bin.display()))?;
            let me = std::env::current_exe().map_err(|e| e.to_string())?;
            for (name, src) in [("owfs-ublk", self.bin_dir.join("owfs-ublk")), ("owfs-nbd", self.bin_dir.join("owfs-nbd")), ("owfs-csi", me)] {
                let (dst, tmp) = (bin.join(name), bin.join(format!(".{name}.new")));
                if !src.exists() {
                    continue;
                }
                std::fs::copy(&src, &tmp).and_then(|_| std::fs::rename(&tmp, &dst)).map_err(|e| format!("installing {}: {e}", dst.display()))?;
            }
            if let Some(t) = owfs_auth::token() {
                use std::io::Write;
                use std::os::unix::fs::OpenOptionsExt;
                let tmp = self.host_dir.join(".token.new");
                let mut f = std::fs::OpenOptions::new().create(true).write(true).truncate(true).mode(0o600).open(&tmp).map_err(|e| e.to_string())?;
                f.write_all(t.as_bytes()).map_err(|e| e.to_string())?;
                std::fs::rename(&tmp, self.host_token()).map_err(|e| e.to_string())?;
            }
        }
        if nbd {
            self.start_nbd_server().await?;
        }
        Ok(())
    }

    /// Run a command on the host (systemd launcher) or here.
    async fn host_cmd(&self, args: &[&str]) -> Result<String, String> {
        match self.launcher {
            Launcher::Direct => run(args[0], &args[1..]).await,
            Launcher::Systemd => {
                let mut a = vec!["-t", "1", "-m", "-u", "-i", "-n", "-p", "--", "/usr/bin/env", HOST_PATH];
                a.extend_from_slice(args);
                run("nsenter", &a).await
            }
        }
    }

    /// Start a long-running server: a transient host unit, or a child.
    async fn launch(&self, unit: &str, argv: &[String], forking: bool) -> Result<(), String> {
        match self.launcher {
            Launcher::Direct => {
                let mut c = tokio::process::Command::new(&argv[0]);
                c.args(&argv[1..]).stdin(std::process::Stdio::null());
                if forking {
                    // Waits for the server to report its device, then exits.
                    let out = c.output().await.map_err(|e| e.to_string())?;
                    if !out.status.success() {
                        return Err(String::from_utf8_lossy(&out.stderr).trim().to_string());
                    }
                } else {
                    let log = std::fs::File::create(self.host_dir.join(format!("{unit}.log"))).map_err(|e| e.to_string())?;
                    c.stdout(std::process::Stdio::null()).stderr(log).kill_on_drop(false);
                    let child = c.spawn().map_err(|e| e.to_string())?;
                    std::mem::forget(child); // runs for the plugin's lifetime
                }
                Ok(())
            }
            Launcher::Systemd => {
                let _ = self.host_cmd(&["systemctl", "reset-failed", &format!("{unit}.service")]).await;
                let mut a: Vec<String> = vec![
                    "systemd-run".into(),
                    format!("--unit={unit}"),
                    "--collect".into(),
                    "--description=owfs CSI device server".into(),
                    "-p".into(),
                    "After=network-online.target".into(),
                    "-p".into(),
                    "TimeoutStopSec=90".into(),
                    // `systemctl stop/restart` (an admin, or needrestart after
                    // an apt upgrade) would pull the device from under a
                    // mounted filesystem. We stop servers with `owfs-ublk
                    // unmap` / `nbd-client -d`; shutdown still stops them.
                    "-p".into(),
                    "RefuseManualStop=yes".into(),
                    "-p".into(),
                    format!("Type={}", if forking { "forking" } else { "exec" }),
                ];
                if let Some(t) = self.token_env() {
                    a.extend(["-E".into(), t]);
                }
                if !forking {
                    // Always: a stray SIGTERM (someone's `pkill owfs-nbd`)
                    // exits cleanly and on-failure wouldn't bring it back.
                    // Shutdown stops it for good (no restart on a stop job).
                    a.extend(["-p".into(), "Restart=always".into(), "-p".into(), "RestartSec=1".into()]);
                }
                a.extend(argv.iter().cloned());
                let a: Vec<&str> = a.iter().map(|s| s.as_str()).collect();
                self.host_cmd(&a).await.map(|_| ())
            }
        }
    }

    // ------------------------------------------------------------ ublk

    /// (device, server pid) of each owfs-ublk device on this host.
    async fn ublk_list(&self) -> Result<Vec<(PathBuf, String, i32)>, String> {
        let out = run(&self.own_bin("owfs-ublk"), &["list"]).await?;
        Ok(out
            .lines()
            .filter_map(|l| {
                let f: Vec<&str> = l.split_whitespace().collect();
                match f.as_slice() {
                    [dev, export, "pid", pid] => Some((PathBuf::from(dev), export.to_string(), pid.parse().ok()?)),
                    _ => None,
                }
            })
            .collect())
    }

    /// The device currently serving `vol`, if any.
    pub async fn find(&self, kind: Kind, vol: &str) -> Result<Option<PathBuf>, String> {
        match kind {
            Kind::Ublk => Ok(self.ublk_list().await?.into_iter().find(|(_, e, _)| e == vol).map(|(d, _, _)| d)),
            Kind::Nbd => Ok(None), // the state file is the record
        }
    }

    /// Map `vol` to a block device (reusing an existing mapping).
    pub async fn map(&self, kind: Kind, vol: &str) -> Result<PathBuf, String> {
        match kind {
            Kind::Ublk => self.map_ublk(vol).await,
            Kind::Nbd => self.map_nbd(vol).await,
        }
    }

    async fn map_ublk(&self, vol: &str) -> Result<PathBuf, String> {
        if let Some(d) = self.find(Kind::Ublk, vol).await? {
            return Ok(d);
        }
        let argv = vec![self.server_bin("owfs-ublk"), "--meta".into(), self.meta.clone(), "map".into(), vol.into()];
        self.launch(&format!("{UNIT_PREFIX}{vol}"), &argv, true).await.map_err(|e| format!("mapping {vol}: {e}"))?;
        for _ in 0..100 {
            if let Some(d) = self.find(Kind::Ublk, vol).await? {
                if d.exists() {
                    return Ok(d);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(format!("mapping {vol}: the device did not appear"))
    }

    async fn start_nbd_server(&self) -> Result<(), String> {
        let sock = self.nbd_socket();
        if std::os::unix::net::UnixStream::connect(&sock).is_ok() {
            return Ok(()); // a server is listening
        }
        if self.launcher == Launcher::Systemd {
            if self.host_cmd(&["systemctl", "is-active", "--quiet", &format!("{NBD_UNIT}.service")]).await.is_ok() {
                // Active but not listening yet (starting or restarting).
                return self.wait_nbd_socket().await;
            }
            let _ = self.host_cmd(&["modprobe", "nbd"]).await;
        } else {
            let _ = run("modprobe", &["nbd"]).await;
        }
        let _ = std::fs::remove_file(&sock);
        let argv = vec![
            self.server_bin("owfs-nbd"),
            "--meta".into(),
            self.meta.clone(),
            "--socket".into(),
            sock.to_string_lossy().into_owned(),
        ];
        self.launch(NBD_UNIT, &argv, false).await?;
        self.wait_nbd_socket().await
    }

    async fn wait_nbd_socket(&self) -> Result<(), String> {
        let sock = self.nbd_socket();
        for _ in 0..100 {
            if std::os::unix::net::UnixStream::connect(&sock).is_ok() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err("owfs-nbd is not listening on its socket".into())
    }

    async fn map_nbd(&self, vol: &str) -> Result<PathBuf, String> {
        let _g = self.nbd_lock.lock().await;
        // The server may have gone since setup (killed, OOM): bring it back.
        self.start_nbd_server().await.map_err(|e| format!("mapping {vol}: {e}"))?;
        let sock = self.nbd_socket().to_string_lossy().into_owned();
        // A free device: one without a connected client.
        let mut ids: Vec<u32> = std::fs::read_dir("/sys/block")
            .map_err(|e| e.to_string())?
            .flatten()
            .filter_map(|e| e.file_name().to_str()?.strip_prefix("nbd")?.parse().ok())
            .collect();
        ids.sort();
        for id in ids {
            if Path::new(&format!("/sys/block/nbd{id}/pid")).exists() {
                continue;
            }
            let dev = format!("/dev/nbd{id}");
            // Set up with ioctls, not netlink, so NBD_SET_SIZE can grow it
            // live (crate::nbd). A process stays in NBD_DO_IT for the
            // connection's lifetime, so it runs as a host unit like the ublk
            // servers: a plugin restart mustn't cut the device.
let argv = vec![self.csi_bin(), "nbd-connect".into(), sock.clone(), vol.to_string(), dev.clone()];
            match self.launch(&format!("{NBDC_PREFIX}{vol}"), &argv, true).await {
                Ok(()) => {}
                Err(e) if e.contains("busy") || e.contains("in use") => continue,
                Err(e) => return Err(format!("mapping {vol}: {e}")),
            }
            for _ in 0..100 {
                if Path::new(&format!("/sys/block/nbd{id}/pid")).exists() {
                    return Ok(PathBuf::from(dev));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            return Err(format!("mapping {vol}: {dev} did not connect"));
        }
        Err("no free /dev/nbdN (modprobe nbd nbds_max=...)".into())
    }

    /// Remove a mapping: buffered writes are written back and the write
    /// lease released before the device goes.
    pub async fn unmap(&self, kind: Kind, dev: &Path) -> Result<(), String> {
        let d = dev.to_string_lossy();
        match kind {
            Kind::Ublk => {
                if !dev.exists() {
                    return Ok(());
                }
                run(&self.own_bin("owfs-ublk"), &["unmap", &d]).await.map(|_| ())
            }
            Kind::Nbd => {
                let name = dev.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                if !Path::new(&format!("/sys/block/{name}/pid")).exists() {
                    return Ok(());
                }
                let dev = dev.to_path_buf();
                tokio::task::spawn_blocking(move || crate::nbd::disconnect(&dev)).await.map_err(|e| e.to_string())??;
                // The process holding the connection exits (and its unit
                // goes) once the device is disconnected.
                for _ in 0..100 {
                    if !Path::new(&format!("/sys/block/{name}/pid")).exists() {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(format!("{d} still connected after disconnect"))
            }
        }
    }

    /// Is the device's server alive?
    pub async fn healthy(&self, kind: Kind, vol: &str, dev: &Path) -> Result<(), String> {
        match kind {
            Kind::Ublk => match self.ublk_list().await?.into_iter().find(|(d, _, _)| d == dev) {
                Some((_, e, pid)) if e == vol && unsafe { libc::kill(pid, 0) } == 0 => Ok(()),
                Some((_, e, _)) if e != vol => Err(format!("{} serves {e}, not {vol}", dev.display())),
                _ => Err(format!("no owfs-ublk server for {}", dev.display())),
            },
            Kind::Nbd => {
                let name = dev.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
                if Path::new(&format!("/sys/block/{name}/pid")).exists() {
                    Ok(())
                } else {
                    Err(format!("{} is disconnected", dev.display()))
                }
            }
        }
    }

    /// Ask the device to pick up a grown volume now: ublk servers re-read
    /// the size on SIGHUP; NBD devices are grown with NBD_SET_SIZE.
    pub async fn refresh_size(&self, kind: Kind, dev: &Path, size: u64) -> Result<(), String> {
        match kind {
            Kind::Ublk => {
                if let Some((_, _, pid)) = self.ublk_list().await?.into_iter().find(|(d, _, _)| d == dev) {
                    unsafe { libc::kill(pid, libc::SIGHUP) };
                }
                Ok(())
            }
            // The kernel grows a connected NBD device on NBD_SET_SIZE (devices
            // set up with ioctls: `nbd-client -L`); owfs-nbd picks up the new
            // size on the first request past the old end.
            Kind::Nbd => {
                if crate::sys::device_size(dev).is_ok_and(|s| s >= size) {
                    return Ok(());
                }
                let dev = dev.to_path_buf();
                tokio::task::spawn_blocking(move || crate::nbd::set_size(&dev, size)).await.map_err(|e| e.to_string())?
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse() {
        assert_eq!("ublk".parse::<Kind>(), Ok(Kind::Ublk));
        assert!("iscsi".parse::<Kind>().is_err());
        assert_eq!("systemd".parse::<Launcher>(), Ok(Launcher::Systemd));
    }
}
