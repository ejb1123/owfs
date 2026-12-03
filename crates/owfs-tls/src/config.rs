//! TLS settings from the environment (or `/etc/owfs/owfs.env`).

use crate::Error;
use std::path::{Path, PathBuf};

pub const DEFAULT_DIR: &str = "/etc/owfs/tls";

/// Whether this process speaks TLS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Plaintext everywhere (the default; a cluster without certificates).
    Off,
    /// Clients use TLS; servers accept only TLS.
    On,
    /// Clients use TLS; servers accept TLS and plaintext. For turning TLS on
    /// in a running cluster one node at a time.
    Mixed,
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub mode: Mode,
    /// Trust bundle: every CA certificate in it is a cluster CA.
    pub ca: PathBuf,
    /// This node's certificate (leaf first, optionally followed by a chain).
    pub cert: PathBuf,
    pub key: PathBuf,
    /// The data protocol (OWD1) over TLS too. Off: data connections are
    /// plaintext (trusted storage fabric); HTTP stays TLS.
    pub data: bool,
    /// Check that a server's certificate names the host that was dialed.
    pub verify_name: bool,
    /// With data TLS on, may clients use RDMA (which TLS doesn't cover)?
    pub rdma_allowed: bool,
}

impl Settings {
    /// TLS off.
    pub fn off() -> Self {
        Self::in_dir(Mode::Off, Path::new(DEFAULT_DIR))
    }

    /// `mode` with `ca.crt`, `node.crt` and `node.key` in `dir`.
    pub fn in_dir(mode: Mode, dir: &Path) -> Self {
        Self {
            mode,
            ca: dir.join("ca.crt"),
            cert: dir.join("node.crt"),
            key: dir.join("node.key"),
            data: true,
            verify_name: true,
            rdma_allowed: false,
        }
    }

    /// `OWFS_TLS`, `OWFS_TLS_DIR`, `OWFS_TLS_CA`/`_CERT`/`_KEY`,
    /// `OWFS_TLS_DATA`, `OWFS_TLS_VERIFY_NAME`, `OWFS_TLS_RDMA`: from the
    /// environment, else from `$OWFS_CONF` (default `/etc/owfs/owfs.env`).
    pub fn from_env() -> Result<Self, Error> {
        Self::from_lookup(conf_var)
    }

    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, Error> {
        let mode = match get("OWFS_TLS").as_deref().map(str::trim).map(str::to_ascii_lowercase).as_deref() {
            None | Some("") | Some("off") | Some("0") | Some("no") | Some("false") => Mode::Off,
            Some("on") | Some("1") | Some("yes") | Some("true") | Some("required") => Mode::On,
            Some("mixed") => Mode::Mixed,
            Some(other) => return Err(Error::Config(format!("OWFS_TLS={other}: expected off, on or mixed"))),
        };
        let dir = get("OWFS_TLS_DIR").filter(|d| !d.trim().is_empty()).unwrap_or_else(|| DEFAULT_DIR.into());
        let mut s = Self::in_dir(mode, Path::new(dir.trim()));
        if let Some(p) = get("OWFS_TLS_CA").filter(|v| !v.trim().is_empty()) {
            s.ca = p.trim().into();
        }
        if let Some(p) = get("OWFS_TLS_CERT").filter(|v| !v.trim().is_empty()) {
            s.cert = p.trim().into();
        }
        if let Some(p) = get("OWFS_TLS_KEY").filter(|v| !v.trim().is_empty()) {
            s.key = p.trim().into();
        }
        s.data = flag(&get, "OWFS_TLS_DATA", true)?;
        s.verify_name = flag(&get, "OWFS_TLS_VERIFY_NAME", true)?;
        s.rdma_allowed = match get("OWFS_TLS_RDMA").as_deref().map(str::trim).map(str::to_ascii_lowercase).as_deref() {
            None | Some("") | Some("deny") | Some("off") | Some("0") | Some("no") => false,
            Some("allow") | Some("on") | Some("1") | Some("yes") => true,
            Some(other) => return Err(Error::Config(format!("OWFS_TLS_RDMA={other}: expected allow or deny"))),
        };
        Ok(s)
    }
}

fn flag(get: &impl Fn(&str) -> Option<String>, name: &str, default: bool) -> Result<bool, Error> {
    match get(name).as_deref().map(str::trim).map(str::to_ascii_lowercase).as_deref() {
        None | Some("") => Ok(default),
        Some("on") | Some("1") | Some("yes") | Some("true") => Ok(true),
        Some("off") | Some("0") | Some("no") | Some("false") => Ok(false),
        Some(other) => Err(Error::Config(format!("{name}={other}: expected on or off"))),
    }
}

/// A setting from the environment, else `NAME=value` in `$OWFS_CONF`
/// (default `/etc/owfs/owfs.env`, the file packaging writes for every unit).
pub fn conf_var(name: &str) -> Option<String> {
    if let Ok(v) = std::env::var(name) {
        return Some(v);
    }
    let conf = std::env::var("OWFS_CONF").unwrap_or_else(|_| "/etc/owfs/owfs.env".into());
    let text = std::fs::read_to_string(conf).ok()?;
    text.lines().find_map(|l| {
        let l = l.trim().strip_prefix("export ").unwrap_or(l.trim());
        let (k, v) = l.split_once('=')?;
        (k.trim() == name).then(|| v.trim().trim_matches('"').trim_matches('\'').to_string())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn parse(pairs: &[(&str, &str)]) -> Result<Settings, Error> {
        let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        Settings::from_lookup(|k| m.get(k).cloned())
    }

    #[test]
    fn defaults_are_off_and_compatible() {
        let s = parse(&[]).unwrap();
        assert_eq!(s.mode, Mode::Off);
        assert!(s.data && s.verify_name && !s.rdma_allowed);
        assert_eq!(s.ca, Path::new("/etc/owfs/tls/ca.crt"));
    }

    #[test]
    fn parses_modes_paths_and_flags() {
        let s = parse(&[
            ("OWFS_TLS", "Mixed"),
            ("OWFS_TLS_DIR", "/x"),
            ("OWFS_TLS_KEY", "/k/key.pem"),
            ("OWFS_TLS_DATA", "off"),
            ("OWFS_TLS_VERIFY_NAME", "0"),
            ("OWFS_TLS_RDMA", "allow"),
        ])
        .unwrap();
        assert_eq!(s.mode, Mode::Mixed);
        assert_eq!(s.cert, Path::new("/x/node.crt"));
        assert_eq!(s.key, Path::new("/k/key.pem"));
        assert!(!s.data && !s.verify_name && s.rdma_allowed);
        assert_eq!(parse(&[("OWFS_TLS", "on")]).unwrap().mode, Mode::On);
        assert!(parse(&[("OWFS_TLS", "maybe")]).is_err());
        assert!(parse(&[("OWFS_TLS_DATA", "sometimes")]).is_err());
    }

    #[test]
    fn conf_file_fallback() {
        let d = tempfile::tempdir().unwrap();
        let f = d.path().join("owfs.env");
        std::fs::write(&f, "OWFS_META=http://m:7000\nexport OWFS_TLS_TEST_ONLY=\"mixed\"\n").unwrap();
        // SAFETY (test): the variable names are unique to this test.
        std::env::set_var("OWFS_CONF", &f);
        assert_eq!(conf_var("OWFS_TLS_TEST_ONLY").as_deref(), Some("mixed"));
        assert_eq!(conf_var("OWFS_TLS_TEST_MISSING"), None);
        std::env::remove_var("OWFS_CONF");
    }
}
