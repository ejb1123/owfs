//! Exports: which owfs directories are served, to whom, and how
//! credentials map to callers.

use crate::rpc::Cred;
use owfs_vfs::{Caller, Ino};
use std::net::IpAddr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Squash {
    /// uid 0 becomes the anonymous user (default, like knfsd).
    Root,
    /// Everyone becomes the anonymous user.
    All,
    None,
}

/// An address range: `10.0.0.0/24`, `::1`, `127.0.0.1`, or `*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cidr {
    addr: IpAddr,
    prefix: u8,
}

impl std::str::FromStr for Cidr {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        if s == "*" {
            return Ok(Cidr { addr: IpAddr::from([0u8, 0, 0, 0]), prefix: 0 });
        }
        let (a, p) = match s.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (s, None),
        };
        let addr: IpAddr = a.parse().map_err(|_| format!("bad address {a:?}"))?;
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let prefix = match p {
            Some(p) => p.parse::<u8>().ok().filter(|p| *p <= max).ok_or(format!("bad prefix in {s:?}"))?,
            None => max,
        };
        Ok(Cidr { addr, prefix })
    }
}

impl std::fmt::Display for Cidr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.prefix == 0 {
            f.write_str("*")
        } else {
            write!(f, "{}/{}", self.addr, self.prefix)
        }
    }
}

fn canon(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
        v4 => v4,
    }
}

impl Cidr {
    pub fn contains(&self, ip: IpAddr) -> bool {
        if self.prefix == 0 {
            return true;
        }
        match (self.addr, canon(ip)) {
            (IpAddr::V4(a), IpAddr::V4(b)) => {
                let mask = u32::MAX << (32 - self.prefix as u32);
                u32::from(a) & mask == u32::from(b) & mask
            }
            (IpAddr::V6(a), IpAddr::V6(b)) => {
                let mask = u128::MAX << (128 - self.prefix as u32);
                u128::from(a) & mask == u128::from(b) & mask
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ExportConfig {
    /// Path inside the filesystem, e.g. "/" or "/projects/a".
    pub path: String,
    pub clients: Vec<Cidr>,
    pub read_only: bool,
    pub squash: Squash,
    pub anon_uid: u32,
    pub anon_gid: u32,
}

impl ExportConfig {
    pub fn new(path: &str) -> Self {
        ExportConfig {
            path: path.to_string(),
            clients: vec!["*".parse().unwrap()],
            read_only: false,
            squash: Squash::Root,
            anon_uid: 65534,
            anon_gid: 65534,
        }
    }

    /// `path[:opt,opt...]` with options `ro`, `rw`, `root_squash`,
    /// `no_root_squash`, `all_squash`, `anonuid=N`, `anongid=N`,
    /// `clients=CIDR+CIDR`.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let (path, opts) = match spec.split_once(':') {
            Some((p, o)) => (p, o),
            None => (spec, ""),
        };
        if !path.starts_with('/') {
            return Err(format!("export path must be absolute: {path:?}"));
        }
        let mut e = ExportConfig::new(path);
        for o in opts.split(',').filter(|o| !o.is_empty()) {
            match o.split_once('=') {
                None if o == "ro" => e.read_only = true,
                None if o == "rw" => e.read_only = false,
                None if o == "root_squash" => e.squash = Squash::Root,
                None if o == "no_root_squash" => e.squash = Squash::None,
                None if o == "all_squash" => e.squash = Squash::All,
                Some(("anonuid", v)) => e.anon_uid = v.parse().map_err(|_| format!("bad {o}"))?,
                Some(("anongid", v)) => e.anon_gid = v.parse().map_err(|_| format!("bad {o}"))?,
                Some(("clients", v)) => {
                    e.clients = v.split('+').map(|c| c.parse()).collect::<Result<_, _>>()?;
                }
                _ => return Err(format!("unknown export option {o:?}")),
            }
        }
        Ok(e)
    }
}

/// A resolved export.
#[derive(Debug, Clone)]
pub struct Export {
    pub id: u8,
    pub cfg: ExportConfig,
    pub root: Ino,
}

impl Export {
    pub fn allows(&self, ip: IpAddr) -> bool {
        self.cfg.clients.iter().any(|c| c.contains(ip))
    }

    /// The caller for an RPC credential, after squashing. `None` for
    /// flavors we don't accept.
    pub fn caller(&self, cred: &Cred) -> Option<Caller> {
        let anon = Caller::new(self.cfg.anon_uid, self.cfg.anon_gid);
        match cred {
            Cred::None => Some(anon),
            Cred::Sys { uid, gid, gids, .. } => Some(match self.cfg.squash {
                Squash::All => anon,
                Squash::Root if *uid == 0 => anon,
                _ => Caller { uid: *uid, gid: *gid, groups: gids.clone() },
            }),
            Cred::Other(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cidrs() {
        let c: Cidr = "10.1.0.0/16".parse().unwrap();
        assert!(c.contains("10.1.200.3".parse().unwrap()));
        assert!(!c.contains("10.2.0.1".parse().unwrap()));
        assert!(c.contains("::ffff:10.1.0.9".parse().unwrap()));
        let one: Cidr = "127.0.0.1".parse().unwrap();
        assert!(one.contains("127.0.0.1".parse().unwrap()));
        assert!(!one.contains("127.0.0.2".parse().unwrap()));
        assert!("*".parse::<Cidr>().unwrap().contains("fe80::1".parse().unwrap()));
        assert!("10.0.0.0/33".parse::<Cidr>().is_err());
    }

    #[test]
    fn export_specs_and_squash() {
        let e = ExportConfig::parse("/a:ro,all_squash,anonuid=7,clients=127.0.0.1+10.0.0.0/8").unwrap();
        assert!(e.read_only);
        let x = Export { id: 0, cfg: e, root: 1 };
        assert!(x.allows("10.9.9.9".parse().unwrap()));
        assert!(!x.allows("192.168.0.1".parse().unwrap()));
        let c = x.caller(&Cred::Sys { stamp: 0, machine: "m".into(), uid: 1000, gid: 1000, gids: vec![] }).unwrap();
        assert_eq!(c.uid, 7);
        let x = Export { id: 0, cfg: ExportConfig::parse("/").unwrap(), root: 1 };
        let root = Cred::Sys { stamp: 0, machine: "m".into(), uid: 0, gid: 0, gids: vec![] };
        assert_eq!(x.caller(&root).unwrap().uid, 65534);
        assert!(x.caller(&Cred::Other(6)).is_none());
        assert!(ExportConfig::parse("rel").is_err());
        assert!(ExportConfig::parse("/:bogus").is_err());
    }
}
