//! `spdk:` device specs, as given to `owfsctl`/the chunk server's `--device`.
//!
//! `spdk:trtype=PCIe,traddr=0000:5e:00.0` (a local drive bound to vfio-pci),
//! `spdk:trtype=TCP,adrfam=IPv4,traddr=127.0.0.1,trsvcid=4420,subnqn=nqn...`
//! (NVMe over TCP). SPDK's own form (`trtype:PCIe traddr:...`, spaces) works
//! too. owfs keys, not passed to SPDK:
//! - `ns=N`: namespace id (default 1)
//! - `off=`/`len=`: use only this byte window of the namespace (K/M/G/T
//!   suffixes; multiples of the sector size). Default: all of it.
//! - `qd=N`: queue depth of each I/O queue pair (default the controller's).

use std::fmt;
use std::io;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Spec {
    /// Transport id in SPDK's `key:value key:value` form.
    pub trid: String,
    pub nsid: u32,
    pub off: u64,
    /// None: up to the end of the namespace.
    pub len: Option<u64>,
    pub qd: Option<u32>,
}

impl Spec {
    /// True if `s` names an SPDK device (rather than a path).
    pub fn is_spdk(s: &str) -> bool {
        s.starts_with("spdk:")
    }

    pub fn parse(s: &str) -> io::Result<Self> {
        let body = s.strip_prefix("spdk:").unwrap_or(s);
        let bad = |m: String| io::Error::new(io::ErrorKind::InvalidInput, format!("device {s:?}: {m}"));
        let mut trid = Vec::new();
        let mut spec = Spec { trid: String::new(), nsid: 1, off: 0, len: None, qd: None };
        for part in body.split(|c: char| c == ',' || c.is_whitespace()).filter(|p| !p.is_empty()) {
            // Keys never contain ':' or '='; values (PCI addresses) may.
            let at = part.find(['=', ':']).ok_or_else(|| bad(format!("{part:?} is not key=value")))?;
            let (k, v) = (&part[..at], &part[at + 1..]);
            if v.is_empty() {
                return Err(bad(format!("empty value for {k}")));
            }
            match k.to_ascii_lowercase().as_str() {
                "ns" | "nsid" => spec.nsid = v.parse().map_err(|_| bad(format!("bad ns {v:?}")))?,
                "off" => spec.off = parse_size(v).ok_or_else(|| bad(format!("bad off {v:?}")))?,
                "len" => spec.len = Some(parse_size(v).ok_or_else(|| bad(format!("bad len {v:?}")))?),
                "qd" => spec.qd = Some(v.parse().map_err(|_| bad(format!("bad qd {v:?}")))?),
                _ => trid.push(format!("{k}:{v}")),
            }
        }
        if !trid.iter().any(|t| t.to_ascii_lowercase().starts_with("trtype:")) {
            return Err(bad("missing trtype (PCIe, TCP or RDMA)".into()));
        }
        if spec.nsid == 0 {
            return Err(bad("ns must be >= 1".into()));
        }
        spec.trid = trid.join(" ");
        Ok(spec)
    }

    /// The PCI address for a local (PCIe) controller.
    pub fn pci_addr(&self) -> Option<&str> {
        let mut pcie = false;
        let mut addr = None;
        for kv in self.trid.split(' ') {
            let (k, v) = kv.split_once(':').unwrap_or((kv, ""));
            match k.to_ascii_lowercase().as_str() {
                "trtype" => pcie = v.eq_ignore_ascii_case("pcie"),
                "traddr" => addr = Some(v),
                _ => {}
            }
        }
        if pcie {
            addr
        } else {
            None
        }
    }
}

impl fmt::Display for Spec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "spdk:{}", self.trid.replace(' ', ","))?;
        if self.nsid != 1 {
            write!(f, ",ns={}", self.nsid)?;
        }
        if self.off != 0 {
            write!(f, ",off={}", self.off)?;
        }
        if let Some(l) = self.len {
            write!(f, ",len={l}")?;
        }
        if let Some(q) = self.qd {
            write!(f, ",qd={q}")?;
        }
        Ok(())
    }
}

fn parse_size(s: &str) -> Option<u64> {
    let (num, shift) = match s.as_bytes().last()? {
        b'K' | b'k' => (&s[..s.len() - 1], 10),
        b'M' | b'm' => (&s[..s.len() - 1], 20),
        b'G' | b'g' => (&s[..s.len() - 1], 30),
        b'T' | b't' => (&s[..s.len() - 1], 40),
        _ => (s, 0),
    };
    num.parse::<u64>().ok()?.checked_mul(1 << shift)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pcie_and_tcp() {
        let s = Spec::parse("spdk:trtype=PCIe,traddr=0000:5e:00.0").unwrap();
        assert_eq!(s.trid, "trtype:PCIe traddr:0000:5e:00.0");
        assert_eq!((s.nsid, s.off, s.len, s.qd), (1, 0, None, None));
        assert_eq!(s.pci_addr(), Some("0000:5e:00.0"));

        let s = Spec::parse("spdk:trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4520 subnqn:nqn.x:y,ns=2,off=1M,len=64M,qd=32")
            .unwrap();
        assert_eq!(s.trid, "trtype:TCP adrfam:IPv4 traddr:127.0.0.1 trsvcid:4520 subnqn:nqn.x:y");
        assert_eq!((s.nsid, s.off, s.len, s.qd), (2, 1 << 20, Some(64 << 20), Some(32)));
        assert_eq!(s.pci_addr(), None);
        // Display round-trips.
        assert_eq!(Spec::parse(&s.to_string()).unwrap(), s);
    }

    #[test]
    fn rejects_bad_specs() {
        for bad in ["spdk:", "spdk:traddr=1.2.3.4", "spdk:trtype=TCP,ns=0", "spdk:trtype=TCP,off=x", "spdk:trtype", "spdk:trtype="] {
            assert!(Spec::parse(bad).is_err(), "{bad}");
        }
        assert!(Spec::is_spdk("spdk:trtype=PCIe"));
        assert!(!Spec::is_spdk("/dev/nvme0n1"));
    }
}
