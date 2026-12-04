//! NFS server for owfs: NFS v3 + MOUNT v3 (and NLM, NFSv4.1/4.2) on one
//! TCP port, over any [`owfs_vfs::Vfs`]. See docs/design-gateways.md.

pub mod export;
pub mod fh;
pub mod mount;
pub mod nfs3;
pub mod nfs4;
pub mod nfs4attr;
pub mod nlm;
pub mod portmap;
pub mod rpc;
pub mod xdr;

pub use export::{Cidr, Export, ExportConfig, Squash};

use owfs_vfs::{Caller, FileType, Vfs, VfsError};
use rpc::{Call, Reply};
use std::path::PathBuf;
use std::sync::Arc;

pub struct NfsServer<V: Vfs> {
    pub vfs: Arc<V>,
    pub(crate) exports: Vec<Export>,
    /// Changes on every start: clients resend uncommitted UNSTABLE writes.
    pub(crate) write_verf: [u8; 8],
    pub(crate) v4: nfs4::V4,
    pub(crate) pseudo: nfs4::Pseudo,
    pub(crate) nlm: nlm::Nlm,
    /// Where NFS/MOUNT/NLM listen (for portmapper answers).
    addr: std::sync::Mutex<Option<std::net::SocketAddr>>,
}

/// Options beyond the exports.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// Where NFSv4 client records live, so clients can reclaim opens and
    /// locks after a restart (grace period). Without it, a restart loses
    /// NFSv4 state like a server that forgot its clients. Also holds the
    /// NLM host list and NSM state number (NFSv3 lock recovery).
    pub state_dir: Option<PathBuf>,
    /// Port of the clients' portmappers for NLM callbacks and SM_NOTIFY
    /// (0 = 111; tests use another).
    pub client_portmap_port: u16,
}

impl<V: Vfs> NfsServer<V> {
    /// Resolve every export path (as root) and build the server.
    pub async fn new(vfs: Arc<V>, configs: Vec<ExportConfig>) -> Result<Self, String> {
        Self::with_options(vfs, configs, Options::default()).await
    }

    pub async fn with_options(vfs: Arc<V>, configs: Vec<ExportConfig>, opts: Options) -> Result<Self, String> {
        if configs.is_empty() || configs.len() > 255 {
            return Err("need between 1 and 255 exports".into());
        }
        let root = Caller::root();
        let mut exports = Vec::new();
        let mut pseudo = nfs4::Pseudo::default();
        let has_root = configs.iter().any(|c| mount::normalize(&c.path) == "/");
        if !has_root {
            pseudo.root = Some(vfs.root());
        }
        for (i, cfg) in configs.into_iter().enumerate() {
            let norm = mount::normalize(&cfg.path);
            let mut ino = vfs.root();
            for comp in norm.split('/').filter(|c| !c.is_empty()) {
                let a = vfs.lookup(&root, ino, comp).await.map_err(|e| format!("export {norm}: {e}"))?;
                if !has_root && !pseudo.export_of.contains_key(&ino) {
                    let kids = pseudo.children.entry(ino).or_default();
                    if !kids.iter().any(|(n, _)| n == comp) {
                        kids.push((comp.to_string(), a.ino));
                    }
                    pseudo.parent.insert(a.ino, ino);
                }
                ino = a.ino;
            }
            pseudo.export_of.entry(ino).or_insert(i as u8);
            let a = vfs.getattr(ino).await.map_err(|e| format!("export {norm}: {e}"))?;
            if a.kind != FileType::Dir {
                return Err(format!("export {norm}: {}", VfsError::NotDir));
            }
            exports.push(Export { id: i as u8, cfg: ExportConfig { path: norm, ..cfg }, root: ino });
        }
        for kids in pseudo.children.values_mut() {
            kids.sort();
        }
        Ok(NfsServer {
            vfs,
            exports,
            write_verf: rand::random(),
            v4: nfs4::V4::new(opts.state_dir.clone()),
            pseudo,
            nlm: nlm::Nlm::new(opts.state_dir, if opts.client_portmap_port == 0 { 111 } else { opts.client_portmap_port }),
            addr: std::sync::Mutex::new(None),
        })
    }

    /// Tell the server where it listens, so its portmapper answers point there.
    pub fn set_addr(&self, addr: std::net::SocketAddr) {
        *self.addr.lock().unwrap() = Some(addr);
    }

    pub fn exports(&self) -> &[Export] {
        &self.exports
    }

    pub(crate) fn export(&self, id: u8) -> Option<&Export> {
        self.exports.get(id as usize)
    }
}

impl<V: Vfs> rpc::Service for NfsServer<V> {
    async fn call(&self, call: Call) -> Reply {
        match (call.prog, call.vers) {
            (nfs3::PROGRAM, 3) => self.nfs3(&call).await,
            (nfs3::PROGRAM, 4) => self.nfs4(&call).await,
            (nfs3::PROGRAM, _) => Reply::ProgMismatch(3, 4),
            (mount::PROGRAM, 3) => self.mount3(&call).await,
            (mount::PROGRAM, _) => Reply::ProgMismatch(3, 3),
            (nlm::PROGRAM, 4) => self.nlm4(&call).await,
            (nlm::PROGRAM, _) => Reply::ProgMismatch(4, 4),
            (nlm::NSM_PROGRAM, 1) => self.nsm1(&call).await,
            (nlm::NSM_PROGRAM, _) => Reply::ProgMismatch(1, 1),
            (portmap::PROGRAM, 2..=4) => {
                let addr = *self.addr.lock().unwrap();
                match addr {
                    Some(a) => {
                        // Answer with the address the client reached us on
                        // when we listen on a wildcard.
                        let ip = if a.ip().is_unspecified() { call.local.map(|l| l.ip()).unwrap_or(a.ip()) } else { a.ip() };
                        portmap::answer(&call, ip, a.port())
                    }
                    None => Reply::ProgUnavail,
                }
            }
            (portmap::PROGRAM, _) => Reply::ProgMismatch(2, 4),
            _ => Reply::ProgUnavail,
        }
    }
}
