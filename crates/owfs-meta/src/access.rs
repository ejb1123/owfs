//! Who may do what (tenants, docs/design-tenancy.md), and the routes that
//! manage tenants, filesystems and credentials.
//!
//! Every handler takes a [`Caller`] (the [`Principal`] that
//! `owfs_auth::protect_with` resolved from the request's token) and calls
//! [`MetaService::allow`] before touching state. Inodes of another tenant's
//! filesystems answer ENOENT (no existence oracle); a role that doesn't
//! allow the access answers EACCES.

use crate::fs::{FsError, Op, ALLOCATE_ID};
use crate::tenancy::{fs_of, fs_root, Credential, CredentialInfo, Filesystem, Quota, Role, Tenant, Usage, VolumeLayout, DEFAULT_TENANT};
use crate::{now_ns, MetaError, MetaService, R};
use axum::extract::{FromRequestParts, Path, State};
use axum::http::request::Parts;
use axum::routing::{get, post};
use axum::{Json, Router};
use owfs_auth::{Capability, Principal};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// The request's principal. Requests that didn't pass through
/// `owfs_auth::protect_with` (in-process tests, a server started without
/// it) are the cluster principal: authorization is exactly as strong as the
/// authentication layer `main` installs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller(pub Principal);

impl<S: Send + Sync> FromRequestParts<S> for Caller {
    type Rejection = std::convert::Infallible;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        Ok(Caller(parts.extensions.get::<Principal>().cloned().unwrap_or(Principal::Cluster)))
    }
}

/// Routes (matched path patterns) a tenant principal may reach at all.
/// Each one's handler calls `allow()` with the inodes or tenant it touches.
/// Every other route is cluster-only, also when a new route forgets its
/// `allow()` ([`tenant_gate`] refuses tenants before the handler runs). To
/// open a route to tenants, add it here and check its `allow()` calls.
pub const TENANT_ROUTES: &[&str] = &[
    // Identity, tenants, filesystems, credentials, capabilities (access.rs:
    // each checks TenantRead/TenantAdmin or the caller's own tenant).
    "/whoami",
    "/tenants",
    "/tenants/{id}",
    "/fs",
    "/fs/{id}",
    "/fs/{id}/usage",
    "/fs/{id}/keys",
    "/fs/{id}/delete",
    "/creds",
    "/creds/{id}/delete",
    "/auth/capability",
    // Cluster settings a client needs to connect (no secrets).
    "/config",
    // Routing on a sharded cluster: the caller's own filesystems only
    // (shardsvc.rs, `ShardMap::for_filesystems`). `/global` stays closed.
    "/shard/map",
    // Namespace and volumes (Read/Write on the inodes).
    "/inode/{ino}",
    "/lookup/{parent}/{name}",
    "/readdir/{ino}",
    "/mkdir",
    "/create",
    "/unlink",
    "/rmdir",
    "/rename",
    "/clone",
    "/setattr",
    "/stripes/{ino}",
    "/commit",
    "/volume/keys",
    "/snapshot",
    "/snapshot/delete",
    "/snapshots/{ino}",
    "/snapshot/{ino}/{name}",
    "/rollback",
    "/lease/acquire",
    "/lease/release",
    "/wal/start",
    "/seg/init",
    "/seg/epoch",
    "/seg/checkpoint",
    "/seg/snapshot",
    "/seg/snapshot/delete",
    "/seg/reduce",
    "/seg/epoch/free",
    "/seg/epoch/placement",
    "/tier/policy",
    "/tier/remote-base",
    "/entry/{parent}/{name}",
    // POSIX, sessions and locks (posix_api.rs, lock_api.rs: sessions are
    // tagged with their tenant).
    "/posix",
    "/posix/readdir/{ino}",
    "/session",
    "/session/adopt",
    "/session/close",
    "/session/events",
    "/open",
    "/close",
    "/lock",
    "/lock/test",
    "/unlock",
    "/grant",
    "/grant/release",
    // Packed files (files_api.rs).
    "/flog/create",
    "/flogs/{fs}",
    "/fmap/{ino}",
    "/file/write",
    "/file/punch",
    "/file/relocate",
    "/flog/{log}/usage",
    "/flog/{log}/live/{epoch}",
];

/// Route layer: a tenant principal on a route not in [`TENANT_ROUTES`] gets
/// 403 EACCES, whatever the handler does. Cluster principals pass.
pub(crate) async fn tenant_gate(req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    use axum::response::IntoResponse;
    if matches!(req.extensions().get::<Principal>(), Some(Principal::Tenant { .. })) {
        let open = req.extensions().get::<axum::extract::MatchedPath>().is_some_and(|p| TENANT_ROUTES.contains(&p.as_str()));
        if !open {
            return MetaError::from(FsError::Access).into_response();
        }
    }
    next.run(req).await
}

/// What a request needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    /// Cluster-wide operations (Raft, nodes, placement, scrub views).
    Cluster,
    /// Read an inode (or a directory's entries).
    Read(u64),
    /// Change an inode (or a directory's entries).
    Write(u64),
    /// See a tenant's objects.
    TenantRead(u32),
    /// Manage a tenant's filesystems and credentials.
    TenantAdmin(u32),
}

/// Lifetime of a data-path capability.
pub const CAPABILITY_TTL_S: u64 = 3600;

static CAPABILITY_KEY: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Sign capabilities with this cluster token instead of `owfs_auth::token()`
/// (tests that run tenants and the cluster in one process).
pub fn set_capability_key(cluster_token: String) {
    let _ = CAPABILITY_KEY.set(cluster_token);
}

impl MetaService {
    /// Refuse the request unless the caller may do `a`.
    pub async fn allow(&self, c: &Caller, a: Access) -> Result<(), MetaError> {
        let Principal::Tenant { tenant, role, .. } = c.0 else {
            return Ok(());
        };
        let denied = match a {
            Access::Cluster => true,
            Access::Read(ino) | Access::Write(ino) => {
                if self.fs.lock().await.tenancy().tenant_of_ino(ino) != Some(tenant) {
                    return Err(FsError::NotFound.into());
                }
                matches!(a, Access::Write(_)) && !role.can_write()
            }
            Access::TenantRead(t) => t != tenant,
            Access::TenantAdmin(t) => t != tenant || role != Role::Admin,
        };
        if denied {
            Err(FsError::Access.into())
        } else {
            Ok(())
        }
    }

    /// Principal for a tenant token, if it names a live credential.
    pub async fn verify_token(&self, token: &str) -> Option<Principal> {
        let (id, secret) = owfs_auth::parse_tenant_token(token)?;
        let fs = self.fs.lock().await;
        let c: &Credential = fs.tenancy().credential(id)?;
        owfs_auth::secret_matches(secret, &c.hash).then_some(Principal::Tenant { tenant: c.tenant, cred: c.id, role: c.role })
    }

    fn caller_tenant(c: &Caller, requested: Option<u32>) -> u32 {
        requested.or(c.0.tenant()).unwrap_or(DEFAULT_TENANT)
    }

    // ------------------------------------------------------- tenants

    pub async fn tenants(&self, c: &Caller) -> Result<Vec<TenantInfo>, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        let t = fs.tenancy();
        Ok(t.tenants()
            .into_iter()
            .filter(|x| c.0.tenant().is_none_or(|me| me == x.id))
            .map(|x| TenantInfo {
                usage: t.tenant_usage(x.id),
                filesystems: t.filesystems().iter().filter(|f| f.tenant == x.id).count(),
                tenant: x,
            })
            .collect())
    }

    async fn tenant_info(&self, id: u32) -> Result<TenantInfo, MetaError> {
        let fs = self.fs.lock().await;
        let t = fs.tenancy();
        let tenant = t.tenant(id)?.clone();
        Ok(TenantInfo { usage: t.tenant_usage(id), filesystems: t.filesystems().iter().filter(|f| f.tenant == id).count(), tenant })
    }

    pub async fn tenant_create(&self, r: TenantCreateReq) -> Result<TenantInfo, MetaError> {
        let name = r.name.clone();
        self.propose(Op::TenantCreate { id: ALLOCATE_ID, name: r.name, quota: r.quota, now: now_ns() }).await?;
        let id = self.fs.lock().await.tenancy().tenant_by_name(&name).ok_or(FsError::NotFound)?.id;
        self.tenant_info(id).await
    }

    pub async fn tenant_update(&self, id: u32, r: TenantUpdateReq) -> Result<TenantInfo, MetaError> {
        self.propose(Op::TenantUpdate { id, name: r.name, quota: r.quota }).await?;
        self.tenant_info(id).await
    }

    pub async fn tenant_delete(&self, id: u32) -> Result<(), MetaError> {
        self.propose(Op::TenantDelete { id }).await?;
        Ok(())
    }

    // ------------------------------------------------------- filesystems

    fn fs_info(fs: &crate::fs::Fs, f: Filesystem) -> FsInfo {
        let t = fs.tenancy();
        FsInfo {
            root: fs_root(f.id),
            usage: t.fs_usage(f.id),
            tenant_name: t.tenant(f.tenant).map(|t| t.name.clone()).unwrap_or_default(),
            fs: f,
        }
    }

    pub async fn filesystems(&self, c: &Caller) -> Result<Vec<FsInfo>, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        let all = fs.tenancy().filesystems();
        Ok(all.into_iter().filter(|f| c.0.tenant().is_none_or(|me| me == f.tenant)).map(|f| Self::fs_info(&fs, f)).collect())
    }

    /// A filesystem the caller may see (ENOENT otherwise).
    pub async fn filesystem(&self, c: &Caller, id: u32) -> Result<FsInfo, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        let f = fs.tenancy().filesystem(id)?.clone();
        if c.0.tenant().is_some_and(|me| me != f.tenant) {
            return Err(FsError::NotFound.into());
        }
        Ok(Self::fs_info(&fs, f))
    }

    pub async fn fs_usage(&self, c: &Caller, id: u32) -> Result<FsUsage, MetaError> {
        let info = self.filesystem(c, id).await?;
        let fs = self.fs.lock().await;
        let t = fs.tenancy();
        let tenant = t.tenant(info.fs.tenant)?;
        Ok(FsUsage {
            fs: id,
            usage: info.usage,
            quota: info.fs.quota,
            tenant: tenant.id,
            tenant_usage: t.tenant_usage(tenant.id),
            tenant_quota: tenant.quota,
            stripe_bytes: fs.fs_stripe_bytes(id, self.layout),
        })
    }

    /// Until per-file layouts reach the data path (widestripe,
    /// LEVEL_FILE_LAYOUT), a filesystem layout other than the server
    /// default would make files that clients encode with the wrong layout.
    /// A filesystem default layout, normalized (chunk size 0 = the server's)
    /// and checked like a file's (`resolve_layout`: level, limits, width).
    async fn check_fs_layout(&self, l: Option<crate::fs::Layout>) -> Result<Option<crate::fs::Layout>, MetaError> {
        let Some(l) = l else { return Ok(None) };
        let l = self.resolve_layout(Some(l)).await?;
        // Below the level only the server default gets through
        // resolve_layout; that is what "no layout" means too, and only
        // "no layout" is allowed in a filesystem op there.
        if self.fs.lock().await.level() < crate::fs::LEVEL_FILE_LAYOUT {
            return Ok(None);
        }
        Ok(Some(l))
    }

    pub async fn fs_create(&self, c: &Caller, r: FsCreateReq) -> Result<FsInfo, MetaError> {
        let tenant = Self::caller_tenant(c, r.tenant);
        self.allow(c, Access::TenantAdmin(tenant)).await?;
        let layout = self.check_fs_layout(r.layout).await?;
        let op = Op::FsCreate {
            id: ALLOCATE_ID,
            tenant,
            name: r.name,
            layout,
            volume_layout: r.volume_layout.unwrap_or_default(),
            quota: r.quota,
            now: now_ns(),
        };
        let m = self.propose(op).await?;
        let root = m.inode.ok_or(FsError::NotFound)?.ino;
        self.filesystem(c, fs_of(root)).await
    }

    pub async fn fs_update(&self, c: &Caller, id: u32, r: FsUpdateReq) -> Result<FsInfo, MetaError> {
        let owner = self.filesystem(c, id).await?.fs.tenant;
        self.allow(c, Access::TenantAdmin(owner)).await?;
        let layout = self.check_fs_layout(r.layout).await?;
        let op = Op::FsUpdate {
            id,
            name: r.name,
            layout,
            clear_layout: r.clear_layout,
            volume_layout: r.volume_layout,
            quota: r.quota,
        };
        self.propose(op).await?;
        self.filesystem(c, id).await
    }

    /// Replace a filesystem's keys (W9): tenant admin, conditional on the
    /// generations it has now.
    pub async fn fs_set_keys(&self, c: &Caller, id: u32, r: FsKeysReq) -> Result<FsInfo, MetaError> {
        let owner = self.filesystem(c, id).await?.fs.tenant;
        self.allow(c, Access::TenantAdmin(owner)).await?;
        self.propose(Op::FsSetKeys { id, expect_gens: r.expect_gens, crypt: r.crypt }).await?;
        self.filesystem(c, id).await
    }

    /// Delete an empty filesystem. The reserved directories the volume and
    /// CSI tooling create (`.volumes`, `.csi`) go too, if empty.
    pub async fn fs_delete(&self, c: &Caller, id: u32) -> Result<(), MetaError> {
        let owner = self.filesystem(c, id).await?.fs.tenant;
        self.allow(c, Access::TenantAdmin(owner)).await?;
        let root = fs_root(id);
        for e in self.readdir(root).await? {
            if RESERVED_DIRS.contains(&e.name.as_str()) && self.readdir(e.ino).await?.is_empty() {
                match self.rmdir(root, &e.name).await {
                    Ok(_) | Err(MetaError::Fs(FsError::NotFound)) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        self.propose(Op::FsDelete { id }).await?;
        Ok(())
    }

    // ------------------------------------------------------- credentials

    pub async fn credentials(&self, c: &Caller) -> Result<Vec<CredentialInfo>, MetaError> {
        self.check_read()?;
        let all = self.fs.lock().await.tenancy().credentials();
        Ok(all.into_iter().filter(|x| c.0.tenant().is_none_or(|me| me == x.tenant)).collect())
    }

    pub async fn cred_create(&self, c: &Caller, r: CredCreateReq) -> Result<NewCredential, MetaError> {
        use rand::RngCore;
        let tenant = Self::caller_tenant(c, r.tenant);
        self.allow(c, Access::TenantAdmin(tenant)).await?;
        let mut raw = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut raw);
        let secret: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        let hash = owfs_auth::secret_hash(&secret);
        let name = r.name.clone();
        self.propose(Op::CredCreate { id: ALLOCATE_ID, tenant, name: r.name, role: r.role, hash, now: now_ns() }).await?;
        let fs = self.fs.lock().await;
        let cred = fs
            .tenancy()
            .credentials()
            .into_iter()
            .find(|x| x.tenant == tenant && x.name == name)
            .ok_or(FsError::NotFound)?;
        Ok(NewCredential { token: owfs_auth::format_tenant_token(cred.id, &secret), cred })
    }

    pub async fn cred_delete(&self, c: &Caller, id: u32) -> Result<(), MetaError> {
        let tenant = self.fs.lock().await.tenancy().credential(id).map(|x| x.tenant);
        let Some(tenant) = tenant else { return Err(FsError::NotFound.into()) };
        if c.0.tenant().is_some_and(|me| me != tenant) {
            return Err(FsError::NotFound.into());
        }
        self.allow(c, Access::TenantAdmin(tenant)).await?;
        self.propose(Op::CredDelete { id }).await?;
        Ok(())
    }

    /// A signed data-path capability for the caller's filesystems.
    pub async fn capability(&self, c: &Caller) -> Result<CapabilityResp, MetaError> {
        self.check_read()?;
        let Principal::Tenant { tenant, role, .. } = c.0 else {
            return Err(FsError::Invalid.into()); // the cluster token needs none
        };
        let filesystems = self.fs.lock().await.tenancy().filesystems().iter().filter(|f| f.tenant == tenant).map(|f| f.id).collect();
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
        let cap = Capability { tenant, filesystems, read_only: role == Role::ReadOnly, expires: now + CAPABILITY_TTL_S };
        let key = CAPABILITY_KEY.get().cloned().or_else(owfs_auth::token).unwrap_or_default();
        Ok(CapabilityResp { cap: cap.sign(&key), capability: cap })
    }
}

impl crate::posix_api::PosixReq {
    /// Every inode this request changes (all need write access).
    pub fn inodes(&self) -> Vec<u64> {
        use crate::posix_api::PosixReq::*;
        match self {
            MkNode { parent, .. } | Unlink { parent, .. } => vec![*parent],
            Link { ino, parent, .. } => vec![*ino, *parent],
            SetAttrs { ino, .. } | SetXattr { ino, .. } | RemoveXattr { ino, .. } => vec![*ino],
            Rename { parent, new_parent, .. } => vec![*parent, *new_parent],
        }
    }
}

/// Directories tooling creates in a filesystem root (volumes, CSI).
pub const RESERVED_DIRS: &[&str] = &[".volumes", ".csi"];

/// `owfs_auth::protect_with` verifier backed by the replicated credentials.
pub fn verifier(svc: Arc<MetaService>) -> owfs_auth::Verifier {
    Arc::new(move |token: String| {
        let svc = svc.clone();
        Box::pin(async move { svc.verify_token(&token).await })
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenantInfo {
    #[serde(flatten)]
    pub tenant: Tenant,
    pub usage: Usage,
    pub filesystems: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsInfo {
    #[serde(flatten)]
    pub fs: Filesystem,
    /// Root directory inode (volumes live in `<root>/.volumes`).
    pub root: u64,
    pub usage: Usage,
    pub tenant_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsUsage {
    pub fs: u32,
    pub usage: Usage,
    pub quota: Quota,
    pub tenant: u32,
    pub tenant_usage: Usage,
    pub tenant_quota: Quota,
    /// Logical bytes of every stripe version the filesystem's files,
    /// snapshots and clones reference (physical use before EC overhead;
    /// segment volumes not included).
    pub stripe_bytes: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TenantCreateReq {
    pub name: String,
    #[serde(default)]
    pub quota: Quota,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TenantUpdateReq {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub quota: Option<Quota>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FsCreateReq {
    /// Owner (cluster admin only; tenants create in their own).
    #[serde(default)]
    pub tenant: Option<u32>,
    pub name: String,
    #[serde(default)]
    pub layout: Option<crate::fs::Layout>,
    #[serde(default)]
    pub volume_layout: Option<VolumeLayout>,
    #[serde(default)]
    pub quota: Quota,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FsUpdateReq {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub layout: Option<crate::fs::Layout>,
    /// Back to the cluster default layout.
    #[serde(default)]
    pub clear_layout: bool,
    #[serde(default)]
    pub volume_layout: Option<VolumeLayout>,
    #[serde(default)]
    pub quota: Option<Quota>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FsKeysReq {
    /// The key generations the filesystem has now (ESTALE otherwise).
    #[serde(default)]
    pub expect_gens: Vec<u8>,
    pub crypt: Option<crate::tenancy::FsCrypt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CredCreateReq {
    #[serde(default)]
    pub tenant: Option<u32>,
    pub name: String,
    pub role: Role,
}

/// A new credential and its token (shown once; only a hash is kept).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewCredential {
    pub cred: CredentialInfo,
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityResp {
    pub cap: String,
    pub capability: Capability,
}

type Svc = State<Arc<MetaService>>;

pub(crate) fn routes() -> Router<Arc<MetaService>> {
    Router::new()
        .route("/whoami", get(|c: Caller| async move { Json(c.0) }))
        .route(
            "/tenants",
            get(|State(s): Svc, c: Caller| async move { R::Ok(Json(s.tenants(&c).await?)) }).post(
                |State(s): Svc, c: Caller, Json(r): Json<TenantCreateReq>| async move {
                    s.allow(&c, Access::Cluster).await?;
                    R::Ok(Json(s.tenant_create(r).await?))
                },
            ),
        )
        .route(
            "/tenants/{id}",
            get(|State(s): Svc, c: Caller, Path(id): Path<u32>| async move {
                s.allow(&c, Access::TenantRead(id)).await.map_err(|_| MetaError::Fs(FsError::NotFound))?;
                s.check_read()?;
                R::Ok(Json(s.tenant_info(id).await?))
            })
            .post(|State(s): Svc, c: Caller, Path(id): Path<u32>, Json(r): Json<TenantUpdateReq>| async move {
                s.allow(&c, Access::Cluster).await?;
                R::Ok(Json(s.tenant_update(id, r).await?))
            }),
        )
        .route(
            "/tenants/{id}/delete",
            post(|State(s): Svc, c: Caller, Path(id): Path<u32>| async move {
                s.allow(&c, Access::Cluster).await?;
                R::Ok(Json(s.tenant_delete(id).await?))
            }),
        )
        .route(
            "/fs",
            get(|State(s): Svc, c: Caller| async move { R::Ok(Json(s.filesystems(&c).await?)) })
                .post(|State(s): Svc, c: Caller, Json(r): Json<FsCreateReq>| async move { R::Ok(Json(s.fs_create(&c, r).await?)) }),
        )
        .route(
            "/fs/{id}",
            get(|State(s): Svc, c: Caller, Path(id): Path<u32>| async move { R::Ok(Json(s.filesystem(&c, id).await?)) }).post(
                |State(s): Svc, c: Caller, Path(id): Path<u32>, Json(r): Json<FsUpdateReq>| async move {
                    R::Ok(Json(s.fs_update(&c, id, r).await?))
                },
            ),
        )
        .route(
            "/fs/{id}/usage",
            get(|State(s): Svc, c: Caller, Path(id): Path<u32>| async move { R::Ok(Json(s.fs_usage(&c, id).await?)) }),
        )
        .route(
            "/fs/{id}/keys",
            post(|State(s): Svc, c: Caller, Path(id): Path<u32>, Json(r): Json<FsKeysReq>| async move {
                R::Ok(Json(s.fs_set_keys(&c, id, r).await?))
            }),
        )
        .route(
            "/fs/{id}/delete",
            post(|State(s): Svc, c: Caller, Path(id): Path<u32>| async move { R::Ok(Json(s.fs_delete(&c, id).await?)) }),
        )
        .route(
            "/creds",
            get(|State(s): Svc, c: Caller| async move { R::Ok(Json(s.credentials(&c).await?)) })
                .post(|State(s): Svc, c: Caller, Json(r): Json<CredCreateReq>| async move { R::Ok(Json(s.cred_create(&c, r).await?)) }),
        )
        .route(
            "/creds/{id}/delete",
            post(|State(s): Svc, c: Caller, Path(id): Path<u32>| async move { R::Ok(Json(s.cred_delete(&c, id).await?)) }),
        )
        .route("/auth/capability", post(|State(s): Svc, c: Caller| async move { R::Ok(Json(s.capability(&c).await?)) }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{Layout, ROOT};
    use owfs_blockio::blockdev::FileDevice;
    use owfs_blockio::ioq::{IoEngine, IoOptions};
    use serde_json::{json, Value};

    const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };
    const CLUSTER: &str = "cluster-secret-token";

    struct Api {
        base: String,
        http: reqwest::Client,
    }

    impl Api {
        async fn call(&self, token: &str, method: &str, path: &str, body: Value) -> (u16, Value) {
            let url = format!("{}{path}", self.base);
            let req = if method == "GET" { self.http.get(url) } else { self.http.post(url).json(&body) };
            let r = req.bearer_auth(token).send().await.unwrap();
            let status = r.status().as_u16();
            (status, r.json().await.unwrap_or(Value::Null))
        }
        async fn ok(&self, token: &str, method: &str, path: &str, body: Value) -> Value {
            let (s, v) = self.call(token, method, path, body).await;
            assert_eq!(s, 200, "{method} {path}: {v}");
            v
        }
    }

    async fn start() -> (Api, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 8 << 20).unwrap());
        let io = IoEngine::start(FileDevice::open(&p).unwrap(), IoOptions::default()).unwrap();
        let seeds: Vec<String> = (0..6).map(|i| format!("http://n{i}")).collect();
        let svc = Arc::new(MetaService::format(io, L, &seeds).await.unwrap());
        svc.raise_level(None).await.unwrap();
        let app = owfs_auth::protect_with(crate::router(svc.clone()), Some(CLUSTER.into()), verifier(svc));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        // A current client (sends the feature header; see `require_features`).
        (Api { base, http: owfs_auth::http_builder().build().unwrap() }, dir)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tenants_are_isolated_on_every_route() {
        let (api, _dir) = start().await;
        // Cluster admin sets up two tenants, each with a filesystem and tokens.
        let a = api.ok(CLUSTER, "POST", "/tenants", json!({"name": "acme"})).await["id"].as_u64().unwrap();
        let b = api.ok(CLUSTER, "POST", "/tenants", json!({"name": "beta", "quota": {"inodes": 3}})).await["id"].as_u64().unwrap();
        let fs_b = api.ok(CLUSTER, "POST", "/fs", json!({"tenant": b, "name": "vms"})).await;
        let root_b = fs_b["root"].as_u64().unwrap();
        let tok = |v: Value| v["token"].as_str().unwrap().to_string();
        let admin_a = tok(api.ok(CLUSTER, "POST", "/creds", json!({"tenant": a, "name": "ops", "role": "admin"})).await);
        let user_b = tok(api.ok(CLUSTER, "POST", "/creds", json!({"tenant": b, "name": "ci", "role": "user"})).await);
        let ro_b = tok(api.ok(CLUSTER, "POST", "/creds", json!({"tenant": b, "name": "view", "role": "readonly"})).await);

        // Tenant admin creates its own filesystem and works in it.
        // A filesystem layout follows the file-layout rules (LEVEL_FILE_LAYOUT,
        // limits, width <= nodes): 8+2 doesn't fit 6 nodes, 3+3 does.
        let wide = json!({"name": "wide", "layout": {"data": 8, "parity": 2, "chunk_size": 65536}});
        let (s, v) = api.call(&admin_a, "POST", "/fs", wide).await;
        assert_eq!(s, 422);
        assert!(v["error"].as_str().unwrap().starts_with("EINVAL: layout 8+2 needs 10 chunk servers"), "{v}");
        let fit = json!({"name": "fit", "layout": {"data": 3, "parity": 3, "chunk_size": 0}});
        assert_eq!(api.ok(&admin_a, "POST", "/fs", fit).await["layout"], json!({"data": 3, "parity": 3, "chunk_size": 65536}));
        let fs_a = api.ok(&admin_a, "POST", "/fs", json!({"name": "home", "quota": {"bytes": 1000}})).await;
        assert_eq!(fs_a["tenant"].as_u64(), Some(a));
        let root_a = fs_a["root"].as_u64().unwrap();
        let f = api.ok(&admin_a, "POST", "/create", json!({"parent": root_a, "name": "f", "mode": 420})).await["inode"]["ino"]
            .as_u64()
            .unwrap();
        assert_eq!(f >> 40, fs_a["id"].as_u64().unwrap());
        let (s, v) = api.call(&admin_a, "POST", "/setattr", json!({"ino": f, "size": 1001})).await;
        assert_eq!((s, v["error"].as_str()), (422, Some("EDQUOT")));
        api.ok(&admin_a, "POST", "/setattr", json!({"ino": f, "size": 1000})).await;

        // Foreign inodes don't exist for a tenant; nor does the default fs.
        for (m, path, body) in [
            ("GET", format!("/inode/{root_a}"), Value::Null),
            ("GET", format!("/readdir/{root_a}"), Value::Null),
            ("GET", format!("/lookup/{root_a}/f"), Value::Null),
            ("GET", format!("/snapshots/{f}"), Value::Null),
            ("GET", format!("/readdir/{ROOT}"), Value::Null),
            ("GET", format!("/stripes/{f}"), Value::Null),
            ("POST", "/create".into(), json!({"parent": root_a, "name": "x", "mode": 420})),
            ("POST", "/setattr".into(), json!({"ino": f, "size": 1})),
            ("POST", "/lease/acquire".into(), json!({"ino": f, "holder": "h"})),
            ("POST", "/rename".into(), json!({"parent": root_b, "name": "a", "new_parent": root_a, "new_name": "b"})),
        ] {
            let (s, v) = api.call(&user_b, m, &path, body).await;
            assert_eq!((s, v["error"].as_str()), (404, Some("ENOENT")), "{m} {path}");
        }
        assert_eq!(api.call(&user_b, "GET", &format!("/fs/{}", fs_a["id"]), Value::Null).await.0, 404);
        // Tenant b sees only its own objects.
        let list = api.ok(&user_b, "GET", "/fs", Value::Null).await;
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["name"], "vms");
        assert_eq!(api.ok(&user_b, "GET", "/tenants", Value::Null).await.as_array().unwrap().len(), 1);
        assert_eq!(api.ok(&user_b, "GET", "/creds", Value::Null).await.as_array().unwrap().len(), 2);
        assert_eq!(api.ok(&user_b, "GET", "/whoami", Value::Null).await["tenant"].as_u64(), Some(b));
        // Cluster routes and admin operations are refused.
        for (m, path) in [("GET", "/allstripes"), ("GET", "/seglogs"), ("GET", "/wals"), ("GET", "/raft/status"), ("POST", "/tenants")] {
            assert_eq!(api.call(&user_b, m, path, json!({"name": "evil"})).await.0, 403, "{m} {path}");
        }
        assert_eq!(api.call(&user_b, "POST", "/fs", json!({"name": "more"})).await.0, 403, "user isn't tenant admin");
        assert_eq!(api.call(&admin_a, "POST", "/fs", json!({"tenant": b, "name": "steal"})).await.0, 403);
        assert_eq!(api.call(&admin_a, "POST", &format!("/fs/{}/delete", fs_b["id"]), Value::Null).await.0, 404);
        // Users write in their filesystem; read-only tokens only read.
        api.ok(&user_b, "POST", "/mkdir", json!({"parent": root_b, "name": "d", "mode": 493})).await;
        assert_eq!(api.call(&ro_b, "POST", "/mkdir", json!({"parent": root_b, "name": "e", "mode": 493})).await.0, 403);
        assert_eq!(api.ok(&ro_b, "GET", &format!("/readdir/{root_b}"), Value::Null).await.as_array().unwrap().len(), 1);
        // Tenant inode quota (root + d + one more).
        api.ok(&user_b, "POST", "/mkdir", json!({"parent": root_b, "name": "e", "mode": 493})).await;
        let (s, v) = api.call(&user_b, "POST", "/mkdir", json!({"parent": root_b, "name": "g", "mode": 493})).await;
        assert_eq!((s, v["error"].as_str()), (422, Some("EDQUOT")));
        let usage = api.ok(&user_b, "GET", &format!("/fs/{}/usage", fs_b["id"]), Value::Null).await;
        assert_eq!(usage["tenant_usage"]["inodes"].as_u64(), Some(3));
        // Bad and revoked tokens get nothing.
        assert_eq!(api.call("owfs1.999.nope", "GET", "/fs", Value::Null).await.0, 401);
        assert_eq!(api.call("wrong", "GET", "/config", Value::Null).await.0, 401);
        let ro_id = api.ok(&ro_b, "GET", "/whoami", Value::Null).await["cred"].as_u64().unwrap();
        assert_eq!(api.call(&user_b, "POST", &format!("/creds/{ro_id}/delete"), Value::Null).await.0, 403, "users can't revoke");
        api.ok(CLUSTER, "POST", &format!("/creds/{ro_id}/delete"), Value::Null).await;
        assert_eq!(api.call(&ro_b, "GET", "/fs", Value::Null).await.0, 401);
        // The cluster token still sees everything.
        assert_eq!(api.ok(CLUSTER, "GET", "/fs", Value::Null).await.as_array().unwrap().len(), 4); // default, vms, home, fit
        api.ok(CLUSTER, "GET", &format!("/readdir/{root_a}"), Value::Null).await;
    }

    /// A route that forgets `allow()` is still closed to tenants.
    #[tokio::test]
    async fn the_tenant_gate_closes_routes_that_forget_their_check() {
        use axum::body::Body;
        use axum::http::Request;
        use tower::ServiceExt;
        let app = Router::new()
            .route("/forgot-allow", get(|| async { "open" }))
            .route("/whoami", get(|| async { "me" }))
            .route_layer(axum::middleware::from_fn(tenant_gate));
        let status = |path: &'static str, p: Option<Principal>| {
            let app = app.clone();
            async move {
                let mut r = Request::get(path).body(Body::empty()).unwrap();
                if let Some(p) = p {
                    r.extensions_mut().insert(p);
                }
                app.oneshot(r).await.unwrap().status().as_u16()
            }
        };
        let tenant = || Some(Principal::Tenant { tenant: 3, cred: 1, role: Role::Admin });
        assert_eq!(status("/forgot-allow", tenant()).await, 403);
        assert_eq!(status("/whoami", tenant()).await, 200, "listed routes stay open");
        assert_eq!(status("/forgot-allow", Some(Principal::Cluster)).await, 200);
        assert_eq!(status("/forgot-allow", None).await, 200, "no auth layer: cluster");
    }

    /// On the real router: unlisted routes refuse tenants before their
    /// handlers run, and every `TENANT_ROUTES` pattern names a real route
    /// (a renamed route would otherwise turn into a silent 403 for tenants).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tenant_routes_exist_and_the_rest_are_closed() {
        let (api, _dir) = start().await;
        let t = api.ok(CLUSTER, "POST", "/tenants", json!({"name": "acme"})).await["id"].as_u64().unwrap();
        let admin = api.ok(CLUSTER, "POST", "/creds", json!({"tenant": t, "name": "ops", "role": "admin"})).await["token"]
            .as_str()
            .unwrap()
            .to_string();
        for (m, path) in [
            ("POST", "/nodes/drive"),
            ("POST", "/nodes/eject"),
            ("POST", "/nodes/hold"),
            ("GET", "/cluster/eject-policy"),
            ("POST", "/cluster/eject-policy"),
            ("GET", "/global"),
            ("POST", "/txn/prepare"),
            ("POST", "/placement"),
        ] {
            let (s, v) = api.call(&admin, m, path, json!({})).await;
            assert_eq!((s, v["error"].as_str()), (403, Some("EACCES")), "{m} {path}");
        }
        // The routing table is open to tenants, filtered to their own
        // filesystems (none yet here).
        let (s, v) = api.call(&admin, "GET", "/shard/map", json!({})).await;
        assert_eq!(s, 200, "{v}");
        assert!(v["homes"].as_array().is_none_or(|h| h.is_empty()) && v["splits"].as_array().is_none_or(|h| h.is_empty()), "{v}");
        for pattern in TENANT_ROUTES {
            let path = pattern.split('/').map(|p| if p.starts_with('{') { "1" } else { p }).collect::<Vec<_>>().join("/");
            // An unmatched path is axum's bare 404; a handler's 404 carries
            // an errno, and a wrong method is 405.
            let mut found = false;
            for m in ["GET", "POST"] {
                let (s, v) = api.call(CLUSTER, m, &path, json!({})).await;
                found |= !(s == 404 && v.is_null());
            }
            assert!(found, "TENANT_ROUTES has {pattern}, which isn't a route");
        }
        for m in ["GET", "POST"] {
            assert_eq!(api.call(CLUSTER, m, "/no/such/route", json!({})).await, (404, Value::Null), "the check above can fail");
        }
    }

    /// Every POSIX and lock route refuses another tenant's inodes (ENOENT,
    /// as for the namespace routes) and sessions (EACCES).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn posix_and_lock_routes_are_isolated() {
        let (api, _dir) = start().await;
        let mut who = Vec::new();
        for name in ["acme", "beta"] {
            let t = api.ok(CLUSTER, "POST", "/tenants", json!({"name": name})).await["id"].as_u64().unwrap();
            let f = api.ok(CLUSTER, "POST", "/fs", json!({"tenant": t, "name": "home", "quota": {"inodes": 4}})).await;
            let tok = api.ok(CLUSTER, "POST", "/creds", json!({"tenant": t, "name": "u", "role": "user"})).await["token"].as_str().unwrap().to_string();
            who.push((tok, f["root"].as_u64().unwrap(), f["id"].as_u64().unwrap()));
        }
        let ((a, root_a, fs_a), (b, root_b, _)) = (who[0].clone(), who[1].clone());
        let mknode = |parent: u64, name: &str, kind: &str| {
            json!({"req": "mk_node", "parent": parent, "name": name, "kind": kind, "mode": 0o644, "uid": 1, "gid": 1})
        };
        // Tenant a works in its own filesystem; inode numbers are its own.
        let f = api.ok(&a, "POST", "/posix", mknode(root_a, "f", "file")).await["inode"]["ino"].as_u64().unwrap();
        let d = api.ok(&a, "POST", "/posix", mknode(root_a, "d", "dir")).await["inode"]["ino"].as_u64().unwrap();
        assert_eq!((f >> 40, d >> 40), (fs_a, fs_a));
        api.ok(&a, "POST", "/posix", json!({"req": "link", "ino": f, "parent": d, "name": "f2"})).await;
        // Quota: root + f + d + one more.
        api.ok(&a, "POST", "/posix", mknode(d, "l", "fifo")).await;
        let (s, v) = api.call(&a, "POST", "/posix", mknode(d, "m", "fifo")).await;
        assert_eq!((s, v["error"].as_str()), (422, Some("EDQUOT")));
        let g = api.ok(&b, "POST", "/posix", mknode(root_b, "g", "file")).await["inode"]["ino"].as_u64().unwrap();
        let sid = |tok: String| {
            let api = &api;
            async move { api.ok(&tok, "POST", "/session", json!({"id": 0})).await["id"].as_u64().unwrap() }
        };
        let (sa, sb) = (sid(a.clone()).await, sid(b.clone()).await);
        let owner = |s: u64| json!({"session": s, "owner": ""});
        let lock = |ino: u64, s: u64| json!({"ino": ino, "owner": owner(s), "kind": "posix", "typ": "read", "start": 0, "end": 10});
        // b against a's inodes: nothing exists.
        for (m, path, body) in [
            ("POST", "/posix", mknode(root_a, "x", "file")),
            ("POST", "/posix", json!({"req": "link", "ino": f, "parent": root_b, "name": "stolen"})),
            ("POST", "/posix", json!({"req": "set_attrs", "ino": f, "size": 0})),
            ("POST", "/posix", json!({"req": "remove_xattr", "ino": f, "name": "user.x"})),
            ("POST", "/posix", json!({"req": "rename", "parent": root_a, "name": "f", "new_parent": root_a, "new_name": "g", "flags": 0})),
            ("POST", "/posix", json!({"req": "unlink", "parent": root_a, "name": "f"})),
            ("GET", &*format!("/posix/readdir/{root_a}"), Value::Null),
            ("POST", "/open", json!({"session": sb, "ino": f})),
            ("POST", "/close", json!({"session": sb, "ino": f})),
            ("POST", "/lock", lock(f, sb)),
            ("POST", "/lock/test", lock(f, sb)),
            ("POST", "/unlock", json!({"ino": f, "owner": owner(sb), "kind": "posix"})),
        ]
        .iter()
        .map(|(m, p, b)| (*m, p.to_string(), b.clone()))
        .collect::<Vec<_>>()
        {
            let (s, v) = api.call(&b, m, &path, body.clone()).await;
            assert_eq!((s, v["error"].as_str()), (404, Some("ENOENT")), "{m} {path} {body}");
        }
        // ...and a's session isn't b's to use, renew or close.
        for (path, body) in [
            ("/open", json!({"session": sa, "ino": g})),
            ("/lock", lock(g, sa)),
            ("/session", json!({"id": sa})),
            ("/session/close", json!({"id": sa})),
        ] {
            assert_eq!(api.call(&b, "POST", path, body.clone()).await.0, 403, "{path} {body}");
        }
        // Its own session and inode work.
        api.ok(&b, "POST", "/open", json!({"session": sb, "ino": g})).await;
        assert_eq!(api.ok(&b, "POST", "/lock", lock(g, sb)).await["granted"], true);
        // Cluster routes added by other features are cluster-only too.
        for (m, path) in [
            ("GET", "/nodes/refs"),
            ("POST", "/nodes/drain"),
            ("POST", "/nodes/remove"),
            ("POST", "/wal/placement"),
            ("POST", "/nodes/drive"),
            ("POST", "/nodes/eject"),
            ("POST", "/nodes/hold"),
            ("POST", "/cluster/eject-policy"),
        ] {
            let body = json!({"id": 0, "drain": true, "hold": true, "drive": null, "reason": null, "faulty": false, "slow": false, "ino": g, "epoch": 1, "old": [], "nodes": []});
            assert_eq!(api.call(&b, m, path, body).await.0, 403, "{m} {path}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn filesystem_keys_belong_to_their_tenant_admins() {
        let (api, _dir) = start().await;
        let t = api.ok(CLUSTER, "POST", "/tenants", json!({"name": "acme"})).await["id"].as_u64().unwrap();
        let o = api.ok(CLUSTER, "POST", "/tenants", json!({"name": "other"})).await["id"].as_u64().unwrap();
        let tok = |tenant, name: &str, role: &str| {
            let api = &api;
            let body = json!({"tenant": tenant, "name": name, "role": role});
            async move { api.ok(CLUSTER, "POST", "/creds", body).await["token"].as_str().unwrap().to_string() }
        };
        let (admin, user, stranger) = (tok(t, "ops", "admin").await, tok(t, "ci", "user").await, tok(o, "ops", "admin").await);
        let id = api.ok(&admin, "POST", "/fs", json!({"name": "enc"})).await["id"].as_u64().unwrap();
        let keys = json!({"expect_gens": [], "crypt": {"fmt": 1, "encrypt_new": true,
            "keys": [{"gen": 1, "provider": "file", "kek": "m1", "wrapped": "d3JhcHBlZA=="}]}});
        let path = format!("/fs/{id}/keys");
        assert_eq!(api.call(&user, "POST", &path, keys.clone()).await.0, 403, "users don't manage keys");
        assert_eq!(api.call(&stranger, "POST", &path, keys.clone()).await.0, 404, "other tenants don't see the filesystem");
        let f = api.ok(&admin, "POST", &path, keys.clone()).await;
        assert_eq!(f["crypt"]["keys"][0]["kek"], "m1");
        assert_eq!(api.call(&admin, "POST", &path, keys).await.1["error"], "ESTALE", "conditional on the generations");
        assert_eq!(api.ok(&user, "GET", &format!("/fs/{id}"), Value::Null).await["crypt"]["encrypt_new"], true);
        assert_eq!(api.call(&stranger, "GET", &format!("/fs/{id}"), Value::Null).await.0, 404);
    }
}
