//! Certificates, key and trust bundle, reloaded from disk when they change.
//!
//! rustls keeps one `ServerConfig` / `ClientConfig` for the life of the
//! process; the resolvers and verifiers here look up the current material on
//! every handshake, so replacing the files rotates certificates (and CAs)
//! without a restart. A half-finished replacement (new certificate, old key)
//! doesn't match and is ignored until the key arrives.

use crate::Error;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{ResolvesClientCert, WebPkiServerVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::server::{ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{CertificateError, DigitallySignedStruct, DistinguishedName, RootCertStore, SignatureScheme};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime};

/// How often (at most) the files are checked for changes.
const RECHECK: Duration = Duration::from_secs(1);
/// Warn when this node's certificate expires sooner than this.
pub const EXPIRY_WARNING: Duration = Duration::from_secs(30 * 86400);

pub(crate) struct Loaded {
    pub key: Arc<CertifiedKey>,
    pub client_verifier: Arc<dyn ClientCertVerifier>,
    pub server_verifier: Arc<WebPkiServerVerifier>,
    /// Leaf certificate's notAfter (unix seconds).
    pub not_after: i64,
}

type Stamp = Vec<Option<(SystemTime, u64)>>;

pub(crate) struct Material {
    paths: [PathBuf; 3], // ca, cert, key
    provider: Arc<CryptoProvider>,
    current: RwLock<Arc<Loaded>>,
    check: Mutex<(Instant, Stamp)>,
}

impl std::fmt::Debug for Material {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Material").field("paths", &self.paths).finish()
    }
}

fn stamp(paths: &[PathBuf]) -> Stamp {
    paths
        .iter()
        .map(|p| std::fs::metadata(p).ok().and_then(|m| Some((m.modified().ok()?, m.len()))))
        .collect()
}

fn read_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, Error> {
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|e| Error::Material(format!("{}: {e}", path.display())))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| Error::Material(format!("{}: {e}", path.display())))?;
    if certs.is_empty() {
        return Err(Error::Material(format!("{}: no certificates", path.display())));
    }
    Ok(certs)
}

fn load(paths: &[PathBuf; 3], provider: &Arc<CryptoProvider>) -> Result<Loaded, Error> {
    let [ca, cert, key] = paths;
    let mut roots = RootCertStore::empty();
    for c in read_certs(ca)? {
        roots.add(c).map_err(|e| Error::Material(format!("{}: {e}", ca.display())))?;
    }
    let roots = Arc::new(roots);
    let chain = read_certs(cert)?;
    let key_der =
        PrivateKeyDer::from_pem_file(key).map_err(|e| Error::Material(format!("{}: {e}", key.display())))?;
    let signer = provider
        .key_provider
        .load_private_key(key_der)
        .map_err(|e| Error::Material(format!("{}: {e}", key.display())))?;
    let ck = CertifiedKey::new(chain, signer);
    ck.keys_match().map_err(|e| Error::Material(format!("{} doesn't match {}: {e}", key.display(), cert.display())))?;
    let not_after = crate::certs::info(&ck.cert[0]).map(|i| i.not_after).unwrap_or(i64::MAX);
    let client_verifier = WebPkiClientVerifier::builder_with_provider(roots.clone(), provider.clone())
        .build()
        .map_err(|e| Error::Material(format!("client verifier: {e}")))?;
    let server_verifier = WebPkiServerVerifier::builder_with_provider(roots, provider.clone())
        .build()
        .map_err(|e| Error::Material(format!("server verifier: {e}")))?;
    Ok(Loaded { key: Arc::new(ck), client_verifier, server_verifier, not_after })
}

fn warn_expiry(l: &Loaded, cert: &Path) {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap_or_default().as_secs() as i64;
    let left = l.not_after - now;
    if left <= 0 {
        tracing::error!(cert = %cert.display(), "this node's TLS certificate has EXPIRED: peers will refuse it");
    } else if (left as u64) < EXPIRY_WARNING.as_secs() {
        tracing::warn!(cert = %cert.display(), days = left / 86400, "this node's TLS certificate expires soon: issue a new one");
    }
}

impl Material {
    pub fn open(ca: &Path, cert: &Path, key: &Path, provider: Arc<CryptoProvider>) -> Result<Arc<Self>, Error> {
        let paths = [ca.to_path_buf(), cert.to_path_buf(), key.to_path_buf()];
        let st = stamp(&paths);
        let loaded = load(&paths, &provider)?;
        warn_expiry(&loaded, cert);
        Ok(Arc::new(Self { paths, provider, current: RwLock::new(Arc::new(loaded)), check: Mutex::new((Instant::now(), st)) }))
    }

    /// The material to use now, reloading it first if the files changed.
    pub fn current(&self) -> Arc<Loaded> {
        if let Ok(mut c) = self.check.try_lock() {
            if c.0.elapsed() >= RECHECK {
                c.0 = Instant::now();
                let st = stamp(&self.paths);
                if st != c.1 {
                    match load(&self.paths, &self.provider) {
                        Ok(l) => {
                            tracing::info!(cert = %self.paths[1].display(), "TLS material reloaded");
                            warn_expiry(&l, &self.paths[1]);
                            *self.current.write().unwrap() = Arc::new(l);
                            c.1 = st;
                        }
                        // Keep serving with the old material; retried on the
                        // next check (e.g. the key file hasn't arrived yet).
                        Err(e) => tracing::warn!(error = %e, "TLS material changed but doesn't load; keeping the previous one"),
                    }
                }
            }
        }
        self.current.read().unwrap().clone()
    }

    /// Force the next `current()` to look at the files (tests).
    pub fn recheck_now(&self) {
        self.check.lock().unwrap().0 = Instant::now() - RECHECK;
    }
}

/// Presents this node's certificate, as a server and as a client.
#[derive(Debug)]
pub(crate) struct CertResolver(pub Arc<Material>);

impl ResolvesServerCert for CertResolver {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.current().key.clone())
    }
}

impl ResolvesClientCert for CertResolver {
    fn resolve(&self, _hints: &[&[u8]], _schemes: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        Some(self.0.current().key.clone())
    }
    fn has_certs(&self) -> bool {
        true
    }
}

/// Servers: a client must present a certificate from a cluster CA.
#[derive(Debug)]
pub(crate) struct ClientVerifier(pub Arc<Material>);

impl ClientCertVerifier for ClientVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[] // every node has exactly one certificate to offer
    }
    fn client_auth_mandatory(&self) -> bool {
        true
    }
    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.0.current().client_verifier.verify_client_cert(end_entity, intermediates, now)
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0.provider.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0.provider.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.provider.signature_verification_algorithms.supported_schemes()
    }
}

/// Clients: the server must present a certificate from a cluster CA and,
/// unless `verify_name` is off, one that names the host we dialed.
#[derive(Debug)]
pub(crate) struct ServerVerifier {
    pub material: Arc<Material>,
    pub verify_name: bool,
}

impl ServerCertVerifier for ServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let v = self.material.current().server_verifier.clone();
        match v.verify_server_cert(end_entity, intermediates, server_name, ocsp, now) {
            // webpki checks the chain before the name: a name error means
            // the chain to a cluster CA is good.
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) if !self.verify_name => Ok(ServerCertVerified::assertion()),
            r => r,
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.material.provider.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.material.provider.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.material.provider.signature_verification_algorithms.supported_schemes()
    }
}
