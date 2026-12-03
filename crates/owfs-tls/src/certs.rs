//! Cluster CA and node certificates (`owfsctl tls ...`).
//!
//! Layout of a TLS directory (default `/etc/owfs/tls`):
//! `ca.crt` (trust bundle), `node.crt`, `node.key` (0600) on every node;
//! the CA directory additionally holds `ca.key` (0600) and should live
//! only where certificates are issued.

use crate::Error;
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, SanType,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;
use std::io::Write;
use std::path::Path;

/// What `owfsctl tls show` prints about a certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertInfo {
    pub subject: String,
    pub issuer: String,
    /// DNS names and IP addresses.
    pub sans: Vec<String>,
    pub not_before: i64,
    pub not_after: i64,
    pub is_ca: bool,
    /// SHA-256 of the DER, hex.
    pub fingerprint: String,
}

pub fn fingerprint(der: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, der).as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

/// Parse a DER certificate.
pub fn info(der: &CertificateDer<'_>) -> Result<CertInfo, Error> {
    use x509_parser::prelude::*;
    let (_, c) = X509Certificate::from_der(der).map_err(|e| Error::Material(format!("certificate: {e}")))?;
    let mut sans = Vec::new();
    if let Ok(Some(ext)) = c.subject_alternative_name() {
        for n in &ext.value.general_names {
            match n {
                GeneralName::DNSName(d) => sans.push(d.to_string()),
                GeneralName::IPAddress(b) if b.len() == 4 => {
                    sans.push(std::net::Ipv4Addr::from(<[u8; 4]>::try_from(*b).unwrap()).to_string())
                }
                GeneralName::IPAddress(b) if b.len() == 16 => {
                    sans.push(std::net::Ipv6Addr::from(<[u8; 16]>::try_from(*b).unwrap()).to_string())
                }
                _ => {}
            }
        }
    }
    Ok(CertInfo {
        subject: c.subject().to_string(),
        issuer: c.issuer().to_string(),
        sans,
        not_before: c.validity().not_before.timestamp(),
        not_after: c.validity().not_after.timestamp(),
        is_ca: c.is_ca(),
        fingerprint: fingerprint(der),
    })
}

/// Every certificate in a PEM file.
pub fn read_pem(path: &Path) -> Result<Vec<CertificateDer<'static>>, Error> {
    CertificateDer::pem_file_iter(path)
        .map_err(|e| Error::Material(format!("{}: {e}", path.display())))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| Error::Material(format!("{}: {e}", path.display())))
}

fn pem_of(der: &CertificateDer<'_>) -> String {
    pem_encode("CERTIFICATE", der.as_ref())
}

fn pem_encode(tag: &str, der: &[u8]) -> String {
    const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut b = String::new();
    for c in der.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for i in 0..4 {
            b.push(if i <= c.len() { B64[(n >> (18 - 6 * i) & 63) as usize] as char } else { '=' });
        }
    }
    let mut out = format!("-----BEGIN {tag}-----\n");
    for line in b.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(line).unwrap());
        out.push('\n');
    }
    out.push_str(&format!("-----END {tag}-----\n"));
    out
}

/// Write a file atomically (temp + rename), so a reloading reader never sees
/// half of it. `secret`: mode 0600.
pub fn write_atomic(path: &Path, data: &[u8], secret: bool) -> Result<(), Error> {
    let dir = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    std::fs::create_dir_all(dir).map_err(|e| Error::Material(format!("{}: {e}", dir.display())))?;
    let tmp = dir.join(format!(".{}.tmp{}", path.file_name().unwrap().to_string_lossy(), std::process::id()));
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.mode(if secret { 0o600 } else { 0o644 });
    }
    let res = (|| {
        let mut f = o.open(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res.map_err(|e| Error::Material(format!("{}: {e}", path.display())))
}

fn validity(p: &mut CertificateParams, days: u32) {
    let now = time::OffsetDateTime::now_utc();
    p.not_before = now - time::Duration::hours(1); // tolerate small clock skew
    p.not_after = now + time::Duration::days(days as i64);
}

fn rc(e: rcgen::Error) -> Error {
    Error::Material(format!("certificate generation: {e}"))
}

/// Create a cluster CA in `dir` (`ca.crt`, `ca.key`). Refuses to overwrite.
pub fn init_ca(dir: &Path, name: &str, days: u32) -> Result<CertInfo, Error> {
    let (crt, key) = (dir.join("ca.crt"), dir.join("ca.key"));
    if key.exists() {
        return Err(Error::Material(format!("{} exists: not overwriting a CA key", key.display())));
    }
    let mut p = CertificateParams::new(Vec::<String>::new()).map_err(rc)?;
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, name);
    dn.push(DnType::OrganizationName, "owfs");
    p.distinguished_name = dn;
    p.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    p.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign, KeyUsagePurpose::DigitalSignature];
    validity(&mut p, days);
    let kp = KeyPair::generate().map_err(rc)?;
    let cert = p.self_signed(&kp).map_err(rc)?;
    write_atomic(&key, kp.serialize_pem().as_bytes(), true)?;
    write_atomic(&crt, cert.pem().as_bytes(), false)?;
    info(cert.der())
}

/// Issue a node certificate from the CA in `ca_dir` into `out`
/// (`node.crt`, `node.key`, and `ca.crt` if `out` has none). Every owfs
/// process is both a server and a client, so the certificate is both.
pub fn issue(ca_dir: &Path, out: &Path, name: &str, sans: &[String], days: u32) -> Result<CertInfo, Error> {
    let ca_pem = std::fs::read_to_string(ca_dir.join("ca.crt")).map_err(|e| Error::Material(format!("ca.crt: {e}")))?;
    let ca_key_pem =
        std::fs::read_to_string(ca_dir.join("ca.key")).map_err(|e| Error::Material(format!("ca.key: {e}")))?;
    let ca_key = KeyPair::from_pem(&ca_key_pem).map_err(rc)?;
    // The first certificate in ca.crt is the CA this directory signs with.
    let ca_der = CertificateDer::pem_slice_iter(ca_pem.as_bytes())
        .next()
        .ok_or_else(|| Error::Material("ca.crt: no certificate".into()))?
        .map_err(|e| Error::Material(format!("ca.crt: {e}")))?;
    let issuer = Issuer::from_ca_cert_der(&ca_der, ca_key).map_err(rc)?;

    let mut all: Vec<String> = vec![name.to_string()];
    all.extend(sans.iter().cloned());
    all.dedup();
    let mut p = CertificateParams::new(Vec::<String>::new()).map_err(rc)?;
    p.subject_alt_names = all
        .iter()
        .map(|s| match s.parse::<std::net::IpAddr>() {
            Ok(ip) => Ok(SanType::IpAddress(ip)),
            Err(_) => s.clone().try_into().map(SanType::DnsName).map_err(rc),
        })
        .collect::<Result<_, _>>()?;
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, name);
    dn.push(DnType::OrganizationName, "owfs");
    p.distinguished_name = dn;
    p.is_ca = IsCa::ExplicitNoCa;
    p.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    p.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
    p.use_authority_key_identifier_extension = true;
    validity(&mut p, days);
    let kp = KeyPair::generate().map_err(rc)?;
    let cert = p.signed_by(&kp, &issuer).map_err(rc)?;
    write_atomic(&out.join("node.key"), kp.serialize_pem().as_bytes(), true)?;
    write_atomic(&out.join("node.crt"), cert.pem().as_bytes(), false)?;
    if !out.join("ca.crt").exists() {
        write_atomic(&out.join("ca.crt"), ca_pem.as_bytes(), false)?;
    }
    info(cert.der())
}

/// Add every CA certificate in `pem` to the trust bundle `bundle`
/// (skipping ones already there). Returns the bundle's fingerprints.
pub fn trust_add(bundle: &Path, pem: &Path) -> Result<Vec<String>, Error> {
    let mut have = if bundle.exists() { read_pem(bundle)? } else { Vec::new() };
    for c in read_pem(pem)? {
        if !info(&c)?.is_ca {
            return Err(Error::Material(format!("{}: not a CA certificate", pem.display())));
        }
        if !have.iter().any(|h| h.as_ref() == c.as_ref()) {
            have.push(c);
        }
    }
    save_bundle(bundle, &have)
}

/// Remove the CA whose fingerprint starts with `prefix` (at least 8 hex
/// digits) from the bundle. Refuses to remove the last one.
pub fn trust_remove(bundle: &Path, prefix: &str) -> Result<Vec<String>, Error> {
    let prefix = prefix.to_ascii_lowercase().replace(':', "");
    if prefix.len() < 8 {
        return Err(Error::Material("give at least 8 hex digits of the fingerprint".into()));
    }
    let have = read_pem(bundle)?;
    let keep: Vec<_> = have.iter().filter(|c| !fingerprint(c).starts_with(&prefix)).cloned().collect();
    if keep.len() == have.len() {
        return Err(Error::Material(format!("no CA with fingerprint {prefix}… in {}", bundle.display())));
    }
    if keep.is_empty() {
        return Err(Error::Material("refusing to remove the last CA from the trust bundle".into()));
    }
    save_bundle(bundle, &keep)
}

fn save_bundle(bundle: &Path, certs: &[CertificateDer<'static>]) -> Result<Vec<String>, Error> {
    let text: String = certs.iter().map(pem_of).collect();
    write_atomic(bundle, text.as_bytes(), false)?;
    Ok(certs.iter().map(|c| fingerprint(c)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pem_roundtrip() {
        for n in 0..10usize {
            let der: Vec<u8> = (0..(100 + n) as u8).collect();
            let pem = pem_encode("CERTIFICATE", &der);
            let back = CertificateDer::pem_slice_iter(pem.as_bytes()).next().unwrap().unwrap();
            assert_eq!(back.as_ref(), &der[..]);
        }
    }

    #[test]
    fn ca_issue_trust() {
        let d = tempfile::tempdir().unwrap();
        let (ca, node) = (d.path().join("ca"), d.path().join("node"));
        let ci = init_ca(&ca, "test CA", 30).unwrap();
        assert!(ci.is_ca);
        assert!(init_ca(&ca, "again", 30).is_err(), "no overwrite");
        let ni = issue(&ca, &node, "node1", &["10.0.0.5".into(), "n1.example".into()], 10).unwrap();
        assert!(!ni.is_ca);
        assert_eq!(ni.sans, vec!["node1", "10.0.0.5", "n1.example"]);
        assert_eq!(ni.issuer, ci.subject);
        assert!(ni.not_after - ni.not_before >= 10 * 86400);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(node.join("node.key")).unwrap().permissions().mode() & 0o777, 0o600);
            assert_eq!(std::fs::metadata(ca.join("ca.key")).unwrap().permissions().mode() & 0o777, 0o600);
        }
        // CA rotation: add a second CA, then remove the first.
        let ca2 = d.path().join("ca2");
        let c2 = init_ca(&ca2, "test CA 2", 30).unwrap();
        let fps = trust_add(&node.join("ca.crt"), &ca2.join("ca.crt")).unwrap();
        assert_eq!(fps, vec![ci.fingerprint.clone(), c2.fingerprint.clone()]);
        assert_eq!(trust_add(&node.join("ca.crt"), &ca2.join("ca.crt")).unwrap().len(), 2, "idempotent");
        assert!(trust_add(&node.join("ca.crt"), &node.join("node.crt")).is_err(), "leaf is not a CA");
        let fps = trust_remove(&node.join("ca.crt"), &ci.fingerprint[..12]).unwrap();
        assert_eq!(fps, vec![c2.fingerprint.clone()]);
        assert!(trust_remove(&node.join("ca.crt"), &c2.fingerprint[..12]).is_err(), "last CA stays");
    }
}
