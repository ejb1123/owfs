//! A minimal HTTP/1.1 server for `/metrics`, for processes without an HTTP
//! stack of their own (owfs-nbd, owfs-ublk). One thread; scrapes are rare
//! and small.

use crate::Registry;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// A running metrics server. Dropping it stops the server.
pub struct Server {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Server {
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        // Wake the accept loop.
        let _ = TcpStream::connect_timeout(&self.addr, Duration::from_millis(200));
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Serve `GET /metrics` (the global registry, the process metrics and
/// `regs`) and `GET /health` on `addr`. With `token`, `/metrics` requires
/// `Authorization: Bearer <token>` unless `OWFS_METRICS_OPEN=1`.
pub fn serve(addr: &str, regs: Vec<Registry>, token: Option<String>) -> std::io::Result<Server> {
    crate::process::register();
    let listener = TcpListener::bind(addr)?;
    let addr = listener.local_addr()?;
    let stop = Arc::new(AtomicBool::new(false));
    let token = token.filter(|_| !open_metrics());
    let thread = std::thread::Builder::new().name("owfs-metrics".into()).spawn({
        let stop = stop.clone();
        move || {
            for conn in listener.incoming() {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                if let Ok(c) = conn {
                    let _ = handle(c, &regs, token.as_deref());
                }
            }
        }
    })?;
    Ok(Server { addr, stop, thread: Some(thread) })
}

/// `OWFS_METRICS_OPEN=1`: serve `/metrics` without the cluster token.
pub fn open_metrics() -> bool {
    std::env::var("OWFS_METRICS_OPEN").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

fn handle(mut c: TcpStream, regs: &[Registry], token: Option<&str>) -> std::io::Result<()> {
    c.set_read_timeout(Some(Duration::from_secs(5)))?;
    c.set_write_timeout(Some(Duration::from_secs(5)))?;
    let mut r = BufReader::new(c.try_clone()?);
    let mut line = String::new();
    r.read_line(&mut line)?;
    let mut parts = line.split_whitespace();
    let (method, path) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    let mut auth = None;
    let mut total = line.len();
    loop {
        let mut h = String::new();
        if r.read_line(&mut h)? == 0 || h == "\r\n" || h == "\n" {
            break;
        }
        total += h.len();
        if total > 16 << 10 {
            return respond(&mut c, "431 Request Header Fields Too Large", "text/plain", "headers too large\n");
        }
        if let Some((k, v)) = h.split_once(':') {
            if k.trim().eq_ignore_ascii_case("authorization") {
                auth = v.trim().strip_prefix("Bearer ").map(|t| t.trim().to_string());
            }
        }
    }
    let path = path.split('?').next().unwrap_or("");
    match (method, path) {
        ("GET", "/health") => respond(&mut c, "200 OK", "text/plain", "ok"),
        ("GET", "/metrics") => {
            if let Some(t) = token {
                if !auth.as_deref().is_some_and(|a| ct_eq(a.as_bytes(), t.as_bytes())) {
                    return respond(&mut c, "401 Unauthorized", "text/plain", "owfs: missing or invalid cluster token\n");
                }
            }
            let mut all: Vec<&Registry> = vec![crate::global()];
            all.extend(regs.iter());
            respond(&mut c, "200 OK", crate::CONTENT_TYPE, &crate::render(&all))
        }
        ("GET", _) => respond(&mut c, "404 Not Found", "text/plain", "not found\n"),
        _ => respond(&mut c, "405 Method Not Allowed", "text/plain", "method not allowed\n"),
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn respond(c: &mut TcpStream, status: &str, ctype: &str, body: &str) -> std::io::Result<()> {
    write!(
        c,
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    c.flush()
}

/// Writes the metrics to a file every few seconds for node_exporter's
/// textfile collector (processes that come and go, like one `owfs-ublk` per
/// device). Dropping it stops the writer and removes the file.
pub struct TextFile {
    path: std::path::PathBuf,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for TextFile {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            t.thread().unpark();
            let _ = t.join();
        }
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Write the global registry, the process metrics and `regs` to `path`
/// (atomically: temp file + rename) now and every `every`.
pub fn textfile(path: impl Into<std::path::PathBuf>, regs: Vec<Registry>, every: Duration) -> std::io::Result<TextFile> {
    crate::process::register();
    let path = path.into();
    let write = {
        let path = path.clone();
        move || -> std::io::Result<()> {
            let mut all: Vec<&Registry> = vec![crate::global()];
            all.extend(regs.iter());
            let tmp = path.with_extension("prom.tmp");
            std::fs::write(&tmp, crate::render(&all))?;
            std::fs::rename(&tmp, &path)
        }
    };
    write()?;
    let stop = Arc::new(AtomicBool::new(false));
    let thread = std::thread::Builder::new().name("owfs-metrics-file".into()).spawn({
        let stop = stop.clone();
        move || loop {
            std::thread::park_timeout(every);
            if stop.load(Ordering::Relaxed) {
                break;
            }
            let _ = write();
        }
    })?;
    Ok(TextFile { path, stop, thread: Some(thread) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    fn get(addr: SocketAddr, path: &str, auth: Option<&str>) -> String {
        let mut c = TcpStream::connect(addr).unwrap();
        let a = auth.map_or(String::new(), |t| format!("Authorization: Bearer {t}\r\n"));
        write!(c, "GET {path} HTTP/1.1\r\nHost: x\r\n{a}\r\n").unwrap();
        let mut s = String::new();
        c.read_to_string(&mut s).unwrap();
        s
    }

    #[test]
    fn serves_metrics_with_token() {
        let reg = Registry::new();
        let _r = reg.collect(|o| o.gauge("owfs_serve_test", "t", &[], 42.0));
        let srv = serve("127.0.0.1:0", vec![reg], Some("sekrit".into())).unwrap();
        let a = srv.local_addr();
        assert!(get(a, "/health", None).ends_with("ok"));
        assert!(get(a, "/metrics", None).starts_with("HTTP/1.1 401"));
        assert!(get(a, "/metrics", Some("wrong")).starts_with("HTTP/1.1 401"));
        let ok = get(a, "/metrics", Some("sekrit"));
        assert!(ok.starts_with("HTTP/1.1 200"), "{ok}");
        assert!(ok.contains("owfs_serve_test 42\n"));
        assert!(ok.contains("owfs_build_info"));
        assert!(get(a, "/nope", None).starts_with("HTTP/1.1 404"));
        drop(srv);
        assert!(TcpStream::connect_timeout(&a, Duration::from_millis(200)).is_err());
    }

    #[test]
    fn textfile_written_and_removed() {
        let dir = std::env::temp_dir().join(format!("owfs-metrics-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("x.prom");
        let reg = Registry::new();
        let _r = reg.collect(|o| o.gauge("owfs_textfile_test", "t", &[], 7.0));
        let tf = textfile(&p, vec![reg], Duration::from_millis(20)).unwrap();
        assert!(std::fs::read_to_string(&p).unwrap().contains("owfs_textfile_test 7\n"));
        std::thread::sleep(Duration::from_millis(60));
        drop(tf);
        assert!(!p.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
