//! `owfs-fuse`: mount an owfs cluster as a POSIX filesystem.
//!
//!   owfs-fuse --meta http://10.0.0.1:7000 /mnt/owfs

#[cfg(target_os = "linux")]
mod mount;

#[cfg(target_os = "linux")]
fn main() {
    if let Err(e) = mount::main() {
        eprintln!("owfs-fuse: {e}");
        std::process::exit(1);
    }
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("owfs-fuse currently needs Linux (macOS support via macFUSE is planned)");
    std::process::exit(1);
}
