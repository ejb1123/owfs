//! owfs-ublk: expose an owfs volume as a local block device `/dev/ublkbN`
//! through the kernel's ublk driver (Linux 6.0+, `modprobe ublk_drv`).
//!
//! Compared with the kernel NBD client, requests reach this process over an
//! io_uring shared with the kernel instead of a socket, so there's no
//! per-request syscall and no socket copy.
//!
//! ```text
//! owfs-ublk map vm-100-disk-0        # prints /dev/ublkbN, serves in the background
//! owfs-ublk map vm-100-disk-0@snap1  # read-only snapshot
//! owfs-ublk unmap /dev/ublkbN        # (or the device number)
//! owfs-ublk list
//! ```
//!
//! Threads: one per ublk queue runs libublk's io_uring loop with one task per
//! tag; requests go to a tokio runtime that owns the volume `Session` (cache,
//! write-ahead log, write lease, same as `owfs-nbd`). A finished request is
//! signalled back through a per-tag eventfd that the tag's task is reading
//! via the queue's own io_uring, so the queue thread never blocks on, or
//! polls, the other side.

#[cfg(target_os = "linux")]
fn main() {
    owfs_volume::ublk::main()
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("owfs-ublk needs Linux (the ublk driver); use owfs-nbd elsewhere");
    std::process::exit(1);
}
