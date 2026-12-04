//! owx: the frame protocol and reliability layer of the AF_XDP (and later
//! DPDK) transport, docs/design-afxdp.md. Pure and OS-independent: the XSK
//! and UMEM side (Linux) only moves frames in and out of [`conn::Conn`].

pub mod conn;
pub mod proto;

#[cfg(test)]
mod sim;
