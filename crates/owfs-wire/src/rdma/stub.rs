//! RDMA on platforms (or builds) without it: every entry point says
//! `Unsupported`, so callers stay on TCP.

use super::RdmaConfig;
use crate::{Backend, Op, Status};
use owfs_core::ChunkId;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spin {
    Adaptive(Duration),
    Always,
}

fn unsupported() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, "RDMA is not supported by this build")
}

pub fn device_count() -> usize {
    0
}

pub enum ClientConn {}

impl ClientConn {
    pub async fn connect(_addr: SocketAddr, _token: Option<&str>, _cfg: &RdmaConfig) -> io::Result<Self> {
        Err(unsupported())
    }
    pub async fn connect_versions(_addr: SocketAddr, _token: Option<&str>, _cfg: &RdmaConfig, _v: (u16, u16)) -> io::Result<Self> {
        Err(unsupported())
    }
    pub fn alive(&self) -> bool {
        match *self {}
    }
    pub fn version(&self) -> u16 {
        match *self {}
    }
    pub fn max_payload(&self) -> usize {
        match *self {}
    }
    pub fn pool_available(&self) -> usize {
        match *self {}
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn call_with<R>(&self, _op: Op, _c: &ChunkId, _put: &[u8], _inline: &[u8], _cap: usize, _t: Duration, _take: impl FnOnce(&[u8]) -> R) -> io::Result<(Status, R)> {
        match *self {}
    }
    pub async fn call(&self, _op: Op, _c: &ChunkId, _put: &[u8], _inline: &[u8], _cap: usize, _t: Duration) -> io::Result<(Status, Vec<u8>)> {
        match *self {}
    }
}

pub enum Server {}

impl Server {
    pub fn bind(_addr: SocketAddr, _cfg: RdmaConfig) -> io::Result<Self> {
        Err(unsupported())
    }
    pub fn local_addr(&self) -> SocketAddr {
        match *self {}
    }
    pub async fn serve<B: Backend>(self, _backend: B, _token: Option<Arc<String>>, _max_payload: usize) -> io::Result<()> {
        match self {}
    }
}
