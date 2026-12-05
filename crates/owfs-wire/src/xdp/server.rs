//! Chunk server side of owx: the same requests as TCP (one owx message =
//! request header [40] + payload; reply = response header [16] + head +
//! body), the same `Backend`, the same token and capability rules as the
//! RDMA connect (cluster token digest, else a tenant capability verified on
//! this client's TCP handshake: `limits::for_digest`).

use super::endpoint::{Authorizer, Endpoint, EndpointConfig, Event, Incoming};
use crate::rdma::proto::token_digest;
use crate::{dispatch, limits, negotiate, u32_at, u64_at, Backend, Status, PROTO_MAX, PROTO_MIN, REQ_HDR, RESP_HDR};
use owfs_core::{ChunkId, StripeId};
use std::io;
use std::sync::Arc;
use tokio::sync::{mpsc, Semaphore};

const CONCURRENCY: usize = 256;

pub struct Server {
    pub endpoint: Endpoint,
    incoming: mpsc::UnboundedReceiver<Incoming>,
}

impl Server {
    /// Attach and start listening (needs CAP_NET_ADMIN + CAP_BPF/root).
    pub fn bind(cfg: EndpointConfig, token: Option<&str>) -> io::Result<Server> {
        let (tx, incoming) = mpsc::unbounded_channel();
        let endpoint = Endpoint::start(cfg, Some((authorizer(token), tx)))?;
        Ok(Server { endpoint, incoming })
    }

    /// On a DPDK port (`cfg.ip`/`cfg.port`: the port's own address).
    #[cfg(feature = "dpdk")]
    pub fn bind_dpdk(cfg: EndpointConfig, dpdk: &super::dpdk::DpdkConfig, token: Option<&str>) -> io::Result<Server> {
        let (tx, incoming) = mpsc::unbounded_channel();
        let endpoint = Endpoint::start_dpdk(cfg, dpdk, Some((authorizer(token), tx)))?;
        Ok(Server { endpoint, incoming })
    }

    /// Serve connections until the endpoint stops. Aborting the future
    /// aborts every connection's in-flight requests.
    pub async fn serve<B: Backend>(mut self, backend: B, token: Option<Arc<String>>, max_payload: usize) -> io::Result<()> {
        let mut conns = tokio::task::JoinSet::new();
        let cluster = token.as_ref().map(|t| token_digest(Some(t)));
        while let Some(inc) = self.incoming.recv().await {
            // Cluster token: unlimited; otherwise the capability's limits.
            // Decided again here (the authorizer ran at CONNECT): a
            // capability that expired in between gets no connection, never
            // an unlimited one. The client redoes TCP with a fresh one.
            let limit = match limits::admit(cluster.as_ref(), &inc.req.digest) {
                limits::Admission::Cluster => None,
                limits::Admission::Limited(l) => Some(l),
                limits::Admission::Refused => {
                    inc.tx.close();
                    continue;
                }
            };
            conns.spawn(conn(inc, backend.clone(), limit, max_payload));
            while conns.try_join_next().is_some() {}
        }
        Ok(())
    }
}

/// Accepts the cluster token, or a tenant capability verified on this
/// client's TCP handshake, at a version both sides speak.
fn authorizer(token: Option<&str>) -> Authorizer {
    let digest = token.map(|t| token_digest(Some(t)));
    Box::new(move |req| {
        let ok = !matches!(limits::admit(digest.as_ref(), &req.digest), limits::Admission::Refused);
        match (ok, negotiate((req.min, req.max), (PROTO_MIN, PROTO_MAX))) {
            (false, _) => Err(Status::Denied),
            (true, None) => Err(Status::Unsupported),
            (true, Some(v)) => Ok(v),
        }
    })
}

async fn conn<B: Backend>(inc: Incoming, backend: B, limit: Option<limits::Limit>, max_payload: usize) {
    let Incoming { tx, mut rx, version, .. } = inc;
    let sem = Arc::new(Semaphore::new(CONCURRENCY));
    let mut tasks = tokio::task::JoinSet::new();
    let expiry = limit.as_ref().map(|l| tokio::time::Instant::now() + l.remaining());
    loop {
        let ev = match expiry {
            Some(at) => tokio::select! {
                ev = rx.recv() => ev,
                _ = tokio::time::sleep_until(at) => break, // client reconnects with a fresh capability
            },
            None => rx.recv().await,
        };
        let mut m = match ev {
            Event::Msg(m) => m,
            Event::Closed(_) => break,
        };
        if m.len() < REQ_HDR || m.len() - REQ_HDR != u32_at(&m, 4) as usize || m.len() - REQ_HDR > max_payload {
            break; // a broken or oversized request: drop the connection, as on TCP
        }
        let id = u64_at(&m, 8);
        let op = m[0];
        let chunk = ChunkId { stripe: StripeId { inode: u64_at(&m, 16), stripe: u64_at(&m, 24) }, version: u64_at(&m, 32), index: m[1] };
        let reply = move |status: Status, head: &[u8], body: &[u8]| {
            let mut r = Vec::with_capacity(RESP_HDR + head.len() + body.len());
            r.extend_from_slice(&id.to_le_bytes());
            r.extend_from_slice(&[status as u8, 0, 0, 0]);
            r.extend_from_slice(&((head.len() + body.len()) as u32).to_le_bytes());
            r.extend_from_slice(head);
            r.extend_from_slice(body);
            r
        };
        if let Some(l) = &limit {
            match l.check(op, chunk.stripe.inode) {
                limits::Verdict::Allow => {}
                limits::Verdict::Deny => {
                    let _ = tx.send(reply(Status::Denied, &[], &[]));
                    continue;
                }
                limits::Verdict::Expired => break,
            }
        }
        let permit = sem.clone().acquire_owned().await.expect("semaphore open");
        let (backend, tx) = (backend.clone(), tx.clone());
        m.drain(..REQ_HDR); // in place
        let payload = m;
        tasks.spawn(async move {
            let (status, head, body) = dispatch(&backend, op, chunk, payload, version).await;
            let body: &[u8] = body.as_ref().map_or(&[], |b| (**b).as_ref());
            let _ = tx.send(reply(status, &head, body));
            drop(permit);
        });
        while tasks.try_join_next().is_some() {}
    }
    while tasks.join_next().await.is_some() {} // finish in-flight, then close
    tx.close();
}
