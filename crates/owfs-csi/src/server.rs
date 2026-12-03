//! gRPC endpoint: a unix socket (what kubelet and the sidecars use) or TCP.

use crate::controller::ControllerService;
use crate::csi::controller_server::ControllerServer;
use crate::csi::identity_server::IdentityServer;
use crate::csi::node_server::NodeServer;
use crate::identity::IdentityService;
use crate::node::NodeService;
use std::future::Future;
use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Endpoint {
    Unix(PathBuf),
    Tcp(String),
}

impl std::str::FromStr for Endpoint {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        if let Some(p) = s.strip_prefix("unix://") {
            Ok(Self::Unix(PathBuf::from(p)))
        } else if let Some(p) = s.strip_prefix("unix:") {
            Ok(Self::Unix(PathBuf::from(p)))
        } else if let Some(a) = s.strip_prefix("tcp://") {
            Ok(Self::Tcp(a.to_string()))
        } else if s.starts_with('/') {
            Ok(Self::Unix(PathBuf::from(s)))
        } else {
            Err(format!("endpoint {s:?}: use unix:///path or tcp://host:port"))
        }
    }
}

/// Serve until `shutdown` resolves.
pub async fn serve(
    endpoint: &Endpoint,
    identity: IdentityService,
    controller: Option<ControllerService>,
    node: Option<NodeService>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    let router = tonic::transport::Server::builder()
        .add_service(IdentityServer::new(identity))
        .add_optional_service(controller.map(ControllerServer::new))
        .add_optional_service(node.map(NodeServer::new));
    match endpoint {
        Endpoint::Unix(p) => {
            if let Some(dir) = p.parent() {
                std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
            }
            let _ = std::fs::remove_file(p); // stale socket from a previous run
            let l = tokio::net::UnixListener::bind(p).map_err(|e| format!("{}: {e}", p.display()))?;
            tracing::info!(endpoint = %p.display(), "serving CSI");
            router
                .serve_with_incoming_shutdown(tokio_stream::wrappers::UnixListenerStream::new(l), shutdown)
                .await
                .map_err(|e| e.to_string())?;
            let _ = std::fs::remove_file(p);
        }
        Endpoint::Tcp(a) => {
            let l = tokio::net::TcpListener::bind(a).await.map_err(|e| format!("{a}: {e}"))?;
            tracing::info!(endpoint = %a, "serving CSI");
            router
                .serve_with_incoming_shutdown(tokio_stream::wrappers::TcpListenerStream::new(l), shutdown)
                .await
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints() {
        assert_eq!("unix:///csi/csi.sock".parse(), Ok(Endpoint::Unix("/csi/csi.sock".into())));
        assert_eq!("unix:/csi/csi.sock".parse(), Ok(Endpoint::Unix("/csi/csi.sock".into())));
        assert_eq!("/x.sock".parse(), Ok(Endpoint::Unix("/x.sock".into())));
        assert_eq!("tcp://127.0.0.1:1".parse(), Ok(Endpoint::Tcp("127.0.0.1:1".into())));
        assert!("x".parse::<Endpoint>().is_err());
    }
}
