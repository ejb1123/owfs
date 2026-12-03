//! CSI identity service.

use crate::csi::identity_server::Identity;
use crate::csi::plugin_capability::{service, volume_expansion, Service, Type, VolumeExpansion};
use crate::csi::*;
use crate::names::DRIVER_NAME;
use owfs_volume::volume::Volumes;
use tonic::{Request, Response, Status};

pub struct IdentityService {
    vols: Volumes,
    controller: bool,
}

impl IdentityService {
    pub fn new(vols: Volumes, controller: bool) -> Self {
        Self { vols, controller }
    }
}

#[tonic::async_trait]
impl Identity for IdentityService {
    async fn get_plugin_info(&self, _: Request<GetPluginInfoRequest>) -> Result<Response<GetPluginInfoResponse>, Status> {
        Ok(Response::new(GetPluginInfoResponse {
            name: DRIVER_NAME.into(),
            vendor_version: env!("CARGO_PKG_VERSION").into(),
            manifest: [("project".to_string(), "owfs".to_string())].into(),
        }))
    }

    async fn get_plugin_capabilities(
        &self,
        _: Request<GetPluginCapabilitiesRequest>,
    ) -> Result<Response<GetPluginCapabilitiesResponse>, Status> {
        let svc = |t: service::Type| PluginCapability { r#type: Some(Type::Service(Service { r#type: t as i32 })) };
        let mut capabilities = vec![svc(service::Type::VolumeAccessibilityConstraints)];
        if self.controller {
            capabilities.push(svc(service::Type::ControllerService));
        }
        capabilities.push(PluginCapability {
            r#type: Some(Type::VolumeExpansion(VolumeExpansion { r#type: volume_expansion::Type::Online as i32 })),
        });
        Ok(Response::new(GetPluginCapabilitiesResponse { capabilities }))
    }

    /// Ready when the metadata service answers.
    async fn probe(&self, _: Request<ProbeRequest>) -> Result<Response<ProbeResponse>, Status> {
        let ready = tokio::time::timeout(std::time::Duration::from_secs(5), self.vols.meta().config()).await.is_ok_and(|r| r.is_ok());
        if !ready {
            tracing::warn!("probe: owfs metadata service not reachable");
        }
        Ok(Response::new(ProbeResponse { ready: Some(ready) }))
    }
}
