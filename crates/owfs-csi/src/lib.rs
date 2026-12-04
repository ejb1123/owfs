//! owfs CSI driver (`csi.owfs.io`): Kubernetes volumes on owfs.
//! Design: docs/design-csi.md.

pub mod attach;
pub mod common;
pub mod controller;
pub mod identity;
pub mod names;
pub mod nbd;
pub mod node;
pub mod server;
pub mod store;
pub mod sys;

/// Generated from the vendored CSI spec (proto/csi.proto, v1.10.0).
#[allow(clippy::all, rustdoc::all)]
pub mod csi {
    tonic::include_proto!("csi.v1");
}
