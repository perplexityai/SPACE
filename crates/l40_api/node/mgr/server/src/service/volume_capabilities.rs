//! node-manager's answer about serving an S3-backed volume: its own part, and
//! the check of the node's block device support, as separate facts.

use super::*;
use crate::proto::{GetVolumeCapabilitiesRequest, GetVolumeCapabilitiesResponse};

/// Whether node-manager holds its part of serving an S3-backed volume. Set it
/// only in a build whose node-manager can attach such a volume to a sandbox,
/// keep its device served across its own restart, and detach and clean it up.
const SERVES_S3_VOLUMES: bool = false;

/// The check that this node's kernel serves the block device such a volume
/// needs.
///
/// A real check opens the control device, sends one `GET_FEATURES` command and
/// waits a bounded time. It is `Some(true)` only when the command's result is
/// 0, and it never blocks the caller past that wait.
#[tonic::async_trait]
pub(super) trait VolumeDeviceProbe: Send + Sync {
    /// `None` when not known.
    async fn check(&self) -> Option<bool>;
}

/// No check is made, so the device support is not known.
pub(super) struct UnknownVolumeDevice;

#[tonic::async_trait]
impl VolumeDeviceProbe for UnknownVolumeDevice {
    async fn check(&self) -> Option<bool> {
        None
    }
}

impl NodeManagerService {
    pub(super) async fn volume_capabilities_rpc(
        &self,
        request: Request<GetVolumeCapabilitiesRequest>,
    ) -> Result<Response<GetVolumeCapabilitiesResponse>, Status> {
        self.authorize_peer(&request, "GetVolumeCapabilities", ALLOW_NODE_STATUS)?;
        Ok(Response::new(GetVolumeCapabilitiesResponse {
            serves_s3_volumes: SERVES_S3_VOLUMES,
            device_check: self.volume_device_probe.check().await,
        }))
    }
}

#[cfg(test)]
mod tests;
