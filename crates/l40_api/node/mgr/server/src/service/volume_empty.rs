//! The emptying of one volume of a stopped sandbox. The node does not empty
//! volumes yet: the call checks its caller and answers that it is unsupported,
//! without reading the request.

use tonic::{Request, Response, Status};

use super::{ALLOW_NODE_ADMIN_OR_SBXMGR, NodeManagerService};
use crate::proto::{
    EmptySandboxVolumeRequest, EmptySandboxVolumeResponse, empty_sandbox_volume_response,
};

impl NodeManagerService {
    pub(super) async fn empty_sandbox_volume(
        &self,
        request: Request<EmptySandboxVolumeRequest>,
    ) -> Result<Response<EmptySandboxVolumeResponse>, Status> {
        self.authorize_peer(&request, "EmptySandboxVolume", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        Ok(Response::new(EmptySandboxVolumeResponse {
            outcome: empty_sandbox_volume_response::Outcome::EmptyUnsupported.into(),
            nothing_changed: false,
        }))
    }
}

#[cfg(test)]
mod tests;
