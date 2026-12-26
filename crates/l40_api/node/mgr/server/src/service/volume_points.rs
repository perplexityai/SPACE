//! The volume point calls and the list of a sandbox's volumes. The node does
//! not take points yet: each call checks its caller and answers that it is
//! unsupported, without reading the request.

use tonic::{Request, Response, Status};

use super::{ALLOW_NODE_ADMIN_OR_SBXMGR, NodeManagerService};
use crate::proto::{
    DropVolumePointsRequest, DropVolumePointsResponse, ListSandboxVolumesRequest,
    ListSandboxVolumesResponse, PointVolumeRequest, PointVolumeResponse, RestoreVolumePointRequest,
    RestoreVolumePointResponse, drop_volume_points_response, list_sandbox_volumes_response,
    point_volume_response, restore_volume_point_response,
};

impl NodeManagerService {
    pub(super) async fn point_volume(
        &self,
        request: Request<PointVolumeRequest>,
    ) -> Result<Response<PointVolumeResponse>, Status> {
        self.authorize_peer(&request, "PointVolume", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        Ok(Response::new(PointVolumeResponse {
            outcome: point_volume_response::Outcome::PointsUnsupported.into(),
            save_counter: None,
            evidence: None,
        }))
    }

    pub(super) async fn restore_volume_point(
        &self,
        request: Request<RestoreVolumePointRequest>,
    ) -> Result<Response<RestoreVolumePointResponse>, Status> {
        self.authorize_peer(&request, "RestoreVolumePoint", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        Ok(Response::new(RestoreVolumePointResponse {
            outcome: restore_volume_point_response::Outcome::PointsUnsupported.into(),
            save_counter: None,
            evidence: None,
        }))
    }

    pub(super) async fn drop_volume_points(
        &self,
        request: Request<DropVolumePointsRequest>,
    ) -> Result<Response<DropVolumePointsResponse>, Status> {
        self.authorize_peer(&request, "DropVolumePoints", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        Ok(Response::new(DropVolumePointsResponse {
            outcome: drop_volume_points_response::Outcome::PointsUnsupported.into(),
        }))
    }

    pub(super) async fn list_sandbox_volumes(
        &self,
        request: Request<ListSandboxVolumesRequest>,
    ) -> Result<Response<ListSandboxVolumesResponse>, Status> {
        self.authorize_peer(&request, "ListSandboxVolumes", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        Ok(Response::new(ListSandboxVolumesResponse {
            outcome: list_sandbox_volumes_response::Outcome::ListUnsupported.into(),
            volumes: Vec::new(),
        }))
    }
}

#[cfg(test)]
mod tests;
