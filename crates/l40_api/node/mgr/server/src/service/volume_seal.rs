//! The test, the seal and the read of rows of a sandbox's volumes, and the list
//! of what the node has not sealed or stored. The node does not seal volumes
//! yet: each call checks its caller and answers that it is unsupported, without
//! reading the request.

use tonic::{Request, Response, Status};

use super::{ALLOW_NODE_ADMIN_OR_SBXMGR, NodeManagerService};
use crate::proto::{
    ListUnstoredSandboxVolumesRequest, ListUnstoredSandboxVolumesResponse,
    ReadSandboxVolumeRowsRequest, ReadSandboxVolumeRowsResponse, SealSandboxVolumesRequest,
    SealSandboxVolumesResponse, TestSandboxVolumeSealRequest, TestSandboxVolumeSealResponse,
    list_unstored_sandbox_volumes_response, read_sandbox_volume_rows_response,
    seal_sandbox_volumes_response, test_sandbox_volume_seal_response,
};

impl NodeManagerService {
    pub(super) async fn test_sandbox_volume_seal(
        &self,
        request: Request<TestSandboxVolumeSealRequest>,
    ) -> Result<Response<TestSandboxVolumeSealResponse>, Status> {
        self.authorize_peer(
            &request,
            "TestSandboxVolumeSeal",
            ALLOW_NODE_ADMIN_OR_SBXMGR,
        )?;
        Ok(Response::new(TestSandboxVolumeSealResponse {
            outcome: test_sandbox_volume_seal_response::Outcome::Unsupported.into(),
            volumes: Vec::new(),
        }))
    }

    pub(super) async fn seal_sandbox_volumes(
        &self,
        request: Request<SealSandboxVolumesRequest>,
    ) -> Result<Response<SealSandboxVolumesResponse>, Status> {
        self.authorize_peer(&request, "SealSandboxVolumes", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        Ok(Response::new(SealSandboxVolumesResponse {
            node_boot: String::new(),
            outcome: seal_sandbox_volumes_response::Outcome::Unsupported.into(),
            volumes: Vec::new(),
        }))
    }

    pub(super) async fn read_sandbox_volume_rows(
        &self,
        request: Request<ReadSandboxVolumeRowsRequest>,
    ) -> Result<Response<ReadSandboxVolumeRowsResponse>, Status> {
        self.authorize_peer(
            &request,
            "ReadSandboxVolumeRows",
            ALLOW_NODE_ADMIN_OR_SBXMGR,
        )?;
        Ok(Response::new(ReadSandboxVolumeRowsResponse {
            node_boot: String::new(),
            outcome: read_sandbox_volume_rows_response::Outcome::Unsupported.into(),
            volumes: Vec::new(),
        }))
    }

    pub(super) async fn list_unstored_sandbox_volumes(
        &self,
        request: Request<ListUnstoredSandboxVolumesRequest>,
    ) -> Result<Response<ListUnstoredSandboxVolumesResponse>, Status> {
        self.authorize_peer(
            &request,
            "ListUnstoredSandboxVolumes",
            ALLOW_NODE_ADMIN_OR_SBXMGR,
        )?;
        Ok(Response::new(ListUnstoredSandboxVolumesResponse {
            node_boot: String::new(),
            outcome: list_unstored_sandbox_volumes_response::Outcome::Unsupported.into(),
            volumes: Vec::new(),
            unreadable_records: 0,
            complete: false,
        }))
    }
}

#[cfg(test)]
mod tests;
