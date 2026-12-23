//! Volume mount is not qualified on Windows. Each volume request is refused
//! with the capability the guest lacks, and the guest does not claim the
//! operation.

use pplx_space_guest_capability::{GuestCapability, guest_capability_unsupported_status};
use pplx_space_spaced_guest_protocol::proto::bridge_guest::volumes_server::Volumes;
use pplx_space_spaced_guest_protocol::proto::volumes::{
    CheckVolumeMountRequest, CheckVolumeMountResponse, MountVolumeRequest, MountVolumeResponse,
    UnmountVolumeRequest, UnmountVolumeResponse,
};
use tonic::{Request, Response, Status};

pub(super) struct UnsupportedVolumes;

fn unsupported() -> Status {
    guest_capability_unsupported_status(
        GuestCapability::VolumeMount,
        "this guest cannot mount volumes",
    )
}

#[tonic::async_trait]
impl Volumes for UnsupportedVolumes {
    async fn check_mount(
        &self,
        _request: Request<CheckVolumeMountRequest>,
    ) -> Result<Response<CheckVolumeMountResponse>, Status> {
        Err(unsupported())
    }

    async fn mount(
        &self,
        _request: Request<MountVolumeRequest>,
    ) -> Result<Response<MountVolumeResponse>, Status> {
        Err(unsupported())
    }

    async fn unmount(
        &self,
        _request: Request<UnmountVolumeRequest>,
    ) -> Result<Response<UnmountVolumeResponse>, Status> {
        Err(unsupported())
    }
}
