//! `Volumes` host-side service. Forwards each call once, unchanged, to the
//! in-VM `Volumes` service over the bridge-guest channel and answers what the
//! guest answers: its status, its `space-error-reason` and what a failed mount
//! says it left. A guest that does not advertise
//! `GUEST_OPERATION_VOLUME_MOUNT`, or whose image is not qualified for it, is
//! refused before dispatch.
//!
//! No call is sent again after the guest took it. The caller holds the
//! attachment of the volume and decides whether to ask again.

use pplx_space_spaced_guest_protocol::proto::volumes::{
    CheckVolumeMountRequest, CheckVolumeMountResponse, MountVolumeRequest, MountVolumeResponse,
    UnmountVolumeRequest, UnmountVolumeResponse,
};
use tonic::{Request, Response, Status};

use super::*;
use crate::bridge::BridgeGuestOperationBudget;

const VOLUME_MOUNT: Requirement = Requirement::Operations(&[GuestOperation::VolumeMount]);

#[tonic::async_trait]
impl Volumes for SpacedHostService {
    async fn check_mount(
        &self,
        request: Request<CheckVolumeMountRequest>,
    ) -> Result<Response<CheckVolumeMountResponse>, Status> {
        let request = request.into_inner();
        self.call_bridge_guest_volumes_once(
            "bridge_guest_check_volume_mount",
            VOLUME_MOUNT,
            BridgeGuestOperationBudget::VolumeCheck,
            |mut client| {
                let request = request.clone();
                async move { client.check_mount(request).await }
            },
        )
        .await
        .map(Response::new)
    }

    async fn mount(
        &self,
        request: Request<MountVolumeRequest>,
    ) -> Result<Response<MountVolumeResponse>, Status> {
        let request = request.into_inner();
        self.call_bridge_guest_volumes_once(
            "bridge_guest_mount_volume",
            VOLUME_MOUNT,
            BridgeGuestOperationBudget::VolumeChange,
            |mut client| {
                let request = request.clone();
                async move { client.mount(request).await }
            },
        )
        .await
        .map(Response::new)
    }

    // An unmount is not a teardown that skips the check of the guest: a guest
    // without the operation has no volume service and holds no volume.
    async fn unmount(
        &self,
        request: Request<UnmountVolumeRequest>,
    ) -> Result<Response<UnmountVolumeResponse>, Status> {
        let request = request.into_inner();
        self.call_bridge_guest_volumes_once(
            "bridge_guest_unmount_volume",
            VOLUME_MOUNT,
            BridgeGuestOperationBudget::VolumeChange,
            |mut client| {
                let request = request.clone();
                async move { client.unmount(request).await }
            },
        )
        .await
        .map(Response::new)
    }
}

#[cfg(test)]
mod tests;
