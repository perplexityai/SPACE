//! The volume of a disk slot: mounted in the guest, and taken out of it.
//!
//! Each call is sent once. A refusal or failure of the guest carries a
//! [`VolumeFailure`]; a failed mount also says what it left in the guest, as a
//! [`VolumeMountAftermath`]. A guest that does not name the volume mount
//! operation, or whose image is not qualified for it, is refused by the host
//! before the call reaches it.

pub use pplx_space_spaced_guest_protocol::proto::volumes::{
    CheckVolumeMountRequest, CheckVolumeMountResponse, MountVolumeRequest, MountVolumeResponse,
    UnmountVolumeRequest, UnmountVolumeResponse, VolumeAccess, VolumeMountEntry, VolumeOwner,
};
pub use pplx_space_spaced_guest_protocol::{VolumeFailure, VolumeMountAftermath};

use super::*;

impl SpacedHostClient {
    /// Ask the guest whether it could mount a volume at the paths of
    /// `request`, and which owner a new volume for this guest gets. The call
    /// changes nothing in the guest and needs no disk in it.
    pub async fn check_volume_mount(
        &self,
        request: CheckVolumeMountRequest,
    ) -> Result<CheckVolumeMountResponse, tonic::Status> {
        self.call_volumes_once("check_volume_mount", move |mut client| {
            let request = request.clone();
            async move { client.check_mount(request).await }
        })
        .await
    }

    /// Mount the volume of a disk slot at the paths of `request`. Success
    /// says that every path is mounted, and the same request again succeeds
    /// and changes nothing. After a failure, do not take the volume as let
    /// go: look at `undo_complete` of
    /// [`VolumeMountAftermath::from_status`].
    pub async fn mount_volume(
        &self,
        request: MountVolumeRequest,
    ) -> Result<MountVolumeResponse, tonic::Status> {
        self.call_volumes_once("mount_volume", move |mut client| {
            let request = request.clone();
            async move { client.mount(request).await }
        })
        .await
    }

    /// Take the volume of a disk slot out of the guest. Success says that no
    /// mount of the disk is left and nothing in the guest holds it.
    pub async fn unmount_volume(
        &self,
        request: UnmountVolumeRequest,
    ) -> Result<UnmountVolumeResponse, tonic::Status> {
        self.call_volumes_once("unmount_volume", move |mut client| {
            let request = request.clone();
            async move { client.unmount(request).await }
        })
        .await
    }
}
