//! The volume point calls and the list of a sandbox's volumes: what a request
//! passes before it is sent, and what an answer proves. A point is the state of
//! one volume's disk, kept under a sandbox and a checkpoint name.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotName;

use crate::proto::{
    DropVolumePointsRequest, DropVolumePointsResponse, ListSandboxVolumesRequest,
    ListSandboxVolumesResponse, PointVolumeRequest, PointVolumeResponse, RestoreVolumePointRequest,
    RestoreVolumePointResponse, SandboxVolume, VolumePointEvidence, drop_volume_points_response,
    list_sandbox_volumes_response, point_volume_response, restore_volume_point_response,
};

/// The longest checkpoint name that can have a point.
pub const MAX_POINT_CHECKPOINT_NAME_BYTES: usize = 208;
/// The most checkpoint names one drop takes.
pub const MAX_DROP_CHECKPOINT_NAMES: usize = 64;
/// The most point names one entry of a list carries.
pub const MAX_LISTED_POINT_NAMES: usize = 256;

/// Why a volume point request is not sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumePointRequestError {
    /// The sandbox ID is not a UUID in lower case with hyphens.
    #[error("sandbox_id is not a UUID in lower case with hyphens")]
    SandboxId,
    /// The volume ID is not a UUID in lower case with hyphens.
    #[error("volume_id is not a UUID in lower case with hyphens")]
    VolumeId,
    /// A name is not a snapshot name or is too long for a point.
    #[error("a checkpoint name is not one that can have a point")]
    CheckpointName,
    #[error("missing attach_operation_id")]
    MissingAttachOperationId,
    #[error("missing execution_fence")]
    MissingExecutionFence,
    /// A drop names no point or more than [`MAX_DROP_CHECKPOINT_NAMES`].
    #[error("a drop takes 1 to 64 checkpoint names")]
    CheckpointNameCount,
    #[error("a checkpoint name is given twice")]
    DuplicateCheckpointName,
}

// A sandbox ID has one text form: the one `SandboxId` prints.
fn check_sandbox_id(value: &str) -> Result<(), VolumePointRequestError> {
    match value.parse::<SandboxId>() {
        Ok(id) if id.to_string() == value => Ok(()),
        _ => Err(VolumePointRequestError::SandboxId),
    }
}

// The one text form a UUID has on this wire, so that two spellings of one
// volume never compare unequal.
fn check_volume_id(value: &str) -> Result<(), VolumePointRequestError> {
    let well_formed = value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        });
    if well_formed {
        Ok(())
    } else {
        Err(VolumePointRequestError::VolumeId)
    }
}

fn check_checkpoint_name(value: &str) -> Result<(), VolumePointRequestError> {
    if value.len() > MAX_POINT_CHECKPOINT_NAME_BYTES || SnapshotName::parse(value).is_err() {
        return Err(VolumePointRequestError::CheckpointName);
    }
    Ok(())
}

// What a take and a put back have in common.
fn check_point_key(
    sandbox_id: &str,
    volume_id: &str,
    checkpoint_name: &str,
    attach_operation_id: &str,
    has_execution_fence: bool,
) -> Result<(), VolumePointRequestError> {
    check_sandbox_id(sandbox_id)?;
    check_volume_id(volume_id)?;
    check_checkpoint_name(checkpoint_name)?;
    if attach_operation_id.is_empty() {
        return Err(VolumePointRequestError::MissingAttachOperationId);
    }
    if !has_execution_fence {
        return Err(VolumePointRequestError::MissingExecutionFence);
    }
    Ok(())
}

impl PointVolumeRequest {
    /// Checks the form of the request. Whether the attach holds the volume is
    /// the node's answer, not a check here.
    pub fn validate(&self) -> Result<(), VolumePointRequestError> {
        check_point_key(
            &self.sandbox_id,
            &self.volume_id,
            &self.checkpoint_name,
            &self.attach_operation_id,
            self.execution_fence.is_some(),
        )
    }
}

impl RestoreVolumePointRequest {
    /// As [`PointVolumeRequest::validate`].
    pub fn validate(&self) -> Result<(), VolumePointRequestError> {
        check_point_key(
            &self.sandbox_id,
            &self.volume_id,
            &self.checkpoint_name,
            &self.attach_operation_id,
            self.execution_fence.is_some(),
        )
    }
}

impl DropVolumePointsRequest {
    pub fn validate(&self) -> Result<(), VolumePointRequestError> {
        check_sandbox_id(&self.sandbox_id)?;
        check_volume_id(&self.volume_id)?;
        if !(1..=MAX_DROP_CHECKPOINT_NAMES).contains(&self.checkpoint_names.len()) {
            return Err(VolumePointRequestError::CheckpointNameCount);
        }
        let mut seen = std::collections::BTreeSet::new();
        for name in &self.checkpoint_names {
            check_checkpoint_name(name)?;
            if !seen.insert(name.as_str()) {
                return Err(VolumePointRequestError::DuplicateCheckpointName);
            }
        }
        Ok(())
    }
}

impl ListSandboxVolumesRequest {
    pub fn validate(&self) -> Result<(), VolumePointRequestError> {
        check_sandbox_id(&self.sandbox_id)
    }
}

impl PointVolumeResponse {
    /// The number of the point that is now under the key. `None` is no proof
    /// that there is one.
    pub fn taken_save_counter(&self) -> Option<u64> {
        match self.outcome() {
            point_volume_response::Outcome::PointTaken => self.save_counter,
            _ => None,
        }
    }

    /// True only when the take failed and the node says that no point is left
    /// under the key.
    pub fn no_point_left(&self) -> bool {
        self.outcome() == point_volume_response::Outcome::PointFailed
            && self.evidence.is_some_and(|proof| proof.no_point)
    }
}

impl RestoreVolumePointResponse {
    /// The disk's number after the put back. `None` is no proof that the disk
    /// holds the point.
    pub fn restored_save_counter(&self) -> Option<u64> {
        match self.outcome() {
            restore_volume_point_response::Outcome::PointRestored => self.save_counter,
            _ => None,
        }
    }

    /// True only when the put back failed and the node says that the disk
    /// holds the bytes from before the call.
    pub fn disk_not_replaced(&self) -> bool {
        self.outcome() == restore_volume_point_response::Outcome::RestoreFailed
            && self
                .evidence
                .is_some_and(|proof: VolumePointEvidence| proof.disk_not_replaced)
    }
}

impl DropVolumePointsResponse {
    /// True only when no point under any of the request's keys was on the
    /// node at the answer.
    pub fn points_dropped(&self) -> bool {
        self.outcome() == drop_volume_points_response::Outcome::PointsDropped
    }
}

impl ListSandboxVolumesResponse {
    /// The sandbox's volumes. `None` is an answer that must not be read as a
    /// list: an empty slice is a sandbox without volumes, `None` is not.
    pub fn listed(&self) -> Option<&[SandboxVolume]> {
        let readable = self.outcome() == list_sandbox_volumes_response::Outcome::Listed
            && self
                .volumes
                .iter()
                .all(|volume| volume.point_names.len() <= MAX_LISTED_POINT_NAMES);
        readable.then_some(self.volumes.as_slice())
    }
}

#[cfg(test)]
mod tests;
