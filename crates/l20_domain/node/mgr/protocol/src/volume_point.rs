//! The volume point calls and the list of a sandbox's volumes: what a request
//! passes before it is sent, and what an answer proves. A point is the state of
//! one volume's disk, kept under a sandbox and a checkpoint name.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use pplx_space_guest_process::validate_volume_mount_paths;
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

/// Why the entries of a LISTED answer are not a list.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumeListFault {
    #[error("a listed volume has no volume_id")]
    MissingVolumeId,
    #[error("a listed volume_id is not a UUID in lower case with hyphens")]
    VolumeId,
    #[error("a volume is listed twice")]
    DuplicateVolume,
    #[error("two listed volumes are in one slot")]
    DuplicateSlot,
    #[error("a listed volume has no attach_operation_id")]
    MissingAttachOperationId,
    /// Not an absolute path in the one form the create of a volume mount keeps.
    #[error("a listed path is not an absolute mount path")]
    Path,
    /// An entry has more than [`MAX_LISTED_POINT_NAMES`].
    #[error("a listed volume has more than 256 point names")]
    PointNameCount,
    #[error("the point names of a listed volume are not in byte order")]
    PointNameOrder,
    #[error("a point name of a listed volume is given twice")]
    DuplicatePointName,
    /// A name is longer than [`MAX_POINT_CHECKPOINT_NAME_BYTES`].
    #[error("a listed point name is too long for a point")]
    PointNameLength,
    #[error("a listed point name is not one that can have a point")]
    PointName,
}

// A sandbox ID has one text form: the one `SandboxId` prints.
pub(crate) fn check_sandbox_id(value: &str) -> Result<(), VolumePointRequestError> {
    match value.parse::<SandboxId>() {
        Ok(id) if id.to_string() == value => Ok(()),
        _ => Err(VolumePointRequestError::SandboxId),
    }
}

// The one text form a UUID has on this wire, so that two spellings of one
// volume never compare unequal.
pub(crate) fn check_volume_id(value: &str) -> Result<(), VolumePointRequestError> {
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

pub(crate) fn check_checkpoint_name(value: &str) -> Result<(), VolumePointRequestError> {
    if value.len() > MAX_POINT_CHECKPOINT_NAME_BYTES || SnapshotName::parse(value).is_err() {
        return Err(VolumePointRequestError::CheckpointName);
    }
    Ok(())
}

// The point names of one entry of a list.
fn check_point_names(names: &[String]) -> Result<(), VolumeListFault> {
    if names.len() > MAX_LISTED_POINT_NAMES {
        return Err(VolumeListFault::PointNameCount);
    }
    let mut previous: Option<&str> = None;
    for name in names {
        if name.len() > MAX_POINT_CHECKPOINT_NAME_BYTES {
            return Err(VolumeListFault::PointNameLength);
        }
        check_checkpoint_name(name).map_err(|_| VolumeListFault::PointName)?;
        match previous.map(|previous| previous.cmp(name)) {
            Some(Ordering::Equal) => return Err(VolumeListFault::DuplicatePointName),
            Some(Ordering::Greater) => return Err(VolumeListFault::PointNameOrder),
            Some(Ordering::Less) | None => previous = Some(name),
        }
    }
    Ok(())
}

// The rule of a volume mount's create, and already in its canonical form:
// absolute, not the root, with no empty, `.` or `..` part.
fn is_mount_path(path: &str) -> bool {
    validate_volume_mount_paths(&[path], &[])
        .is_ok_and(|canonical| canonical.iter().any(|canonical| canonical.expose() == path))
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
        let mut seen = BTreeSet::new();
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
    /// An entry with `point_names_complete` false is lawful: the volumes of the
    /// list are still all of them, and only the point names of that entry may not
    /// be.
    pub fn listed(&self) -> Option<&[SandboxVolume]> {
        let readable = self.outcome() == list_sandbox_volumes_response::Outcome::Listed
            && self.check_list().is_ok();
        readable.then_some(self.volumes.as_slice())
    }

    /// Checks the entries of a LISTED answer against the rules of the wire and
    /// names the first rule they break. An answer with another outcome holds no
    /// list to check and passes; [`Self::listed`] still gives `None` for it.
    pub fn check_list(&self) -> Result<(), VolumeListFault> {
        if self.outcome() != list_sandbox_volumes_response::Outcome::Listed {
            return Ok(());
        }
        let mut volume_ids = BTreeSet::new();
        let mut slots = BTreeSet::new();
        for volume in &self.volumes {
            if volume.volume_id.is_empty() {
                return Err(VolumeListFault::MissingVolumeId);
            }
            check_volume_id(&volume.volume_id).map_err(|_| VolumeListFault::VolumeId)?;
            if !volume_ids.insert(volume.volume_id.as_str()) {
                return Err(VolumeListFault::DuplicateVolume);
            }
            if !slots.insert(volume.slot) {
                return Err(VolumeListFault::DuplicateSlot);
            }
            if volume.attach_operation_id.is_empty() {
                return Err(VolumeListFault::MissingAttachOperationId);
            }
            if !is_mount_path(&volume.path) {
                return Err(VolumeListFault::Path);
            }
            check_point_names(&volume.point_names)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
