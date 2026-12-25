//! The test, the seal and the read of rows of a sandbox's volumes, and the list
//! of what a node has not sealed or stored: what a request passes before it is
//! sent, and what an answer proves.

use std::collections::BTreeSet;

use pplx_space_sandbox_model::SandboxId;

use crate::proto::{
    ListUnstoredSandboxVolumesResponse, ReadSandboxVolumeRowsRequest,
    ReadSandboxVolumeRowsResponse, SealSandboxVolumesRequest, SealSandboxVolumesResponse,
    SealedVolume, TestSandboxVolumeSealRequest, TestSandboxVolumeSealResponse, VolumeRows,
    VolumeSealCode, VolumeSealTest, list_unstored_sandbox_volumes_response,
    read_sandbox_volume_rows_request, read_sandbox_volume_rows_response,
    seal_sandbox_volumes_response, test_sandbox_volume_seal_response, unstored_volume,
};
use crate::volume_point::{check_checkpoint_name, check_sandbox_id, check_volume_id};

/// The most volumes of a sandbox that one call names or answers for: the most
/// disk slots a sandbox can have.
pub const MAX_SEAL_VOLUMES: usize = 8;
/// The longest `try_id` of a seal. It has at least one byte.
pub const MAX_SEAL_TRY_ID_BYTES: usize = 64;
/// The longest wait that a read of rows may ask of a node.
pub const MAX_ROWS_WAIT_MS: u32 = 30_000;
/// The most entries of the list of unsealed and unstored volumes.
pub const MAX_LISTED_UNSTORED_VOLUMES: usize = 16_384;
/// The longest `detail` of a volume's answer. It is for a person, so no check
/// here refuses a longer one.
pub const MAX_SEAL_DETAIL_BYTES: usize = 512;

/// Why a seal request is not sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumeSealRequestError {
    /// The sandbox ID is not a UUID in lower case with hyphens.
    #[error("sandbox_id is not a UUID in lower case with hyphens")]
    SandboxId,
    /// A volume ID is not a UUID in lower case with hyphens.
    #[error("a volume_id is not a UUID in lower case with hyphens")]
    VolumeId,
    #[error("try_id takes 1 to 64 bytes")]
    TryId,
    #[error("a call takes at most 8 volume IDs or attaches")]
    VolumeCount,
    #[error("a volume_id is given twice")]
    DuplicateVolume,
    /// The name is not a snapshot name or is too long for a point.
    #[error("checkpoint_name is not one that can have a point")]
    CheckpointName,
    /// A seal is for at most one point.
    #[error("a seal takes a checkpoint_name or an artifact_id, not both")]
    TwoPoints,
    #[error("artifact_id is not a UUID in lower case with hyphens")]
    ArtifactId,
    #[error("a seal with a checkpoint_name needs an execution_fence")]
    MissingExecutionFence,
    #[error("a seal without a checkpoint_name takes no execution_fence")]
    UnexpectedExecutionFence,
    #[error("a seal without a checkpoint_name takes no attaches")]
    UnexpectedAttach,
    #[error("two attaches name one volume")]
    DuplicateAttach,
    #[error("an attach has no attach_operation_id")]
    MissingAttachOperationId,
    #[error("an attach has no serve_counter")]
    MissingServeCounter,
    /// `volume_ids` names volumes and an attach is for another one.
    #[error("an attach is for a volume that volume_ids does not name")]
    AttachNotNamed,
    #[error("level is neither rows nor stored")]
    Level,
    #[error("wait_ms is above 30000")]
    Wait,
}

fn check_sandbox(value: &str) -> Result<(), VolumeSealRequestError> {
    check_sandbox_id(value).map_err(|_| VolumeSealRequestError::SandboxId)
}

fn check_volume(value: &str) -> Result<(), VolumeSealRequestError> {
    check_volume_id(value).map_err(|_| VolumeSealRequestError::VolumeId)
}

fn check_volumes(volume_ids: &[String]) -> Result<(), VolumeSealRequestError> {
    if volume_ids.len() > MAX_SEAL_VOLUMES {
        return Err(VolumeSealRequestError::VolumeCount);
    }
    let mut seen = BTreeSet::new();
    for volume_id in volume_ids {
        check_volume(volume_id)?;
        if !seen.insert(volume_id.as_str()) {
            return Err(VolumeSealRequestError::DuplicateVolume);
        }
    }
    Ok(())
}

impl TestSandboxVolumeSealRequest {
    pub fn validate(&self) -> Result<(), VolumeSealRequestError> {
        check_sandbox(&self.sandbox_id)
    }
}

impl SealSandboxVolumesRequest {
    /// Checks the form of the request. A `checkpoint_name` and an
    /// `execution_fence` come together or not at all, and attaches only with
    /// them. At most one of `checkpoint_name` and `artifact_id` is set, and an
    /// `artifact_id` is a UUID in lower case with hyphens.
    pub fn validate(&self) -> Result<(), VolumeSealRequestError> {
        check_sandbox(&self.sandbox_id)?;
        if !(1..=MAX_SEAL_TRY_ID_BYTES).contains(&self.try_id.len()) {
            return Err(VolumeSealRequestError::TryId);
        }
        check_volumes(&self.volume_ids)?;
        if self.checkpoint_name.is_some() && self.artifact_id.is_some() {
            return Err(VolumeSealRequestError::TwoPoints);
        }
        if self
            .artifact_id
            .as_deref()
            .is_some_and(|artifact_id| !is_lower_uuid(artifact_id))
        {
            return Err(VolumeSealRequestError::ArtifactId);
        }
        match &self.checkpoint_name {
            Some(name) => {
                check_checkpoint_name(name).map_err(|_| VolumeSealRequestError::CheckpointName)?;
                if self.execution_fence.is_none() {
                    return Err(VolumeSealRequestError::MissingExecutionFence);
                }
            }
            None => {
                if self.execution_fence.is_some() {
                    return Err(VolumeSealRequestError::UnexpectedExecutionFence);
                }
                if !self.attaches.is_empty() {
                    return Err(VolumeSealRequestError::UnexpectedAttach);
                }
            }
        }
        if self.attaches.len() > MAX_SEAL_VOLUMES {
            return Err(VolumeSealRequestError::VolumeCount);
        }
        let mut seen = BTreeSet::new();
        for attach in &self.attaches {
            check_volume(&attach.volume_id)?;
            if !seen.insert(attach.volume_id.as_str()) {
                return Err(VolumeSealRequestError::DuplicateAttach);
            }
            if attach.attach_operation_id.is_empty() {
                return Err(VolumeSealRequestError::MissingAttachOperationId);
            }
            if attach.serve_counter == 0 {
                return Err(VolumeSealRequestError::MissingServeCounter);
            }
            if !self.volume_ids.is_empty() && !self.volume_ids.contains(&attach.volume_id) {
                return Err(VolumeSealRequestError::AttachNotNamed);
            }
        }
        Ok(())
    }
}

impl ReadSandboxVolumeRowsRequest {
    pub fn validate(&self) -> Result<(), VolumeSealRequestError> {
        check_sandbox(&self.sandbox_id)?;
        check_volumes(&self.volume_ids)?;
        if self.level() == read_sandbox_volume_rows_request::Level::Unspecified {
            return Err(VolumeSealRequestError::Level);
        }
        if self.wait_ms > MAX_ROWS_WAIT_MS {
            return Err(VolumeSealRequestError::Wait);
        }
        Ok(())
    }
}

/// True for the form of a node's boot id: 36 bytes, a UUID in lower case with
/// hyphens.
pub fn is_node_boot(text: &str) -> bool {
    is_lower_uuid(text)
}

// 36 bytes, hyphens at 8, 13, 18 and 23, and lower case hex elsewhere.
fn is_lower_uuid(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        })
}

// Two boots are the same only when both have the form. An empty text on both
// sides proves nothing.
fn boots_match(answered_boot: &str, held_boot: &str) -> bool {
    is_node_boot(answered_boot) && is_node_boot(held_boot) && answered_boot == held_boot
}

// An answer for some volumes is read whole or not at all. Each entry names its
// volume in the wire's one form, so that no volume has a second spelling.
fn whole<'a, T>(
    answered: bool,
    volumes: &'a [T],
    key: impl Fn(&'a T) -> (&'a str, VolumeSealCode),
) -> Option<&'a [T]> {
    let mut seen = BTreeSet::new();
    let readable = answered
        && volumes.len() <= MAX_SEAL_VOLUMES
        && volumes.iter().all(|volume| {
            let (volume_id, code) = key(volume);
            code != VolumeSealCode::Unspecified
                && is_lower_uuid(volume_id)
                && seen.insert(volume_id)
        });
    readable.then_some(volumes)
}

impl TestSandboxVolumeSealResponse {
    /// The answer for each volume. `None` is an unknown answer. An empty slice
    /// is an answer with no volume: it does not say that the sandbox has none,
    /// because a node leaves out a volume that the call does not handle.
    pub fn answered(&self) -> Option<&[VolumeSealTest]> {
        whole(
            self.outcome() == test_sandbox_volume_seal_response::Outcome::Answered,
            &self.volumes,
            |volume| (volume.volume_id.as_str(), volume.code()),
        )
    }

    /// True only when the answer says that this volume may be sealed.
    pub fn may_seal(&self, volume_id: &str) -> bool {
        self.answered().is_some_and(|volumes| {
            volumes
                .iter()
                .any(|volume| volume.volume_id == volume_id && volume.code() == VolumeSealCode::Ok)
        })
    }

    /// True only when the answer says that this volume's flush failed.
    pub fn flush_failed(&self, volume_id: &str) -> bool {
        self.answered().is_some_and(|volumes| {
            volumes.iter().any(|volume| {
                volume.volume_id == volume_id && volume.code() == VolumeSealCode::FlushFailed
            })
        })
    }
}

/// What a caller writes down for a volume that a seal answered OK. Both may be
/// absent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SealedValue<'a> {
    pub newest_layer_id: Option<&'a str>,
    pub save_counter: Option<u64>,
}

impl SealSandboxVolumesResponse {
    /// As [`TestSandboxVolumeSealResponse::answered`]. An empty slice proves
    /// nothing without [`Self::same_boot`].
    pub fn answered(&self) -> Option<&[SealedVolume]> {
        whole(
            self.outcome() == seal_sandbox_volumes_response::Outcome::Answered,
            &self.volumes,
            |volume| (volume.volume_id.as_str(), volume.code()),
        )
    }

    /// True only when this is an answer of the node's boot that the caller
    /// holds.
    pub fn same_boot(&self, held_boot: &str) -> bool {
        self.answered().is_some() && boots_match(&self.node_boot, held_boot)
    }

    /// The boot to keep beside a record of this answer. `None` is no boot to
    /// compare with.
    pub fn node_boot(&self) -> Option<&str> {
        self.answered()?;
        Some(self.node_boot.as_str()).filter(|boot| is_node_boot(boot))
    }

    fn volume(&self, volume_id: &str) -> Option<&SealedVolume> {
        self.answered()?
            .iter()
            .find(|volume| volume.volume_id == volume_id)
    }

    /// The value to write down for this volume, the same whether or not this
    /// call made the layer. `None` is no proof that the volume is sealed.
    pub fn value_to_record(&self, volume_id: &str) -> Option<SealedValue<'_>> {
        self.volume(volume_id)
            .filter(|volume| volume.code() == VolumeSealCode::Ok)
            .map(|volume| SealedValue {
                newest_layer_id: volume.newest_layer_id.as_deref(),
                save_counter: volume.save_counter,
            })
    }

    /// The size of the layer that this call made for this volume. `None` is no
    /// proof of a size.
    pub fn made_layer_size_bytes(&self, volume_id: &str) -> Option<u64> {
        self.volume(volume_id)
            .filter(|volume| volume.code() == VolumeSealCode::Ok && volume.sealed)
            .and_then(|volume| volume.sealed_size_bytes)
    }

    /// True only when the answer proves that the seal of this volume was taken
    /// back: there is no seal to record and the guest may go on. It speaks of
    /// this volume only.
    pub fn seal_undone(&self, volume_id: &str) -> bool {
        self.volume(volume_id).is_some_and(|volume| {
            volume.code() == VolumeSealCode::Undone
                && !volume.sealed
                && volume.sealed_size_bytes.is_none()
        })
    }

    /// True only when the answer says that this volume's flush failed.
    pub fn flush_failed(&self, volume_id: &str) -> bool {
        self.volume(volume_id)
            .is_some_and(|volume| volume.code() == VolumeSealCode::FlushFailed)
    }
}

impl ReadSandboxVolumeRowsResponse {
    /// As [`TestSandboxVolumeSealResponse::answered`]. An empty slice proves
    /// nothing without [`Self::same_boot`].
    pub fn answered(&self) -> Option<&[VolumeRows]> {
        whole(
            self.outcome() == read_sandbox_volume_rows_response::Outcome::Answered,
            &self.volumes,
            |volume| (volume.volume_id.as_str(), volume.code()),
        )
    }

    /// True only when this is an answer of the node's boot that the caller
    /// holds.
    pub fn same_boot(&self, held_boot: &str) -> bool {
        self.answered().is_some() && boots_match(&self.node_boot, held_boot)
    }

    /// True only when nothing of this volume is owed at the level that the
    /// request asked about, in the node's boot that the caller holds.
    pub fn nothing_owed(&self, volume_id: &str, held_boot: &str) -> bool {
        self.same_boot(held_boot)
            && self.answered().is_some_and(|volumes| {
                volumes.iter().any(|volume| {
                    volume.volume_id == volume_id
                        && volume.code() == VolumeSealCode::Ok
                        && volume.done
                })
            })
    }
}

// One text for each sandbox, so that two spellings of one ID are one sandbox. A
// text that is no ID stands for itself.
fn sandbox_key(text: &str) -> String {
    text.parse::<SandboxId>()
        .map_or_else(|_| text.to_owned(), |id| id.to_string())
}

impl ListUnstoredSandboxVolumesResponse {
    /// False when the answer as a whole is unknown: not ANSWERED, more entries
    /// than the bound, an entry whose state this build does not know or whose
    /// volume ID is not a UUID in lower case with hyphens, or a volume that is
    /// listed twice for one sandbox, in one spelling of its ID or in two.
    pub fn is_known(&self) -> bool {
        let mut seen = BTreeSet::new();
        self.outcome() == list_unstored_sandbox_volumes_response::Outcome::Answered
            && self.volumes.len() <= MAX_LISTED_UNSTORED_VOLUMES
            && self.volumes.iter().all(|volume| {
                volume.state() != unstored_volume::State::Unspecified
                    && is_lower_uuid(&volume.volume_id)
                    && seen.insert((sandbox_key(&volume.sandbox_id), &volume.volume_id))
            })
    }

    /// True only when the answer is known and is of the node's boot that the
    /// caller holds.
    pub fn same_boot(&self, held_boot: &str) -> bool {
        self.is_known() && boots_match(&self.node_boot, held_boot)
    }

    /// True only when the answer proves that nothing of a volume is left
    /// unsealed or unstored on this node for this sandbox, in the node's boot
    /// that the caller holds. An entry whose sandbox cannot be read may be this
    /// one's.
    pub fn nothing_left(&self, sandbox_id: SandboxId, held_boot: &str) -> bool {
        self.same_boot(held_boot)
            && self.complete
            && self.unreadable_records == 0
            && self.volumes.iter().all(|volume| {
                volume
                    .sandbox_id
                    .parse::<SandboxId>()
                    .is_ok_and(|other| other != sandbox_id)
            })
    }
}

#[cfg(test)]
mod tests;
