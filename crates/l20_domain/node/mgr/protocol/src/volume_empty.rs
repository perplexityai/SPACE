//! The emptying of one volume of a stopped sandbox: what a request passes
//! before it is sent, and what an answer proves.

use crate::proto::{
    EmptySandboxVolumeRequest, EmptySandboxVolumeResponse, empty_sandbox_volume_response::Outcome,
};
use crate::volume_point::{check_sandbox_id, check_volume_id};

/// Why a request to empty a volume is not sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum VolumeEmptyRequestError {
    /// The sandbox ID is not a UUID in lower case with hyphens.
    #[error("sandbox_id is not a UUID in lower case with hyphens")]
    SandboxId,
    /// The volume ID is not a UUID in lower case with hyphens.
    #[error("volume_id is not a UUID in lower case with hyphens")]
    VolumeId,
    #[error("operation_id is not a UUID in lower case with hyphens")]
    OperationId,
    /// The counter is 0 or above the largest signed 64-bit number.
    #[error("counter is not 1 to 9223372036854775807")]
    Counter,
    #[error("missing execution_fence")]
    MissingExecutionFence,
}

impl EmptySandboxVolumeRequest {
    /// Checks the form of the request. Whether the sandbox is stopped and the
    /// counter high enough is the node's answer, not a check here.
    pub fn validate(&self) -> Result<(), VolumeEmptyRequestError> {
        check_sandbox_id(&self.sandbox_id).map_err(|_| VolumeEmptyRequestError::SandboxId)?;
        check_volume_id(&self.volume_id).map_err(|_| VolumeEmptyRequestError::VolumeId)?;
        // An operation ID has the same one text form as a volume ID.
        check_volume_id(&self.operation_id).map_err(|_| VolumeEmptyRequestError::OperationId)?;
        if !(1..=i64::MAX.unsigned_abs()).contains(&self.counter) {
            return Err(VolumeEmptyRequestError::Counter);
        }
        if self.execution_fence.is_none() {
            return Err(VolumeEmptyRequestError::MissingExecutionFence);
        }
        Ok(())
    }
}

impl EmptySandboxVolumeResponse {
    /// True only when the node holds nothing of the volume any more.
    pub fn emptied(&self) -> bool {
        self.outcome() == Outcome::VolumeEmptied
    }

    /// True only when the emptying failed and the node says that it removed
    /// nothing and holds the counter from before. False proves nothing.
    pub fn nothing_changed(&self) -> bool {
        self.outcome() == Outcome::EmptyFailed && self.nothing_changed
    }
}

#[cfg(test)]
mod tests;
