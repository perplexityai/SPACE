//! Single-send lifecycle operations: an ambiguous result must be verified.
use crate::connected::RuntimeClient;
use crate::proto::{
    AttachVolumeRequest, AttachVolumeResponse, DetachVolumeRequest, DetachVolumeResponse,
    attach_volume_response::Outcome as AttachOutcome,
    detach_volume_response::Outcome as DetachOutcome,
};
use pplx_space_volume_model::{
    VolumeAccess, VolumeFailureReason, VolumeSubpath, VolumeSubpathParseError,
};

/// Error returned when an [`AttachVolumeRequest`] violates the attach wire contract.
#[derive(Debug, Clone, Eq, PartialEq, thiserror::Error)]
pub enum AttachVolumeRequestError {
    #[error("missing operation_id")]
    MissingOperationId,
    #[error("unsupported volume access {0}; only write access is supported")]
    UnsupportedAccess(i32),
    #[error("invalid volume subpath: {0}")]
    InvalidSubpath(#[from] VolumeSubpathParseError),
}

impl From<VolumeAccess> for crate::proto::VolumeAccess {
    fn from(value: VolumeAccess) -> Self {
        match value {
            VolumeAccess::Write => Self::Write,
        }
    }
}

impl AttachVolumeRequest {
    /// Validate the attach wire contract: non-empty `operation_id`, write-only
    /// `access`, and when `subpath` is present, a relative path without `..`.
    /// An absent `subpath` mounts the whole volume.
    pub fn validate(&self) -> Result<(), AttachVolumeRequestError> {
        if self.operation_id.is_empty() {
            return Err(AttachVolumeRequestError::MissingOperationId);
        }
        if self.access() != crate::proto::VolumeAccess::Write {
            return Err(AttachVolumeRequestError::UnsupportedAccess(self.access));
        }
        if let Some(subpath) = self.subpath.as_deref() {
            VolumeSubpath::parse(subpath)?;
        }
        Ok(())
    }
}

impl AttachVolumeResponse {
    // A nonempty target stops this attempt before connection. It needs no
    // cleanup, but contradictory evidence invalidates the preflight report.
    fn checked_outcome(&self) -> AttachOutcome {
        match self.outcome() {
            AttachOutcome::PathNotEmpty if self.cleanup.is_some() && !self.safe_to_reuse() => {
                AttachOutcome::AttachOutcomeUnknown
            }
            outcome => outcome,
        }
    }

    /// A failed target check ends the operation without changing earlier mounts.
    pub fn failure_reason(&self) -> Option<VolumeFailureReason> {
        match self.checked_outcome() {
            AttachOutcome::DeviceAttachFailed => Some(VolumeFailureReason::DeviceAttachFailed),
            AttachOutcome::MountFailed => Some(VolumeFailureReason::MountFailed),
            AttachOutcome::PathNotEmpty => Some(VolumeFailureReason::PathNotEmpty),
            AttachOutcome::AttachOutcomeUnknown | AttachOutcome::Unspecified => {
                Some(VolumeFailureReason::AttachOutcomeUnknown)
            }
            AttachOutcome::Attached
            | AttachOutcome::LiveAttachUnsupported
            | AttachOutcome::SandboxNotRunning
            | AttachOutcome::NoFreeSlot => None,
        }
    }

    /// Success and ambiguous outcomes must retain the reservation even
    /// when the peer sent contradictory cleanup evidence.
    pub fn safe_to_reuse(&self) -> bool {
        matches!(
            self.outcome(),
            AttachOutcome::DeviceAttachFailed
                | AttachOutcome::MountFailed
                | AttachOutcome::PathNotEmpty
                | AttachOutcome::LiveAttachUnsupported
                | AttachOutcome::SandboxNotRunning
                | AttachOutcome::NoFreeSlot
        ) && self
            .cleanup
            .is_some_and(|proof| proof.disconnected && proof.never_exposed_to_workload)
    }
}

impl DetachVolumeResponse {
    pub fn safe_to_reuse(&self) -> bool {
        self.outcome() == DetachOutcome::Detached
            && self
                .cleanup
                .is_some_and(|proof| proof.disconnected && proof.never_exposed_to_workload)
    }
}

impl RuntimeClient {
    /// Send once. Old workers have no such method; a lost or unrecognized
    /// response, unlike a refusal, requires verification before cleanup.
    pub async fn attach_volume_once(
        &mut self,
        request: AttachVolumeRequest,
    ) -> AttachVolumeResponse {
        match self.worker.attach_volume(request).await {
            Ok(reply) if reply.get_ref().outcome() != AttachOutcome::Unspecified => {
                let mut response = reply.into_inner();
                response.outcome = response.checked_outcome().into();
                response
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => AttachVolumeResponse {
                outcome: AttachOutcome::LiveAttachUnsupported.into(),
                cleanup: None,
            },
            _ => AttachVolumeResponse {
                outcome: AttachOutcome::AttachOutcomeUnknown.into(),
                cleanup: None,
            },
        }
    }

    /// As for attach, never infer disconnection from a lost reply.
    pub async fn detach_volume_once(
        &mut self,
        request: DetachVolumeRequest,
    ) -> DetachVolumeResponse {
        match self.worker.detach_volume(request).await {
            Ok(reply) if reply.get_ref().outcome() != DetachOutcome::Unspecified => {
                reply.into_inner()
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => DetachVolumeResponse {
                outcome: DetachOutcome::LiveAttachUnsupported.into(),
                cleanup: None,
            },
            _ => DetachVolumeResponse {
                outcome: DetachOutcome::DetachOutcomeUnknown.into(),
                cleanup: None,
            },
        }
    }
}
