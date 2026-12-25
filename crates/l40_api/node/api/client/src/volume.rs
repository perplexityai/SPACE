//! The two volume calls of a worker: the checks a request passes before it is
//! sent, what a reply means for the volume, and the calls themselves. Each
//! call is sent once. A caller that gets no clear answer is told that the
//! outcome is unknown; it never learns that from a second send.
//!
//! Each call has a time limit, which its caller gives. The worker is told the
//! limit as the deadline of the call, and the client waits no longer than the
//! limit itself. No answer inside the limit is an unknown outcome too.
use std::time::Duration;

use pplx_space_guest_process::{normalize_volume_mount_subpath, validate_volume_mount_paths};

use crate::connected::RuntimeClient;
use crate::proto::{
    AttachVolumeRequest, AttachVolumeResponse, DetachVolumeRequest, DetachVolumeResponse,
    VolumeAccess, VolumeCleanupEvidence, attach_volume_response::Outcome as AttachOutcome,
    detach_volume_response::Outcome as DetachOutcome,
};

/// Why a volume request is not sent. It names the field, or says that the
/// time limit is zero, and never carries the text of a guest path.
#[derive(Debug, Clone, Copy, Eq, PartialEq, thiserror::Error)]
pub enum VolumeRequestError {
    #[error("missing {0}")]
    Missing(&'static str),
    #[error("unsupported volume access {0}")]
    UnsupportedAccess(i32),
    #[error("path is not a canonical absolute guest path below the root")]
    InvalidPath,
    #[error("subpath is not a canonical relative path")]
    InvalidSubpath,
    #[error("{0} is not a UUID in lower case with hyphens")]
    NotAUuid(&'static str),
    #[error("the time limit is zero")]
    ZeroTimeLimit,
}

/// The longest time limit of a volume call. A longer one is cut to this: the
/// deadline header of a call cannot carry every duration.
const MAX_CALL_TIME: Duration = Duration::from_secs(60 * 60);

/// The reason a failed attach leaves on its volume. [`Self::as_str`] is stable.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum AttachFailureReason {
    DeviceAttachFailed,
    MountFailed,
    AttachOutcomeUnknown,
}

impl AttachFailureReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeviceAttachFailed => "device_attach_failed",
            Self::MountFailed => "mount_failed",
            Self::AttachOutcomeUnknown => "attach_outcome_unknown",
        }
    }
}

fn present(value: &str, field: &'static str) -> Result<(), VolumeRequestError> {
    if value.is_empty() {
        return Err(VolumeRequestError::Missing(field));
    }
    Ok(())
}

// The one text form a UUID has on this wire, so that two spellings of one
// volume or file system never compare unequal.
fn lower_hyphenated_uuid(value: &str, field: &'static str) -> Result<(), VolumeRequestError> {
    present(value, field)?;
    let well_formed = value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| match index {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        });
    if well_formed {
        Ok(())
    } else {
        Err(VolumeRequestError::NotAUuid(field))
    }
}

fn proves_unused(cleanup: Option<VolumeCleanupEvidence>) -> bool {
    cleanup.is_some_and(|proof| proof.disconnected && proof.never_exposed_to_workload)
}

impl AttachVolumeRequest {
    /// Checks what the worker would refuse as malformed: the IDs are present,
    /// the volume and its file system are named by UUID, the access is READ
    /// or WRITE, and the path and the subpath are already in the canonical
    /// form the public API admits. Whether the slot exists is the worker's
    /// answer, not a check here. Protected paths and paths that overlap are
    /// still the caller's or the worker's to refuse.
    pub fn validate(&self) -> Result<(), VolumeRequestError> {
        present(&self.operation_id, "operation_id")?;
        present(&self.sandbox_id, "sandbox_id")?;
        lower_hyphenated_uuid(&self.volume_id, "volume_id")?;
        lower_hyphenated_uuid(&self.filesystem_uuid, "filesystem_uuid")?;
        if !matches!(self.access(), VolumeAccess::Read | VolumeAccess::Write) {
            return Err(VolumeRequestError::UnsupportedAccess(self.access));
        }
        let canonical = validate_volume_mount_paths(&[&self.path], &[])
            .map_err(|_| VolumeRequestError::InvalidPath)?;
        if canonical.first().map(|path| path.expose()) != Some(self.path.as_str()) {
            return Err(VolumeRequestError::InvalidPath);
        }
        if let Some(subpath) = self.subpath.as_deref() {
            let canonical = normalize_volume_mount_subpath(subpath)
                .map_err(|_| VolumeRequestError::InvalidSubpath)?;
            if canonical.expose() != subpath {
                return Err(VolumeRequestError::InvalidSubpath);
            }
        }
        Ok(())
    }
}

impl DetachVolumeRequest {
    pub fn validate(&self) -> Result<(), VolumeRequestError> {
        present(&self.operation_id, "operation_id")?;
        present(&self.sandbox_id, "sandbox_id")?;
        lower_hyphenated_uuid(&self.volume_id, "volume_id")?;
        present(&self.attach_operation_id, "attach_operation_id")
    }
}

impl AttachVolumeResponse {
    /// The reason to record on the volume. `None` with an outcome other than
    /// ATTACHED is a refusal: the worker took no step for this request.
    pub fn failure_reason(&self) -> Option<AttachFailureReason> {
        match self.outcome() {
            AttachOutcome::DeviceAttachFailed => Some(AttachFailureReason::DeviceAttachFailed),
            AttachOutcome::MountFailed => Some(AttachFailureReason::MountFailed),
            AttachOutcome::AttachOutcomeUnknown | AttachOutcome::Unspecified => {
                Some(AttachFailureReason::AttachOutcomeUnknown)
            }
            AttachOutcome::Attached
            | AttachOutcome::LiveAttachUnsupported
            | AttachOutcome::SandboxNotRunning
            | AttachOutcome::SlotOutOfRange
            | AttachOutcome::SlotTaken
            | AttachOutcome::VolumeAlreadyAttached
            | AttachOutcome::ReadOnly
            | AttachOutcome::PathNotEmpty => None,
        }
    }

    /// True only when the attach did not succeed and the worker proves both
    /// that the disk is in no slot and that the workload never reached it.
    /// A volume that another attachment holds and an unknown outcome are
    /// never proof, whatever evidence comes along. A worker that predates
    /// the call sends no evidence, so its refusal is no proof either.
    ///
    /// The answer tells of this operation at the time of the answer. It is
    /// no proof of who holds the volume now.
    pub fn safe_to_reuse(&self) -> bool {
        matches!(
            self.outcome(),
            AttachOutcome::DeviceAttachFailed
                | AttachOutcome::MountFailed
                | AttachOutcome::LiveAttachUnsupported
                | AttachOutcome::SandboxNotRunning
                | AttachOutcome::SlotOutOfRange
                | AttachOutcome::SlotTaken
                | AttachOutcome::ReadOnly
                | AttachOutcome::PathNotEmpty
        ) && proves_unused(self.cleanup)
    }
}

impl DetachVolumeResponse {
    /// True only when the worker says that the disk is in no slot of the
    /// sandbox: after a detach, or when it found no such attachment.
    ///
    /// The answer tells of this operation at the time of the answer. It is
    /// no proof of who holds the volume now.
    pub fn disconnected(&self) -> bool {
        matches!(
            self.outcome(),
            DetachOutcome::Detached | DetachOutcome::AttachmentNotFound
        ) && self.cleanup.is_some_and(|proof| proof.disconnected)
    }
}

// An older worker does not know the method, which is a refusal. Every other
// error, and a reply with no outcome this build knows, may hide an attach
// that happened.
fn attach_reply(
    result: Result<tonic::Response<AttachVolumeResponse>, tonic::Status>,
) -> AttachVolumeResponse {
    let outcome = match result {
        Ok(reply) if reply.get_ref().outcome() != AttachOutcome::Unspecified => {
            return reply.into_inner();
        }
        Err(status) if status.code() == tonic::Code::Unimplemented => {
            AttachOutcome::LiveAttachUnsupported
        }
        _ => AttachOutcome::AttachOutcomeUnknown,
    };
    AttachVolumeResponse {
        outcome: outcome.into(),
        cleanup: None,
    }
}

fn detach_reply(
    result: Result<tonic::Response<DetachVolumeResponse>, tonic::Status>,
) -> DetachVolumeResponse {
    let outcome = match result {
        Ok(reply) if reply.get_ref().outcome() != DetachOutcome::Unspecified => {
            return reply.into_inner();
        }
        Err(status) if status.code() == tonic::Code::Unimplemented => {
            DetachOutcome::LiveAttachUnsupported
        }
        _ => DetachOutcome::DetachOutcomeUnknown,
    };
    DetachVolumeResponse {
        outcome: outcome.into(),
        cleanup: None,
    }
}

/// Sends one request once, with `time_left` as the deadline of the call and as
/// the longest wait for its answer. `send` is the call of `client` that takes
/// the request.
///
/// A `time_left` of zero is an error, and nothing is sent. A `time_left` above
/// [`MAX_CALL_TIME`] is cut to it. No answer in time gives the status
/// DEADLINE_EXCEEDED, which each call reads as it reads a lost reply.
async fn send_once<'c, Client, Request, Reply, Call>(
    client: &'c mut Client,
    request: Request,
    time_left: Duration,
    send: impl FnOnce(&'c mut Client, tonic::Request<Request>) -> Call,
) -> Result<Result<tonic::Response<Reply>, tonic::Status>, VolumeRequestError>
where
    Call: Future<Output = Result<tonic::Response<Reply>, tonic::Status>>,
{
    if time_left.is_zero() {
        return Err(VolumeRequestError::ZeroTimeLimit);
    }
    let time_left = time_left.min(MAX_CALL_TIME);
    let mut call = tonic::Request::new(request);
    call.set_timeout(time_left);
    Ok(tokio::time::timeout(time_left, send(client, call))
        .await
        .unwrap_or_else(|_| {
            Err(tonic::Status::deadline_exceeded(
                "no answer inside the time limit",
            ))
        }))
}

impl RuntimeClient {
    /// Checks the request and sends it once, with `time_left` as the deadline
    /// of the call and as the longest this function waits. An error means
    /// that nothing was sent: the request failed its check, or `time_left` is
    /// zero. A worker that predates the call answers LIVE_ATTACH_UNSUPPORTED.
    /// No answer in time and a lost or unreadable reply answer
    /// ATTACH_OUTCOME_UNKNOWN, after which only the same request to the same
    /// worker can tell what happened.
    pub async fn attach_volume_once(
        &mut self,
        request: AttachVolumeRequest,
        time_left: Duration,
    ) -> Result<AttachVolumeResponse, VolumeRequestError> {
        request.validate()?;
        let sent = send_once(&mut self.worker, request, time_left, |worker, call| {
            worker.attach_volume(call)
        });
        Ok(attach_reply(sent.await?))
    }

    /// As [`Self::attach_volume_once`]: no answer in time and a lost reply
    /// never mean "detached".
    pub async fn detach_volume_once(
        &mut self,
        request: DetachVolumeRequest,
        time_left: Duration,
    ) -> Result<DetachVolumeResponse, VolumeRequestError> {
        request.validate()?;
        let sent = send_once(&mut self.worker, request, time_left, |worker, call| {
            worker.detach_volume(call)
        });
        Ok(detach_reply(sent.await?))
    }
}

#[cfg(test)]
mod tests;
