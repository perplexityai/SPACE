//! Admission of a request to mount a volume in a running sandbox.
//!
//! [`admit_mount`] is the rule for the sandbox: it answers with the number of
//! slots the mount may choose from, or with the reason to refuse the request.
//! The reservation of the volume then holds the rules for the volume, the
//! path and the slot. [`MountAdmissionStore`] is the seam that applies both
//! and stores the operation, the reservation and the record of the request
//! as one step, so a refused request leaves nothing behind.
//! [`mount_operation`] is the operation that it stores.

use std::sync::Arc;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_public_api::{
    CONFLICT_REASON_SANDBOX_NOT_RUNNING, IdempotencyKey, OperationId, OperationKind,
    OperationTargetType, PublicSandboxId, PublicVolumeId, RequestFingerprint,
    limits::MAX_VOLUME_MOUNTS_PER_SANDBOX, mounts::MountRejectReason,
};
use pplx_space_sandbox_model::SandboxLifecycle;

use super::{MountStateFuture, ReserveMountError, VolumeAccess, VolumeMount};
use crate::public_operations::{
    ApiProduct, CreatePublicOperation, CreatePublicOperationIdempotency, HttpOperationMethod,
    OperationPathTemplate, request_traceparent,
};

#[cfg(test)]
mod tests;

/// The reason for a sandbox that booted with no slot for a disk. It is the
/// only place that holds the string.
pub const LIVE_ATTACH_UNSUPPORTED_REASON: &str = "live_attach_unsupported";

/// The reason for a sandbox that can take no further volume. It is the only
/// place that holds the string.
pub const MOUNT_LIMIT_REACHED_REASON: &str = "mount_limit_reached";

/// What a caller reads with [`MOUNT_LIMIT_REACHED_REASON`], from the route
/// and from an operation that a node refused for it.
pub const MOUNT_LIMIT_REACHED_MESSAGE: &str = "The sandbox has no free place for another volume.";

/// The reason for a volume that is not `available`, for the mount of it and
/// for the delete of it. It is the only place that holds the string.
pub const VOLUME_IN_USE_REASON: &str = "volume_in_use";

/// What the call that mounts a volume needs from its deployment.
#[derive(Clone)]
pub struct VolumeMountAdmission {
    pub store: Arc<dyn MountAdmissionStore>,
    /// The paths of a sandbox that no mount may take, cover or sit under, as
    /// this deployment sets them. The guest has a fixed list of its own,
    /// which is a second and separate check.
    pub protected_paths: Vec<String>,
}

/// What the store knows about a sandbox when a mount is asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SandboxMountFacts {
    pub lifecycle: SandboxLifecycle,
    /// The number of slots the sandbox booted with. It is a fact of the
    /// sandbox, not the setting of its node today: a sandbox that booted
    /// before the setting was raised has the number it booted with.
    pub booted_slots: u16,
}

/// Why a mount request is refused before an operation exists. A refusal
/// changes nothing: no operation, no state of the volume, no attachment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountRefusal {
    /// The sandbox booted with no slot, so no disk can be connected to it
    /// while it runs.
    LiveAttachUnsupported,
    SandboxNotRunning(SandboxLifecycle),
    /// The volume is not `available`.
    VolumeInUse,
    /// The path equals, contains or is inside the path of another mount of
    /// the sandbox.
    PathOverlap,
    /// Every slot the mount may choose from is held.
    MountLimitReached,
}

impl MountRefusal {
    /// The `reason` detail of the answer.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::LiveAttachUnsupported => LIVE_ATTACH_UNSUPPORTED_REASON,
            Self::SandboxNotRunning(_) => CONFLICT_REASON_SANDBOX_NOT_RUNNING,
            Self::VolumeInUse => VOLUME_IN_USE_REASON,
            Self::PathOverlap => MountRejectReason::PathOverlap.as_str(),
            Self::MountLimitReached => MOUNT_LIMIT_REACHED_REASON,
        }
    }
}

/// Whether a sandbox in this state can take a disk. Only a sandbox that runs
/// can: a mount does not wake or start one.
const fn takes_a_mount(lifecycle: SandboxLifecycle) -> bool {
    matches!(lifecycle, SandboxLifecycle::Started)
}

/// Decide a mount request from the facts of its sandbox: the number of slots
/// its reservation may choose from, or the reason to refuse it. The
/// reservation takes the lowest free slot below that number, so a caller of
/// the public API never names a slot.
///
/// A sandbox that booted with no slot is refused first, whatever its state. A
/// sandbox holds at most [`MAX_VOLUME_MOUNTS_PER_SANDBOX`] volumes, however
/// many slots it booted with.
pub const fn admit_mount(facts: SandboxMountFacts) -> Result<u16, MountRefusal> {
    if facts.booted_slots == 0 {
        return Err(MountRefusal::LiveAttachUnsupported);
    }
    if !takes_a_mount(facts.lifecycle) {
        return Err(MountRefusal::SandboxNotRunning(facts.lifecycle));
    }
    Ok(if facts.booted_slots < MAX_VOLUME_MOUNTS_PER_SANDBOX {
        facts.booted_slots
    } else {
        MAX_VOLUME_MOUNTS_PER_SANDBOX
    })
}

/// The request for one mount, after the route checked its shape and that the
/// caller may use the sandbox and the volume.
#[derive(Clone, PartialEq, Eq)]
pub struct MountAdmissionRequest {
    pub org_id: OrgId,
    pub actor_user_id: UserId,
    pub sandbox_id: PublicSandboxId,
    pub volume_id: PublicVolumeId,
    /// The mount path, in the canonical form of admission.
    pub path: String,
    /// The directory of the volume to mount, in the canonical form of
    /// admission; `None` mounts the root of the volume.
    pub subpath: Option<String>,
    pub access: VolumeAccess,
    pub method: HttpOperationMethod,
    pub path_template: OperationPathTemplate,
    pub idempotency_key: IdempotencyKey,
    pub request_fingerprint: RequestFingerprint,
}

// The two paths are the caller's text.
impl std::fmt::Debug for MountAdmissionRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MountAdmissionRequest")
            .field("org_id", &self.org_id)
            .field("actor_user_id", &self.actor_user_id)
            .field("sandbox_id", &self.sandbox_id)
            .field("volume_id", &self.volume_id)
            .field("path", &"<redacted>")
            .field("subpath", &self.subpath.as_ref().map(|_| "<redacted>"))
            .field("access", &self.access)
            .field("method", &self.method)
            .field("path_template", &self.path_template)
            .finish_non_exhaustive()
    }
}

impl MountAdmissionRequest {
    /// The mount that the request asks for.
    pub fn mount(&self) -> VolumeMount {
        VolumeMount {
            volume_id: self.volume_id,
            sandbox_id: self.sandbox_id,
            path: self.path.clone(),
            subpath: self.subpath.clone(),
            access: self.access.clone(),
        }
    }
}

/// The `attach_volume` operation of a request, as the store of operations
/// takes it. The mount is its payload, the sandbox its target and the caller
/// its actor, and the key of the request is recorded with it. `sandbox_id` is
/// the text of the sandbox of the request, which the operation borrows.
///
/// The target is the sandbox and not the volume, so the operation waits its
/// turn among the operations of that sandbox. The volume is in the payload.
/// The operation of a mount has no result: a read of the volume gives the
/// path, the access and the id of the operation.
///
/// The store of operations gives an operation its id. So the operation is
/// stored first, and the volume is then reserved for that id.
pub fn mount_operation<'a>(
    request: &'a MountAdmissionRequest,
    sandbox_id: &'a str,
) -> CreatePublicOperation<'a> {
    CreatePublicOperation {
        org_id: request.org_id,
        actor_user_id: Some(request.actor_user_id),
        api_product: ApiProduct::Native,
        kind: OperationKind::AttachVolume,
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(sandbox_id),
        payload_json: serde_json::to_value(request.mount()).expect("a volume mount serializes"),
        idempotency: Some(CreatePublicOperationIdempotency {
            method: request.method,
            path_template: request.path_template,
            key: &request.idempotency_key,
            request_fingerprint: &request.request_fingerprint,
        }),
        traceparent: request_traceparent(),
    }
}

/// How a mount request ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountAdmission {
    /// A new `attach_volume` operation is stored and the volume is
    /// `attaching` for it.
    Accepted {
        operation_id: OperationId,
    },
    /// The request was accepted before under the same key. Nothing changed.
    Replayed {
        operation_id: OperationId,
    },
    /// The key was used before with another request.
    IdempotencyConflict,
    /// The organization has no such sandbox.
    SandboxNotFound,
    /// The organization has no such volume.
    VolumeNotFound,
    Refused(MountRefusal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the mount admission store is temporarily unavailable")]
pub struct MountAdmissionUnavailable;

/// How a reservation that was not made ends the request. Every answer of a
/// refused reservation is a row of this match.
pub const fn refused_reservation(
    error: ReserveMountError,
) -> Result<MountAdmission, MountAdmissionUnavailable> {
    match error {
        ReserveMountError::VolumeNotFound => Ok(MountAdmission::VolumeNotFound),
        ReserveMountError::VolumeInUse => Ok(MountAdmission::Refused(MountRefusal::VolumeInUse)),
        ReserveMountError::PathOverlap => Ok(MountAdmission::Refused(MountRefusal::PathOverlap)),
        ReserveMountError::NoFreeSlot => {
            Ok(MountAdmission::Refused(MountRefusal::MountLimitReached))
        }
        ReserveMountError::Unavailable => Err(MountAdmissionUnavailable),
    }
}

/// Accepts or refuses mount requests.
pub trait MountAdmissionStore: Send + Sync {
    /// Decide one request as one atomic step: all of it is stored or none of
    /// it. A store that replicas share must hold that across replicas and
    /// restarts.
    ///
    /// 1. A request of the organization with the same method, path template
    ///    and key was accepted before: with the same fingerprint the answer
    ///    is [`MountAdmission::Replayed`] with the first operation; with
    ///    another one it is [`MountAdmission::IdempotencyConflict`]. Neither
    ///    reads more. The route reads the sandbox and the volume before it
    ///    calls the store, so a caller gets the first answer only while both
    ///    exist: a repeat after either is gone answers 404.
    /// 2. The facts of the sandbox are read and given to [`admit_mount`]. A
    ///    refusal is the answer, and nothing is stored.
    /// 3. The operation of the request, which is [`mount_operation`], is
    ///    stored with the record of the key, and the store of operations
    ///    gives it its id.
    /// 4. The volume is reserved for that id as
    ///    [`super::MountStateStore::reserve`] does it, with the number of
    ///    slots that [`admit_mount`] gave. A reservation that is not made
    ///    ends the request as [`refused_reservation`] says, and neither the
    ///    operation nor the record of the key is stored.
    fn admit(
        &self,
        request: MountAdmissionRequest,
    ) -> MountStateFuture<'_, MountAdmission, MountAdmissionUnavailable>;
}
