//! The gRPC status markers SPACE services attach to a refusal whose code
//! alone is ambiguous, and the detectors their callers classify on: a
//! terminal sandbox desired-state apply precondition, a sandbox service route
//! that is not ready, a sandbox that is not running, a missing guest path and
//! a terminal guest process error. Each marker is a metadata entry that
//! another process, possibly another version of it, reads back, so its name
//! and value are a wire contract.
//!
//! A new marker belongs here when it comes with the function that sets it
//! and the one that reads it back, and so does a key that a marker here sets,
//! even when another crate's marker reuses it; a bare constant that producer
//! and consumer each apply themselves belongs in `pplx-space-rpc-contracts`.

use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Status};

/// Metadata key marking a `Status` as a *terminal* sandbox desired-state apply
/// precondition: the node cannot make the desired state converge by retrying
/// while cluster state is unchanged — the guest is unreachable because the
/// sandbox is in a non-thawing state, or the auto-lifecycle target state is
/// stuck (`Failed` or `Quarantined`, or owned by a cleanup). The reconcile-queue
/// ref should complete until a lifecycle or cluster repair changes the state.
/// Absence means the failure is transient — a still-initializing guest (`guest_not_ready`),
/// a mid-transition lifecycle state (`Starting`/`Resuming`/`Suspending`) — and
/// the queue should re-drive it. The tonic `Code` alone can't carry this
/// because sbx-manager answers `FailedPrecondition` for both cases.
pub const DESIRED_STATE_APPLY_TERMINAL_METADATA: &str = "space-desired-state-apply-terminal";
const DESIRED_STATE_APPLY_TERMINAL: &str = "1";
/// Metadata key naming why a sandbox service route failed:
/// [`sandbox_service_route_not_ready_status`] sets it, and other crates' route
/// markers use the same key with their own values.
pub const SANDBOX_SERVICE_ROUTE_ERROR_METADATA: &str = "space-route-error";
const SANDBOX_SERVICE_ROUTE_NOT_READY: &str = "sandbox_service_route_not_ready";

const GUEST_PROCESS_ERROR_METADATA: &str = "space-guest-process-error";

/// Mark definitive process-request validation or authenticated guest rejections.
/// A node lookup or route-token failure may use the same gRPC code.
pub fn mark_guest_process_error(mut status: Status) -> Status {
    // The guest is not authoritative about the host's retry contract.
    status.metadata_mut().remove(GUEST_PROCESS_ERROR_METADATA);
    let storage_full = status.code() == Code::ResourceExhausted
        && status
            .metadata()
            .get(pplx_space_guest_status::ERROR_REASON_METADATA_KEY)
            .and_then(|value| value.to_str().ok())
            == Some(pplx_space_guest_status::GUEST_STORAGE_FULL);
    if storage_full
        || matches!(
            status.code(),
            Code::NotFound
                | Code::InvalidArgument
                | Code::OutOfRange
                | Code::PermissionDenied
                | Code::FailedPrecondition
        )
    {
        status.metadata_mut().insert(
            GUEST_PROCESS_ERROR_METADATA,
            MetadataValue::from_static("terminal"),
        );
    }
    status
}

pub fn is_terminal_guest_process_error(status: &Status) -> bool {
    status
        .metadata()
        .get(GUEST_PROCESS_ERROR_METADATA)
        .and_then(|value| value.to_str().ok())
        == Some("terminal")
}

/// Mark a NOT_FOUND returned by a guest filesystem call on a path as the path
/// being missing (see [`pplx_space_guest_status::GUEST_PATH_NOT_FOUND`]).
///
/// Only the hop that has already resolved the sandbox to a running guest may
/// call this: there, a NOT_FOUND from the guest's filesystem service can only
/// be the path. Any other status passes through unchanged.
pub fn mark_guest_path_not_found(mut status: Status) -> Status {
    if status.code() == Code::NotFound {
        status.metadata_mut().insert(
            pplx_space_guest_status::ERROR_REASON_METADATA_KEY,
            MetadataValue::from_static(pplx_space_guest_status::GUEST_PATH_NOT_FOUND),
        );
    }
    status
}

/// Whether `status` was marked by [`mark_guest_path_not_found`].
pub fn is_guest_path_not_found(status: &Status) -> bool {
    status.code() == Code::NotFound
        && status
            .metadata()
            .get(pplx_space_guest_status::ERROR_REASON_METADATA_KEY)
            .and_then(|value| value.to_str().ok())
            == Some(pplx_space_guest_status::GUEST_PATH_NOT_FOUND)
}

/// Metadata key naming a sandbox's lifecycle state on a refusal, as
/// [`mark_sandbox_not_running`] and other crates' markers record it.
pub const SANDBOX_STATE_METADATA: &str = "space-sandbox-state";

/// Mark `status` as a [`pplx_space_guest_status::SANDBOX_NOT_RUNNING`]
/// refusal, naming the sandbox's `state` as the refusing hop knows it.
pub fn mark_sandbox_not_running(mut status: Status, state: &str) -> Status {
    status.metadata_mut().insert(
        pplx_space_guest_status::ERROR_REASON_METADATA_KEY,
        MetadataValue::from_static(pplx_space_guest_status::SANDBOX_NOT_RUNNING),
    );
    if let Ok(state) = MetadataValue::try_from(state) {
        status.metadata_mut().insert(SANDBOX_STATE_METADATA, state);
    }
    status
}

/// The state named by [`mark_sandbox_not_running`], or `None` when `status`
/// is not that refusal. A refusal whose state did not survive names `""`.
pub fn sandbox_not_running_state(status: &Status) -> Option<&str> {
    let marked = status.code() == Code::FailedPrecondition
        && status
            .metadata()
            .get(pplx_space_guest_status::ERROR_REASON_METADATA_KEY)
            .and_then(|value| value.to_str().ok())
            == Some(pplx_space_guest_status::SANDBOX_NOT_RUNNING);
    marked.then(|| {
        status
            .metadata()
            .get(SANDBOX_STATE_METADATA)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SandboxServiceRouteNotReady;

impl SandboxServiceRouteNotReady {
    pub fn from_metadata(metadata: &MetadataMap) -> Option<Self> {
        sandbox_service_route_not_ready_from_metadata(metadata).then_some(Self)
    }

    pub fn from_status(status: &Status) -> Option<Self> {
        if !matches!(
            status.code(),
            Code::FailedPrecondition | Code::Unavailable | Code::DeadlineExceeded
        ) {
            return None;
        }
        (Self::from_metadata(status.metadata()).is_some()
            || sandbox_service_route_not_ready_from_message(status.message()))
        .then_some(Self)
    }
}

pub fn sandbox_service_route_not_ready_status(code: Code, message: impl Into<String>) -> Status {
    let mut status = Status::new(code, message.into());
    status.metadata_mut().insert(
        SANDBOX_SERVICE_ROUTE_ERROR_METADATA,
        MetadataValue::from_static(SANDBOX_SERVICE_ROUTE_NOT_READY),
    );
    status
}

/// Tag `status` as a terminal sandbox desired-state apply precondition (see
/// [`DESIRED_STATE_APPLY_TERMINAL_METADATA`]). The caller passes the
/// already-built precondition `Status`; the marker rides the trailing metadata
/// to the reconciling client, which classifies it with
/// [`is_desired_state_apply_terminal`].
pub fn mark_desired_state_apply_terminal(mut status: Status) -> Status {
    status.metadata_mut().insert(
        DESIRED_STATE_APPLY_TERMINAL_METADATA,
        MetadataValue::from_static(DESIRED_STATE_APPLY_TERMINAL),
    );
    status
}

/// Whether `status` carries the terminal desired-state apply marker set by
/// [`mark_desired_state_apply_terminal`].
pub fn is_desired_state_apply_terminal(status: &Status) -> bool {
    status
        .metadata()
        .get(DESIRED_STATE_APPLY_TERMINAL_METADATA)
        .and_then(|value| value.to_str().ok())
        == Some(DESIRED_STATE_APPLY_TERMINAL)
}

fn sandbox_service_route_not_ready_from_metadata(metadata: &MetadataMap) -> bool {
    metadata
        .get(SANDBOX_SERVICE_ROUTE_ERROR_METADATA)
        .and_then(|value| value.to_str().ok())
        == Some(SANDBOX_SERVICE_ROUTE_NOT_READY)
}

fn sandbox_service_route_not_ready_from_message(message: &str) -> bool {
    message.contains("sandbox service route")
}

#[cfg(test)]
mod tests;
