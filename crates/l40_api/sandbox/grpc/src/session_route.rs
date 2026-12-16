use pplx_space_rpc_status_protocol::{
    SANDBOX_SERVICE_ROUTE_ERROR_METADATA, SANDBOX_STATE_METADATA,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use tonic::metadata::MetadataValue;
use tonic::{Code, Status};

const SESSION_ROUTE_AT_REST: &str = "session_route_at_rest";
const SANDBOX_ID_METADATA: &str = "space-sandbox-id";
const SESSION_ROUTE_NOT_READY_REASON_METADATA: &str = "space-session-route-not-ready-reason";
const SESSION_ROUTE_UNRESTORABLE: &str = "session_route_unrestorable";

/// Why a session route is not ready yet, from the resolver's own checks: a
/// closed vocabulary, so the reason can travel to the client without the
/// resolver's message, which can name nodes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionRouteNotReadyReason {
    /// The sandbox is not assigned to a node.
    Unplaced,
    /// A start, resume, restore or wake is queued or running for it.
    ActivationPending,
    /// It is restoring.
    Restoring,
    /// Its node has no backend endpoint for the session.
    BackendEndpointMissing,
}

impl SessionRouteNotReadyReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unplaced => "sandbox_unplaced",
            Self::ActivationPending => "activation_pending",
            Self::Restoring => "sandbox_restoring",
            Self::BackendEndpointMissing => "backend_endpoint_missing",
        }
    }
}

impl std::fmt::Display for SessionRouteNotReadyReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for SessionRouteNotReadyReason {
    type Err = ();

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        [
            Self::Unplaced,
            Self::ActivationPending,
            Self::Restoring,
            Self::BackendEndpointMissing,
        ]
        .into_iter()
        .find(|reason| reason.as_str() == value)
        .ok_or(())
    }
}

/// Record on a session route refusal that is not final which sandbox it is
/// for and why the route is not ready, so the attach that gives up waiting
/// can say so.
pub fn mark_session_route_not_ready(
    mut status: Status,
    sandbox_id: SandboxId,
    reason: SessionRouteNotReadyReason,
) -> Status {
    status.metadata_mut().insert(
        SESSION_ROUTE_NOT_READY_REASON_METADATA,
        MetadataValue::from_static(reason.as_str()),
    );
    if let Ok(sandbox_id) = MetadataValue::try_from(sandbox_id.to_string()) {
        status
            .metadata_mut()
            .insert(SANDBOX_ID_METADATA, sandbox_id);
    }
    status
}

/// What [`mark_session_route_not_ready`] recorded, each part `None` when it
/// did not survive or the refusal was not marked.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SessionRouteNotReady {
    pub sandbox_id: Option<SandboxId>,
    pub reason: Option<SessionRouteNotReadyReason>,
}

/// The not-ready mark on `status`; both parts `None` when it has none.
pub fn session_route_not_ready(status: &Status) -> SessionRouteNotReady {
    let metadata = status.metadata();
    let reason = metadata
        .get(SESSION_ROUTE_NOT_READY_REASON_METADATA)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok());
    SessionRouteNotReady {
        sandbox_id: reason
            .and(metadata.get(SANDBOX_ID_METADATA))
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok()),
        reason,
    }
}

/// Mark a FAILED_PRECONDITION for a session route the sandbox has no node
/// for as one nothing is about to give it: the sandbox is not heading to
/// running, no wake is queued, and none could be queued for it. The marker
/// names the sandbox and its state, so the answer can say how to wake it.
/// Absence keeps the old meaning, a route that is not ready yet, so a client
/// may wait and attach again.
pub fn mark_session_route_at_rest(
    mut status: Status,
    sandbox_id: SandboxId,
    state: SandboxLifecycle,
) -> Status {
    status.metadata_mut().insert(
        SANDBOX_SERVICE_ROUTE_ERROR_METADATA,
        MetadataValue::from_static(SESSION_ROUTE_AT_REST),
    );
    status.metadata_mut().insert(
        SANDBOX_STATE_METADATA,
        MetadataValue::from_static(state.as_str()),
    );
    if let Ok(sandbox_id) = MetadataValue::try_from(sandbox_id.to_string()) {
        status
            .metadata_mut()
            .insert(SANDBOX_ID_METADATA, sandbox_id);
    }
    status
}

/// [`mark_session_route_at_rest`] for a `restoring` sandbox no restore can
/// ever succeed for: it has no source to restore from. The answer must not
/// offer a wake, which would only start another restore with nothing to
/// restore. It carries its own route error rather than the at-rest one, so
/// a reader that predates it sees an unmarked FAILED_PRECONDITION and keeps
/// waiting, as it always did, instead of offering that wake.
pub fn mark_session_route_unrestorable(status: Status, sandbox_id: SandboxId) -> Status {
    let mut status = mark_session_route_at_rest(status, sandbox_id, SandboxLifecycle::Restoring);
    status.metadata_mut().insert(
        SANDBOX_SERVICE_ROUTE_ERROR_METADATA,
        MetadataValue::from_static(SESSION_ROUTE_UNRESTORABLE),
    );
    status
}

/// What [`mark_session_route_at_rest`] recorded, each part `None` when it did
/// not survive.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionRouteAtRest {
    pub sandbox_id: Option<SandboxId>,
    pub state: Option<SandboxLifecycle>,
    /// [`mark_session_route_unrestorable`] marked it: no restore source can
    /// restore the sandbox.
    pub unrestorable: bool,
}

/// The at-rest mark on `status`, either kind, or `None` when it has none.
pub fn session_route_at_rest(status: &Status) -> Option<SessionRouteAtRest> {
    let metadata = status.metadata();
    let mark = metadata
        .get(SANDBOX_SERVICE_ROUTE_ERROR_METADATA)
        .and_then(|value| value.to_str().ok())
        .filter(|mark| [SESSION_ROUTE_AT_REST, SESSION_ROUTE_UNRESTORABLE].contains(mark));
    let marked = status.code() == Code::FailedPrecondition && mark.is_some();
    marked.then(|| SessionRouteAtRest {
        sandbox_id: metadata
            .get(SANDBOX_ID_METADATA)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok()),
        state: metadata
            .get(SANDBOX_STATE_METADATA)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok()),
        unrestorable: mark == Some(SESSION_ROUTE_UNRESTORABLE),
    })
}

#[cfg(test)]
mod tests;
