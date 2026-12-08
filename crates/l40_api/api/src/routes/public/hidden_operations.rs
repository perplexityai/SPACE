//! Native operations the manifest marks
//! [`IncubatingHidden`](pplx_space_public_api::routes::NativeOperationStatus::IncubatingHidden)
//! answer as if they did not exist unless the caller's org is enabled for them;
//! [`visible`] decides which orgs those are.
//!
//! Two places enforce the same marker. A hidden operation that owns its mount
//! gets [`hide_unless_enabled`], wrapped around that mount's whole method
//! router outside owner scoping, so it answers as an unmounted route whatever
//! method or sandbox it names. Lifecycle actions share the
//! `/sandboxes/{sandbox_id}` mount with actions that stay visible, so
//! `sandboxes::parse_action_segment` answers a hidden one as it answers an
//! unknown action, after the same owner scoping. [`route_gates`] refuses to
//! build a router where neither covers a hidden operation.

use axum::{
    extract::{Request, State},
    middleware::Next,
    response::{IntoResponse, Response},
};
use pplx_space_public_api::{
    SandboxLifecycleAction,
    routes::{self as native, NativeOperation, NativeSurface},
};

use super::error::PublicApiError;
use crate::{
    middleware::auth::AuthOrg,
    routes::{AppState, hidden_operations::visible},
};

/// The route-level gate for each of `v1_router`'s `(path, method)` mounts, in
/// order: the mount's only operation, when it is hidden.
///
/// # Panics
///
/// When a hidden operation would be served to every org because neither check
/// covers it:
///
/// - it is a data-plane operation, which this router does not serve;
/// - it shares its mount with other operations and is not a lifecycle action
///   `parse_action_segment` checks (`:set_timeout`, for one, is answered
///   before that parser runs);
/// - its mount is gated but another method on the same path is mounted too,
///   whose 405 and `Allow` header would still name the hidden method.
pub(super) fn route_gates(mounts: &[&[NativeOperation]]) -> Vec<Option<NativeOperation>> {
    route_gates_marking(mounts, native::NATIVE_V1_OPERATIONS, |operation| {
        operation.status().is_hidden_by_default()
    })
}

/// [`route_gates`] with the hidden operations chosen by `hidden`, so tests can
/// mark operations the manifest does not.
fn route_gates_marking(
    mounts: &[&[NativeOperation]],
    manifest: &[NativeOperation],
    hidden: impl Fn(NativeOperation) -> bool,
) -> Vec<Option<NativeOperation>> {
    let unserved = manifest.iter().find(|operation| {
        hidden(**operation) && operation.surface() != NativeSurface::ControlPlane
    });
    assert!(
        unserved.is_none(),
        "hidden operation {unserved:?} is not served by this router, so nothing gates it"
    );
    let gates = mounts
        .iter()
        .map(|operations| match operations {
            [operation] if hidden(*operation) => Some(*operation),
            _ => {
                let uncovered = operations
                    .iter()
                    .find(|operation| hidden(**operation) && !checked_as_action(**operation));
                assert!(
                    uncovered.is_none(),
                    "hidden operation {uncovered:?} shares a mount no check covers: {operations:?}"
                );
                None
            }
        })
        .collect::<Vec<_>>();
    for gated in gates.iter().flatten() {
        let path = gated.relative_runtime_path();
        let methods = mounts
            .iter()
            .filter(|operations| {
                operations
                    .iter()
                    .any(|operation| operation.relative_runtime_path() == path)
            })
            .count();
        assert_eq!(
            methods, 1,
            "hidden operation {gated:?} shares its path with another method"
        );
    }
    gates
}

/// Whether `parse_action_segment` checks `operation`: it is the operation of
/// a lifecycle action that parser accepts, on the lifecycle-action mount.
fn checked_as_action(operation: NativeOperation) -> bool {
    operation.runtime_path() == native::START_SANDBOX.runtime_path()
        && operation.method() == native::START_SANDBOX.method()
        && operation
            .path()
            .rsplit_once(':')
            .and_then(|(_, action)| SandboxLifecycleAction::parse_known(action).ok())
            .is_some_and(|action| {
                action != SandboxLifecycleAction::Delete
                    && super::sandboxes::lifecycle_operation(action) == operation
            })
}

pub(super) async fn hide_unless_enabled(
    State((state, operation)): State<(AppState, NativeOperation)>,
    request: Request,
    next: Next,
) -> Response {
    let Some(AuthOrg(org)) = request.extensions().get::<AuthOrg>() else {
        return PublicApiError::internal().into_response();
    };
    if !visible(&state, org.id, operation) {
        return PublicApiError::not_found("route not found").into_response();
    }
    next.run(request).await
}

#[cfg(test)]
mod tests;
