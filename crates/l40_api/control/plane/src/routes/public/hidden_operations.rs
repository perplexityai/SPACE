//! Native operations the manifest marks
//! [`IncubatingHidden`](pplx_space_public_api::routes::NativeOperationStatus::IncubatingHidden)
//! answer as if they did not exist unless the caller's org is enabled for them;
//! [`visible`] decides which orgs those are.
//!
//! Two places enforce the same marker. A hidden operation that owns its mount
//! goes through [`gated_methods`] outside owner scoping. Only enabled methods
//! participate in dispatch, so a path with none answers as an unmounted route
//! whatever method or sandbox it names. Lifecycle actions share the
//! `/sandboxes/{sandbox_id}` mount with actions that stay visible, so
//! `sandboxes::parse_action_segment` answers a hidden one as it answers an
//! unknown action, after the same owner scoping. [`route_gates`] refuses to
//! build a router where neither covers a hidden operation.

use axum::{
    extract::{Request, State},
    response::IntoResponse,
    routing::{MethodRouter, any},
};
use pplx_space_public_api::{
    SandboxLifecycleAction,
    routes::{self as native, NativeOperation, NativeSurface},
};

use super::error::PublicApiError;
use crate::{
    middleware::auth::AuthOrg,
    routes::{
        AppState,
        hidden_operations::{is_volume_operation, visible},
    },
};

/// The route-level gate for each of `v1_router`'s `(path, method)` mounts, in
/// order: the mount's only operation, when it is hidden or a volume operation.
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
/// - its mount is gated but another method on the same path bypasses the
///   gate, so the two would compete for the path's fallback.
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
    // A volume operation asks its flag whatever its status, so it is gated too.
    let hidden = |operation| hidden(operation) || is_volume_operation(operation);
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
        assert!(
            mounts.iter().zip(&gates).all(|(operations, gate)| {
                gate.is_some()
                    || operations
                        .iter()
                        .all(|op| op.relative_runtime_path() != path)
            }),
            "hidden operation {gated:?} shares its path with an ungated method"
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

/// Axum adds `Allow` after method middleware runs. Dispatch inside `any` so
/// even the 405 fallback sees only methods enabled for this effective org.
pub(super) fn gated_methods(
    methods: Vec<(NativeOperation, MethodRouter)>,
) -> MethodRouter<AppState> {
    use tower::ServiceExt;

    any(
        move |State(state): State<AppState>, request: Request| async move {
            let Some(AuthOrg(org)) = request.extensions().get::<AuthOrg>() else {
                return PublicApiError::internal().into_response();
            };
            let Some(router) = methods
                .into_iter()
                .filter(|(op, _)| visible(&state, org.id, *op))
                .map(|(_, router)| router)
                .reduce(MethodRouter::merge)
            else {
                return PublicApiError::not_found("route not found").into_response();
            };
            let Ok(response) = router.oneshot(request).await;
            response
        },
    )
}

#[cfg(test)]
mod tests;
