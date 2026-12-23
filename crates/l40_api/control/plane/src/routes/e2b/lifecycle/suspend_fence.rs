use super::{
    AppState, E2bApiError, ResponseKind, ResponseOrigin, Sandbox, SandboxAccessScope,
    SandboxApiMetricIdentity, SandboxLifecycle, SandboxResponse, StatusCode, controller_error,
    fetch_scoped_sandbox, teardown_lifecycle_connect_error,
};
use std::time::Duration;

use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
type ConnectRows = (Sandbox, SandboxResponse, Option<SandboxLifecycleState>);

const SUSPEND_FENCE_BUDGET: Duration = Duration::from_secs(30);

#[cfg(all(test, feature = "kubernetes"))]
tokio::task_local! {
    pub(in crate::routes::e2b) static FENCE_ENTERED: std::sync::Arc<tokio::sync::Notify>;
}

fn suspend_pending() -> E2bApiError {
    E2bApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "Suspend is still finalizing; retry connect",
    )
    .with_classification(ResponseOrigin::Cluster, ResponseKind::RouteNotReady)
    .with_retry_after(std::time::Duration::from_secs(1))
}

/// Bound lookup, priority hints and scoped refresh together. Both the initial
/// wake and recovery after a missed keepalive pass through here.
pub(super) async fn fenced_connect(
    state: &AppState,
    scope: &SandboxAccessScope,
    sandbox: Sandbox,
    native: SandboxResponse,
    (identity, started): (SandboxApiMetricIdentity, std::time::Instant),
) -> Result<ConnectRows, E2bApiError> {
    if matches!(
        sandbox.lifecycle.parse(),
        Ok(SandboxLifecycle::Suspended | SandboxLifecycle::Restoring)
    ) {
        state
            .sandbox_controller
            .promote_committed_suspend(&state.pool, sandbox.id)
            .await;
        return Ok((sandbox, native, None));
    }
    let wait = wait_for_suspend(state, scope, &sandbox);
    match tokio::time::timeout(SUSPEND_FENCE_BUDGET, wait)
        .await
        .unwrap_or_else(|_| Err(suspend_pending()))
    {
        Ok(Some(fresh)) => Ok(fresh),
        Ok(None) => Ok((sandbox, native, None)),
        Err(error) => {
            use crate::metrics::sandbox::api::{
                ReconnectOutcome, ReconnectReason, ReconnectTerminalPhase,
            };
            crate::controllers::sandbox::record_reconnect_attempt(
                identity,
                &sandbox.lifecycle,
                ReconnectOutcome::Rejected,
                ReconnectTerminalPhase::Api,
                ReconnectReason::Unavailable,
                started,
            );
            Err(error)
        }
    }
}

async fn wait_for_suspend(
    state: &AppState,
    scope: &SandboxAccessScope,
    sandbox: &Sandbox,
) -> Result<Option<ConnectRows>, E2bApiError> {
    let generation = sandbox.active_execution_generation;
    let upload =
        pplx_space_snapshot_store::upload::reconnect_upload(&state.pool, sandbox.id, generation)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "failed to read pending suspend");
                suspend_pending()
            })?;
    let Some(upload) = upload else {
        return Ok(None);
    };
    #[cfg(all(test, feature = "kubernetes"))]
    let _ = FENCE_ENTERED.try_with(|signal| signal.notify_one());
    let mut delay = Duration::from_millis(100);
    let mut next_hint = tokio::time::Instant::now();
    let mut current = sandbox.clone();
    let mut in_place = None;
    loop {
        // A ready backup can finish a missing suspending pod, but doesn't
        // retire a started carrier. Only a successor or live proof releases it.
        let lifecycle = current.lifecycle.parse().map_err(|_| suspend_pending())?;
        match lifecycle {
            SandboxLifecycle::Suspended | SandboxLifecycle::Restoring => break,
            SandboxLifecycle::Paused if current.lifecycle != sandbox.lifecycle => break,
            SandboxLifecycle::Started if current.active_execution_generation > generation => break,
            SandboxLifecycle::Suspending | SandboxLifecycle::Started | SandboxLifecycle::Paused => {
            }
            _ => return Err(suspend_pending()),
        }
        if tokio::time::Instant::now() >= next_hint {
            use crate::controllers::substrate::SubstrateAdapter;
            let status = pplx_space_snapshot_store::attempt::state(&state.pool, upload.id)
                .await
                .map_err(|_| suspend_pending())?;
            if status.as_deref() == Some("ready") {
                if lifecycle == SandboxLifecycle::Suspending {
                    break;
                }
                // Only the substrate can confirm absence and retire the exact
                // pod under lock. A failed dial never releases the fence.
                if lifecycle == SandboxLifecycle::Started && current.active_pod_uid.is_some() {
                    let substrate = state.sandbox_controller.substrate();
                    let probe = substrate.reachable_runtime_client(current.id);
                    let _ = tokio::time::timeout(Duration::from_secs(1), probe).await;
                }
            } else if status.as_deref() != Some("creating") {
                return Err(suspend_pending());
            }
            if let Some(proof) = state
                .sandbox_controller
                .promote_suspend_upload(&state.pool, &current, upload)
                .await
            {
                let fresh = fetch_scoped_sandbox(state, scope, &sandbox.id.to_string()).await?;
                if fresh.active_node_id != current.active_node_id
                    || (current.lifecycle == "started" && fresh.lifecycle != "started")
                    || fresh.active_execution_generation != current.active_execution_generation
                    || fresh.active_pod_uid != current.active_pod_uid
                    || fresh.active_activation_attempt_id != current.active_activation_attempt_id
                    || !matches!(
                        fresh.lifecycle.parse(),
                        Ok(SandboxLifecycle::Started | SandboxLifecycle::Paused)
                    )
                {
                    return Err(suspend_pending());
                }
                // Never take a recovery claim for a proven resident pod.
                if fresh.active_pod_uid.is_some() && fresh.lifecycle == "started" {
                    in_place = Some(proof);
                }
                current = fresh;
                break;
            }
            next_hint = tokio::time::Instant::now() + Duration::from_secs(3);
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(1));
        current = fetch_scoped_sandbox(state, scope, &sandbox.id.to_string()).await?;
        if let Some(error) = teardown_lifecycle_connect_error(&current) {
            return Err(error);
        }
    }
    let native = state
        .sandbox_controller
        .tracked_response(&state.pool, current.clone())
        .await
        .map_err(controller_error)?;
    Ok(Some((current, native, in_place)))
}
