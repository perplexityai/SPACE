use super::{
    AppState, E2bApiError, ResponseKind, ResponseOrigin, Sandbox, SandboxAccessScope,
    SandboxApiMetricIdentity, SandboxLifecycle, SandboxResponse, StatusCode, controller_error,
    fetch_scoped_sandbox, teardown_lifecycle_connect_error,
};
use std::time::Duration;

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
    identity: SandboxApiMetricIdentity,
    started: std::time::Instant,
) -> Result<(Sandbox, SandboxResponse), E2bApiError> {
    if matches!(
        sandbox.lifecycle.parse(),
        Ok(SandboxLifecycle::Suspended | SandboxLifecycle::Restoring)
    ) {
        state
            .sandbox_controller
            .promote_committed_suspend(&state.pool, sandbox.id)
            .await;
        return Ok((sandbox, native));
    }
    let wait = wait_for_suspend(state, scope, &sandbox);
    match tokio::time::timeout(SUSPEND_FENCE_BUDGET, wait)
        .await
        .unwrap_or_else(|_| Err(suspend_pending()))
    {
        Ok(Some(fresh)) => Ok(fresh),
        Ok(None) => Ok((sandbox, native)),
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
) -> Result<Option<(Sandbox, SandboxResponse)>, E2bApiError> {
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
    loop {
        if tokio::time::Instant::now() >= next_hint {
            if state
                .sandbox_controller
                .promote_suspend_upload(&state.pool, sandbox, upload)
                .await
            {
                // A rolled-back resident VM uses ordinary wake, not a
                // restore from the still-creating capture.
                return refresh_resident(state, scope, sandbox).await.map(Some);
            }
            // IDs can be persisted after the first hint, including the
            // metadata transfer that follows a streamed rootfs.
            next_hint = tokio::time::Instant::now() + Duration::from_secs(3);
        }
        let pending = pplx_space_snapshot_store::upload::suspend_still_pending(
            &state.pool,
            sandbox.id,
            upload.id,
            generation,
        )
        .await
        .map_err(|error| {
            tracing::warn!(%error, "failed to verify suspend finalization");
            suspend_pending()
        })?;
        if !pending {
            break;
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(1));
    }
    // The transfer alone isn't a commit. Never give the old carrier to
    // started recovery while it still belongs to the finalizer.
    let fresh = fetch_scoped_sandbox(state, scope, &sandbox.id.to_string()).await?;
    if let Some(error) = teardown_lifecycle_connect_error(&fresh) {
        return Err(error);
    }
    let native = state
        .sandbox_controller
        .tracked_response(&state.pool, fresh.clone())
        .await
        .map_err(controller_error)?;
    match fresh.lifecycle.parse() {
        Ok(SandboxLifecycle::Suspended | SandboxLifecycle::Restoring) => {}
        Ok(SandboxLifecycle::Paused) if fresh.lifecycle != sandbox.lifecycle => {}
        Ok(SandboxLifecycle::Suspending) => {
            // Ready can commit separately from retirement. The substrate
            // can finish a missing pod under its normal capture and
            // execution locks, just as if connect had arrived after Ready.
            let status = pplx_space_snapshot_store::attempt::state(&state.pool, upload.id)
                .await
                .map_err(|error| {
                    tracing::warn!(%error, "failed to check suspend attempt");
                    suspend_pending()
                })?;
            if !matches!(
                status.as_deref().and_then(|s| s.parse().ok()),
                Some(pplx_space_snapshot_model::SnapshotState::Ready)
            ) {
                return Err(suspend_pending());
            }
        }
        Ok(SandboxLifecycle::Started)
            if fresh
                .active_execution_generation
                .zip(generation)
                .is_some_and(|(now, before)| now > before)
                || (generation.is_none() && !super::should_wake_on_connect(&fresh, &native)) => {}
        Ok(SandboxLifecycle::Started | SandboxLifecycle::Paused)
            if state
                .sandbox_controller
                .promote_suspend_upload(&state.pool, &fresh, upload)
                .await =>
        {
            return refresh_resident(state, scope, &fresh).await.map(Some);
        }
        _ => return Err(suspend_pending()),
    }
    Ok(Some((fresh, native)))
}

async fn refresh_resident(
    state: &AppState,
    scope: &SandboxAccessScope,
    original: &Sandbox,
) -> Result<(Sandbox, SandboxResponse), E2bApiError> {
    let fresh = fetch_scoped_sandbox(state, scope, &original.id.to_string()).await?;
    if let Some(error) = teardown_lifecycle_connect_error(&fresh) {
        return Err(error);
    }
    if fresh.active_node_id != original.active_node_id
        || fresh.active_execution_generation != original.active_execution_generation
        || fresh.active_pod_uid != original.active_pod_uid
        || fresh.active_activation_attempt_id != original.active_activation_attempt_id
        || !matches!(
            fresh.lifecycle.parse(),
            Ok(SandboxLifecycle::Started | SandboxLifecycle::Paused)
        )
    {
        return Err(suspend_pending());
    }
    let native = state
        .sandbox_controller
        .tracked_response(&state.pool, fresh.clone())
        .await
        .map_err(controller_error)?;
    Ok((fresh, native))
}
