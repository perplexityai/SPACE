use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};
use pplx_space_sandbox_model::SandboxLifecycle;

use super::suspend_fence::fenced_connect;
use super::{
    AppState, AuthOrg, ConnectSandboxRequestE2b, ConnectTouchRecovery, E2bApiError,
    ECW_DEFAULT_TEMPLATE_ID, Extension, HeaderMap, Json, LiveKeepaliveTouchOutcome, MatchedEcwHost,
    Path, Sandbox, SandboxApiMetricIdentity, SandboxResponse, SandboxResponseE2b, State,
    build_sandbox_response, client_slot_result, connect_touch_recovery, controller_error,
    deliver_keepalive_touch, ecw_access_scope, federated_grant_required, federated_owner_ref,
    fetch_scoped_sandbox, optional_request_federated_service_grant, persist_request_grant,
    record_e2b_connect_activation, request_activation_client, request_client_id,
    should_touch_on_connect, should_wake_on_connect, teardown_lifecycle_connect_error,
    terminal_sandbox_error, touch_observed_at_now, translate_sandbox_state,
};

const CONNECT_UNREACHABLE_TOUCH_RETRY_ATTEMPTS: usize = 2;
const CONNECT_UNREACHABLE_TOUCH_RETRY_DELAY: std::time::Duration =
    std::time::Duration::from_millis(50);
const CONNECT_V2_DEFAULT_TIMEOUT_SECS: u32 = 300;

pub(in crate::routes::e2b) async fn connect_sandbox_v2(
    state: State<AppState>,
    host: MatchedEcwHost,
    org: Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    sandbox_id: Path<String>,
    headers: HeaderMap,
    body: Option<crate::e2b::E2bJson<ConnectSandboxRequestE2b>>,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    // V2 supplies a five-minute minimum; legacy omission remains an activity-only touch.
    let mut request = body
        .map(|crate::e2b::E2bJson(request)| request)
        .unwrap_or_default();
    let timeout = request.timeout.unwrap_or(CONNECT_V2_DEFAULT_TIMEOUT_SECS);
    if timeout == 0 {
        return Err(E2bApiError::bad_request("Timeout must be greater than 0"));
    }
    request.timeout = Some(timeout);
    connect_sandbox(
        state,
        host,
        org,
        federated,
        sandbox_id,
        headers,
        Some(crate::e2b::E2bJson(request)),
    )
    .await
}

pub(in crate::routes::e2b) async fn connect_sandbox(
    state: State<AppState>,
    host: MatchedEcwHost,
    org: Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    sandbox_id: Path<String>,
    headers: HeaderMap,
    body: Option<crate::e2b::E2bJson<ConnectSandboxRequestE2b>>,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    tracing::Span::current().record(
        "client_class",
        state
            .client_classification
            .classify(request_client_id(&headers).as_deref())
            .as_str(),
    );
    validate_connect_request(body.as_ref().map(|crate::e2b::E2bJson(request)| *request))?;
    let observed_at = touch_observed_at_now()?;
    let wake_trace = crate::wake_trace::WakeTrace::new();
    crate::wake_trace::scope(
        Some(wake_trace),
        // Keep the large reconnect state machine out of the task-local wrapper's
        // stack frame (including on small integration-test thread stacks).
        Box::pin(connect_sandbox_inner(
            state,
            host,
            org,
            federated,
            sandbox_id,
            headers,
            body,
            observed_at,
        )),
    )
    .await
}

pub(in crate::routes::e2b) fn validate_connect_request(
    request: Option<ConnectSandboxRequestE2b>,
) -> Result<(), E2bApiError> {
    if matches!(request, Some(request) if request.memory == Some(false)) {
        return Err(E2bApiError::bad_request(
            "unsupported sandbox connect parameter: memory=false",
        ));
    }
    Ok(())
}

// Mirrors the route extractors, retaining one acceptance timestamp across wake.
#[allow(
    clippy::too_many_arguments,
    reason = "mirrors the route extractors and keeps one acceptance timestamp across wake"
)]
pub(in crate::routes::e2b) async fn connect_sandbox_inner(
    State(state): State<AppState>,
    MatchedEcwHost(ecw_host_pair): MatchedEcwHost,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Path(sandbox_id): Path<String>,
    headers: HeaderMap,
    body: Option<crate::e2b::E2bJson<ConnectSandboxRequestE2b>>,
    observed_at: prost_types::Timestamp,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    let wake_trace = crate::wake_trace::current().unwrap_or_else(crate::wake_trace::WakeTrace::new);
    let reconnect_started_at = std::time::Instant::now();
    let client_id = request_client_id(&headers);
    // Reserve a per-client concurrency slot before touching the control plane.
    // Held for the whole handler; released on return.
    let client_slot = state
        .client_concurrency
        .try_acquire(
            crate::metrics::sandbox::api::client_limit::Operation::Reconnect,
            client_id.as_deref(),
        )
        .await;
    // Stamp the coarse client class and the limiter's bounded client id onto
    // the metric identity once. They flow through every reconnect emission
    // this handler drives — the route-level rejections below and the
    // controller wake path — so the retry-storm alert can split interactive
    // from cron traffic and name the allowlisted caller behind a storm.
    let reconnect_identity = SandboxApiMetricIdentity::ecw("connect")
        .with_client_class(state.client_classification.classify(client_id.as_deref()))
        .with_client_id(client_slot.client_id());
    let _client_slot = match client_slot_result(client_slot) {
        Ok(slot) => slot,
        Err(err) => {
            // In enforce mode the per-client limiter rejects here, before any
            // control-plane work — and that is exactly the retry-storm traffic.
            // Record it on the authoritative reconnect series (carrying the
            // client class) so the retry-storm alert isn't blind to the rejected
            // fraction once enforcement is on. The lifecycle isn't known yet
            // (the sandbox hasn't been fetched), so it tags as `unknown`.
            crate::controllers::sandbox::record_reconnect_attempt(
                reconnect_identity,
                "",
                crate::metrics::sandbox::api::ReconnectOutcome::Rejected,
                crate::metrics::sandbox::api::ReconnectTerminalPhase::Api,
                crate::metrics::sandbox::api::ReconnectReason::RateLimited,
                reconnect_started_at,
            );
            return Err(err);
        }
    };
    let federated_owner = federated_owner_ref(&federated);
    // Reconnects renew the persisted federated grant when the request
    // carries one, so long-lived sessions that reconnect without ever calling
    // refresh keep a fresh grant. Parsed before the fetch (matching refresh):
    // an invalid grant is unauthorized regardless of the sandbox.
    let federated_service_grant = optional_request_federated_service_grant(
        &headers,
        federated_owner,
        federated_grant_required(),
    )?;
    let scope = ecw_access_scope(&org, &federated);
    let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
    // Informational only: log the connecting client so it shows in Datadog.
    // Never gates control-plane behavior. Metadata persistence is intentionally
    // deferred for now.
    if let Some(client_id) = client_id.as_deref() {
        tracing::info!(
            sandbox_id = %sandbox.id,
            client_id = %client_id,
            "ecw sandbox connect client id",
        );
    }
    let native = match state
        .sandbox_controller
        .tracked_response(&state.pool, sandbox.clone())
        .await
    {
        Ok(native) => native,
        Err(err) => return Err(controller_error(err)),
    };
    if translate_sandbox_state(&native).is_none() {
        crate::controllers::sandbox::record_reconnect_attempt(
            reconnect_identity,
            &sandbox.lifecycle,
            crate::metrics::sandbox::api::ReconnectOutcome::Rejected,
            crate::metrics::sandbox::api::ReconnectTerminalPhase::Api,
            crate::metrics::sandbox::api::ReconnectReason::TerminalLifecycle,
            reconnect_started_at,
        );
        return Err(terminal_sandbox_error(&native));
    }
    if let Some(err) = teardown_lifecycle_connect_error(&sandbox) {
        return Err(err);
    }
    let context = (reconnect_identity, reconnect_started_at);
    let fence = |row, view| fenced_connect(&state, &scope, row, view, context);
    let (sandbox, native, in_place) =
        if matches!(sandbox.lifecycle.parse(), Ok(SandboxLifecycle::Suspending))
            || should_wake_on_connect(&sandbox, &native)
        {
            fence(sandbox, native).await?
        } else {
            (sandbox, native, None)
        };
    // Renewed only once the lifecycle checks pass, so a renewal error cannot
    // preempt their answer and a refused sandbox gets no newer grant.
    // Warn-and-continue, unlike refresh: renewal on connect is opportunistic
    // (the headers are optional here during the ramp) and a transient store
    // failure must not kill a reconnect that would otherwise succeed. Refresh
    // remains the enforced renewal path and still propagates.
    if let Err(error) = persist_request_grant(
        &state,
        &sandbox,
        federated_owner,
        federated_service_grant.as_ref(),
    )
    .await
    {
        tracing::warn!(
            sandbox_id = %sandbox.id,
            %error,
            "failed to renew the federated service grant on connect; refresh remains the enforced path"
        );
    }

    let mut touched_by_wake = false;
    let mut wake_attempted = false;
    if in_place.is_some() || should_wake_on_connect(&sandbox, &native) {
        wake_attempted = true;
        wake_trace.wake_required();
        if let Err(err) =
            record_e2b_connect_activation(&state.pool, sandbox.id, &sandbox.lifecycle).await
        {
            wake_trace.failed();
            return Err(err);
        }
        match state
            .sandbox_controller
            .connect_wake(
                &state.pool,
                &sandbox,
                reconnect_identity,
                in_place,
                request_activation_client(client_id.as_deref()),
                reconnect_started_at,
            )
            .await
        {
            Ok(_) => {
                wake_trace.wake_completed();
                touched_by_wake = true;
            }
            Err(err) => {
                wake_trace.failed();
                return Err(controller_error(err));
            }
        }
    }

    let current_policy = native
        .auto_lifecycle
        .as_ref()
        .unwrap_or(&sandbox.auto_lifecycle);
    let requested_timeout_secs = body.and_then(|crate::e2b::E2bJson(request)| request.timeout);
    let connect_should_touch =
        should_touch_on_connect(current_policy, requested_timeout_secs, &native);
    let mut refreshed_response = None;
    if connect_should_touch && !touched_by_wake {
        let mut retries_remaining = CONNECT_UNREACHABLE_TOUCH_RETRY_ATTEMPTS;
        // The rows a retry re-read, which the next touch and the response use.
        let mut retried: Option<(Sandbox, SandboxResponse)> = None;
        loop {
            let (touch_sandbox, touch_native) = retried
                .as_ref()
                .map_or((&sandbox, &native), |(sandbox, native)| (sandbox, native));
            let touch_outcome = deliver_keepalive_touch(
                &state,
                touch_sandbox,
                touch_native,
                observed_at,
                "connect",
            )
            .await?;
            if touch_outcome == LiveKeepaliveTouchOutcome::Delivered {
                refreshed_response = retried;
                break;
            }
            let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
            if let Some(err) = teardown_lifecycle_connect_error(&sandbox) {
                return Err(err);
            }
            let native = match state
                .sandbox_controller
                .tracked_response(&state.pool, sandbox.clone())
                .await
            {
                Ok(native) => native,
                Err(err) => return Err(controller_error(err)),
            };
            match connect_touch_recovery(touch_outcome, &sandbox, &native, retries_remaining) {
                ConnectTouchRecovery::Wake => {
                    let (sandbox, _, in_place) = fence(sandbox, native).await?;
                    wake_attempted = true;
                    wake_trace.wake_required();
                    if let Err(err) =
                        record_e2b_connect_activation(&state.pool, sandbox.id, &sandbox.lifecycle)
                            .await
                    {
                        wake_trace.failed();
                        return Err(err);
                    }
                    state
                        .sandbox_controller
                        .connect_wake(
                            &state.pool,
                            &sandbox,
                            reconnect_identity,
                            in_place,
                            request_activation_client(client_id.as_deref()),
                            reconnect_started_at,
                        )
                        .await
                        .map_err(|err| {
                            wake_trace.failed();
                            controller_error(err)
                        })?;
                    wake_trace.wake_completed();
                    break;
                }
                ConnectTouchRecovery::Timeout => {
                    crate::controllers::sandbox::record_reconnect_attempt(
                        reconnect_identity,
                        &sandbox.lifecycle,
                        crate::metrics::sandbox::api::ReconnectOutcome::Rejected,
                        crate::metrics::sandbox::api::ReconnectTerminalPhase::Api,
                        crate::metrics::sandbox::api::ReconnectReason::Unavailable,
                        reconnect_started_at,
                    );
                    return Err(E2bApiError::sandbox_timeout().with_classification(
                        ResponseOrigin::Cluster,
                        ResponseKind::RouteNotReady,
                    ));
                }
                ConnectTouchRecovery::Continue => {
                    refreshed_response = Some((sandbox, native));
                    break;
                }
                ConnectTouchRecovery::Retry => {
                    retried = Some((sandbox, native));
                    retries_remaining -= 1;
                    tokio::time::sleep(CONNECT_UNREACHABLE_TOUCH_RETRY_DELAY).await;
                }
            }
        }
    }

    let (sandbox, native) = match refreshed_response {
        Some(refreshed) => refreshed,
        // Only a wake changes the rows last read; a delivered keepalive touch
        // updates the runtime alone. Reconnects to running sandboxes are the
        // common case, so skip reading the same rows again.
        None if !wake_attempted => (sandbox, native),
        None => {
            let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
            let native = match state
                .sandbox_controller
                .tracked_response(&state.pool, sandbox.clone())
                .await
            {
                Ok(native) => native,
                Err(err) => return Err(controller_error(err)),
            };
            (sandbox, native)
        }
    };
    if let Some(timeout) = requested_timeout_secs {
        let until = prost_types::Timestamp {
            seconds: observed_at.seconds.saturating_add(i64::from(timeout)),
            nanos: observed_at.nanos,
        };
        state
            .sandbox_controller
            .update_access_idle_deadline(
                &sandbox,
                observed_at,
                tokio::time::Instant::from_std(reconnect_started_at)
                    + crate::controllers::substrate::NODE_RPC_TIMEOUT,
                pplx_space_sbx_mgr_client::proto::access_idle_update::Operation::ExtendUntil(until),
            )
            .await
            .map_err(controller_error)?;
    }
    let template_id = native
        .template
        .clone()
        .or_else(|| sandbox.template_id.clone())
        .unwrap_or_else(|| ECW_DEFAULT_TEMPLATE_ID.to_string());

    if !wake_attempted {
        crate::controllers::sandbox::record_reconnect_attempt(
            reconnect_identity,
            &sandbox.lifecycle,
            crate::metrics::sandbox::api::ReconnectOutcome::Connected,
            crate::metrics::sandbox::api::ReconnectTerminalPhase::NoWake,
            crate::metrics::sandbox::api::ReconnectReason::NoWakeNeeded,
            reconnect_started_at,
        );
    }

    wake_trace.completed(sandbox.active_node_name.as_deref(), wake_attempted);
    Ok(Json(build_sandbox_response(
        &state.ecw_credential_keyring,
        &native,
        template_id,
        Some(ecw_host_pair.host),
        sandbox.ecw_credential_epoch,
    )))
}
