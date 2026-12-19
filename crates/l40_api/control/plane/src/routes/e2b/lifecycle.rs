use crate::controllers::substrate::ActivationClient;
use pplx_space_accounts::ClientId;
use pplx_space_accounts::OrgId;

use super::*;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_public_api::{
    OperationState, PublicErrorCode, PublicSandboxId,
    SandboxLifecycleAction as PublicSandboxLifecycleAction,
};
use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};
use pplx_space_sandbox_model::SandboxLifecycle;
use tracing::Instrument as _;

use crate::controllers::sandbox::lifecycle::user_admission::{
    UserLifecycleRequest, admit_user_lifecycle,
};
use crate::public_operations::{
    CreatePublicOperationResult, PublicOperationStore, PublicOperationStoreError,
};
use crate::public_sandbox_operations::SandboxLifecycleOperationPayload;

mod connect;
mod connect_routing;
mod suspend_fence;

pub(super) use connect::{connect_sandbox, connect_sandbox_v2};
#[cfg(test)]
pub(super) use connect::{connect_sandbox_inner, validate_connect_request};
pub(super) use connect_routing::{
    ConnectTouchRecovery, LiveKeepaliveTouchOutcome, classify_touch, connect_touch_recovery,
    should_touch_on_connect, should_wake_on_connect, teardown_lifecycle_connect_error,
};
#[cfg(test)]
pub(super) use connect_routing::{
    can_retry_unreachable_connect_touch, should_ensure_usable_pod_on_connect,
};
#[cfg(all(test, feature = "kubernetes"))]
pub(super) use suspend_fence::FENCE_ENTERED;

const DELETE_OPERATION_WAIT: std::time::Duration = std::time::Duration::from_secs(10);
const DELETE_OPERATION_POLL: std::time::Duration = std::time::Duration::from_millis(100);
const DELETE_NOT_ACCEPTED_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

/// Client identifier used for concurrency admission, reconnect classification,
/// and request diagnostics. HTTP header names are case-insensitive.
const CLIENT_ID_HEADER: &str = "x-client-id";

/// Extract the trimmed `X-Client-ID` value, if the header is present and
/// non-empty. An absent, non-UTF-8, or blank header yields `None`. Used both to
/// log the connecting client and to key the per-client concurrency limiter.
pub(super) fn request_client_id(headers: &HeaderMap) -> Option<String> {
    let value = headers
        .get(CLIENT_ID_HEADER)
        .and_then(|value| value.to_str().ok())?
        .trim();
    (!value.is_empty()).then(|| value.to_string())
}

/// The ECW activation client for a request: its `X-Client-ID`, read into a
/// [`ClientId`] once, at the request boundary (`unknown` when it's missing,
/// invalid or reserved).
pub(super) fn request_activation_client(client_id: Option<&str>) -> ActivationClient {
    ActivationClient::Client(ClientId::from_header(client_id))
}

/// Reserve a per-client concurrency slot for a control-plane-touching
/// operation, mapping an enforced rejection to the ECW 429. The returned guard
/// is the *outer* gate: hold it for the whole handler so a rejection here never
/// consults the downstream cluster-activation limiter, and a downstream
/// rejection releases the slot when the guard drops on return (see
/// `crate::client_concurrency`).
pub(super) async fn acquire_client_slot(
    state: &AppState,
    operation: crate::metrics::sandbox::api::client_limit::Operation,
    client_id: Option<&str>,
    minimum_hold: Option<std::time::Duration>,
) -> Result<crate::client_concurrency::ClientConcurrencyGuard, E2bApiError> {
    let decision = match minimum_hold {
        Some(minimum_hold) => {
            state
                .client_concurrency
                .try_acquire_for(operation, client_id, minimum_hold)
                .await
        }
        None => {
            state
                .client_concurrency
                .try_acquire(operation, client_id)
                .await
        }
    };
    client_slot_result(decision)
}

/// Map a limiter decision to the slot guard or the ECW 429. Split from
/// [`acquire_client_slot`] for the connect handler, which reads the decision's
/// bounded client id before mapping it.
pub(super) fn client_slot_result(
    decision: crate::client_concurrency::ClientConcurrencyDecision,
) -> Result<crate::client_concurrency::ClientConcurrencyGuard, E2bApiError> {
    use crate::client_concurrency::ClientConcurrencyDecision;
    match decision {
        ClientConcurrencyDecision::Admitted(guard) => Ok(guard),
        ClientConcurrencyDecision::Rejected { retry_after, .. } => {
            Err(E2bApiError::too_many_client_operations().with_retry_after(retry_after))
        }
    }
}

pub(super) fn e2b_native_pause_action() -> SandboxAction {
    SandboxAction::Suspend
}

pub(super) fn e2b_native_resume_action() -> SandboxAction {
    SandboxAction::Restore
}

pub(super) fn e2b_policy_for_resume_update(
    current_policy: &AutoLifecyclePolicy,
    timeout_secs: Option<u32>,
    auto_pause: Option<bool>,
) -> Option<AutoLifecyclePolicy> {
    if timeout_secs.is_none() && auto_pause.is_none() {
        return None;
    }
    let current_config = e2b_lifecycle_config_from_policy(current_policy);
    let updated_policy = crate::e2b::E2bLifecycleConfig {
        timeout_secs: timeout_secs
            .or(current_config.map(|config| config.timeout_secs))
            .unwrap_or(ECW_RESPONSE_DEFAULT_TIMEOUT_SECS),
        auto_pause: auto_pause
            .or(current_config.map(|config| config.auto_pause))
            .unwrap_or(false),
        auto_resume: current_config
            .map(|config| config.auto_resume)
            .unwrap_or(false),
        delete_after_secs: current_config.and_then(|config| config.delete_after_secs),
    }
    .policy();
    (updated_policy != *current_policy).then_some(updated_policy)
}

pub(super) fn e2b_policy_for_refresh(
    current_policy: &AutoLifecyclePolicy,
) -> Option<AutoLifecyclePolicy> {
    e2b_lifecycle_config_from_policy(current_policy).map(|config| config.policy())
}

fn touch_observed_at_now() -> Result<prost_types::Timestamp, E2bApiError> {
    let duration = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|error| {
            E2bApiError::internal(format!("failed to compute touch timestamp: {error}"))
        })?;
    Ok(prost_types::Timestamp {
        seconds: duration.as_secs() as i64,
        nanos: duration.subsec_nanos() as i32,
    })
}

async fn touch_running_e2b_sandbox(
    state: &AppState,
    sandbox: &Sandbox,
    native: &SandboxResponse,
    observed_at: prost_types::Timestamp,
) -> Result<Option<AutoLifecycleTouchOutcome>, E2bApiError> {
    if translate_sandbox_state(native) != Some(SandboxStateE2b::Running) {
        return Ok(None);
    }
    let outcome = state
        .sandbox_controller
        .touch_auto_lifecycle_access_if_started(sandbox, observed_at)
        .await
        .map_err(controller_error)?;
    Ok(Some(outcome))
}

pub(super) fn federated_owner_ref(
    federated: &Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
) -> Option<&crate::federated_identity::FederatedOwner> {
    federated
        .as_ref()
        .map(|Extension(crate::middleware::auth::AuthFederatedOwner(owner))| owner)
}

/// Grants bind to a federated owner row; a legacy local sandbox reached through
/// the bridge has none, so nothing is persisted for it.
pub(super) fn grant_to_persist<'a>(
    sandbox_owner_source: pplx_space_accounts::SandboxOwnerSource,
    federated_owner: Option<&'a crate::federated_identity::FederatedOwner>,
    grant: Option<&'a crate::federated_identity::FederatedServiceGrant>,
) -> Option<(
    &'a crate::federated_identity::FederatedOwner,
    &'a crate::federated_identity::FederatedServiceGrant,
)> {
    match sandbox_owner_source {
        pplx_space_accounts::SandboxOwnerSource::FederatedIdentity => federated_owner.zip(grant),
        pplx_space_accounts::SandboxOwnerSource::Local => None,
    }
}

pub(super) fn request_federated_service_grant(
    headers: &HeaderMap,
    federated_owner: Option<&crate::federated_identity::FederatedOwner>,
) -> Result<Option<crate::federated_identity::FederatedServiceGrant>, E2bApiError> {
    if federated_owner.is_none() {
        return Ok(None);
    }

    crate::federated_identity::federated_service_grant_from_headers(headers)
        .map(Some)
        .map_err(|err| {
            tracing::warn!(
                error = %err,
                "rejected federated ECW request with invalid federated service grant"
            );
            E2bApiError::unauthorized()
        })
}

/// Connect-side variant of [`request_federated_service_grant`], the
/// ramp-phase contract from the federated-identity RFC: a fully absent grant
/// pair is a no-op (`Ok(None)`) while the ECW grant leg ramps — connect has
/// never required these headers, and renewal here is opportunistic. A partial
/// or malformed grant is rejected exactly like refresh, unconditionally: an
/// invalid grant is a bug or an attack, and silently proceeding would hide
/// it. The RFC's end-state strict contract (absent pair on a federated
/// connect = 401) is not enforced yet.
pub(super) fn optional_request_federated_service_grant(
    headers: &HeaderMap,
    federated_owner: Option<&crate::federated_identity::FederatedOwner>,
    grant_required: bool,
) -> Result<Option<crate::federated_identity::FederatedServiceGrant>, E2bApiError> {
    let grant_headers_present = headers
        .contains_key(crate::federated_identity::FEDERATED_SERVICE_GRANT_HEADER)
        || headers
            .contains_key(crate::federated_identity::FEDERATED_SERVICE_GRANT_EXPIRES_AT_HEADER)
        || headers
            .contains_key(crate::federated_identity::FEDERATED_SERVICE_GRANT_ISSUED_AT_HEADER);
    if !grant_headers_present && !grant_required {
        return Ok(None);
    }
    request_federated_service_grant(headers, federated_owner)
}

/// End-state switch for the federated grant contract on connect: absent grant
/// headers on a federated reconnect become 401 (matching refresh) once ECW
/// sends real grants on every reconnect. Default off during the ramp.
pub(super) fn federated_grant_required() -> bool {
    false
}

/// The owner-gated grant persistence shared by refresh and connect, so the
/// two paths cannot drift. Error policy stays at the call sites: refresh
/// propagates (it is the enforced renewal path), connect warns and continues
/// (its renewal is opportunistic). A stale renewal is skipped inside the
/// store and reported as success to both. Both call it only after their
/// terminal check passes.
pub(super) async fn persist_request_grant(
    state: &AppState,
    sandbox: &crate::models::Sandbox,
    federated_owner: Option<&crate::federated_identity::FederatedOwner>,
    federated_service_grant: Option<&crate::federated_identity::FederatedServiceGrant>,
) -> Result<(), crate::controllers::ControllerError> {
    if let Some((owner, grant)) = grant_to_persist(
        sandbox.owner_source,
        federated_owner,
        federated_service_grant,
    ) {
        state
            .sandbox_controller
            .upsert_federated_service_grant(&state.pool, sandbox.id, owner, grant)
            .await?;
    }
    Ok(())
}

/// Deliver a best-effort keepalive activity touch without failing the caller when it is unavailable.
///
/// Runtime unreachability is a transient/racy condition, not a client error. This helper only
/// classifies the touch result. Callers that need immediate reconnect recovery decide whether to
/// wake from freshly-refetched state or retry the narrowed unreachable case.
async fn deliver_keepalive_touch(
    state: &AppState,
    sandbox: &Sandbox,
    native: &SandboxResponse,
    observed_at: prost_types::Timestamp,
    operation: &'static str,
) -> Result<LiveKeepaliveTouchOutcome, E2bApiError> {
    let touch = touch_running_e2b_sandbox(state, sandbox, native, observed_at).await?;
    let outcome = classify_touch(touch);
    if outcome != LiveKeepaliveTouchOutcome::Delivered {
        tracing::debug!(
            sandbox_id = %sandbox.id,
            operation,
            outcome = ?outcome,
            "live auto-lifecycle keepalive touch did not re-arm immediately"
        );
    }
    Ok(outcome)
}

pub(super) async fn create_sandbox(
    State(state): State<AppState>,
    MatchedEcwHost(ecw_host_pair): MatchedEcwHost,
    Extension(crate::middleware::auth::AuthEcwActor(actor)): Extension<
        crate::middleware::auth::AuthEcwActor,
    >,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Extension(tenant): Extension<pplx_space_tenant::Tenant>,
    headers: HeaderMap,
    crate::e2b::E2bJson(req): crate::e2b::E2bJson<CreateSandboxRequestE2b>,
) -> Result<impl IntoResponse, E2bApiError> {
    let actor = actor.ok_or_else(E2bApiError::unauthorized)?;
    // Reserve a per-client concurrency slot before doing any control-plane
    // work. The create task holds it until the create ends.
    let client_id = request_client_id(&headers);
    let client_slot = acquire_client_slot(
        &state,
        crate::metrics::sandbox::api::client_limit::Operation::Create,
        client_id.as_deref(),
        None,
    )
    .await?;
    let federated_owner = federated_owner_ref(&federated);
    let egress_profiles = state
        .sandbox_controller
        .select_egress_profiles(&headers, federated_owner.is_some())
        .map_err(|error| E2bApiError::bad_request(error.to_string()))?;
    let federated_service_grant = request_federated_service_grant(&headers, federated_owner)?;
    let CreateSandboxTranslation {
        native: request,
        template_id,
    } = translate_create_request(req, state.sandbox_resource_limits)?;
    let template_name = request
        .template
        .as_ref()
        .map(|template| template.name().as_str().to_owned())
        .unwrap_or_else(|| template_id.clone());
    let activating_client = request_activation_client(client_id.as_deref());

    // The create runs in its own task, so a client that disconnects drops
    // only the wait for it. Run in the request future, a disconnect would
    // cancel the create mid-flight and skip its failure arm, leaving the
    // sandbox row behind for the sweepers. A connected client still gets
    // exactly the create's answer.
    let create = {
        let state = state.clone();
        async move {
            let _client_slot = client_slot;
            let federated_create = FederatedSandboxCreateContext::new(
                federated_owner_ref(&federated),
                federated_service_grant.as_ref(),
                tenant,
            )
            .with_egress_profiles(Some(&egress_profiles));
            state
                .sandbox_controller
                .create(
                    &state.pool,
                    &actor,
                    &request,
                    SandboxApiMetricIdentity::ecw("create"),
                    federated_create,
                    activating_client,
                )
                .await
        }
    };
    let native = state
        .task_tracker
        .spawn(
            crate::metrics::sandbox::api::scope_request_client_id(
                crate::metrics::sandbox::api::request_client_id(),
                create,
            )
            .in_current_span(),
        )
        .await
        .map_err(|error| {
            tracing::error!(%error, "ECW create task stopped before it answered");
            E2bApiError::internal("Internal server error")
        })?
        .map_err(controller_error)?;
    record_ecw_sandbox_span_tag(native.id);

    Ok((
        StatusCode::CREATED,
        Extension(EcwRequestLogContext::sandbox(native.id)),
        Extension(crate::routes::metrics::RouteTemplateName(template_name)),
        Json(build_sandbox_response(
            &state.ecw_credential_keyring,
            &native,
            template_id,
            Some(ecw_host_pair.host),
            pplx_space_sandbox_model::EcwCredentialEpoch::new(1)
                .expect("initial ECW credential epoch is valid"),
        )),
    ))
}

pub(super) async fn list_sandboxes(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    crate::e2b::E2bQuery(query): crate::e2b::E2bQuery<SandboxListQueryE2b>,
) -> Result<impl IntoResponse, E2bApiError> {
    validate_list_query(&query)?;
    let metadata_filter = parse_metadata_query(query.metadata.as_deref())?;
    let state_filter = parse_state_filter(query.state.as_deref())?;
    let cursor = query
        .next_token
        .as_deref()
        .filter(|token| !token.is_empty())
        .map(decode_list_cursor)
        .transpose()?;
    let limit = query
        .limit
        .filter(|limit| *limit > 0)
        .unwrap_or(ECW_LIST_DEFAULT_LIMIT)
        .min(ECW_LIST_MAX_LIMIT);

    // The controller pushes the metadata filter into the list query and stops
    // the page at `limit` rows or the list byte budget. When more rows follow,
    // the cursor is the LAST kept row's keyset: pagination is strict `<`, so
    // the next request starts at the first row this page left out.
    let scope = ecw_access_scope(&org, &federated);
    let page = fetch_scoped_sandbox_page(&state, &scope, cursor, limit, &metadata_filter).await?;
    let next_cursor_row = if page.has_more {
        page.rows.last().cloned()
    } else {
        None
    };
    let rows = page.rows;

    let mut items = Vec::with_capacity(rows.len());
    for sandbox in rows {
        let native = state.sandbox_controller.cached_sandbox_response(&sandbox);

        let Some(item) = build_listed_sandbox(&state, &sandbox, &native).await? else {
            continue;
        };
        // State filter runs against cached DB state so ECW list stays an inventory read.
        if !state_filter.is_empty() && !state_filter.contains(&item.state) {
            continue;
        }
        items.push(item);
    }

    // Only set the header when another page exists. The SDK paginator reads
    // `bool(x-next-token)` so an absent or empty header both mean "no more
    // pages"; the explicit absence is cleaner on the wire.
    let mut headers = HeaderMap::new();
    if let Some(row) = next_cursor_row.as_ref() {
        let value = header::HeaderValue::from_str(&encode_list_cursor(row))
            .map_err(|_| E2bApiError::internal("Internal server error"))?;
        headers.insert(NEXT_TOKEN_HEADER, value);
    }
    Ok((headers, Json(ListedSandboxesResponseE2b(items))))
}

pub(super) fn validate_list_query(query: &SandboxListQueryE2b) -> Result<(), E2bApiError> {
    let mut unsupported = Vec::new();
    if query.order.is_some() {
        unsupported.push("order");
    }
    if query.started_after.is_some() {
        unsupported.push("startedAfter");
    }
    if query.template.is_some() {
        unsupported.push("template");
    }
    if unsupported.is_empty() {
        Ok(())
    } else {
        Err(E2bApiError::bad_request(format!(
            "unsupported sandbox list parameters: {}",
            unsupported.join(", ")
        )))
    }
}

// Header used to carry the opaque keyset cursor for `Sandbox.list` pagination.
// The E2B SDK paginator reads this header to drive `has_next` and to forward
// the cursor on the subsequent request.
pub(super) const NEXT_TOKEN_HEADER: header::HeaderName =
    header::HeaderName::from_static("x-next-token");

pub(super) async fn get_sandbox(
    State(state): State<AppState>,
    MatchedEcwHost(ecw_host_pair): MatchedEcwHost,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Path(sandbox_id): Path<String>,
) -> Result<Json<SandboxDetailE2b>, E2bApiError> {
    let scope = ecw_access_scope(&org, &federated);
    let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
    let native = match state
        .sandbox_controller
        .tracked_response(&state.pool, sandbox.clone())
        .await
    {
        Ok(native) => native,
        Err(err) => return Err(controller_error(err)),
    };
    let detail = build_detail_sandbox(
        &state.ecw_credential_keyring,
        &sandbox,
        &native,
        Some(ecw_host_pair.host),
    )?;

    Ok(Json(detail))
}

pub(super) async fn delete_sandbox(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Path(sandbox_id): Path<String>,
) -> Result<StatusCode, E2bApiError> {
    let scope = ecw_access_scope(&org, &federated);
    let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;

    // Persist one durable delete intent before external teardown. The cluster
    // controller owns execution; this request is only a bounded observer, so
    // disconnecting it cannot cancel teardown or strand a live claim.
    let public_sandbox_id = PublicSandboxId::from(sandbox.id);
    let payload = SandboxLifecycleOperationPayload {
        sandbox_id: public_sandbox_id,
        action: PublicSandboxLifecycleAction::Delete,
        rollback: None,
        wake_activity: None,
        delete_if_idle: None,
    }
    .into_json();
    let target_id = public_sandbox_id.to_string();
    admit_user_lifecycle(sandbox.id, UserLifecycleRequest::Delete);
    let store = PublicOperationStore::new(state.pool.clone());
    let created = store
        // The scope check above authorizes the caller; the store anchors and
        // coalesces the operation under the sandbox's owning organization.
        .create_or_join_active_sandbox_delete(
            sandbox.org_id,
            &target_id,
            payload,
            crate::public_operations::request_traceparent(),
        )
        .await
        .map_err(|error| {
            tracing::error!(
                sandbox_id = %sandbox.id,
                error = %error,
                "failed to persist durable sandbox delete operation"
            );
            delete_admission_error(&error)
        })?;
    let operation_id = match created {
        CreatePublicOperationResult::Created(operation_id) => operation_id,
        CreatePublicOperationResult::Existing(operation_id) => {
            // The joined delete's attempts link to the request that created
            // it, not to this one; this request finds them by its id.
            pplx_space_observability::trace_propagation::set_span_attribute(
                &tracing::Span::current(),
                "operation_id",
                &operation_id.to_string(),
            );
            operation_id
        }
        CreatePublicOperationResult::IdempotencyConflict { .. }
        | CreatePublicOperationResult::AdmissionDenied => {
            return Err(E2bApiError::internal("Internal server error"));
        }
    };
    wait_for_delete_operation(
        &store,
        sandbox.org_id,
        operation_id,
        public_sandbox_id,
        DELETE_OPERATION_WAIT,
    )
    .await
}

/// Admission joins any active delete for the target, so a retried DELETE
/// never queues a second one. A database failure leaves acceptance unproven
/// and is retryable; only a malformed stored row is a server fault.
fn delete_admission_error(error: &PublicOperationStoreError) -> E2bApiError {
    match error {
        PublicOperationStoreError::Sql(error)
            if crate::controllers::DbErrorLike::is_lock_contention(error) =>
        {
            E2bApiError::lock_contention()
        }
        PublicOperationStoreError::Sql(_) => delete_not_accepted(),
        _ => E2bApiError::internal("Internal server error"),
    }
}

fn delete_not_accepted() -> E2bApiError {
    E2bApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "Sandbox delete was not accepted; retry the request",
    )
    .with_classification(ResponseOrigin::Api, ResponseKind::Internal)
    .with_retry_after(DELETE_NOT_ACCEPTED_RETRY_AFTER)
}

struct DeleteOperationObserver {
    operation_id: pplx_space_public_api::OperationId,
    sandbox_id: PublicSandboxId,
    completed: bool,
}

impl Drop for DeleteOperationObserver {
    fn drop(&mut self) {
        if !self.completed {
            tracing::warn!(
                operation_id = %self.operation_id,
                sandbox_id = %self.sandbox_id,
                phase = "http_observer",
                result = "cancelled",
                "sandbox delete observer detached before durable finality"
            );
        }
    }
}

async fn wait_for_delete_operation(
    store: &PublicOperationStore,
    org_id: OrgId,
    operation_id: pplx_space_public_api::OperationId,
    sandbox_id: PublicSandboxId,
    wait: std::time::Duration,
) -> Result<StatusCode, E2bApiError> {
    let mut observer = DeleteOperationObserver {
        operation_id,
        sandbox_id,
        completed: false,
    };
    let result = tokio::time::timeout(wait, async {
        loop {
            let operation = match store.fetch_operation(org_id, operation_id).await {
                Ok(operation) => operation,
                Err(error) => {
                    // The delete is already durable; only this observation failed.
                    tracing::warn!(%operation_id, %sandbox_id, %error, "failed to observe sandbox delete operation");
                    return Ok(StatusCode::ACCEPTED);
                }
            }
            .ok_or_else(|| E2bApiError::internal("Internal server error"))?;
            match operation.state {
                OperationState::Succeeded => return Ok(StatusCode::NO_CONTENT),
                OperationState::Failed | OperationState::Canceled | OperationState::Expired => {
                    return Err(e2b_operation_failure(
                        operation.terminal_error_code,
                        operation.terminal_error.as_ref(),
                        &operation.progress_message,
                    ));
                }
                OperationState::Queued | OperationState::Running => {
                    tokio::time::sleep(DELETE_OPERATION_POLL).await;
                }
                OperationState::Other(_) => {
                    return Err(E2bApiError::internal("Internal server error"));
                }
            }
        }
    })
    .await;
    observer.completed = true;
    match result {
        Ok(result) => result,
        Err(_) => {
            tracing::warn!(
                %operation_id,
                %sandbox_id,
                phase = "http_observer",
                result = "timeout",
                "sandbox delete remains in progress after HTTP wait budget"
            );
            // A worker that is draining or restarting can hold the delete
            // past this budget. A data-plane failure shape would send
            // clients back to reconnect and delete again, but the queued
            // operation finishes on its own, so report it as accepted.
            Ok(StatusCode::ACCEPTED)
        }
    }
}

fn e2b_operation_failure(
    terminal_error_code: Option<PublicErrorCode>,
    terminal_error_json: Option<&serde_json::Value>,
    progress_message: &str,
) -> E2bApiError {
    let message = terminal_error_json
        .as_ref()
        .and_then(|json| json.get("message"))
        .and_then(|message| message.as_str())
        .unwrap_or(progress_message)
        .to_string();
    let status = match terminal_error_code {
        Some(PublicErrorCode::InvalidRequest) => StatusCode::BAD_REQUEST,
        Some(PublicErrorCode::Unauthorized) => StatusCode::UNAUTHORIZED,
        Some(PublicErrorCode::Forbidden) => StatusCode::FORBIDDEN,
        Some(PublicErrorCode::NotFound) => StatusCode::NOT_FOUND,
        Some(PublicErrorCode::Conflict | PublicErrorCode::IdempotencyConflict) => {
            StatusCode::CONFLICT
        }
        Some(PublicErrorCode::FailedPrecondition) => StatusCode::PRECONDITION_FAILED,
        Some(PublicErrorCode::CapacityUnavailable | PublicErrorCode::ServiceUnavailable) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        Some(PublicErrorCode::RateLimited | PublicErrorCode::QuotaExceeded) => {
            StatusCode::TOO_MANY_REQUESTS
        }
        Some(
            PublicErrorCode::OperationFailed
            | PublicErrorCode::Internal
            | PublicErrorCode::Other(_),
        )
        | None => StatusCode::INTERNAL_SERVER_ERROR,
    };
    let error = E2bApiError::new(status, message);
    // The failed operation is no longer active, so a new DELETE queues fresh work.
    if status == StatusCode::SERVICE_UNAVAILABLE {
        error.with_retry_after(DELETE_NOT_ACCEPTED_RETRY_AFTER)
    } else {
        error
    }
}

pub(super) async fn pause_sandbox_e2b(
    State(state): State<AppState>,
    MatchedEcwHost(ecw_host_pair): MatchedEcwHost,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Path(sandbox_id): Path<String>,
    headers: HeaderMap,
    body: Option<crate::e2b::E2bJson<SandboxPauseRequestE2b>>,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    validate_pause_request(body.map(|crate::e2b::E2bJson(request)| request))?;
    action_sandbox_e2b(
        state,
        ecw_access_scope(&org, &federated),
        sandbox_id,
        e2b_native_pause_action(),
        SandboxApiMetricIdentity::ecw("pause"),
        Some(ecw_host_pair.host),
        request_activation_client(request_client_id(&headers).as_deref()),
    )
    .await
}

pub(super) fn validate_pause_request(
    request: Option<SandboxPauseRequestE2b>,
) -> Result<(), E2bApiError> {
    if matches!(request, Some(request) if request.memory == Some(false)) {
        return Err(E2bApiError::bad_request(
            "unsupported sandbox pause parameter: memory=false",
        ));
    }
    Ok(())
}

pub(super) async fn resume_sandbox_e2b(
    State(state): State<AppState>,
    MatchedEcwHost(ecw_host_pair): MatchedEcwHost,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Path(sandbox_id): Path<String>,
    headers: HeaderMap,
    body: Option<crate::e2b::E2bJson<SandboxResumeRequestE2b>>,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    let request = body.map(|crate::e2b::E2bJson(request)| request);
    validate_resume_request(request)?;
    // A resume restores the sandbox, so it takes a per-client concurrency
    // slot like create and connect do, held for the whole handler. It ships
    // behind the attribution switch, so a deployment that already enforces
    // the limiter sees no new resume 429s until it turns attribution on.
    let client_id = request_client_id(&headers);
    let _client_slot = if state
        .sandbox_controller
        .activation_client_attribution()
        .is_enabled()
    {
        Some(
            acquire_client_slot(
                &state,
                crate::metrics::sandbox::api::client_limit::Operation::Resume,
                client_id.as_deref(),
                None,
            )
            .await?,
        )
    } else {
        None
    };
    let scope = ecw_access_scope(&org, &federated);
    if let Some(request) = request
        && (request.timeout.is_some() || request.auto_pause.is_some())
    {
        update_resuming_sandbox_policy(&state, &scope, &sandbox_id, request).await?;
    }

    action_sandbox_e2b(
        state,
        scope,
        sandbox_id,
        e2b_native_resume_action(),
        SandboxApiMetricIdentity::ecw("resume"),
        Some(ecw_host_pair.host),
        request_activation_client(client_id.as_deref()),
    )
    .await
}

fn terminal_restore_lifecycle_error(lifecycle: &str) -> Option<E2bApiError> {
    match lifecycle
        .trim()
        .to_ascii_lowercase()
        .parse::<SandboxLifecycle>()
    {
        Ok(SandboxLifecycle::Quarantined) => Some(E2bApiError::sandbox_quarantined()),
        Ok(SandboxLifecycle::Failed) => Some(E2bApiError::failed_to_place_sandbox()),
        _ => None,
    }
}

async fn update_resuming_sandbox_policy(
    state: &AppState,
    scope: &SandboxAccessScope,
    sandbox_id: &str,
    request: SandboxResumeRequestE2b,
) -> Result<(), E2bApiError> {
    let sandbox = fetch_scoped_sandbox(state, scope, sandbox_id).await?;
    if let Some(err) = terminal_restore_lifecycle_error(&sandbox.lifecycle) {
        return Err(err);
    }
    if let Some(policy) =
        e2b_policy_for_resume_update(&sandbox.auto_lifecycle, request.timeout, request.auto_pause)
    {
        state
            .sandbox_controller
            .set_auto_lifecycle_policy(&state.pool, &sandbox, policy)
            .await
            .map_err(controller_error)?;
    }
    Ok(())
}

pub(super) fn validate_resume_request(
    request: Option<SandboxResumeRequestE2b>,
) -> Result<(), E2bApiError> {
    if matches!(request, Some(request) if request.memory == Some(false)) {
        return Err(E2bApiError::bad_request(
            "unsupported sandbox resume parameter: memory=false",
        ));
    }
    Ok(())
}

pub(super) async fn action_sandbox_e2b(
    state: AppState,
    scope: SandboxAccessScope,
    sandbox_id: String,
    action: SandboxAction,
    metric_identity: SandboxApiMetricIdentity,
    domain: Option<String>,
    activating_client: ActivationClient,
) -> Result<Json<SandboxResponseE2b>, E2bApiError> {
    let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;

    if action == SandboxAction::Restore
        && let Some(err) = terminal_restore_lifecycle_error(&sandbox.lifecycle)
    {
        return Err(err);
    }

    if matches!(
        action,
        SandboxAction::Start | SandboxAction::Wake | SandboxAction::Restore
    ) {
        record_e2b_external_activation(&state.pool, sandbox.id).await?;
    }

    match state
        .sandbox_controller
        .action(
            &state.pool,
            sandbox.id,
            Some(&sandbox),
            metric_identity,
            action,
            None,
            activating_client,
        )
        .await
    {
        Ok(_) => {
            if matches!(action, SandboxAction::Stop | SandboxAction::Kill) {
                record_e2b_external_stop(&state.pool, sandbox.id).await?;
            }
        }
        Err(err) if action == SandboxAction::Restore => return Err(restore_controller_error(err)),
        Err(err) => return Err(controller_error(err)),
    }

    let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
    let native = match state
        .sandbox_controller
        .tracked_response(&state.pool, sandbox.clone())
        .await
    {
        Ok(native) => native,
        Err(err) => return Err(controller_error(err)),
    };
    let template_id = native
        .template
        .clone()
        .or_else(|| sandbox.template_id.clone())
        .unwrap_or_else(|| ECW_DEFAULT_TEMPLATE_ID.to_string());

    Ok(Json(build_sandbox_response(
        &state.ecw_credential_keyring,
        &native,
        template_id,
        domain,
        sandbox.ecw_credential_epoch,
    )))
}

/// Record external activation intent before dispatching an E2B connect wake.
///
/// Cold wakes (`Stopped`, `Suspended`, `Paused`) fail closed so a transient DB
/// error aborts before transitioning the sandbox. When the sandbox is already
/// `Restoring`, callers are joining an in-flight restore, so treat a transient
/// stamp failure as best-effort instead of refusing the join.
pub(super) async fn record_e2b_connect_activation(
    db: &pplx_space_postgres_pool::Db,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
    lifecycle: &str,
) -> Result<(), E2bApiError> {
    if matches!(
        lifecycle.parse::<SandboxLifecycle>(),
        Ok(SandboxLifecycle::Restoring)
    ) {
        if let Err(error) =
            pplx_space_sandbox_store::external_lifecycle_timestamps::record_external_activated(
                db, sandbox_id,
            )
            .await
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                %error,
                "failed to record external sandbox activation timestamp while joining in-flight restore"
            );
        }
        return Ok(());
    }
    record_e2b_external_activation(db, sandbox_id).await
}

async fn record_e2b_external_activation(
    db: &pplx_space_postgres_pool::Db,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
) -> Result<(), E2bApiError> {
    pplx_space_sandbox_store::external_lifecycle_timestamps::record_external_activated(
        db, sandbox_id,
    )
    .await
    .map_err(|error| {
        controller_error(pplx_space_substrate::controller_error::db_contention_error(
            "failed to record external sandbox activation timestamp",
            &error,
        ))
    })?;
    Ok(())
}

async fn record_e2b_external_stop(
    db: &pplx_space_postgres_pool::Db,
    sandbox_id: pplx_space_sandbox_model::SandboxId,
) -> Result<(), E2bApiError> {
    pplx_space_sandbox_store::external_lifecycle_timestamps::record_external_stopped(
        db, sandbox_id,
    )
    .await
    .map_err(|error| {
        controller_error(pplx_space_substrate::controller_error::db_contention_error(
            "failed to record external sandbox stop timestamp",
            &error,
        ))
    })?;
    Ok(())
}

pub(super) async fn timeout_sandbox(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Path(sandbox_id): Path<String>,
    crate::e2b::E2bJson(request): crate::e2b::E2bJson<SandboxTimeoutRequestE2b>,
) -> Result<StatusCode, E2bApiError> {
    let scope = ecw_access_scope(&org, &federated);
    let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
    let native = state
        .sandbox_controller
        .tracked_response(&state.pool, sandbox.clone())
        .await
        .map_err(controller_error)?;
    if translate_sandbox_state(&native).is_none() {
        return Err(terminal_sandbox_error(&native));
    }
    let observed_at = touch_observed_at_now()?;
    let deadline = tokio::time::Instant::now() + crate::controllers::substrate::NODE_RPC_TIMEOUT;
    if let Err(err) = state
        .sandbox_controller
        .set_access_idle_timeout(
            &state.pool,
            &sandbox,
            request.timeout,
            observed_at,
            deadline,
            None,
        )
        .await
    {
        if err.status() == StatusCode::NOT_FOUND
            && err.to_string().eq_ignore_ascii_case("sandbox is terminal")
        {
            let fresh_sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
            let fresh_native = state
                .sandbox_controller
                .tracked_response(&state.pool, fresh_sandbox.clone())
                .await
                .map_err(controller_error)?;
            if translate_sandbox_state(&fresh_native).is_none() {
                return Err(terminal_sandbox_error(&fresh_native));
            }
            if let Some(teardown_err) = teardown_lifecycle_connect_error(&fresh_sandbox) {
                return Err(teardown_err);
            }
        }
        return Err(controller_error(err));
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn refresh_sandbox(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    federated: Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    headers: HeaderMap,
    Path(sandbox_id): Path<String>,
    body: Option<crate::e2b::E2bJson<SandboxRefreshRequestE2b>>,
) -> Result<StatusCode, E2bApiError> {
    validate_refresh_request(body.map(|crate::e2b::E2bJson(request)| request))?;
    let federated_owner = federated_owner_ref(&federated);
    let federated_service_grant = request_federated_service_grant(&headers, federated_owner)?;
    let scope = ecw_access_scope(&org, &federated);
    let sandbox = fetch_scoped_sandbox(&state, &scope, &sandbox_id).await?;
    let native = state
        .sandbox_controller
        .tracked_response(&state.pool, sandbox.clone())
        .await
        .map_err(controller_error)?;
    if translate_sandbox_state(&native).is_none() {
        return Err(terminal_sandbox_error(&native));
    }
    // After the terminal check, so a renewal error cannot preempt its answer.
    persist_request_grant(
        &state,
        &sandbox,
        federated_owner,
        federated_service_grant.as_ref(),
    )
    .await
    .map_err(controller_error)?;
    let current_policy = native
        .auto_lifecycle
        .as_ref()
        .unwrap_or(&sandbox.auto_lifecycle);
    if e2b_policy_for_refresh(current_policy).is_none() {
        tracing::debug!(
            sandbox_id = %sandbox.id,
            "skipping E2B refresh for non-E2B auto lifecycle policy",
        );
        return Ok(StatusCode::NO_CONTENT);
    }
    let observed_at = touch_observed_at_now()?;
    deliver_keepalive_touch(&state, &sandbox, &native, observed_at, "refresh").await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) fn validate_refresh_request(
    request: Option<SandboxRefreshRequestE2b>,
) -> Result<(), E2bApiError> {
    if matches!(request, Some(request) if request.duration.is_some()) {
        return Err(E2bApiError::bad_request(
            "unsupported sandbox refresh parameter: duration",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
