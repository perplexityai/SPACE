use axum::{
    Extension, Json,
    http::{HeaderMap, StatusCode},
};
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_events::{
    SandboxEventDetails, SandboxEventSource, SandboxEventType, emit_sandbox_event,
};
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::{
    ForkSandboxRequest, OperationId, PublicSandboxId, RequestFingerprint, SandboxOperationResponse,
};
use pplx_space_sandbox_model::SandboxId;

use super::{
    error::PublicApiError,
    owner_scope::{AuthorizedSandbox, authorized_sandbox, required_grant},
    sandboxes::parse_public_sandbox_id,
};
use crate::{
    controllers::sandbox::lifecycle::user_admission::{UserLifecycleRequest, admit_user_lifecycle},
    fork_operations::{
        AdmitForkOperationError, AdmitNativeForkOperation, ForkAvailabilityConfig, ForkRequest,
        NATIVE_FORK_PATH_TEMPLATE, admit_locked_native_fork_operation,
        begin_native_fork_operation_admission,
    },
    middleware::auth::AuthFederatedOwner,
    public_operations::{
        ApiProduct, CreatePublicOperationIdempotency, CreatePublicOperationResult,
        HttpOperationMethod, ObservePublicOperationIdempotency, PublicOperationStore,
    },
    routes::AppState,
};

pub(super) async fn fork_replay_in_owner_scope(
    db: &Db,
    org_id: OrgId,
    subject_id: Option<UserId>,
    headers: &HeaderMap,
) -> Result<bool, PublicApiError> {
    if !headers.contains_key("idempotency-key") {
        return Ok(false);
    }
    let key = crate::routes::mirror::idempotency_key(headers)?;
    let store = PublicOperationStore::new(db.clone());
    // Probe with a sentinel fingerprint so any existing Native `:fork` record
    // bound to this key yields its operation ID (whether exact match or
    // conflict). Only operations belonging to the caller's owner scope pass
    // through; `fork_sandbox` then checks the exact request fingerprint under
    // the admission lock (returning 202 on match or 409 on mismatch).
    let probe = RequestFingerprint::parse("0".repeat(64)).map_err(|_| PublicApiError::internal())?;
    let observation = store
        .observe_operation_idempotency(
            org_id,
            ApiProduct::Native,
            &CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: NATIVE_FORK_PATH_TEMPLATE,
                key: &key,
                request_fingerprint: &probe,
            },
        )
        .await?;
    let operation_id = match observation {
        ObservePublicOperationIdempotency::Existing(operation_id)
        | ObservePublicOperationIdempotency::Conflict {
            operation_id: Some(operation_id),
            ..
        } => operation_id,
        ObservePublicOperationIdempotency::Missing
        | ObservePublicOperationIdempotency::Conflict {
            operation_id: None,
            ..
        } => return Ok(false),
    };
    Ok(store
        .operation_in_owner_scope(org_id, subject_id, operation_id)
        .await?)
}

#[expect(
    clippy::too_many_arguments,
    reason = "action dispatch inputs forwarded from apply_custom_sandbox_action"
)]
pub(super) async fn fork_sandbox(
    state: &AppState,
    org_id: OrgId,
    actor_user_id: UserId,
    federated_owner: Option<&AuthFederatedOwner>,
    authorized: Option<Extension<AuthorizedSandbox>>,
    sandbox_id: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(StatusCode, Json<SandboxOperationResponse>), PublicApiError> {
    let source_public_id = parse_public_sandbox_id(sandbox_id)?;
    let source_sandbox_id = SandboxId::from(source_public_id);
    let idempotency_key = crate::routes::mirror::idempotency_key(headers)?;
    let wire_request = parse_fork_body(body)?;
    let idle_timeout_secs = wire_request
        .idle_timeout_secs()
        .map_err(|error| PublicApiError::bad_request(error.to_string()))?;
    let delete_after_secs = wire_request
        .delete_after_secs()
        .map_err(|error| PublicApiError::bad_request(error.to_string()))?;
    if let Some(policy) = &wire_request.network_policy {
        crate::controllers::ensure_no_egress_forward_rules(policy, PublicApiError::bad_request)?;
    }
    let request = ForkRequest::from_wire(idle_timeout_secs, None)
        .map_err(|error| PublicApiError::bad_request(error.to_string()))?
        .with_delete_after_seconds(delete_after_secs)
        .with_network_policy(wire_request.network_policy);

    let federated_owner = federated_owner.map(|owner| &owner.0);
    let federated_service_grant = required_grant(headers, federated_owner)?;
    let egress_profile_additions = state
        .sandbox_controller
        .parse_fork_egress_profile_additions(headers, federated_owner.is_some())
        .map_err(|error| PublicApiError::bad_request(error.to_string()))?;

    let store = PublicOperationStore::new(state.pool.clone());
    let admission = begin_native_fork_operation_admission(
        &store,
        org_id,
        source_sandbox_id,
        &request,
        federated_owner.map(|owner| &owner.subject_id),
        &idempotency_key,
        &egress_profile_additions,
    )
    .await
    .map_err(|error| fork_admission_error("begin native fork admission", error))?;

    match admission.observation().clone() {
        ObservePublicOperationIdempotency::Existing(operation_id) => {
            admission.finish().await?;
            let response = fork_operation_response(&store, org_id, operation_id).await?;
            return Ok((StatusCode::ACCEPTED, Json(response)));
        }
        ObservePublicOperationIdempotency::Conflict { .. } => {
            admission.finish().await?;
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request",
            ));
        }
        ObservePublicOperationIdempotency::Missing => {}
    }

    // Checked after the replay probe so an exact retry still returns its
    // recorded operation after an operator removes a profile.
    state
        .sandbox_controller
        .ensure_egress_profiles_configured(&egress_profile_additions)
        .map_err(|error| PublicApiError::bad_request(error.to_string()))?;

    let availability = ForkAvailabilityConfig::from_env().map_err(|error| {
        tracing::warn!(%error, "native sandbox fork route is unavailable");
        PublicApiError::service_unavailable("sandbox fork is unavailable")
    })?;

    let source = authorized_sandbox(authorized, &state.pool, org_id, source_public_id).await?;
    validate_native_delete_after(
        request.delete_after_seconds(),
        request.timeout().get(),
        crate::e2b::lifecycle_config_from_policy(&source.auto_lifecycle)
            .is_some_and(|config| config.auto_pause),
    )?;

    admit_user_lifecycle(source_sandbox_id, UserLifecycleRequest::Fork);
    let (result, target_sandbox_id) = admit_locked_native_fork_operation(
        admission,
        AdmitNativeForkOperation {
            org_id,
            actor_user_id: Some(actor_user_id),
            source_sandbox_id,
            request,
            hard_deadline: availability.hard_deadline(),
            federated_owner,
            federated_service_grant: federated_service_grant.as_ref(),
            idempotency_key: &idempotency_key,
            egress_profile_additions: &egress_profile_additions,
        },
    )
    .await
    .map_err(|error| fork_admission_error("admit native fork operation", error))?;

    let response = match result {
        CreatePublicOperationResult::Created(operation_id) => {
            emit_sandbox_event(
                &source_sandbox_id.to_string(),
                SandboxEventType::ForkRequested,
                SandboxEventSource::Api,
                SandboxEventDetails::default().operation(operation_id.to_string()),
            );
            SandboxOperationResponse {
                operation_id,
                sandbox_id: PublicSandboxId::from(target_sandbox_id),
                operation: None,
            }
        }
        CreatePublicOperationResult::Existing(operation_id) => {
            fork_operation_response(&store, org_id, operation_id).await?
        }
        CreatePublicOperationResult::IdempotencyConflict { .. } => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request",
            ));
        }
        CreatePublicOperationResult::AdmissionDenied => {
            return Err(PublicApiError::service_unavailable(
                "sandbox fork operation admission is unavailable",
            ));
        }
    };

    Ok((StatusCode::ACCEPTED, Json(response)))
}

fn parse_fork_body(body: &[u8]) -> Result<ForkSandboxRequest, PublicApiError> {
    if body.is_empty() {
        return Ok(ForkSandboxRequest::default());
    }
    axum::Json::<ForkSandboxRequest>::from_bytes(body)
        .map(|Json(request)| request)
        .map_err(PublicApiError::from)
}

fn validate_native_delete_after(
    delete_after_secs: Option<u64>,
    idle_timeout_secs: u32,
    source_suspends: bool,
) -> Result<(), PublicApiError> {
    let Some(delete_after_secs) = delete_after_secs else {
        return Ok(());
    };
    if !source_suspends {
        return Err(PublicApiError::bad_request(
            "delete_after requires a suspending source sandbox",
        ));
    }
    if delete_after_secs <= u64::from(idle_timeout_secs.max(1)) {
        return Err(PublicApiError::bad_request(
            "delete_after must be longer than idle_timeout",
        ));
    }
    Ok(())
}

async fn fork_operation_response(
    store: &PublicOperationStore,
    org_id: OrgId,
    operation_id: OperationId,
) -> Result<SandboxOperationResponse, PublicApiError> {
    let target_sandbox_id = store
        .fetch_fork_target_sandbox_id(org_id, operation_id)
        .await?
        .ok_or_else(PublicApiError::internal)?;
    Ok(SandboxOperationResponse {
        operation_id,
        sandbox_id: PublicSandboxId::from(target_sandbox_id),
        operation: None,
    })
}

fn fork_admission_error(context: &'static str, error: AdmitForkOperationError) -> PublicApiError {
    match error {
        AdmitForkOperationError::Store(store) => PublicApiError::from(store),
        AdmitForkOperationError::SourceMemoryDropInProgress => PublicApiError::service_unavailable(
            "a memory drop of the source sandbox is in progress; retry the request",
        )
        .with_retry_after(crate::controllers::substrate::GATEWAY_RETRY_AFTER),
        other => {
            tracing::error!(context, error = %other, "native fork admission failed");
            PublicApiError::internal()
        }
    }
}

#[cfg(test)]
mod tests;
