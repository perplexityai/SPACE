use std::str::FromStr;

use axum::{
    Extension, Json,
    body::Bytes,
    extract::{FromRequest, Path, Request, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::{organizations, users};
use pplx_space_env_vars::env_flag_var;
use pplx_space_guest_process::IdempotencyKey;
use pplx_space_node_model::NodePoolName;
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_public_api::{
    CreateSandboxRequest as PublicCreateSandboxRequest, OperationId, OperationKind,
    OperationTargetType, PublicSandboxId, RequestFingerprint, RollbackSandboxRequest,
    SandboxLifecycleAction, SandboxOperationResponse,
    UpdateSandboxRequest as PublicUpdateSandboxRequest,
};
use pplx_space_sandbox_model::SandboxId;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::audit::{self, AdminAuditTarget, AdminSandboxAuditEntry};
use super::sandbox_id::{AdminSandboxIdError, parse_admin_sandbox_id};
use crate::controllers::sandbox::SandboxController;
use crate::controllers::sandbox::lifecycle::user_admission::{
    UserLifecycleRequest, admit_user_lifecycle,
};
use crate::controllers::substrate::SubstrateError;
use crate::middleware::auth::AuthUser;
use crate::models::{Sandbox, SandboxResponse, User};
use crate::public_operations::{
    ApiProduct, CreatePublicOperation, CreatePublicOperationIdempotency,
    CreatePublicOperationResult, HttpOperationMethod, ObservePublicOperationIdempotency,
    OperationPathTemplate, PublicOperationStore, PublicOperationStoreError,
};
use crate::public_sandbox_operations::{
    CreateSandboxOperationPayload, SandboxLifecycleOperationPayload, UpdateSandboxOperationPayload,
};
use crate::routes::AppState;
use crate::routes::admin::support::{
    self, ContentionScope, IDEMPOTENCY_KEY_HEADER, require_managing_org_admin,
};
use crate::routes::hidden_operations;
use crate::routes::mirror::parse_rollback_body;
use crate::sandbox_sizes::SandboxSizeCatalog;
use pplx_space_public_api::routes as native_routes;

mod drop_memory;
mod guest_access;
pub use guest_access::{create_command, create_terminal_session, list_snapshots};

/// Admission gate for create-time sandbox node-pool placement.
const SANDBOX_ALLOW_PLACEMENT_ENV: &str = "SPACE_ALLOW_SANDBOX_PLACEMENT";
/// Placement is operator-only and remains disabled unless explicitly enabled.
const DEFAULT_SANDBOX_ALLOW_PLACEMENT: bool = false;

const ADMIN_SANDBOX_ACTION_PREFIX: &str = "force-";
/// Distinct from the public `/v1/sandboxes` template so admin and public
/// idempotency records never collide on the same key.
const ADMIN_CREATE_SANDBOX_PATH_TEMPLATE: &str = "/v1/sandboxes:admin-create";
/// Distinct from the public `/v1/sandboxes/{sandbox_id}` template so admin and
/// public idempotency records never collide on the same key.
const ADMIN_UPDATE_SANDBOX_PATH_TEMPLATE: &str = "/v1/sandboxes/{sandbox_id}:admin-update";
const ADMIN_UPDATE_ACTION_LABEL: &str = "admin-update";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct AdminSandboxTarget {
    public_id: PublicSandboxId,
    domain_id: SandboxId,
}

impl AdminSandboxTarget {
    fn from_public_id(public_id: PublicSandboxId) -> Self {
        Self {
            public_id,
            domain_id: public_id.into(),
        }
    }

    /// The sandbox an admin route's path names, in any form
    /// [`parse_admin_sandbox_id`] accepts.
    fn parse(spec: &str) -> Result<Self, AdminSandboxIdError> {
        parse_admin_sandbox_id(spec).map(|id| Self::from_public_id(id.into()))
    }
}

pub async fn get_sandbox(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    Path(spec): Path<String>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let target = match AdminSandboxTarget::parse(&spec) {
        Ok(target) => target,
        Err(error) => return api_error(StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    };
    let response = match fetch_admin_sandbox_response(&state.pool, &state, target).await {
        Ok(Some(response)) => response,
        Ok(None) => {
            return api_error(StatusCode::NOT_FOUND, "Sandbox not found").into_response();
        }
        // Contention answers a retryable 503 and anything else a 500, as on
        // `sandbox_list::list_sandboxes`'s projection arm.
        Err(error) => {
            return super::support::controller_read_error(&error, || {
                tracing::warn!(
                    sandbox_id = %target.public_id,
                    %error,
                    "admin sandbox lookup failed"
                );
            });
        }
    };
    Json(response).into_response()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdminCreateSandboxRequest {
    /// Organization the sandbox is created under. The sandbox gets the
    /// org's policy (BYOK volume-encryption stamp, warm-pool bypass, …)
    /// exactly as if an org member had created it.
    pub org_id: OrgId,
    /// User in that org recorded as the sandbox owner. Defaults to the
    /// org's oldest user when omitted.
    pub user_id: Option<UserId>,
    /// The sandbox spec — the same shape as the public
    /// `POST /v1/sandboxes` body.
    pub sandbox: PublicCreateSandboxRequest,
    /// Optional isolation node pool to pin the sandbox to at create time.
    /// Operator-only; honored only when `SPACE_ALLOW_SANDBOX_PLACEMENT` is on
    /// (a pin with the gate off is rejected). Absent on public/ECW/E2B.
    #[serde(default)]
    pub node_pool: Option<NodePoolName>,
}

#[derive(Debug)]
pub(super) struct AdminCreateJson(AdminCreateSandboxRequest);

impl<S> FromRequest<S> for AdminCreateJson
where
    S: Send + Sync,
{
    type Rejection = (StatusCode, Json<serde_json::Value>);

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        Json::<AdminCreateSandboxRequest>::from_request(request, state)
            .await
            .map(|Json(request)| Self(request))
            .map_err(|rejection: JsonRejection| {
                let status = if matches!(&rejection, JsonRejection::JsonDataError(_)) {
                    StatusCode::BAD_REQUEST
                } else {
                    rejection.status()
                };
                api_error(status, rejection.body_text())
            })
    }
}

/// Create a sandbox under an arbitrary org from the operator surface.
///
/// The console admin's own session drives the public create path only for
/// the admin's org; this handler lets a managing-org admin create under any
/// org (e.g. to exercise a BYOK org's encrypted-create path). It enqueues
/// the same `create_sandbox` public operation the public route does — the
/// operation's org is the target org and its actor is a user in that org,
/// which the create executor requires.
pub async fn create_sandbox(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    headers: HeaderMap,
    AdminCreateJson(request): AdminCreateJson,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let idempotency_key = match idempotency_key(&headers) {
        Ok(value) => value,
        Err(err) => return err.into_response(),
    };
    let org_id = request.org_id;
    let requested_by =
        crate::public_sandbox_operations::admin_create_requested_by_enabled().then_some(actor.id);
    if let Err(err) = admin_create_precheck(&state.pool, &state.sandbox_controller, &request).await
    {
        tracing::warn!(%org_id, error = %err.message, "admin sandbox create failed");
        return err.into_response();
    }
    // Only a create that names a size reads the catalog. The target org's
    // size cap is not applied: like the org sandbox limit, it holds back
    // tenant creates, not an operator's.
    let sizes = if request.sandbox.size.is_some() {
        SandboxSizeCatalog::from_flags(&state.feature_flags)
    } else {
        SandboxSizeCatalog::default()
    };
    // The organization resolved; every answer from here names it.
    match create_sandbox_for_org(&state.pool, request, &idempotency_key, requested_by, &sizes).await
    {
        Ok(response) => {
            audit::record_sandbox(AdminSandboxAuditEntry {
                actor: &actor,
                action: "admin-create",
                sandbox_id: response.sandbox_id,
                org_id,
                operation_id: Some(response.operation_id),
                success: true,
                error: None,
                reason: None,
            });
            (
                StatusCode::ACCEPTED,
                Extension(AdminAuditTarget::sandbox(org_id, response.sandbox_id)),
                Json(response),
            )
                .into_response()
        }
        Err(err) => {
            tracing::warn!(%org_id, error = %err.message, "admin sandbox create failed");
            (
                Extension(AdminAuditTarget::sandbox_create(org_id)),
                err.into_response(),
            )
                .into_response()
        }
    }
}

/// The checks that precede the target organization resolving: the shared
/// create-request limits, the placement gate, and the organization's existence.
async fn admin_create_precheck(
    db: &Db,
    sandbox_controller: &SandboxController,
    request: &AdminCreateSandboxRequest,
) -> Result<(), AdminSandboxActionError> {
    pplx_space_public_api::limits::validate_create_request(&request.sandbox).map_err(|error| {
        AdminSandboxActionError::new(StatusCode::BAD_REQUEST, error.to_string())
    })?;
    if let Some(policy) = &request.sandbox.network_policy {
        crate::controllers::ensure_no_egress_forward_rules(policy, |message| {
            AdminSandboxActionError::new(StatusCode::BAD_REQUEST, message)
        })?;
    }
    let org_id = request.org_id;
    // Placement is off by default; a pin issued while the gate is off is
    // rejected outright (no persisted intent, no deferred replay).
    validate_admin_node_pool(
        request.node_pool.as_ref(),
        env_flag_var(SANDBOX_ALLOW_PLACEMENT_ENV, DEFAULT_SANDBOX_ALLOW_PLACEMENT),
        |node_pool| sandbox_controller.check_node_pool_placement(node_pool),
    )?;

    let org_exists = organizations::organization_exists(db, org_id)
        .await
        .map_err(|error| create_precheck_failure(org_id, &error))?;
    if !org_exists {
        return Err(AdminSandboxActionError::new(
            StatusCode::NOT_FOUND,
            "Organization not found",
        ));
    }
    Ok(())
}

/// Enqueue the create once [`admin_create_precheck`] has passed. A named size
/// resolves against `sizes` as on the public create.
async fn create_sandbox_for_org(
    db: &Db,
    mut request: AdminCreateSandboxRequest,
    idempotency_key: &IdempotencyKey,
    requested_by: Option<UserId>,
    sizes: &SandboxSizeCatalog,
) -> Result<SandboxOperationResponse, AdminSandboxActionError> {
    let org_id = request.org_id;
    let internal = |error: &dyn std::fmt::Display| {
        tracing::warn!(org_id = %org_id.as_uuid(), %error, "admin sandbox create failed");
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    };

    // The create executor resolves the operation's actor as a user of the
    // operation's org, so the owner must genuinely belong to the target org.
    let owner_id: Option<UserId> = match request.user_id {
        Some(user_id) => users::user_in_organization(db, org_id, user_id)
            .await
            .map_err(|error| create_precheck_failure(org_id, &error))?
            .then_some(user_id),
        None => users::first_organization_user_id(db, org_id)
            .await
            .map_err(|error| create_precheck_failure(org_id, &error))?,
    };
    let Some(owner_id) = owner_id else {
        return Err(AdminSandboxActionError::new(
            StatusCode::BAD_REQUEST,
            match request.user_id {
                Some(_) => "user_id does not belong to the organization",
                None => {
                    "the organization has no users to own the sandbox; \
                     create one or pass user_id"
                }
            },
        ));
    };

    let fingerprint = admin_create_fingerprint(
        org_id,
        owner_id,
        &request.sandbox,
        request.node_pool.as_ref(),
    )?;
    let store = PublicOperationStore::new(db.clone());
    let idempotency = CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new(ADMIN_CREATE_SANDBOX_PATH_TEMPLATE),
        key: idempotency_key,
        request_fingerprint: &fingerprint,
    };
    let mut size_tag = None;
    if let Some(size) = request.sandbox.size.take() {
        match sizes.resolve(&size, request.sandbox.resources.as_ref()) {
            Ok(size) => {
                request.sandbox.resources = Some(size.resources.clone());
                size_tag = Some(size.tag());
            }
            Err(refusal) => {
                // As on the public create, a retry of a create recorded while
                // its size was offered replays after the catalog drops it.
                let Some(operation_id) =
                    recorded_admin_create(&store, org_id, &idempotency).await?
                else {
                    return Err(AdminSandboxActionError::new(
                        StatusCode::BAD_REQUEST,
                        refusal.to_string(),
                    ));
                };
                return sandbox_operation_response(&store, org_id, operation_id).await;
            }
        }
    }
    let sandbox_id = PublicSandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    let payload_json = CreateSandboxOperationPayload {
        sandbox_id,
        request: request.sandbox,
        node_pool: request.node_pool,
        federated_create: None,
        pool_claim: None,
        metric_client_id: None,
        requested_by_user_id: requested_by,
        size: size_tag,
    }
    .into_json();

    admit_user_lifecycle(sandbox_id.into(), UserLifecycleRequest::Create);
    let result = store
        .create_operation(CreatePublicOperation {
            org_id,
            actor_user_id: Some(owner_id),
            api_product: ApiProduct::Admin,
            kind: OperationKind::CreateSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&sandbox_id_string),
            payload_json,
            idempotency: Some(idempotency),
            traceparent: crate::public_operations::request_traceparent(),
        })
        .await
        .map_err(|error| {
            store_action_error(ContentionScope::Writing, &error).unwrap_or_else(|| internal(&error))
        })?;

    match result {
        CreatePublicOperationResult::Created(operation_id) => Ok(SandboxOperationResponse {
            operation_id,
            sandbox_id,
            operation: None,
        }),
        CreatePublicOperationResult::Existing(operation_id) => {
            sandbox_operation_response(&store, org_id, operation_id).await
        }
        CreatePublicOperationResult::IdempotencyConflict { operation_id, .. } => {
            Err(AdminSandboxActionError::idempotency_conflict(operation_id))
        }
        CreatePublicOperationResult::AdmissionDenied => Err(AdminSandboxActionError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "operation unexpectedly refused admission",
        )),
    }
}

/// The admin create this idempotency key already recorded with this request
/// body, if any; a key reused with a different body answers as a conflict.
/// Taking the key's lock means a same-key create still in flight commits
/// before this reads.
async fn recorded_admin_create(
    store: &PublicOperationStore,
    org_id: OrgId,
    idempotency: &CreatePublicOperationIdempotency<'_>,
) -> Result<Option<OperationId>, AdminSandboxActionError> {
    let store_error = |error: PublicOperationStoreError| {
        store_action_error(ContentionScope::Writing, &error).unwrap_or_else(|| {
            tracing::warn!(org_id = %org_id.as_uuid(), %error, "admin sandbox create failed");
            AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
        })
    };
    let admission = store
        .begin_operation_admission(org_id, ApiProduct::Admin, idempotency)
        .await
        .map_err(store_error)?;
    let recorded = match admission.observation() {
        ObservePublicOperationIdempotency::Missing => None,
        ObservePublicOperationIdempotency::Existing(operation_id) => Some(*operation_id),
        ObservePublicOperationIdempotency::Conflict { operation_id, .. } => {
            return Err(AdminSandboxActionError::idempotency_conflict(*operation_id));
        }
    };
    admission.finish().await.map_err(store_error)?;
    Ok(recorded)
}

/// The placement gate runs first; the substrate is asked only once it is on.
fn validate_admin_node_pool(
    node_pool: Option<&NodePoolName>,
    placement_enabled: bool,
    check_substrate_placement: impl FnOnce(&NodePoolName) -> Result<(), SubstrateError>,
) -> Result<(), AdminSandboxActionError> {
    let Some(node_pool) = node_pool else {
        return Ok(());
    };
    if !placement_enabled {
        return Err(AdminSandboxActionError::new(
            StatusCode::BAD_REQUEST,
            "sandbox node-pool placement is disabled",
        ));
    }
    match check_substrate_placement(node_pool) {
        Ok(()) => Ok(()),
        Err(SubstrateError::Unsupported { .. }) => Err(AdminSandboxActionError::new(
            StatusCode::BAD_REQUEST,
            "sandbox node-pool placement requires the Kubernetes substrate",
        )),
        Err(error) => {
            tracing::warn!(%node_pool, %error, "sandbox node-pool placement check failed");
            Err(AdminSandboxActionError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal server error",
            ))
        }
    }
}

fn admin_create_fingerprint(
    org_id: OrgId,
    owner_id: UserId,
    sandbox: &PublicCreateSandboxRequest,
    node_pool: Option<&NodePoolName>,
) -> Result<RequestFingerprint, AdminSandboxActionError> {
    // Preserve the legacy fingerprint shape exactly when no pin is set: only add
    // the `node_pool` key when present, so pre-placement requests keep the same
    // hash across a deploy and idempotent retries don't conflict.
    let mut fingerprint = serde_json::json!({
        "org_id": org_id.as_uuid(),
        "user_id": owner_id,
        "sandbox": sandbox,
    });
    if let Some(node_pool) = node_pool
        && let Some(object) = fingerprint.as_object_mut()
    {
        object.insert(
            "node_pool".to_string(),
            serde_json::Value::from(node_pool.as_str()),
        );
    }
    let bytes = serde_json::to_vec(&fingerprint).map_err(|error| {
        tracing::error!(%error, "failed to serialize admin create request fingerprint");
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    })?;
    let digest = Sha256::digest(bytes);
    RequestFingerprint::parse(hex::encode(digest)).map_err(|error| {
        tracing::error!(%error, "failed to build admin create request fingerprint");
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    })
}

/// Enqueue a lifecycle operation on any organization's sandbox, under the
/// sandbox's owning organization. `:force-rollback` takes the public
/// `:rollback` body, `{"snapshot_name", "auto_restart"?}`; every other action
/// ignores the body.
///
/// `:force-rollback` stays behind the public `:rollback`'s hidden-operation
/// gate: it refuses unless rollback is enabled for the sandbox's organization
/// (`SPACE_NATIVE_HIDDEN_OPERATIONS_ORGS`, or the
/// `space-native-hidden-operations` flag). Turning the gate off for an org
/// closes both routes. It is the only hidden action this surface gates:
/// `:force-checkpoint` and `:force-enable_snapshots`, hidden on the public API
/// too, already ran ungated here and only add snapshots, while rollback, which
/// this route could not run until it carried the `:rollback` body, rolls the
/// sandbox back to a snapshot.
///
/// The sandbox resolves before the request is validated, so every refusal after
/// that names the sandbox and its organization in the audit event.
pub async fn dispatch_sandbox_action(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    headers: HeaderMap,
    Path(spec): Path<String>,
    body: Bytes,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    if let Some(sandbox_spec) = spec.strip_suffix(drop_memory::DROP_MEMORY_SUFFIX) {
        return drop_memory::drop_memory(&state, &actor, &headers, sandbox_spec, &body).await;
    }
    let (target, action) = match parse_spec(&spec) {
        Ok(value) => value,
        Err(err) => return err.into_response(),
    };
    let sandbox = match fetch_admin_sandbox(&state.pool, target).await {
        Ok(Some(sandbox)) => Some(sandbox),
        Ok(None) if action == SandboxLifecycleAction::Delete => None,
        Ok(None) => {
            let err = AdminSandboxActionError::new(StatusCode::NOT_FOUND, "Sandbox not found");
            audit_failure(&actor, target, action, None, err.message.as_str());
            return err.into_response();
        }
        Err(error) => {
            // `ReadOnly`: a plain `SELECT` on `sandboxes`, before this action
            // has written anything. Classified here so the three verbs on this
            // path do not answer one DDL event three different ways — the list
            // handler above already answers 503.
            let err = sandbox_lookup_error(&error);
            if err.status == StatusCode::INTERNAL_SERVER_ERROR {
                tracing::warn!(sandbox_id = %target.public_id, %error, "admin sandbox lookup failed");
            }
            audit_failure(&actor, target, action, None, err.message.as_str());
            return err.into_response();
        }
    };

    let operation_org_id = sandbox
        .as_ref()
        .map(|sandbox| sandbox.org_id)
        .unwrap_or_else(|| actor.org_id);
    // Only a sandbox that exists names its organization; a delete of one
    // already gone is recorded by its path alone.
    let audit_target = sandbox
        .as_ref()
        .map(|sandbox| Extension(AdminAuditTarget::sandbox(sandbox.org_id, target.public_id)));
    let result = async {
        if action == SandboxLifecycleAction::Rollback
            && !hidden_operations::visible(
                &state,
                operation_org_id,
                native_routes::ROLLBACK_SANDBOX,
            )
        {
            return Err(AdminSandboxActionError::new(
                StatusCode::NOT_FOUND,
                "rollback is not enabled for the sandbox's organization",
            ));
        }
        let rollback = parse_rollback_body(action, &body).map_err(|error| {
            AdminSandboxActionError::new(StatusCode::BAD_REQUEST, error.to_string())
        })?;
        let idempotency_key = idempotency_key(&headers)?;
        enqueue_admin_lifecycle_operation(
            &state.pool,
            operation_org_id,
            actor.id,
            target,
            action,
            rollback,
            &idempotency_key,
        )
        .await
    }
    .await;
    let response = match result {
        Ok(response) => {
            audit::record_sandbox(AdminSandboxAuditEntry {
                actor: &actor,
                action: admin_action_label(action),
                sandbox_id: target.public_id,
                org_id: operation_org_id,
                operation_id: Some(response.operation_id),
                success: true,
                error: None,
                reason: None,
            });
            (StatusCode::ACCEPTED, Json(response)).into_response()
        }
        Err(err) => {
            audit::record_sandbox(AdminSandboxAuditEntry {
                actor: &actor,
                action: admin_action_label(action),
                sandbox_id: target.public_id,
                org_id: operation_org_id,
                operation_id: err.operation_id,
                success: false,
                error: Some(err.message.as_str()),
                reason: None,
            });
            err.into_response()
        }
    };
    (audit_target, response).into_response()
}

/// Update a sandbox (network policy, auto-lifecycle, metadata) from the
/// operator surface.
///
/// The admin console lists sandboxes across every org, so the org-scoped
/// public `PATCH /v1/sandboxes/{id}` rejects every sandbox the operator does
/// not personally own with "sandbox not found". This handler resolves the
/// sandbox without an org filter and enqueues the update under the sandbox's
/// owning org, mirroring `dispatch_sandbox_action`.
pub async fn update_sandbox(
    State(state): State<AppState>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    headers: HeaderMap,
    Path(spec): Path<String>,
    Json(request): Json<PublicUpdateSandboxRequest>,
) -> axum::response::Response {
    if let Err(err) = require_managing_org_admin(&state.pool, &actor).await {
        return err.into_response();
    }
    let target = match AdminSandboxTarget::parse(&spec) {
        Ok(target) => target,
        Err(error) => {
            return AdminSandboxActionError::new(StatusCode::BAD_REQUEST, error.to_string())
                .into_response();
        }
    };
    let sandbox = match fetch_admin_sandbox(&state.pool, target).await {
        Ok(Some(sandbox)) => sandbox,
        Ok(None) => {
            let err = AdminSandboxActionError::new(StatusCode::NOT_FOUND, "Sandbox not found");
            audit_update_failure(&actor, target, None, err.message.as_str());
            return err.into_response();
        }
        Err(error) => {
            // `ReadOnly`, for the reason on `dispatch_sandbox_action`'s lookup.
            let err = sandbox_lookup_error(&error);
            if err.status == StatusCode::INTERNAL_SERVER_ERROR {
                tracing::warn!(sandbox_id = %target.public_id, %error, "admin sandbox lookup failed");
            }
            audit_update_failure(&actor, target, None, err.message.as_str());
            return err.into_response();
        }
    };

    // The sandbox resolved, so every answer from here names it.
    let operation_org_id = sandbox.org_id;
    let audit_target = Extension(AdminAuditTarget::sandbox(
        operation_org_id,
        target.public_id,
    ));
    let result = async {
        if request
            .resources
            .as_ref()
            .and_then(|resources| resources.disk_mib)
            .is_some()
        {
            return Err(AdminSandboxActionError::new(
                StatusCode::BAD_REQUEST,
                "disk_mib is not mutable in place; recreate or restore the sandbox with the new disk size",
            ));
        }
        if let Some(pplx_space_public_api::SandboxNetworkPolicyPatch::Set { policy }) =
            &request.network_policy
        {
            crate::controllers::ensure_no_egress_forward_rules(policy, |message| {
                AdminSandboxActionError::new(StatusCode::BAD_REQUEST, message)
            })?;
        }
        let idempotency_key = idempotency_key(&headers)?;
        enqueue_admin_update_operation(
            &state.pool,
            operation_org_id,
            actor.id,
            target,
            request,
            &idempotency_key,
        )
        .await
    }
    .await;
    let response = match result {
        Ok(response) => {
            audit::record_sandbox(AdminSandboxAuditEntry {
                actor: &actor,
                action: ADMIN_UPDATE_ACTION_LABEL,
                sandbox_id: target.public_id,
                org_id: operation_org_id,
                operation_id: Some(response.operation_id),
                success: true,
                error: None,
                reason: None,
            });
            (StatusCode::ACCEPTED, Json(response)).into_response()
        }
        Err(err) => {
            audit::record_sandbox(AdminSandboxAuditEntry {
                actor: &actor,
                action: ADMIN_UPDATE_ACTION_LABEL,
                sandbox_id: target.public_id,
                org_id: operation_org_id,
                operation_id: err.operation_id,
                success: false,
                error: Some(err.message.as_str()),
                reason: None,
            });
            err.into_response()
        }
    };
    (audit_target, response).into_response()
}

async fn enqueue_admin_update_operation(
    db: &Db,
    org_id: OrgId,
    actor_user_id: UserId,
    target: AdminSandboxTarget,
    request: PublicUpdateSandboxRequest,
    idempotency_key: &IdempotencyKey,
) -> Result<SandboxOperationResponse, AdminSandboxActionError> {
    let sandbox_id_string = target.public_id.to_string();
    let fingerprint = admin_update_fingerprint(target, &request)?;
    let payload_json = UpdateSandboxOperationPayload {
        sandbox_id: target.public_id,
        request,
    }
    .into_json();
    let store = PublicOperationStore::new(db.clone());
    let result = store
        .create_operation(CreatePublicOperation {
            org_id,
            actor_user_id: Some(actor_user_id),
            api_product: ApiProduct::Admin,
            kind: OperationKind::UpdateSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&sandbox_id_string),
            payload_json,
            idempotency: Some(CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Patch,
                path_template: OperationPathTemplate::new(ADMIN_UPDATE_SANDBOX_PATH_TEMPLATE),
                key: idempotency_key,
                request_fingerprint: &fingerprint,
            }),
            traceparent: crate::public_operations::request_traceparent(),
        })
        .await
        .map_err(|error| {
            store_action_error(ContentionScope::Writing, &error).unwrap_or_else(|| {
                tracing::warn!(
                    sandbox_id = %target.public_id,
                    %error,
                    "failed to enqueue admin sandbox update operation"
                );
                AdminSandboxActionError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal server error",
                )
            })
        })?;

    match result {
        CreatePublicOperationResult::Created(operation_id) => Ok(SandboxOperationResponse {
            operation_id,
            sandbox_id: target.public_id,
            operation: None,
        }),
        CreatePublicOperationResult::Existing(operation_id) => {
            sandbox_operation_response(&store, org_id, operation_id).await
        }
        CreatePublicOperationResult::IdempotencyConflict { operation_id, .. } => {
            Err(AdminSandboxActionError::idempotency_conflict(operation_id))
        }
        CreatePublicOperationResult::AdmissionDenied => Err(AdminSandboxActionError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "operation unexpectedly refused admission",
        )),
    }
}

fn admin_update_fingerprint(
    target: AdminSandboxTarget,
    request: &PublicUpdateSandboxRequest,
) -> Result<RequestFingerprint, AdminSandboxActionError> {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "sandbox_id": target.public_id.to_string(),
        "request": request,
        "admin": true,
    }))
    .map_err(|error| {
        tracing::error!(%error, "failed to serialize admin update request fingerprint");
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    })?;
    let digest = Sha256::digest(bytes);
    RequestFingerprint::parse(hex::encode(digest)).map_err(|error| {
        tracing::error!(%error, "failed to build admin update request fingerprint");
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    })
}

fn audit_update_failure(
    actor: &User,
    target: AdminSandboxTarget,
    operation_id: Option<OperationId>,
    error: &str,
) {
    audit::record_sandbox(AdminSandboxAuditEntry {
        actor,
        action: ADMIN_UPDATE_ACTION_LABEL,
        sandbox_id: target.public_id,
        org_id: actor.org_id,
        operation_id,
        success: false,
        error: Some(error),
        reason: None,
    });
}

async fn enqueue_admin_lifecycle_operation(
    db: &Db,
    org_id: OrgId,
    actor_user_id: UserId,
    target: AdminSandboxTarget,
    action: SandboxLifecycleAction,
    rollback: Option<RollbackSandboxRequest>,
    idempotency_key: &IdempotencyKey,
) -> Result<SandboxOperationResponse, AdminSandboxActionError> {
    let sandbox_id_string = target.public_id.to_string();
    let fingerprint = lifecycle_request_fingerprint(target, action, rollback.as_ref())?;
    let payload_json = SandboxLifecycleOperationPayload {
        sandbox_id: target.public_id,
        action,
        rollback,
        wake_activity: None,
        delete_if_idle: None,
    }
    .into_json();
    admit_user_lifecycle(target.public_id.into(), UserLifecycleRequest::from(action));
    let store = PublicOperationStore::new(db.clone());
    let result = store
        .create_operation(CreatePublicOperation {
            org_id,
            actor_user_id: Some(actor_user_id),
            api_product: ApiProduct::Admin,
            kind: action.operation_kind(),
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&sandbox_id_string),
            payload_json,
            idempotency: Some(CreatePublicOperationIdempotency {
                method: HttpOperationMethod::Post,
                path_template: admin_action_path_template(action),
                key: idempotency_key,
                request_fingerprint: &fingerprint,
            }),
            traceparent: crate::public_operations::request_traceparent(),
        })
        .await
        .map_err(|error| {
            store_action_error(ContentionScope::Writing, &error).unwrap_or_else(|| {
                tracing::warn!(
                    sandbox_id = %target.public_id,
                    action = action.as_str(),
                    %error,
                    "failed to enqueue admin sandbox lifecycle operation"
                );
                AdminSandboxActionError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal server error",
                )
            })
        })?;

    match result {
        CreatePublicOperationResult::Created(operation_id) => Ok(SandboxOperationResponse {
            operation_id,
            sandbox_id: target.public_id,
            operation: None,
        }),
        CreatePublicOperationResult::Existing(operation_id) => {
            sandbox_operation_response(&store, org_id, operation_id).await
        }
        CreatePublicOperationResult::IdempotencyConflict { operation_id, .. } => {
            Err(AdminSandboxActionError::idempotency_conflict(operation_id))
        }
        CreatePublicOperationResult::AdmissionDenied => Err(AdminSandboxActionError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "operation unexpectedly refused admission",
        )),
    }
}

async fn sandbox_operation_response(
    store: &PublicOperationStore,
    org_id: OrgId,
    operation_id: OperationId,
) -> Result<SandboxOperationResponse, AdminSandboxActionError> {
    let operation = store
        .fetch_operation(org_id, operation_id)
        .await
        .map_err(|error| {
            store_action_error(ContentionScope::ReadOnly, &error).unwrap_or_else(|| {
                tracing::warn!(%operation_id, %error, "failed to fetch idempotent admin operation");
                AdminSandboxActionError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal server error",
                )
            })
        })?
        .ok_or_else(|| {
            AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
        })?;
    let target_id = operation.target_id.as_deref().ok_or_else(|| {
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    })?;
    let sandbox_id = PublicSandboxId::from_str(target_id).map_err(|_| {
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    })?;
    Ok(SandboxOperationResponse {
        operation_id,
        sandbox_id,
        operation: None,
    })
}

async fn fetch_admin_sandbox(
    db: &Db,
    target: AdminSandboxTarget,
) -> Result<Option<Sandbox>, DbError> {
    crate::controllers::sandbox::fetch_sandbox(db, target.domain_id).await
}

async fn fetch_admin_sandbox_response(
    db: &Db,
    state: &AppState,
    target: AdminSandboxTarget,
) -> Result<Option<SandboxResponse>, crate::controllers::ControllerError> {
    if let Some(sandbox) = state
        .sandbox_controller
        .sandbox(db, target.domain_id)
        .await?
    {
        return state
            .sandbox_controller
            .tracked_response(db, sandbox)
            .await
            .map(Some);
    }
    state
        .sandbox_controller
        .untracked_response(db, target.domain_id)
        .await
}

fn parse_spec(
    spec: &str,
) -> Result<(AdminSandboxTarget, SandboxLifecycleAction), AdminSandboxActionError> {
    let Some((sandbox_id, action)) = spec.rsplit_once(':') else {
        return Err(AdminSandboxActionError::new(
            StatusCode::BAD_REQUEST,
            "sandbox action path must use /v1/sandboxes/{sandbox_id}:force-action on the admin host",
        ));
    };
    if sandbox_id.is_empty() || action.is_empty() {
        return Err(AdminSandboxActionError::new(
            StatusCode::BAD_REQUEST,
            "invalid sandbox action path",
        ));
    }
    let target = AdminSandboxTarget::parse(sandbox_id).map_err(|error| {
        AdminSandboxActionError::new(StatusCode::BAD_REQUEST, error.to_string())
    })?;
    let Some(action) = action.strip_prefix(ADMIN_SANDBOX_ACTION_PREFIX) else {
        return Err(AdminSandboxActionError::new(
            StatusCode::NOT_FOUND,
            "admin sandbox actions must use the force- prefix",
        ));
    };
    let action = SandboxLifecycleAction::parse_known(action).map_err(|_| {
        AdminSandboxActionError::new(StatusCode::NOT_FOUND, "unknown admin sandbox action")
    })?;
    Ok((target, action))
}

fn idempotency_key(headers: &HeaderMap) -> Result<IdempotencyKey, AdminSandboxActionError> {
    let Some(value) = headers.get(IDEMPOTENCY_KEY_HEADER) else {
        return Err(AdminSandboxActionError::new(
            StatusCode::BAD_REQUEST,
            "Idempotency-Key header is required",
        ));
    };
    IdempotencyKey::parse_header(value.as_bytes())
        .map_err(|error| AdminSandboxActionError::new(StatusCode::BAD_REQUEST, error.to_string()))
}

fn lifecycle_request_fingerprint(
    target: AdminSandboxTarget,
    action: SandboxLifecycleAction,
    rollback: Option<&RollbackSandboxRequest>,
) -> Result<RequestFingerprint, AdminSandboxActionError> {
    let mut fingerprint = serde_json::Map::new();
    fingerprint.insert(
        "sandbox_id".to_string(),
        target.public_id.to_string().into(),
    );
    fingerprint.insert("action".to_string(), action.as_str().into());
    fingerprint.insert("admin".to_string(), true.into());
    // Only a rollback carries a body, so every other action keeps the
    // fingerprint it had before rollbacks did, and a replay across releases
    // still matches.
    if let Some(rollback) = rollback {
        fingerprint.insert("rollback".to_string(), serde_json::json!(rollback));
    }
    let bytes = serde_json::to_vec(&fingerprint).map_err(|error| {
        tracing::error!(%error, "failed to serialize admin lifecycle request fingerprint");
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    })?;
    let digest = Sha256::digest(bytes);
    RequestFingerprint::parse(hex::encode(digest)).map_err(|error| {
        tracing::error!(%error, "failed to build admin request fingerprint");
        AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
    })
}

fn admin_action_label(action: SandboxLifecycleAction) -> &'static str {
    match action {
        SandboxLifecycleAction::Start => "force-start",
        SandboxLifecycleAction::Stop => "force-stop",
        SandboxLifecycleAction::Pause => "force-pause",
        SandboxLifecycleAction::Resume => "force-resume",
        SandboxLifecycleAction::Suspend => "force-suspend",
        SandboxLifecycleAction::Restore => "force-restore",
        SandboxLifecycleAction::Wake => "force-wake",
        SandboxLifecycleAction::Kill => "force-kill",
        SandboxLifecycleAction::Checkpoint => "force-checkpoint",
        SandboxLifecycleAction::EnableSnapshots => "force-enable_snapshots",
        SandboxLifecycleAction::DisableSnapshots => "force-disable_snapshots",
        SandboxLifecycleAction::Rollback => "force-rollback",
        SandboxLifecycleAction::Delete => "force-delete",
    }
}

fn admin_action_path_template(action: SandboxLifecycleAction) -> OperationPathTemplate {
    OperationPathTemplate::new(match action {
        SandboxLifecycleAction::Start => "/v1/sandboxes/{sandbox_id}:force-start",
        SandboxLifecycleAction::Stop => "/v1/sandboxes/{sandbox_id}:force-stop",
        SandboxLifecycleAction::Pause => "/v1/sandboxes/{sandbox_id}:force-pause",
        SandboxLifecycleAction::Resume => "/v1/sandboxes/{sandbox_id}:force-resume",
        SandboxLifecycleAction::Suspend => "/v1/sandboxes/{sandbox_id}:force-suspend",
        SandboxLifecycleAction::Restore => "/v1/sandboxes/{sandbox_id}:force-restore",
        SandboxLifecycleAction::Wake => "/v1/sandboxes/{sandbox_id}:force-wake",
        SandboxLifecycleAction::Kill => "/v1/sandboxes/{sandbox_id}:force-kill",
        SandboxLifecycleAction::Checkpoint => "/v1/sandboxes/{sandbox_id}:force-checkpoint",
        SandboxLifecycleAction::EnableSnapshots => {
            "/v1/sandboxes/{sandbox_id}:force-enable_snapshots"
        }
        SandboxLifecycleAction::DisableSnapshots => {
            "/v1/sandboxes/{sandbox_id}:force-disable_snapshots"
        }
        SandboxLifecycleAction::Rollback => "/v1/sandboxes/{sandbox_id}:force-rollback",
        SandboxLifecycleAction::Delete => "/v1/sandboxes/{sandbox_id}:force-delete",
    })
}

fn audit_failure(
    actor: &User,
    target: AdminSandboxTarget,
    action: SandboxLifecycleAction,
    operation_id: Option<OperationId>,
    error: &str,
) {
    audit::record_sandbox(AdminSandboxAuditEntry {
        actor,
        action: admin_action_label(action),
        sandbox_id: target.public_id,
        org_id: actor.org_id,
        operation_id,
        success: false,
        error: Some(error),
        reason: None,
    });
}

/// The action error for a failed `organizations`/`users` precheck on
/// `create_sandbox_for_org`.
///
/// `ReadOnly`: all three are plain reads that run before the create writes
/// anything, so every contention SQLSTATE answers a retryable status and none
/// takes the write-specific 409.
///
/// A free function rather than the `&dyn Display` closure those call sites
/// used, because the closure was not testable and this is. The `internal`
/// closure still exists and still maps the `create_operation` fallback below —
/// only these three reads moved off it.
///
/// Why they were missed: that erasure drops the database error's type at the
/// map site, which defeats a sweep for the error mapper's shape *and* one that
/// enumerates functions returning a database error and audits their callers.
/// There is no such function here — the query is inline and its type is gone
/// one expression later. Sibling mappers that erase the error are safe only
/// when their contention checks run first; moving erasure ahead of those
/// checks silently turns retryable failures into 500s. Preserve the typed
/// error until after classification.
fn create_precheck_failure(org_id: OrgId, error: &DbError) -> AdminSandboxActionError {
    match support::contention_disposition(ContentionScope::ReadOnly, error) {
        Some((status, message)) => AdminSandboxActionError::retryable(status, message),
        None => {
            tracing::warn!(org_id = %org_id.as_uuid(), %error, "admin sandbox create failed");
            AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
        }
    }
}

/// The action error for a failed `sandboxes` lookup.
///
/// `fetch_admin_sandbox` is a plain read that runs before the action writes
/// anything, so `ReadOnly`: every contention SQLSTATE answers a retryable
/// status and none takes the write-specific 409.
fn sandbox_lookup_error(error: &DbError) -> AdminSandboxActionError {
    match support::contention_disposition(ContentionScope::ReadOnly, error) {
        Some((status, message)) => AdminSandboxActionError::retryable(status, message),
        None => {
            AdminSandboxActionError::new(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
        }
    }
}

/// The action error for a [`PublicOperationStore`] failure, with a lost lock
/// race classified.
///
/// `public_operations` is written on every admin create, update, and lifecycle
/// action, and read back on the idempotent-replay path, so all four arms can
/// lose a lock race and all four answered a flat 500. `scope` is
/// [`ContentionScope::Writing`] for the `create_operation` calls — the
/// operation is keyed on the caller's `Idempotency-Key`, so a replay of the
/// same request adopts the existing operation rather than opening a second one
/// — and [`ContentionScope::ReadOnly`] for the replay read, which wrote
/// nothing and so takes the retryable 503 rather than the 409.
fn store_action_error(
    scope: ContentionScope,
    error: &PublicOperationStoreError,
) -> Option<AdminSandboxActionError> {
    let (status, message) = support::store_contention_disposition(scope, error)?;
    Some(AdminSandboxActionError::retryable(status, message))
}

#[derive(Debug)]
struct AdminSandboxActionError {
    status: StatusCode,
    message: String,
    operation_id: Option<OperationId>,
    /// Whether the caller should send the identical request again.
    ///
    /// Carried in the body because the status alone cannot say it here: a
    /// contention 409 and the permanent `IdempotencyConflict` 409 are the only
    /// two 409s these handlers return, so a client branching on status cannot
    /// tell "your key was reused with a different request" — which no retry
    /// fixes — from "you lost a lock race", which the identical retry
    /// resolves. `templates` closes the same gap by forcing the flag on in
    /// `contention_envelope`.
    ///
    /// Derived from the status by [`Self::new`], on the same rule
    /// `templates::api_error` uses — 429/503/500 are retryable, everything
    /// else is not — so a plain 500 from a read that wrote nothing keeps the
    /// repo's polarity instead of inverting it. Exactly two cases override the
    /// derivation, both because the status cannot express them: the contention
    /// 409 via [`Self::retryable`], and the reused idempotency key via
    /// [`Self::idempotency_conflict`]. Every other construction goes through
    /// [`Self::new`], so one condition cannot answer differently on two
    /// routes.
    retryable: bool,
}

impl AdminSandboxActionError {
    fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            operation_id: None,
            retryable: matches!(
                status,
                StatusCode::TOO_MANY_REQUESTS
                    | StatusCode::SERVICE_UNAVAILABLE
                    | StatusCode::INTERNAL_SERVER_ERROR
            ),
        }
    }

    /// [`Self::new`] for an error the identical request can resolve, where the
    /// status alone would say otherwise.
    fn retryable(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            retryable: true,
            ..Self::new(status, message)
        }
    }

    /// The reused-idempotency-key 409, which no retry resolves.
    ///
    /// A constructor rather than three struct literals so the flag's value
    /// lives in one place that a test can drive — the literals it replaced
    /// could be flipped without failing anything.
    fn idempotency_conflict(operation_id: Option<OperationId>) -> Self {
        Self {
            operation_id,
            retryable: false,
            ..Self::new(
                StatusCode::CONFLICT,
                "idempotency key was already used with a different request",
            )
        }
    }
}

impl IntoResponse for AdminSandboxActionError {
    fn into_response(self) -> axum::response::Response {
        (
            self.status,
            Json(serde_json::json!({
                "error": self.message,
                "operation_id": self.operation_id.map(|id| id.to_string()),
                "retryable": self.retryable,
            })),
        )
            .into_response()
    }
}

fn api_error(
    status: StatusCode,
    message: impl Into<String>,
) -> (StatusCode, Json<serde_json::Value>) {
    (status, Json(serde_json::json!({"error": message.into()})))
}

#[cfg(test)]
mod tests;
