use crate::routes::public::error::database_error;
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_public_api_http::PublicJson;
use pplx_space_sandbox_model::SandboxId;

use std::{convert::Infallible, str::FromStr, time::Duration};

use crate::metrics::operations::InlineAdmissionPath;
use crate::metrics::sandbox::api::{ClientIdTag, request_client_id};
use crate::metrics::warm_pool::AdmissionClaimOutcome;
use crate::sandbox_resource_limits::{OverCeilingOutcome, check_ceiling_or_resolve_existing};
use axum::{
    Extension, Json,
    body::{Body, Bytes},
    extract::{FromRequest, Path, Query, Request, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
};
use pplx_space_guest_process::IdempotencyKey;
use pplx_space_postgres_pool::Db;
use pplx_space_public_api::limits::ResourceLimits;
use pplx_space_public_api::{
    ConditionStatus, CreateSandboxRequest, OperationId, OperationKind, OperationState,
    OperationTargetType, PageCursor, PublicErrorCode, PublicOperationRecord, PublicPage,
    PublicSandbox, PublicSandboxId, PublicSandboxMetadata, PublicSandboxMetadataValue,
    RequestFingerprint, RollbackSandboxRequest, SandboxCondition, SandboxConditionType,
    SandboxFailureCode, SandboxIdleAction, SandboxLifecycleAction, SandboxLifecycleState,
    SandboxOperationResponse, SandboxResources, SandboxStatsResponse, UpdateSandboxRequest,
    routes as native_routes,
};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sandbox_store::direct::sandbox_listing::{self, PageWalk, public::PublicSandboxRow};
use pplx_space_sandbox_store::{
    SandboxMetadata as ControllerSandboxMetadata, SandboxMetadataValue,
};
use pplx_space_tenant::Tenant;
use serde::{Deserialize, de::IgnoredAny};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;

use crate::{
    controllers::{
        ControllerError,
        sandbox::{
            AdmissionPoolPlan, SandboxController, fetch_sandbox,
            lifecycle::user_admission::{UserLifecycleRequest, admit_user_lifecycle},
            list_page::{ListPage, SANDBOX_LIST_ROW_OVERHEAD_BYTES},
        },
        substrate::AdmissionPoolClaim,
    },
    inline_operations::{InlineLifecycle, InlineOperations, InlineRefusal, count_not_offered},
    middleware::auth::{AuthFederatedOwner, AuthOrg, AuthUser},
    models::Sandbox,
    public_operations::{
        ApiProduct, CreateInlinePublicOperationResult, CreatePublicOperation,
        CreatePublicOperationIdempotency, CreatePublicOperationResult, HttpOperationMethod,
        ObservePublicOperationIdempotency, OperationPathTemplate, PublicOperationAdmission,
        PublicOperationStore, SandboxQuota, SandboxQuotaOutcome, SandboxQuotaRefusal,
    },
    public_sandbox_operations::{
        CreateSandboxOperationPayload, SandboxLifecycleOperationPayload,
        UpdateSandboxOperationPayload, controller_create_request,
    },
    public_sandbox_projection::public_lifecycle_state as project_public_lifecycle_state,
    routes::{
        AppState,
        metrics::RouteTemplateName,
        mirror::{idempotency_key, parse_rollback_body},
    },
};

use super::{
    cursors::{CursorKind, decode_cursor, encode_cursor},
    error::{PublicApiError, with_retry_after_hint},
};

const CREATE_SANDBOX_PATH_TEMPLATE: &str = native_routes::CREATE_SANDBOX.path();
const UPDATE_SANDBOX_PATH_TEMPLATE: &str = native_routes::UPDATE_SANDBOX.path();
const DEFAULT_SANDBOX_LIST_LIMIT: u16 = 100;
const MAX_SANDBOX_LIST_LIMIT: u16 = 1000;
const SANDBOX_METRICS_STREAM_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_NATIVE_IDLE_TIMEOUT_SECS: u64 = 6 * 60 * 60;
/// Env gate for claiming a warm-pool slot at native-create admission.
const NATIVE_CREATE_POOL_CLAIM_ENV: &str = "SPACE_NATIVE_CREATE_POOL_CLAIM_ENABLED";
const DEFAULT_NATIVE_CREATE_POOL_CLAIM_ENABLED: bool = false;

/// The body of a native create. A new create that asks for `mounts` is
/// refused: no volume can be mounted yet, and a create that drops the field
/// would answer yes to a sandbox without its data. A null or empty `mounts`
/// asks for nothing, and other unknown keys are accepted.
pub struct CreateBody {
    request: CreateSandboxRequest,
    asks_for_mounts: bool,
}

impl From<CreateSandboxRequest> for CreateBody {
    fn from(request: CreateSandboxRequest) -> Self {
        Self {
            request,
            asks_for_mounts: false,
        }
    }
}

impl<S: Send + Sync> FromRequest<S> for CreateBody {
    type Rejection = PublicApiError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        let (parts, body) = request.into_parts();
        // The content type is refused before the body is read, as `Json` does:
        // an oversized body of another type is a 415, not a 413.
        let probe = Request::from_parts(parts.clone(), Body::empty());
        if let Err(rejection @ JsonRejection::MissingJsonContentType(_)) =
            Json::<IgnoredAny>::from_request(probe, state).await
        {
            return Err(rejection.into());
        }
        let bytes = Bytes::from_request(Request::from_parts(parts.clone(), body), state)
            .await
            .map_err(|rejection| PublicApiError::from(JsonRejection::from(rejection)))?;
        let request = Request::from_parts(parts, Body::from(bytes.clone()));
        let PublicJson(create) =
            PublicJson::<CreateSandboxRequest>::from_request(request, state).await?;
        Ok(Self {
            request: create,
            asks_for_mounts: asks_for_mounts(&bytes),
        })
    }
}

/// Only `mounts` is read, and every other value is skipped unread, as the
/// request itself skips it: a check that parsed more of the body could fail on a
/// body the request accepts.
#[derive(Deserialize)]
struct AskedMounts {
    #[serde(default)]
    mounts: Option<Vec<IgnoredAny>>,
}

/// Takes a body the request has parsed already, so on an object only `mounts`
/// itself can fail here: it is no array, or it is given twice. A body that is a
/// JSON array names no field.
fn asks_for_mounts(body: &[u8]) -> bool {
    if !body.trim_ascii_start().starts_with(b"{") {
        return false;
    }
    match serde_json::from_slice::<AskedMounts>(body) {
        Ok(asked) => asked.mounts.is_some_and(|mounts| !mounts.is_empty()),
        Err(_) => true,
    }
}

pub async fn create_sandbox(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    federated: Option<Extension<AuthFederatedOwner>>,
    Extension(tenant): Extension<Tenant>,
    headers: HeaderMap,
    body: CreateBody,
) -> Result<impl IntoResponse, PublicApiError> {
    let idempotency_key = idempotency_key(&headers)?;
    let template_name = body.request.template.name().as_str().to_owned();
    let owner = federated
        .as_ref()
        .map(|Extension(AuthFederatedOwner(owner))| owner);
    let grant = super::owner_scope::required_grant(&headers, owner)?;
    let selected = state
        .sandbox_controller
        .select_egress_profiles(&headers, owner.is_some())
        .map_err(|error| PublicApiError::bad_request(error.to_string()))?;
    let federated_create = owner.zip(grant.as_ref()).map(|(owner, grant)| {
        let mut context =
            crate::fork_operations::ForkFederatedCreateContext::from_request(owner, grant);
        context.egress_profiles = Some(selected);
        context
    });
    let pool_claims = native_create_pool_claims_for_env(
        std::env::var(NATIVE_CREATE_POOL_CLAIM_ENV).ok().as_deref(),
        &state.sandbox_controller,
        || inline_create::InlineCreate::from_env(&state),
    );
    let response = create_native_sandbox_operation(
        &state.pool,
        org.id,
        actor.id,
        &idempotency_key,
        body,
        federated_create,
        tenant,
        pool_claims,
        state
            .native_sandbox_limits
            .for_create(org.id, owner.is_some().then_some(actor.id)),
        Some(&state.inline_lifecycle),
        state.sandbox_resource_limits,
    )
    .await?;

    Ok((
        StatusCode::ACCEPTED,
        Extension(RouteTemplateName(template_name)),
        Json(response),
    ))
}

/// Build admission-time warm-pool claim wiring when
/// `SPACE_NATIVE_CREATE_POOL_CLAIM_ENABLED` is truthy (off by default).
fn native_create_pool_claims_for_env<'a>(
    value: Option<&str>,
    controller: &'a SandboxController,
    inline: impl FnOnce() -> Option<inline_create::InlineCreate>,
) -> Option<NativeCreatePoolClaims<'a>> {
    native_create_pool_claim_enabled_from_env(value).then(|| NativeCreatePoolClaims {
        controller,
        inline: inline(),
    })
}

fn native_create_pool_claim_enabled_from_env(value: Option<&str>) -> bool {
    pplx_space_env_vars::env_flag(value, DEFAULT_NATIVE_CREATE_POOL_CLAIM_ENABLED)
}

/// Log the settings that decide what this process runs inline, as they took
/// effect, once at startup: the inline master, kinds, permits and
/// organization limit, whether the process can execute at all, and the
/// warm-pool create's own switches. The flags under the env masters are read
/// per request and are not in it.
pub(crate) fn log_inline_configuration(inline: &InlineOperations) {
    let config = inline.config();
    let execution = inline.execution();
    let kinds = config
        .kinds
        .iter()
        .map(|kind| kind.as_str())
        .collect::<Vec<_>>()
        .join(",");
    let create_inline_wait = inline_create::wait_from_env();
    tracing::info!(
        inline_operations_enabled = config.enabled,
        inline_kinds = %kinds,
        inline_max_concurrent = config.max_concurrent,
        inline_capacity = inline.capacity(),
        inline_org_limit = config.org_limit.map_or(0, std::num::NonZeroU32::get),
        route_signing = inline.route_signing(),
        create_pool_claim_env_enabled = pplx_space_env_vars::env_flag_var(
            NATIVE_CREATE_POOL_CLAIM_ENV,
            DEFAULT_NATIVE_CREATE_POOL_CLAIM_ENABLED,
        ),
        create_inline_enabled = create_inline_wait.is_some(),
        create_inline_wait_ms = create_inline_wait.map_or(0, |wait| wait.as_millis() as u64),
        claim_stale_secs = execution.claim_stale_after.as_secs(),
        retry_deferral_enabled = execution.defer_retry_waits,
        inline_test_hold_secs = config.test_hold.map_or(0, |hold| hold.as_secs()),
        "native inline execution configuration"
    );
}

/// Admission-time warm-pool claiming for native creates.
#[derive(Clone)]
pub(crate) struct NativeCreatePoolClaims<'a> {
    pub(crate) controller: &'a SandboxController,
    /// Run a create that won a claim in this process instead of leaving it
    /// queued for the dispatcher. `None` when the inline kill switch is off.
    pub(crate) inline: Option<inline_create::InlineCreate>,
}

/// Record a native create.
///
/// `pool_claims` is `None` when admission-time pool claiming is off, which
/// is exactly the path that predates it: a fresh sandbox ID and no pool
/// calls. With a controller, an eligible new create claims a ready warm-pool
/// slot in the transaction that records it and takes the slot's reserved ID
/// as its public ID; the claim travels in the payload for the executor to
/// adopt. Anything else (ineligible, a pool or template miss, a claim
/// error) records the create with a fresh ID and no claim, as the disabled
/// path does.
///
/// With inline execution on, a create that won a claim and an inline permit
/// is also claimed for execution in that transaction, and runs here (see
/// [`inline_create`]) before the response, up to a short deadline. Every
/// other create is recorded queued for the dispatcher, as before.
///
/// `sandbox_quota` is the caller's live-sandbox limits, `None` when it has
/// none. A new create that would exceed one is refused with a non-retryable
/// 429 naming it and records nothing; a replay of an admitted create still
/// answers with it.
///
/// With `inline`, a create recorded without a slot may instead run in this
/// process when [`InlineLifecycle`] offers it and admission claims it (see
/// [`create_unclaimed_operation`]). It answers as a queued create does,
/// without waiting for the execution.
#[expect(
    clippy::too_many_arguments,
    reason = "the native create's request-scoped inputs; bundling them only moves the list"
)]
pub(crate) async fn create_native_sandbox_operation(
    db: &Db,
    org_id: OrgId,
    actor_user_id: UserId,
    idempotency_key: &IdempotencyKey,
    body: impl Into<CreateBody>,
    federated_create: Option<crate::fork_operations::ForkFederatedCreateContext>,
    tenant: Tenant,
    pool_claims: Option<NativeCreatePoolClaims<'_>>,
    sandbox_quota: Option<SandboxQuota>,
    inline: Option<&InlineLifecycle>,
    resource_limits: ResourceLimits,
) -> Result<SandboxOperationResponse, PublicApiError> {
    let CreateBody {
        request,
        asks_for_mounts,
    } = body.into();
    let (request, mut fingerprint) = prepare_native_create_request(request)?;
    if let Some(profiles) = federated_create
        .as_ref()
        .and_then(|context| context.egress_profiles.as_ref())
        // Preserve pre-profile fingerprints for empty selections without changing the payload.
        .filter(|profiles| !profiles.is_empty())
    {
        fingerprint = request_fingerprint(&serde_json::json!({
            "request": fingerprint, "egress_profiles": profiles,
        }))?;
    }
    // Preserve existing fingerprints for untagged creates. A retry naming
    // another tenant must not replay the first tenant's sandbox.
    if let Tenant::Named(tenant_id) = tenant {
        fingerprint = request_fingerprint(&serde_json::json!({
            "request": fingerprint, "tenant_id": tenant_id,
        }))?;
    }
    let store = PublicOperationStore::new(db.clone());
    let idempotency = CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new(CREATE_SANDBOX_PATH_TEMPLATE),
        key: idempotency_key,
        request_fingerprint: &fingerprint,
    };
    // A recorded create is replayed as before; only a new one is refused.
    if asks_for_mounts {
        let admission = store
            .begin_operation_admission(org_id, ApiProduct::Native, &idempotency)
            .await?;
        match admission.observation().clone() {
            ObservePublicOperationIdempotency::Existing(operation_id) => {
                admission.finish().await?;
                if let Some(context) = &federated_create {
                    store
                        .renew_queued_native_create_grant(
                            org_id,
                            actor_user_id,
                            operation_id,
                            context,
                        )
                        .await?;
                }
                return sandbox_operation_response(&store, org_id, operation_id).await;
            }
            ObservePublicOperationIdempotency::Conflict { .. } => {
                return Err(PublicApiError::idempotency_conflict(
                    "idempotency key was already used with a different request body",
                ));
            }
            ObservePublicOperationIdempotency::Missing => {
                return Err(PublicApiError::bad_request_with_reason(
                    "mounts is not supported",
                    None,
                    Some("mounts".to_string()),
                ));
            }
        }
    }
    match check_ceiling_or_resolve_existing(
        &store,
        org_id,
        ApiProduct::Native,
        &idempotency,
        request.resources.as_ref(),
        resource_limits,
    )
    .await?
    {
        OverCeilingOutcome::WithinLimits => {}
        OverCeilingOutcome::Existing(operation_id) => {
            if let Some(context) = &federated_create {
                store
                    .renew_queued_native_create_grant(org_id, actor_user_id, operation_id, context)
                    .await?;
            }
            return sandbox_operation_response(&store, org_id, operation_id).await;
        }
        OverCeilingOutcome::Conflict { .. } => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request body",
            ));
        }
        OverCeilingOutcome::Refused(refusal) => {
            return Err(PublicApiError::request_limit(refusal));
        }
    }
    match check_two_label_wildcard_or_resolve_existing(
        &store,
        org_id,
        &idempotency,
        request.network_policy.as_ref(),
    )
    .await?
    {
        TwoLabelWildcardCheckOutcome::Allowed => {}
        TwoLabelWildcardCheckOutcome::Existing(operation_id) => {
            if let Some(context) = &federated_create {
                store
                    .renew_queued_native_create_grant(org_id, actor_user_id, operation_id, context)
                    .await?;
            }
            return sandbox_operation_response(&store, org_id, operation_id).await;
        }
        TwoLabelWildcardCheckOutcome::Conflict => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request body",
            ));
        }
        TwoLabelWildcardCheckOutcome::Refused(refusal) => return Err(refusal),
    }
    let cold_inline = inline;
    let inline = pool_claims
        .as_ref()
        .and_then(|claims| claims.inline.clone());
    let plan = match pool_claims.as_ref().map(|claims| claims.controller) {
        None => NativeCreatePoolPlan::Unclaimed(AdmissionClaimOutcome::Disabled),
        Some(controller) => {
            let controller_request = controller_create_request(request.clone(), None);
            match controller
                .plan_admission_pool_claim(db, org_id, &controller_request)
                .await
            {
                AdmissionPoolPlan::Eligible {
                    template_release_id,
                } => NativeCreatePoolPlan::Claim {
                    controller,
                    template_release_id,
                },
                AdmissionPoolPlan::TemplateMiss => {
                    NativeCreatePoolPlan::Unclaimed(AdmissionClaimOutcome::Miss)
                }
                AdmissionPoolPlan::Ineligible => {
                    NativeCreatePoolPlan::Unclaimed(AdmissionClaimOutcome::Ineligible)
                }
            }
        }
    };

    let metric_client_id =
        crate::public_sandbox_operations::native_create_client_attribution_enabled()
            .then(request_client_id)
            .filter(|client_id| *client_id != ClientIdTag::UNKNOWN)
            .map(|client_id| client_id.as_str().to_owned());
    let fresh_sandbox_id = PublicSandboxId::new();
    // Every create this route records is built here, just before the store
    // call that records it, so each is admitted for the ID it carries.
    let create =
        |sandbox_id: PublicSandboxId, sandbox_id_string, pool_claim: Option<AdmissionPoolClaim>| {
            admit_user_lifecycle(sandbox_id.into(), UserLifecycleRequest::Create);
            CreatePublicOperation {
                org_id,
                actor_user_id: Some(actor_user_id),
                api_product: ApiProduct::Native,
                kind: OperationKind::CreateSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(sandbox_id_string),
                payload_json: CreateSandboxOperationPayload {
                    sandbox_id,
                    request: request.clone(),
                    metric_client_id: metric_client_id.clone(),
                    // Placement is operator-only (admin surface); the public API never pins.
                    node_pool: None,
                    federated_create: federated_create.clone(),
                    pool_claim: pool_claim.map(|claim| claim.claim.into()),
                    requested_by_user_id: None,
                    tenant,
                }
                .into_json(),
                idempotency: Some(idempotency.clone()),
                traceparent: crate::public_operations::request_traceparent(),
            }
        };

    // A create recorded claimed, committed and running inline.
    let mut inline_start = None;
    let (sandbox_id, outcome, result) = match plan {
        NativeCreatePoolPlan::Unclaimed(outcome) => {
            let sandbox_id_string = fresh_sandbox_id.to_string();
            let result = create_unclaimed_operation(
                &store,
                &idempotency,
                sandbox_quota,
                create(fresh_sandbox_id, &sandbox_id_string, None),
                cold_inline,
            )
            .await?;
            (fresh_sandbox_id, outcome, result)
        }
        NativeCreatePoolPlan::Claim {
            controller,
            template_release_id,
        } => {
            // Take the idempotency lock before touching the pool: a retry or
            // a conflicting reuse of the key answers without claiming, and a
            // concurrent same-key request waits here until this one commits.
            let mut admission = store
                .begin_operation_admission(org_id, ApiProduct::Native, &idempotency)
                .await?;
            // A retry or a conflict records no create, so its outcome is
            // never counted.
            match admission.observation().clone() {
                ObservePublicOperationIdempotency::Existing(operation_id) => {
                    admission.finish().await?;
                    if let Some(inline) = &inline {
                        inline
                            .runner
                            .refuse(InlineAdmissionPath::WarmPoolCreate, InlineRefusal::Replay);
                    }
                    (
                        fresh_sandbox_id,
                        AdmissionClaimOutcome::Hit,
                        CreatePublicOperationResult::Existing(operation_id),
                    )
                }
                ObservePublicOperationIdempotency::Conflict {
                    operation_id,
                    expected_fingerprint,
                } => {
                    drop(admission);
                    (
                        fresh_sandbox_id,
                        AdmissionClaimOutcome::Hit,
                        CreatePublicOperationResult::IdempotencyConflict {
                            operation_id,
                            expected_fingerprint,
                        },
                    )
                }
                ObservePublicOperationIdempotency::Missing => {
                    // Before the claim, so a refused create never takes a
                    // slot and one waiting for its quota lock holds none.
                    if let Some(quota) = sandbox_quota {
                        admit_within_sandbox_quota(&mut admission, quota).await?;
                    }
                    match controller
                        .claim_admission_pool_slot(admission.transaction(), template_release_id)
                        .await
                    {
                        // The create's public ID is the slot's reserved ID:
                        // the pod the slot booted already runs under it. Only
                        // a newly recorded create keeps the claim; any other
                        // result rolls it back with the transaction.
                        Ok(Some(claim)) => {
                            let sandbox_id = PublicSandboxId::from(claim.sandbox_id);
                            let sandbox_id_string = sandbox_id.to_string();
                            let input = create(sandbox_id, &sandbox_id_string, Some(claim));
                            // Without a permit, or with the org at its
                            // inline limit, the create is recorded queued,
                            // as with the kill switch off.
                            let result = if let Some(inline) = &inline {
                                let path = InlineAdmissionPath::WarmPoolCreate;
                                match admission
                                    .create_claimed_or_roll_back(
                                        input,
                                        inline.runner.claim_offer(path),
                                    )
                                    .await?
                                {
                                    CreateInlinePublicOperationResult::Claimed(claim) => {
                                        let operation_id = claim.operation().id;
                                        inline_start =
                                            Some(inline.start(store.clone(), claim).await?);
                                        CreatePublicOperationResult::Created(operation_id)
                                    }
                                    CreateInlinePublicOperationResult::Queued(
                                        operation_id,
                                        reason,
                                    ) => {
                                        inline.runner.refuse_queued(path, reason);
                                        CreatePublicOperationResult::Created(operation_id)
                                    }
                                    CreateInlinePublicOperationResult::NotCreated(result) => result,
                                }
                            } else {
                                let result = admission.create_or_roll_back(input).await?;
                                count_not_offered(
                                    InlineAdmissionPath::WarmPoolCreate,
                                    OperationKind::CreateSandbox,
                                    InlineRefusal::EnvOff,
                                    &result,
                                );
                                result
                            };
                            (sandbox_id, AdmissionClaimOutcome::Hit, result)
                        }
                        Ok(None) => {
                            let sandbox_id_string = fresh_sandbox_id.to_string();
                            let result = admission
                                .create_or_roll_back(create(
                                    fresh_sandbox_id,
                                    &sandbox_id_string,
                                    None,
                                ))
                                .await?;
                            (fresh_sandbox_id, AdmissionClaimOutcome::Miss, result)
                        }
                        Err(error) => {
                            // A failed statement aborts the transaction, so
                            // give it up and record the create cold.
                            tracing::warn!(
                                %error,
                                "warm-pool claim at admission failed; admitting the create cold"
                            );
                            drop(admission);
                            let sandbox_id_string = fresh_sandbox_id.to_string();
                            let result = create_unclaimed_operation(
                                &store,
                                &idempotency,
                                sandbox_quota,
                                create(fresh_sandbox_id, &sandbox_id_string, None),
                                cold_inline,
                            )
                            .await?;
                            (fresh_sandbox_id, AdmissionClaimOutcome::Miss, result)
                        }
                    }
                }
            }
        }
    };

    let mut response = match result {
        CreatePublicOperationResult::Created(operation_id) => {
            crate::metrics::warm_pool::admission_claim(outcome);
            // The path names no sandbox yet; the request span learns it here.
            pplx_space_sandbox_grpc::record_sandbox_id(
                &tracing::Span::current(),
                &sandbox_id.to_string(),
            );
            SandboxOperationResponse {
                operation_id,
                sandbox_id,
                operation: None,
            }
        }
        CreatePublicOperationResult::Existing(operation_id) => {
            if let Some(context) = &federated_create {
                store
                    .renew_queued_native_create_grant(org_id, actor_user_id, operation_id, context)
                    .await?;
            }
            sandbox_operation_response(&store, org_id, operation_id).await?
        }
        CreatePublicOperationResult::IdempotencyConflict { .. } => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request body",
            ));
        }
        CreatePublicOperationResult::AdmissionDenied => return Err(PublicApiError::internal()),
    };

    if let Some((inline, started)) = inline.zip(inline_start)
        && inline.wait(started).await
    {
        response.operation = finished_operation(&store, org_id, response.operation_id).await?;
    }

    Ok(response)
}

/// The record of an operation that already reached a terminal state, so the
/// create can answer with its outcome instead of asking the client to poll.
/// A retryable outcome released back to the dispatcher is still queued and
/// answers as before.
async fn finished_operation(
    store: &PublicOperationStore,
    org_id: OrgId,
    operation_id: OperationId,
) -> Result<Option<PublicOperationRecord>, PublicApiError> {
    Ok(store
        .fetch_operation(org_id, operation_id)
        .await?
        .filter(|operation| {
            matches!(
                operation.state,
                OperationState::Succeeded
                    | OperationState::Failed
                    | OperationState::Canceled
                    | OperationState::Expired
            )
        }))
}

/// Record a native create that takes no warm-pool slot, holding a new one to
/// the caller's quota when it has one. Without a quota or inline execution
/// this is the plain create that predates both.
///
/// With `inline` offering creates for the organization, a new create that is
/// within its quota is recorded through
/// [`PublicOperationAdmission::create_claimed_if_sole_active`] and, once
/// claimed, runs in this process. Its sandbox ID is new, so nothing else is
/// on its queue; only a permit refused or the organization's inline limit can
/// leave it queued. A replay or a key conflict answers exactly as without
/// inline execution, and takes no permit.
async fn create_unclaimed_operation(
    store: &PublicOperationStore,
    idempotency: &CreatePublicOperationIdempotency<'_>,
    sandbox_quota: Option<SandboxQuota>,
    input: CreatePublicOperation<'_>,
    inline: Option<&InlineLifecycle>,
) -> Result<CreatePublicOperationResult, PublicApiError> {
    let org_id = input.org_id;
    let path = InlineAdmissionPath::ColdCreate;
    let kind = OperationKind::CreateSandbox;
    let not_offered = inline.and_then(|inline| inline.offer_refusal(org_id, kind));
    let count = |result: CreatePublicOperationResult| {
        if let Some(refusal) = not_offered {
            count_not_offered(path, kind, refusal, &result);
        }
        result
    };
    let inline = inline.filter(|_| not_offered.is_none());
    if inline.is_none() && sandbox_quota.is_none() {
        return Ok(count(store.create_operation(input).await?));
    }
    let mut admission = store
        .begin_operation_admission(org_id, ApiProduct::Native, idempotency)
        .await?;
    let Some(inline) = inline else {
        if let Some(quota) = sandbox_quota {
            admit_within_sandbox_quota(&mut admission, quota).await?;
        }
        return Ok(count(admission.create(input).await?));
    };
    match admission.observation() {
        ObservePublicOperationIdempotency::Missing => {}
        ObservePublicOperationIdempotency::Existing(_) => {
            inline.refuse_replay(
                org_id,
                OperationKind::CreateSandbox,
                InlineAdmissionPath::ColdCreate,
            );
            return Ok(admission.create(input).await?);
        }
        ObservePublicOperationIdempotency::Conflict { .. } => {
            return Ok(admission.create(input).await?);
        }
    }
    if let Some(quota) = sandbox_quota {
        admit_within_sandbox_quota(&mut admission, quota).await?;
    }
    let offer = match inline.offer(org_id, kind, path) {
        Ok(offer) => offer,
        Err(refusal) => {
            let result = admission.create(input).await?;
            count_not_offered(path, kind, refusal, &result);
            return Ok(result);
        }
    };
    let recorded = admission
        .create_claimed_if_sole_active(input, offer)
        .await?;
    Ok(inline.settle(path, store, recorded).await?)
}

/// Hold a genuinely new create to `quota` in its admission transaction,
/// which then holds the quota locks until it commits; a replay or key
/// conflict passes. Record the create through `admission` next; an error
/// drops it, rolling the transaction back.
pub(super) async fn admit_within_sandbox_quota(
    admission: &mut PublicOperationAdmission,
    quota: SandboxQuota,
) -> Result<(), PublicApiError> {
    match admission.admit_new_create(quota).await? {
        SandboxQuotaOutcome::Admit => Ok(()),
        SandboxQuotaOutcome::Refuse(refusal) => Err(sandbox_quota_refused(refusal)),
        SandboxQuotaOutcome::Contended => Err(PublicApiError::lock_contention()),
    }
}

fn sandbox_quota_refused(refusal: SandboxQuotaRefusal) -> PublicApiError {
    const LIFTS: &str = "it lifts once a delete completes or an in-flight create ends";
    PublicApiError::sandbox_quota_exceeded(match refusal {
        SandboxQuotaRefusal::Org { limit } => {
            format!("organization sandbox limit of {limit} reached; {LIFTS}")
        }
        SandboxQuotaRefusal::Subject { limit } => {
            format!("sandbox limit of {limit} per user reached; {LIFTS}")
        }
    })
}

/// What admission does about a warm-pool slot for one native create.
enum NativeCreatePoolPlan<'a> {
    /// Record it with a fresh ID and no slot, for this reason.
    Unclaimed(AdmissionClaimOutcome),
    /// Claim a ready slot of this release if the create is new.
    Claim {
        controller: &'a SandboxController,
        template_release_id: uuid::Uuid,
    },
}

fn prepare_native_create_request(
    mut request: CreateSandboxRequest,
) -> Result<(CreateSandboxRequest, RequestFingerprint), PublicApiError> {
    let idle_timeout_secs = request
        .idle_timeout_secs()
        .map_err(|error| PublicApiError::bad_request(error.to_string()))?;
    // The fixed bounds only: the deployment's ceiling applies once the
    // create is known to be new (see `check_ceiling_or_resolve_existing`).
    pplx_space_public_api::limits::validate_create_request(&request, ResourceLimits::default())
        .map_err(PublicApiError::request_limit)?;
    if let Some(policy) = &request.network_policy {
        crate::controllers::ensure_no_egress_forward_rules(policy, PublicApiError::bad_request)?;
    }
    if let Some(guest_config) = &request.guest_config {
        let runtime = request
            .runtime
            .unwrap_or(pplx_space_execution_spec::RuntimeKind::Firecracker);
        pplx_space_guest_config::admit_guest_config(
            guest_config,
            pplx_space_guest_config::create_environment(runtime),
        )
        .map_err(|err| PublicApiError::bad_request(format!("guest_config rejected: {err}")))?;
    }
    // Hash the parsed client request before applying server defaults. This keeps
    // idempotent retries stable across rolling deploys where older API replicas
    // still hash the omitted policy as null.
    let fingerprint = request_fingerprint(&request)?;
    if let Some(timeout_secs) = idle_timeout_secs {
        let auto_pause = request.idle_action != Some(SandboxIdleAction::Delete);
        request.auto_lifecycle = Some(crate::e2b::access_idle_policy(
            timeout_secs,
            auto_pause,
            auto_pause,
        ));
        request.idle_timeout = None;
        request.idle_action = None;
    }
    Ok((with_native_create_defaults(request), fingerprint))
}

fn with_native_create_defaults(mut request: CreateSandboxRequest) -> CreateSandboxRequest {
    request.auto_lifecycle.get_or_insert_with(|| {
        crate::e2b::access_idle_policy(DEFAULT_NATIVE_IDLE_TIMEOUT_SECS, true, false)
    });
    request
}

pub async fn list_sandboxes(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    actor: Option<Extension<AuthUser>>,
    federated: Option<Extension<AuthFederatedOwner>>,
    Query(query): Query<ListSandboxesQuery>,
) -> Result<Json<PublicPage<PublicSandbox>>, PublicApiError> {
    let limit = query.limit();
    let cursor = query.cursor_parts()?;
    let subject_id = federated
        .map(|_| {
            actor
                .map(|Extension(AuthUser(actor))| actor.id)
                .ok_or_else(PublicApiError::internal)
        })
        .transpose()?;
    let rows = fetch_sandboxes_page(
        &state.pool,
        org.id,
        subject_id,
        cursor,
        limit,
        state.sandbox_controller.list_page_max_bytes,
    )
    .await
    .map_err(database_error)?;
    Ok(Json(sandboxes_page(rows, limit)?))
}

pub async fn get_sandbox(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(sandbox_id): Path<String>,
) -> Result<Json<PublicSandbox>, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    Ok(Json(
        read_public_sandbox(&state.pool, org.id, sandbox_id).await?,
    ))
}

pub(crate) async fn read_public_sandbox(
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
) -> Result<PublicSandbox, PublicApiError> {
    let Some(sandbox) = fetch_public_sandbox(db, org_id, sandbox_id)
        .await
        .map_err(database_error)?
    else {
        return Err(PublicApiError::not_found("sandbox not found"));
    };
    public_sandbox_from_row(sandbox)
}

pub async fn get_sandbox_stats(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(sandbox_id): Path<String>,
) -> Result<Json<SandboxStatsResponse>, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    let Some(sandbox) = fetch_sandbox(&state.pool, sandbox_id.into())
        .await
        .map_err(database_error)?
    else {
        return Err(PublicApiError::not_found("sandbox not found"));
    };
    if sandbox.org_id != org.id {
        return Err(PublicApiError::not_found("sandbox not found"));
    }
    let stats = state
        .sandbox_controller
        .stats(&state.pool, &sandbox, sandbox_id.into())
        .await
        .map_err(controller_error)?;
    Ok(Json(public_stats_response(sandbox_id, stats)))
}

pub async fn stream_sandbox_metrics(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Path(sandbox_id): Path<String>,
) -> Result<Response, PublicApiError> {
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    let Some(sandbox) = fetch_sandbox(&state.pool, sandbox_id.into())
        .await
        .map_err(database_error)?
    else {
        return Err(PublicApiError::not_found("sandbox not found"));
    };
    if sandbox.org_id != org.id {
        return Err(PublicApiError::not_found("sandbox not found"));
    }

    let stream = sandbox_metrics_stream(state, sandbox, sandbox_id);
    Ok(Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response())
}

struct SandboxMetricsStreamState {
    state: AppState,
    sandbox: Sandbox,
    sandbox_id: PublicSandboxId,
    sleep_before_fetch: bool,
    finished: bool,
}

fn sandbox_metrics_stream(
    state: AppState,
    sandbox: Sandbox,
    sandbox_id: PublicSandboxId,
) -> impl futures_core::Stream<Item = Result<Event, Infallible>> {
    futures_util::stream::unfold(
        SandboxMetricsStreamState {
            state,
            sandbox,
            sandbox_id,
            sleep_before_fetch: false,
            finished: false,
        },
        |mut stream| async move {
            if stream.finished {
                return None;
            }
            if stream.sleep_before_fetch {
                tokio::time::sleep(SANDBOX_METRICS_STREAM_INTERVAL).await;
            }
            stream.sleep_before_fetch = true;

            let event = match stream
                .state
                .sandbox_controller
                .stats(
                    &stream.state.pool,
                    &stream.sandbox,
                    stream.sandbox_id.into(),
                )
                .await
                .map_err(controller_error)
                .map(|stats| public_stats_response(stream.sandbox_id, stats))
            {
                Ok(stats) => Event::default()
                    .event("metrics")
                    .data(serde_json::to_string(&stats).unwrap_or_else(|_| "{}".to_string())),
                Err(_error) => {
                    stream.finished = true;
                    Event::default().event("error").data(
                        serde_json::json!({
                            "code": PublicErrorCode::ServiceUnavailable.as_str(),
                            "message": "sandbox metrics stream failed",
                            "retryable": true,
                        })
                        .to_string(),
                    )
                }
            };

            Some((Ok(event), stream))
        },
    )
}

/// Builds a page from the rows `fetch_sandboxes_page` returned: at most
/// `limit` sandboxes, with a cursor when more follow them.
fn sandboxes_page(
    rows: Vec<PublicSandboxRow>,
    limit: u16,
) -> Result<PublicPage<PublicSandbox>, PublicApiError> {
    let ListPage { rows, has_more } =
        ListPage::from_rows(rows, usize::from(limit), |row| row.has_next);
    let next_cursor = if has_more {
        rows.last()
            .map(|sandbox| sandbox_cursor(sandbox.created_at, sandbox.id))
            .transpose()?
    } else {
        None
    };
    let data = rows
        .into_iter()
        .map(public_sandbox_from_row)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(PublicPage { data, next_cursor })
}

pub async fn update_sandbox(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    headers: HeaderMap,
    Path(sandbox_id): Path<String>,
    PublicJson(request): PublicJson<UpdateSandboxRequest>,
) -> Result<(StatusCode, Json<SandboxOperationResponse>), PublicApiError> {
    let idempotency_key = idempotency_key(&headers)?;
    validate_update_request(&request)?;
    let sandbox_id = parse_public_sandbox_id(&sandbox_id)?;
    ensure_sandbox_owner(&state.pool, org.id, sandbox_id).await?;
    let fingerprint = update_request_fingerprint(sandbox_id, &request)?;
    let sandbox_id_string = sandbox_id.to_string();

    let store = PublicOperationStore::new(state.pool.clone());
    let idempotency = CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Patch,
        path_template: OperationPathTemplate::new(UPDATE_SANDBOX_PATH_TEMPLATE),
        key: &idempotency_key,
        request_fingerprint: &fingerprint,
    };
    match check_ceiling_or_resolve_existing(
        &store,
        org.id,
        ApiProduct::Native,
        &idempotency,
        request.resources.as_ref(),
        state.sandbox_resource_limits,
    )
    .await?
    {
        OverCeilingOutcome::WithinLimits => {}
        OverCeilingOutcome::Existing(operation_id) => {
            let response = sandbox_operation_response(&store, org.id, operation_id).await?;
            return Ok((StatusCode::ACCEPTED, Json(response)));
        }
        OverCeilingOutcome::Conflict { .. } => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request",
            ));
        }
        OverCeilingOutcome::Refused(refusal) => {
            return Err(PublicApiError::request_limit(refusal));
        }
    }
    let updated_policy = match &request.network_policy {
        Some(pplx_space_public_api::SandboxNetworkPolicyPatch::Set { policy }) => Some(policy),
        Some(pplx_space_public_api::SandboxNetworkPolicyPatch::InheritTemplateDefault) | None => {
            None
        }
    };
    match check_two_label_wildcard_or_resolve_existing(&store, org.id, &idempotency, updated_policy)
        .await?
    {
        TwoLabelWildcardCheckOutcome::Allowed => {}
        TwoLabelWildcardCheckOutcome::Existing(operation_id) => {
            let response = sandbox_operation_response(&store, org.id, operation_id).await?;
            return Ok((StatusCode::ACCEPTED, Json(response)));
        }
        TwoLabelWildcardCheckOutcome::Conflict => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request",
            ));
        }
        TwoLabelWildcardCheckOutcome::Refused(refusal) => return Err(refusal),
    }
    let payload_json = UpdateSandboxOperationPayload {
        sandbox_id,
        request,
        legacy_guest_config: None,
    }
    .into_json();
    let result = store
        .create_operation(CreatePublicOperation {
            org_id: org.id,
            actor_user_id: Some(actor.id),
            api_product: ApiProduct::Native,
            kind: OperationKind::UpdateSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&sandbox_id_string),
            payload_json,
            idempotency: Some(idempotency),
            traceparent: crate::public_operations::request_traceparent(),
        })
        .await?;

    let response = match result {
        CreatePublicOperationResult::Created(operation_id) => SandboxOperationResponse {
            operation_id,
            sandbox_id,
            operation: None,
        },
        CreatePublicOperationResult::Existing(operation_id) => {
            sandbox_operation_response(&store, org.id, operation_id).await?
        }
        CreatePublicOperationResult::IdempotencyConflict { .. } => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request",
            ));
        }
        CreatePublicOperationResult::AdmissionDenied => return Err(PublicApiError::internal()),
    };

    Ok((StatusCode::ACCEPTED, Json(response)))
}

type SandboxActionAuth = (
    Extension<AuthOrg>,
    Extension<AuthUser>,
    Option<Extension<crate::middleware::auth::AuthFederatedOwner>>,
    Option<Extension<super::owner_scope::AuthorizedSandbox>>,
    Extension<Tenant>,
);

pub async fn apply_custom_sandbox_action(
    State(state): State<AppState>,
    (Extension(AuthOrg(org)), Extension(AuthUser(actor)), federated, authorized, Extension(tenant)): SandboxActionAuth,
    headers: HeaderMap,
    Path(sandbox_id_and_action): Path<String>,
    body: Bytes,
) -> Result<Response, PublicApiError> {
    if let Some(sandbox_id) = sandbox_id_and_action.strip_suffix(":set_timeout") {
        return super::timeout::set_timeout(&state, org.id, sandbox_id, &headers, &body)
            .await
            .map(IntoResponse::into_response);
    }
    if let Some(sandbox_id) = sandbox_id_and_action.strip_suffix(":fork") {
        return super::fork::fork_sandbox(
            &state,
            org.id,
            actor.id,
            federated.as_ref().map(|Extension(owner)| owner),
            authorized,
            tenant,
            sandbox_id,
            &headers,
            &body,
        )
        .await
        .map(IntoResponse::into_response);
    }
    let (sandbox_id, action) = parse_action_segment(&sandbox_id_and_action, |operation| {
        crate::routes::hidden_operations::visible(&state, org.id, operation)
    })?;
    let rollback = rollback_request(action, &body)?;
    enqueue_lifecycle_operation(
        &state.pool,
        Some(&state.inline_lifecycle),
        org.id,
        actor.id,
        headers,
        sandbox_id,
        action,
        rollback,
    )
    .await
    .map(IntoResponse::into_response)
}

pub async fn delete_sandbox(
    State(state): State<AppState>,
    Extension(AuthOrg(org)): Extension<AuthOrg>,
    Extension(AuthUser(actor)): Extension<AuthUser>,
    headers: HeaderMap,
    Path(sandbox_id): Path<String>,
) -> Result<(StatusCode, Json<SandboxOperationResponse>), PublicApiError> {
    enqueue_lifecycle_operation(
        &state.pool,
        None,
        org.id,
        actor.id,
        headers,
        &sandbox_id,
        SandboxLifecycleAction::Delete,
        None,
    )
    .await
}

#[derive(Debug, Deserialize)]
pub struct ListSandboxesQuery {
    cursor: Option<String>,
    limit: Option<u16>,
}

impl ListSandboxesQuery {
    fn cursor_parts(&self) -> Result<Option<(OffsetDateTime, SandboxId)>, PublicApiError> {
        let Some(cursor) = self.cursor.as_deref() else {
            return Ok(None);
        };
        let cursor = decode_cursor(CursorKind::Sandbox, cursor)?;
        parse_sandbox_cursor(&cursor).map(Some)
    }

    const fn limit(&self) -> u16 {
        match self.limit {
            Some(0) | None => DEFAULT_SANDBOX_LIST_LIMIT,
            Some(limit) if limit > MAX_SANDBOX_LIST_LIMIT => MAX_SANDBOX_LIST_LIMIT,
            Some(limit) => limit,
        }
    }
}

pub(super) async fn delete_replay_in_owner_scope(
    db: &Db,
    org_id: OrgId,
    subject_id: Option<UserId>,
    headers: &HeaderMap,
    sandbox_id: PublicSandboxId,
) -> Result<bool, PublicApiError> {
    if !headers.contains_key("idempotency-key") {
        return Ok(false);
    }
    let key = idempotency_key(headers)?;
    let action = SandboxLifecycleAction::Delete;
    let fingerprint = lifecycle_request_fingerprint(sandbox_id, action, None)?;
    let store = PublicOperationStore::new(db.clone());
    let observation = store
        .observe_operation_idempotency(
            org_id,
            ApiProduct::Native,
            &CreatePublicOperationIdempotency {
                method: lifecycle_method(action),
                path_template: lifecycle_path_template(action),
                key: &key,
                request_fingerprint: &fingerprint,
            },
        )
        .await?;
    match observation {
        ObservePublicOperationIdempotency::Existing(operation_id) => Ok(store
            .operation_in_owner_scope(org_id, subject_id, operation_id)
            .await?),
        ObservePublicOperationIdempotency::Missing
        | ObservePublicOperationIdempotency::Conflict { .. } => Ok(false),
    }
}

/// Record a lifecycle action. With `inline`, a wake, resume or start that
/// [`InlineLifecycle`] offers for inline execution, and that admission
/// claims, runs in this process; anything else is recorded queued for the
/// dispatcher. The response is the same 202 either way.
#[expect(
    clippy::too_many_arguments,
    reason = "the lifecycle action's request-scoped inputs; bundling them only moves the list"
)]
async fn enqueue_lifecycle_operation(
    db: &Db,
    inline: Option<&InlineLifecycle>,
    org_id: OrgId,
    actor_user_id: UserId,
    headers: HeaderMap,
    sandbox_id: &str,
    action: SandboxLifecycleAction,
    rollback: Option<RollbackSandboxRequest>,
) -> Result<(StatusCode, Json<SandboxOperationResponse>), PublicApiError> {
    let idempotency_key = idempotency_key(&headers)?;
    let sandbox_id = parse_public_sandbox_id(sandbox_id)?;
    let fingerprint = lifecycle_request_fingerprint(sandbox_id, action, rollback.as_ref())?;
    let store = PublicOperationStore::new(db.clone());
    let idempotency = CreatePublicOperationIdempotency {
        method: lifecycle_method(action),
        path_template: lifecycle_path_template(action),
        key: &idempotency_key,
        request_fingerprint: &fingerprint,
    };
    let mut admission = store
        .begin_operation_admission(org_id, ApiProduct::Native, &idempotency)
        .await?;
    // A completed DELETE outlives its sandbox. The tenant-scoped operation and
    // request fingerprint authorize replay; only new intent needs a live target.
    match admission.observation() {
        ObservePublicOperationIdempotency::Existing(operation_id) => {
            let operation_id = *operation_id;
            admission.finish().await?;
            if let Some(inline) = inline {
                inline.refuse_replay(
                    org_id,
                    action.operation_kind(),
                    InlineAdmissionPath::LifecycleAction,
                );
            }
            let response = sandbox_operation_response(&store, org_id, operation_id).await?;
            return Ok((StatusCode::ACCEPTED, Json(response)));
        }
        ObservePublicOperationIdempotency::Conflict { .. } => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request",
            ));
        }
        ObservePublicOperationIdempotency::Missing => {}
    }
    // A create can answer before its sandbox has a row. A delete in between
    // cancels or waits for that create, so it must not miss it.
    let found = if action == SandboxLifecycleAction::Delete {
        admission
            .delete_target_belongs_to_org(sandbox_id, org_id)
            .await?
    } else {
        admission
            .sandbox_belongs_to_org(SandboxId::from_uuid(sandbox_id.as_uuid()), org_id)
            .await?
    };
    if !found {
        return Err(PublicApiError::not_found("sandbox not found"));
    }
    admit_user_lifecycle(sandbox_id.into(), UserLifecycleRequest::from(action));
    let sandbox_id_string = sandbox_id.to_string();
    let payload_json = SandboxLifecycleOperationPayload {
        sandbox_id,
        action,
        rollback,
        wake_activity: None,
        delete_if_idle: None,
    }
    .into_json();
    let input = CreatePublicOperation {
        org_id,
        actor_user_id: Some(actor_user_id),
        api_product: ApiProduct::Native,
        kind: action.operation_kind(),
        target_type: Some(OperationTargetType::Sandbox),
        target_id: Some(&sandbox_id_string),
        payload_json,
        idempotency: Some(idempotency),
        traceparent: crate::public_operations::request_traceparent(),
    };
    let wake = action == SandboxLifecycleAction::Wake;
    let path = InlineAdmissionPath::LifecycleAction;
    let kind = input.kind;
    let offered = inline.map(|inline| {
        inline
            .offer(org_id, kind, path)
            .map(|offer| (inline, offer))
    });
    let result = match offered {
        None | Some(Err(_)) => {
            let result = if wake {
                admission.create_or_join_active_wake(input).await?
            } else {
                admission.create(input).await?
            };
            if let Some(Err(refusal)) = offered {
                count_not_offered(path, kind, refusal, &result);
            }
            result
        }
        Some(Ok((inline, offer))) => {
            let recorded = if wake {
                admission
                    .create_or_join_active_wake_claimed_if_sole_active(input, offer)
                    .await?
            } else {
                admission
                    .create_claimed_if_sole_active(input, offer)
                    .await?
            };
            inline.settle(path, &store, recorded).await?
        }
    };

    let response = match result {
        CreatePublicOperationResult::Created(operation_id) => SandboxOperationResponse {
            operation_id,
            sandbox_id,
            operation: None,
        },
        CreatePublicOperationResult::Existing(operation_id) => {
            sandbox_operation_response(&store, org_id, operation_id).await?
        }
        CreatePublicOperationResult::IdempotencyConflict { .. } => {
            return Err(PublicApiError::idempotency_conflict(
                "idempotency key was already used with a different request",
            ));
        }
        CreatePublicOperationResult::AdmissionDenied => {
            return Err(PublicApiError::internal());
        }
    };

    Ok((StatusCode::ACCEPTED, Json(response)))
}

/// `visible` decides whether the caller may use an action's operation; a
/// hidden one answers exactly as an unknown action does.
fn parse_action_segment(
    value: &str,
    visible: impl FnOnce(native_routes::NativeOperation) -> bool,
) -> Result<(&str, SandboxLifecycleAction), PublicApiError> {
    let Some((sandbox_id, action)) = value.rsplit_once(':') else {
        return Err(PublicApiError::bad_request(
            "sandbox action path must use /v1/sandboxes/{sandbox_id}:action",
        ));
    };
    if sandbox_id.is_empty() || action.is_empty() {
        return Err(PublicApiError::bad_request("invalid sandbox action path"));
    }
    // Request-side input: unknown actions must stay rejected even though the
    // response-side vocabulary is open.
    let action = SandboxLifecycleAction::parse_known(action)
        .map_err(|_| PublicApiError::bad_request("invalid sandbox action"))?;
    if action == SandboxLifecycleAction::Delete {
        return Err(PublicApiError::bad_request(
            "delete uses DELETE /v1/sandboxes/{sandbox_id}",
        ));
    }
    if !visible(lifecycle_operation(action)) {
        return Err(PublicApiError::bad_request("invalid sandbox action"));
    }
    Ok((sandbox_id, action))
}

fn rollback_request(
    action: SandboxLifecycleAction,
    body: &[u8],
) -> Result<Option<RollbackSandboxRequest>, PublicApiError> {
    parse_rollback_body(action, body)
        .map_err(|error| PublicApiError::bad_request(error.to_string()))
}

async fn ensure_sandbox_owner(
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
) -> Result<(), PublicApiError> {
    let found =
        pplx_space_sandbox_store::row_reads::org_owns(db, SandboxId::from(sandbox_id), org_id)
            .await
            .map_err(database_error)?;
    if !found {
        return Err(PublicApiError::not_found("sandbox not found"));
    }
    Ok(())
}

async fn fetch_public_sandbox(
    db: &Db,
    org_id: OrgId,
    sandbox_id: PublicSandboxId,
) -> Result<Option<PublicSandboxRow>, pplx_space_postgres_pool::DbError> {
    sandbox_listing::public::by_id(db, SandboxId::from(sandbox_id), org_id).await
}

async fn fetch_sandboxes_page(
    db: &Db,
    org_id: OrgId,
    subject_id: Option<UserId>,
    cursor: Option<(OffsetDateTime, SandboxId)>,
    limit: u16,
    max_bytes: i64,
) -> Result<Vec<PublicSandboxRow>, pplx_space_postgres_pool::DbError> {
    sandbox_listing::public::page(
        db,
        org_id,
        subject_id,
        &PageWalk {
            after: cursor,
            max_rows: i64::from(limit) + 1,
            max_bytes,
            row_overhead_bytes: SANDBOX_LIST_ROW_OVERHEAD_BYTES,
        },
    )
    .await
}

async fn sandbox_operation_response(
    store: &PublicOperationStore,
    org_id: OrgId,
    operation_id: OperationId,
) -> Result<SandboxOperationResponse, PublicApiError> {
    let operation = store
        .fetch_operation(org_id, operation_id)
        .await?
        .ok_or_else(PublicApiError::internal)?;
    let target_id = operation
        .target_id
        .as_deref()
        .ok_or_else(PublicApiError::internal)?;
    let sandbox_id = parse_public_sandbox_id(target_id)?;
    Ok(SandboxOperationResponse {
        operation_id,
        sandbox_id,
        operation: None,
    })
}

/// Checks an update against the fixed bounds. The deployment's ceiling
/// applies once the update is known to be new (see
/// `check_ceiling_or_resolve_existing`).
fn validate_update_request(request: &UpdateSandboxRequest) -> Result<(), PublicApiError> {
    if request
        .resources
        .as_ref()
        .and_then(|resources| resources.disk_mib)
        .is_some()
    {
        return Err(PublicApiError::bad_request(
            "disk_mib is not mutable in place; recreate or restore the sandbox with the new disk size",
        ));
    }
    if let Some(pplx_space_public_api::SandboxNetworkPolicyPatch::Set { policy }) =
        &request.network_policy
    {
        crate::controllers::ensure_no_egress_forward_rules(policy, PublicApiError::bad_request)?;
    }
    pplx_space_public_api::limits::validate_update_request(request, ResourceLimits::default())
        .map_err(PublicApiError::request_limit)
}

enum TwoLabelWildcardCheckOutcome {
    Allowed,
    Existing(OperationId),
    Conflict,
    Refused(PublicApiError),
}

/// Checks the deployment-toggled two-label wildcard switch only for new
/// operations so an exact retry still replays its recorded operation after an
/// operator turns the switch off.
async fn check_two_label_wildcard_or_resolve_existing(
    store: &PublicOperationStore,
    org_id: OrgId,
    idempotency: &CreatePublicOperationIdempotency<'_>,
    policy: Option<&pplx_space_net_common::NetworkPolicyV1>,
) -> Result<TwoLabelWildcardCheckOutcome, PublicApiError> {
    let Some(policy) = policy else {
        return Ok(TwoLabelWildcardCheckOutcome::Allowed);
    };
    let Err(refusal) = crate::controllers::ensure_two_label_wildcard_domains_allowed(
        policy,
        PublicApiError::bad_request,
    ) else {
        return Ok(TwoLabelWildcardCheckOutcome::Allowed);
    };
    let admission = store
        .begin_operation_admission(org_id, ApiProduct::Native, idempotency)
        .await?;
    match admission.observation().clone() {
        ObservePublicOperationIdempotency::Existing(operation_id) => {
            admission.finish().await?;
            Ok(TwoLabelWildcardCheckOutcome::Existing(operation_id))
        }
        ObservePublicOperationIdempotency::Conflict { .. } => {
            drop(admission);
            Ok(TwoLabelWildcardCheckOutcome::Conflict)
        }
        ObservePublicOperationIdempotency::Missing => {
            drop(admission);
            Ok(TwoLabelWildcardCheckOutcome::Refused(refusal))
        }
    }
}

pub(super) fn request_fingerprint(
    request: &impl serde::Serialize,
) -> Result<RequestFingerprint, PublicApiError> {
    let bytes = serde_json::to_vec(request).map_err(|error| {
        tracing::error!(error = %error, "failed to serialize public create request");
        PublicApiError::internal()
    })?;
    let digest = Sha256::digest(bytes);
    RequestFingerprint::parse(hex::encode(digest)).map_err(|error| {
        tracing::error!(error = %error, "failed to build public request fingerprint");
        PublicApiError::internal()
    })
}

fn update_request_fingerprint(
    sandbox_id: PublicSandboxId,
    request: &UpdateSandboxRequest,
) -> Result<RequestFingerprint, PublicApiError> {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "sandbox_id": sandbox_id.to_string(),
        "request": request,
    }))
    .map_err(|error| {
        tracing::error!(error = %error, "failed to serialize public update sandbox request fingerprint");
        PublicApiError::internal()
    })?;
    let digest = Sha256::digest(bytes);
    RequestFingerprint::parse(hex::encode(digest)).map_err(|error| {
        tracing::error!(error = %error, "failed to build public update sandbox request fingerprint");
        PublicApiError::internal()
    })
}

pub(super) fn lifecycle_request_fingerprint(
    sandbox_id: PublicSandboxId,
    action: SandboxLifecycleAction,
    rollback: Option<&RollbackSandboxRequest>,
) -> Result<RequestFingerprint, PublicApiError> {
    let bytes = serde_json::to_vec(&serde_json::json!({
        "sandbox_id": sandbox_id.to_string(),
        "action": action.as_str(),
        "rollback": rollback,
    }))
    .map_err(|error| {
        tracing::error!(error = %error, "failed to serialize public lifecycle request fingerprint");
        PublicApiError::internal()
    })?;
    let digest = Sha256::digest(bytes);
    RequestFingerprint::parse(hex::encode(digest)).map_err(|error| {
        tracing::error!(error = %error, "failed to build public lifecycle request fingerprint");
        PublicApiError::internal()
    })
}

pub(super) fn lifecycle_method(action: SandboxLifecycleAction) -> HttpOperationMethod {
    match action {
        SandboxLifecycleAction::Delete => HttpOperationMethod::Delete,
        _ => HttpOperationMethod::Post,
    }
}

pub(super) fn lifecycle_path_template(action: SandboxLifecycleAction) -> OperationPathTemplate {
    OperationPathTemplate::new(lifecycle_operation(action).path())
}

pub(super) fn lifecycle_operation(
    action: SandboxLifecycleAction,
) -> native_routes::NativeOperation {
    match action {
        SandboxLifecycleAction::Start => native_routes::START_SANDBOX,
        SandboxLifecycleAction::Stop => native_routes::STOP_SANDBOX,
        SandboxLifecycleAction::Pause => native_routes::PAUSE_SANDBOX,
        SandboxLifecycleAction::Resume => native_routes::RESUME_SANDBOX,
        SandboxLifecycleAction::Suspend => native_routes::SUSPEND_SANDBOX,
        SandboxLifecycleAction::Restore => native_routes::RESTORE_SANDBOX,
        SandboxLifecycleAction::Wake => native_routes::WAKE_SANDBOX,
        SandboxLifecycleAction::Kill => native_routes::KILL_SANDBOX,
        SandboxLifecycleAction::Checkpoint => native_routes::CHECKPOINT_SANDBOX,
        SandboxLifecycleAction::EnableSnapshots => native_routes::ENABLE_SANDBOX_SNAPSHOTS,
        SandboxLifecycleAction::DisableSnapshots => native_routes::DISABLE_SANDBOX_SNAPSHOTS,
        SandboxLifecycleAction::Rollback => native_routes::ROLLBACK_SANDBOX,
        SandboxLifecycleAction::Delete => native_routes::DELETE_SANDBOX,
    }
}

/// The one `{sandbox_id}` parser for the native API: `owner_scope` and every
/// handler call it, so a malformed id gets the same 400 whichever rejects it.
/// `sandbox_operation_response` also parses a stored operation's `target_id`
/// with it, so a corrupt stored id answers this 400 too.
pub(super) fn parse_public_sandbox_id(value: &str) -> Result<PublicSandboxId, PublicApiError> {
    PublicSandboxId::from_str(value).map_err(|_| PublicApiError::bad_request("invalid sandbox id"))
}

pub(crate) fn controller_error(error: ControllerError) -> PublicApiError {
    // A lock race is this service's own database, not the sandbox fleet. The
    // status match below cannot tell it from an out-of-capacity 503, so it
    // would attribute it to the cluster or the node.
    if error.is_lock_contention() {
        return PublicApiError::lock_contention();
    }
    let retry_after = error.retry_after_header();
    // The backend's refusal reason, or the one the controller named.
    let error_reason = error.error_reason();
    let public = match error.status() {
        StatusCode::BAD_REQUEST => PublicApiError::bad_request(error.to_string()),
        StatusCode::FORBIDDEN => PublicApiError::forbidden(error.to_string()),
        StatusCode::NOT_FOUND => PublicApiError::not_found(error.to_string()),
        StatusCode::CONFLICT => PublicApiError::conflict(error.to_string()),
        StatusCode::PRECONDITION_FAILED => PublicApiError::failed_precondition(error.to_string()),
        StatusCode::TOO_MANY_REQUESTS => {
            with_retry_after_hint(PublicApiError::rate_limited(error.to_string()), retry_after)
        }
        StatusCode::SERVICE_UNAVAILABLE => with_retry_after_hint(
            PublicApiError::capacity_unavailable(error.to_string()),
            retry_after,
        ),
        status if status.is_server_error() => {
            tracing::warn!(%error, "native sandbox operation failed");
            PublicApiError::internal()
        }
        _ => PublicApiError::internal(),
    };
    public.with_error_reason(error_reason)
}

fn public_sandbox_from_row(sandbox: PublicSandboxRow) -> Result<PublicSandbox, PublicApiError> {
    let state = public_lifecycle_state(&sandbox.lifecycle)?;
    let conditions = sandbox_conditions(&state, &sandbox);
    let failure_code = sandbox
        .has_current_failure
        .then_some(SandboxFailureCode::RuntimeFailure);
    // The deadline is the one the sandbox's node last published, and only a
    // node holding the sandbox's runtime schedules one. A suspended or stopped
    // sandbox keeps the deadline it had when it left its node, so it reports
    // none.
    let resident = matches!(
        state,
        SandboxLifecycleState::Running | SandboxLifecycleState::Paused
    );
    let expires_at = sandbox
        .next_auto_event_at
        .filter(|_| resident)
        .map(OffsetDateTime::from_unix_timestamp)
        .transpose()
        .map_err(|error| {
            tracing::error!(%error, "invalid stored sandbox idle deadline");
            PublicApiError::internal()
        })?;
    // A trailing access-idle delete stage is not projected; report the first.
    let (idle_timeout, idle_action) = match (
        sandbox.auto_lifecycle.stages.first(),
        crate::e2b::lifecycle_config_from_policy(&sandbox.auto_lifecycle),
    ) {
        (Some(stage), Some(config))
            if sandbox.auto_lifecycle.stages.len()
                == 1 + usize::from(config.delete_after_secs.is_some()) =>
        {
            (
                Some(format!("{}s", stage.at)),
                Some(if config.auto_pause {
                    SandboxIdleAction::Suspend
                } else {
                    SandboxIdleAction::Delete
                }),
            )
        }
        _ => (None, None),
    };
    Ok(PublicSandbox {
        id: PublicSandboxId::from(sandbox.id),
        name: sandbox.name,
        state,
        failure_code,
        conditions,
        template: sandbox.template_id,
        template_digest: sandbox.content_hash,
        resources: SandboxResources {
            vcpu: sandbox.vcpu.and_then(|value| u32::try_from(value).ok()),
            memory_mib: sandbox
                .memory_mib
                .and_then(|value| u32::try_from(value).ok()),
            disk_mib: sandbox.disk_mib.and_then(|value| u32::try_from(value).ok()),
        },
        metadata: public_metadata(sandbox.metadata),
        expires_at,
        idle_timeout,
        idle_action,
        created_at: sandbox.created_at,
        updated_at: sandbox.updated_at,
    })
}

/// The public stats shape. Every sandbox-manager field is named, so a field
/// added to the proto must be placed here before this compiles.
fn public_stats_response(
    sandbox_id: PublicSandboxId,
    stats: pplx_space_sbx_mgr_client::proto::StatsResponse,
) -> SandboxStatsResponse {
    let pplx_space_sbx_mgr_client::proto::StatsResponse {
        sandbox_id: _,
        cpu_max,
        memory_max,
        memory_current,
        pids_max,
        pids_current,
        cpu_usage_usec,
        network_tx_bytes,
        network_rx_bytes,
        net_gateway_reachable,
        tcp_active_connections,
        tcp_total_connections,
        udp_active_mappings,
        bytes_forwarded,
        tcp_denied_connections,
    } = stats;
    SandboxStatsResponse {
        sandbox_id,
        cpu_max,
        memory_max,
        memory_current,
        pids_max,
        pids_current,
        cpu_usage_usec,
        network_tx_bytes,
        network_rx_bytes,
        net_gateway_reachable,
        tcp_active_connections,
        tcp_total_connections,
        tcp_denied_connections,
        udp_active_mappings,
        bytes_forwarded,
    }
}

fn public_lifecycle_state(lifecycle: &str) -> Result<SandboxLifecycleState, PublicApiError> {
    let lifecycle = lifecycle.parse::<SandboxLifecycle>().map_err(|error| {
        tracing::error!(%error, "unknown sandbox lifecycle in public sandbox projection");
        PublicApiError::internal()
    })?;
    Ok(project_public_lifecycle_state(lifecycle))
}

fn sandbox_conditions(
    state: &SandboxLifecycleState,
    sandbox: &PublicSandboxRow,
) -> Vec<SandboxCondition> {
    vec![
        SandboxCondition {
            condition_type: SandboxConditionType::Ready,
            status: if state == &SandboxLifecycleState::Running {
                ConditionStatus::True
            } else {
                ConditionStatus::False
            },
            reason: state.to_string(),
            message: if state == &SandboxLifecycleState::Running {
                "sandbox is running".to_string()
            } else {
                "sandbox is not running".to_string()
            },
        },
        SandboxCondition {
            condition_type: SandboxConditionType::NetworkReady,
            status: if sandbox.active_node_id.is_some() {
                ConditionStatus::True
            } else {
                ConditionStatus::Unknown
            },
            reason: sandbox.placement.clone(),
            message: "network readiness follows sandbox placement".to_string(),
        },
    ]
}

fn public_metadata(metadata: ControllerSandboxMetadata) -> PublicSandboxMetadata {
    metadata
        .into_iter()
        .map(|(key, value)| {
            let value = match value {
                SandboxMetadataValue::String(value) => PublicSandboxMetadataValue::String(value),
                SandboxMetadataValue::Number(value) => PublicSandboxMetadataValue::Number(value),
                SandboxMetadataValue::Bool(value) => PublicSandboxMetadataValue::Bool(value),
            };
            (key, value)
        })
        .collect()
}

fn sandbox_cursor(created_at: OffsetDateTime, id: SandboxId) -> Result<PageCursor, PublicApiError> {
    encode_cursor(
        CursorKind::Sandbox,
        format!("{}:{id}", created_at.unix_timestamp_nanos()),
    )
}

fn parse_sandbox_cursor(value: &str) -> Result<(OffsetDateTime, SandboxId), PublicApiError> {
    let Some((created_at, id)) = value.split_once(':') else {
        return Err(PublicApiError::bad_request("invalid cursor"));
    };
    let created_at = created_at
        .parse::<i128>()
        .ok()
        .and_then(|nanos| OffsetDateTime::from_unix_timestamp_nanos(nanos).ok())
        .ok_or_else(|| PublicApiError::bad_request("invalid cursor"))?;
    let id = id
        .parse::<SandboxId>()
        .map_err(|_| PublicApiError::bad_request("invalid cursor"))?;
    Ok((created_at, id))
}

#[cfg(all(test, feature = "kubernetes"))]
pub(crate) mod admission_test_fixture;
mod inline_create;
#[cfg(test)]
mod tests;
