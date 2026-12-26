use pplx_space_accounts::{OrgId, UserId};

use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_accounts::NodeId;
use pplx_space_accounts_store::User;
use pplx_space_events::{
    SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
};
use pplx_space_federated_identity_resolver::MaterializeOwnerError;
use pplx_space_node_model::NodePoolName;
use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_public_api::{
    OperationKind, PublicErrorCode, PublicOperationResult, PublicSandboxId,
    PublicSandboxOperationResult, RollbackSandboxRequest, SandboxLifecycleAction,
    SandboxLifecycleState, SandboxNetworkPolicyPatch as PublicSandboxNetworkPolicyPatch,
    UpdateSandboxRequest as PublicUpdateSandboxRequest,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle, SandboxLifecycleParseError};
use pplx_space_sandbox_store::{
    SandboxMetadata, SandboxMetadataValue as ControllerSandboxMetadataValue,
};
use pplx_space_substrate::controller_error::{
    ControllerError, ControllerRetryAfterCause, SnapshotUploadCheck, SnapshotUploadInFlight,
    TemplateReleaseMiss, db_contention_error,
};
use pplx_space_substrate::metrics::sandbox::api::{
    SandboxApiMetricIdentity, scope_request_client_id,
};
use pplx_space_substrate::{ExecutionActivityKind, fetch_sandbox};
pub use pplx_space_tenant::Tenant;
use serde::{Deserialize, Serialize};
use tracing::Instrument;

use crate::client_concurrency::persisted_client_id_tag;
use crate::controllers::sandbox::FederatedSandboxCreateContext;
use crate::controllers::sandbox::SandboxController;
use crate::controllers::sandbox::lifecycle::user_admission::{
    UserLifecycleRequest, admit_user_lifecycle,
};
use crate::controllers::sandbox::lifecycle::{IdleDeleteGuard, SandboxAction};
use crate::models::{
    CreateSandboxRequest as ControllerCreateSandboxRequest,
    SandboxNetworkPolicyPatch as ControllerSandboxNetworkPolicyPatch,
    UpdateSandboxRequest as ControllerUpdateSandboxRequest,
};
use crate::public_operation_driver::PublicOperationExecutionResult;
use crate::public_operations::{ApiProduct, ClaimedPublicOperation, PublicOperationRequeueReason};

const CREATE_RETRY_AFTER: Duration = Duration::from_secs(5);
/// The floor of the spacing between checks by a native delete held off by a
/// snapshot upload. The spacing grows with how long the delete has waited.
const SNAPSHOT_UPLOAD_RETRY_AFTER: Duration = Duration::from_secs(3);
/// How long a native delete is patient with snapshot uploads before failing
/// with the upload conflict. It is an API bound, not a measure of the upload
/// worker. It is sized against the worker's backoff ladder between attempts,
/// 5 + 30 + 120 + 300 s, about eight minutes. The worker reuses one row across
/// its attempts and heartbeats it at the start of each.
///
/// The delete fails once the stalest blocking upload has gone this long
/// without activity: a row whose worker is gone, or a single attempt that runs
/// longer than this (an attempt may run for up to two hours). It also fails
/// once the delete itself has been in flight this long, which bounds a run of
/// backups that each leave a new row. Waiting on would hold the sandbox's
/// queue until the Native deadline.
pub(crate) const SNAPSHOT_UPLOAD_WAIT_LIMIT: Duration = Duration::from_secs(10 * 60);

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSandboxOperationPayload {
    pub sandbox_id: PublicSandboxId,
    pub request: pplx_space_public_api::CreateSandboxRequest,
    /// The admitting request's resolved client ID, so metrics from detached
    /// execution keep its attribution. Older operations omit it.
    ///
    /// Same mixed-version rule as `node_pool`: absent payloads serialize
    /// byte-identically and old payloads parse unchanged, while a present key
    /// is rejected by an older executor's `deny_unknown_fields`. Native create
    /// admission sets it only while [`NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV`] is
    /// on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric_client_id: Option<String>,
    /// Operator-only isolation node pool pin, carried from the admin create
    /// surface. Absent (`None`) on every public/E2B create.
    ///
    /// Mixed-version safety is by **consumer-first rollout**, not a code gate.
    /// `skip_serializing_if = "Option::is_none"` keeps every unpinned payload
    /// byte-identical to what pre-placement producers emit, and `default`
    /// deserializes those old-shape payloads. A *pinned* payload carries a key
    /// an old executor's `deny_unknown_fields` would reject — so every
    /// `space-cluster-controller` replica must be fully on this release before
    /// any pin is issued. Pins are operator-only and experiment-only, so this
    /// is an operational precondition, not a runtime capability handshake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_pool: Option<NodePoolName>,
    /// Consumers must be upgraded before federated native admission is enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub federated_create: Option<crate::fork_operations::ForkFederatedCreateContext>,
    /// The warm-pool slot claimed for this create at admission, whose reserved
    /// ID is `sandbox_id`. The executor adopts that exact slot, or builds cold
    /// under the same ID if the slot can no longer be adopted.
    ///
    /// Same mixed-version rule as `node_pool`: absent payloads serialize
    /// byte-identically and old payloads parse unchanged, while a present key
    /// is rejected by an older executor's `deny_unknown_fields` — and an
    /// executor that ignored it would cold-boot under the slot's ID next to
    /// the slot's pod. Every `space-cluster-controller` replica must run this
    /// release before any producer sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_claim: Option<CreateSandboxPoolClaim>,
    /// The administrator who submitted this create on the owner's behalf,
    /// for the admin operations API. The operation's `actor_user_id` stays
    /// the owner, which the executor creates the sandbox as; the executor
    /// does not read this field.
    ///
    /// Same mixed-version rule as `node_pool`: absent payloads serialize
    /// byte-identically and old payloads parse unchanged, while a present key
    /// is rejected by an older executor's `deny_unknown_fields`. The admin
    /// create sets it unless [`ADMIN_CREATE_REQUESTED_BY_ENV`] is off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_by_user_id: Option<UserId>,
    /// Omit unset tenants. Upgrade all executors before callers send
    /// `x-tenant-id`: older executors reject unknown fields.
    #[serde(rename = "tenant_id", skip_serializing_if = "Tenant::is_unset")]
    pub tenant: Tenant,
}

/// Identifies the warm-pool slot claim recorded on an admitted native create.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateSandboxPoolClaim {
    pub claim_id: uuid::Uuid,
    pub pool_slot_id: uuid::Uuid,
}

impl From<CreateSandboxPoolClaim> for pplx_space_substrate::AdmittedPoolClaim {
    fn from(claim: CreateSandboxPoolClaim) -> Self {
        Self {
            claim_id: claim.claim_id,
            pool_slot_id: claim.pool_slot_id,
        }
    }
}

impl From<pplx_space_substrate::AdmittedPoolClaim> for CreateSandboxPoolClaim {
    fn from(claim: pplx_space_substrate::AdmittedPoolClaim) -> Self {
        Self {
            claim_id: claim.claim_id,
            pool_slot_id: claim.pool_slot_id,
        }
    }
}

impl std::fmt::Debug for CreateSandboxOperationPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CreateSandboxOperationPayload")
            .field("sandbox_id", &self.sandbox_id)
            .field("node_pool", &self.node_pool)
            .field("federated", &self.federated_create.is_some())
            .field("pool_claim", &self.pool_claim)
            .field("requested_by_user_id", &self.requested_by_user_id)
            .finish_non_exhaustive()
    }
}

impl CreateSandboxOperationPayload {
    pub fn into_json(self) -> serde_json::Value {
        serde_json::to_value(self).expect("create sandbox operation payload serializes")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxLifecycleOperationPayload {
    pub sandbox_id: PublicSandboxId,
    pub action: SandboxLifecycleAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollback: Option<RollbackSandboxRequest>,
    /// The activity the system's wake for a session was queued for, which
    /// the executor judges the sandbox's wake policy by when the wake runs.
    /// Only that wake carries it (see [`is_implicit_wake`]), and only while
    /// [`IMPLICIT_WAKE_ACTIVITY_ENV`] is on.
    ///
    /// Same mixed-version rule as `CreateSandboxOperationPayload::node_pool`:
    /// an absent key serializes byte-identically to the payload older
    /// producers emit, and a wake without it, such as one an older API
    /// queued, is judged as a command, as an older executor judges every
    /// system wake. A present key is rejected by an older executor's
    /// `deny_unknown_fields`, so every `space-cluster-controller` replica
    /// must run this release before any producer sets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_activity: Option<ImplicitWakeActivity>,
    /// Optional suspension precondition for a guarded delete.
    ///
    /// Same mixed-version rule as `wake_activity`: an absent key serializes
    /// byte-identically to the payload older producers emit, and an older
    /// executor's `deny_unknown_fields` rejects a present key, so it fails the
    /// operation rather than delete without the precondition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_if_idle: Option<DeleteIfIdle>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteIfIdle {
    /// The lifecycle stamp of the suspension the caller observed.
    #[serde(with = "time::serde::rfc3339")]
    pub idle_since: time::OffsetDateTime,
}

/// A session's activity, as the wake policy names it, recorded on the
/// system's wake for that session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImplicitWakeActivity {
    Command,
    Access,
}

impl From<ExecutionActivityKind> for ImplicitWakeActivity {
    fn from(activity: ExecutionActivityKind) -> Self {
        match activity {
            ExecutionActivityKind::Command => Self::Command,
            ExecutionActivityKind::Access => Self::Access,
        }
    }
}

impl From<ImplicitWakeActivity> for ExecutionActivityKind {
    fn from(activity: ImplicitWakeActivity) -> Self {
        match activity {
            ImplicitWakeActivity::Command => Self::Command,
            ImplicitWakeActivity::Access => Self::Access,
        }
    }
}

/// The switch for recording [`SandboxLifecycleOperationPayload::wake_activity`]
/// on the system's wakes the API queues: `1`, `true`, `yes`, `on` or
/// `enabled`, in any case, turns it on; unset or anything else keeps it off.
/// Off, every system wake goes in without it and runs as a command wake, as
/// before the field. Turn it on only once every `space-cluster-controller`
/// replica runs a release that reads the field, and off again, letting the
/// wakes queued with it drain, before rolling one back.
pub(crate) const IMPLICIT_WAKE_ACTIVITY_ENV: &str = "SPACE_IMPLICIT_WAKE_ACTIVITY_ENABLED";

/// Whether the API records the activity on the system's wakes it queues; see
/// [`IMPLICIT_WAKE_ACTIVITY_ENV`].
pub(crate) fn implicit_wake_activity_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(IMPLICIT_WAKE_ACTIVITY_ENV, false)
}

/// The switch for recording
/// [`CreateSandboxOperationPayload::requested_by_user_id`] on admin creates,
/// on by default so that admin creates record the operator: `0`, `false`,
/// `no`, `off` or `disabled`, in any case, turns it off; unset or anything
/// else keeps it on. Off, admin creates go in without it, as before the
/// field, and the admin operations API reports no requester. Controllers
/// before #1303 (`e083c944e`) reject the field, and nothing here checks their
/// version, so turn it off:
/// - when upgrading from a release before #1303, since the chart rolls the
///   API and the controllers out together, and turn it on again once every
///   `space-cluster-controller` replica runs this release;
/// - before rolling a controller back below #1303. An API replica reads the
///   setting from its environment, so one started with it on keeps sending the
///   field until it exits, shutdown drain included: wait until every such
///   replica has exited, then until the admin creates queued with the field
///   have finished, and only then roll the controller back.
pub const ADMIN_CREATE_REQUESTED_BY_ENV: &str = "SPACE_ADMIN_CREATE_REQUESTED_BY_ENABLED";

/// Whether admin creates record their requester; see
/// [`ADMIN_CREATE_REQUESTED_BY_ENV`].
pub fn admin_create_requested_by_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(ADMIN_CREATE_REQUESTED_BY_ENV, true)
}

/// The switch for recording [`CreateSandboxOperationPayload::metric_client_id`]
/// on native creates: `1`, `true`, `yes`, `on` or `enabled`, in any case, turns
/// it on; unset or anything else keeps it off. Off, native creates go in
/// without it, as before the field, and metrics from their detached execution
/// report `client_id:unknown`. Both the API's inline runner and the cluster
/// controller's dispatcher execute these creates, so turn it on only once every
/// `space-api` and `space-cluster-controller` replica runs this release or a
/// later one; older ones reject the create's payload. Before rolling either
/// back, turn it off. An API replica reads the setting from its environment, so
/// one started with it on keeps sending the field until it exits, shutdown
/// drain included: wait until every such replica has exited, then until the
/// native creates queued with the field have finished, and only then roll back.
pub(crate) const NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV: &str =
    "SPACE_NATIVE_CREATE_CLIENT_ATTRIBUTION_ENABLED";

/// Whether native creates record their client; see
/// [`NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV`].
pub(crate) fn native_create_client_attribution_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(NATIVE_CREATE_CLIENT_ATTRIBUTION_ENV, false)
}

impl SandboxLifecycleOperationPayload {
    pub fn into_json(self) -> serde_json::Value {
        serde_json::to_value(self).expect("sandbox lifecycle operation payload serializes")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    from = "UpdateSandboxOperationPayloadWire",
    into = "UpdateSandboxOperationPayloadWire"
)]
pub struct UpdateSandboxOperationPayload {
    pub sandbox_id: PublicSandboxId,
    pub request: PublicUpdateSandboxRequest,
    /// Legacy `guest_config` patch decoded from in-flight operations enqueued
    /// before live guest-config updates moved to `PUT .../guest-config/*`.
    /// Never populated on newly submitted operations.
    pub legacy_guest_config: Option<pplx_space_guest_config::GuestConfigPatch>,
}

/// Wire representation of [`UpdateSandboxOperationPayload`].
///
/// Lifts `guest_config` to a top-level key when present so older workers whose
/// `UpdateSandboxOperationPayload` has `#[serde(deny_unknown_fields)]` reject
/// the operation visibly instead of silently ignoring `request.guest_config`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateSandboxOperationPayloadWire {
    sandbox_id: PublicSandboxId,
    request: PublicUpdateSandboxRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guest_config: Option<pplx_space_guest_config::GuestConfigPatch>,
}

impl From<UpdateSandboxOperationPayload> for UpdateSandboxOperationPayloadWire {
    fn from(payload: UpdateSandboxOperationPayload) -> Self {
        Self {
            sandbox_id: payload.sandbox_id,
            request: payload.request,
            guest_config: payload.legacy_guest_config,
        }
    }
}

impl From<UpdateSandboxOperationPayloadWire> for UpdateSandboxOperationPayload {
    fn from(wire: UpdateSandboxOperationPayloadWire) -> Self {
        Self {
            sandbox_id: wire.sandbox_id,
            request: wire.request,
            legacy_guest_config: wire.guest_config,
        }
    }
}

impl UpdateSandboxOperationPayload {
    pub fn into_json(self) -> serde_json::Value {
        serde_json::to_value(self).expect("update sandbox operation payload serializes")
    }
}

#[derive(Clone)]
pub struct UpdateSandboxOperationExecutor {
    pool: Db,
    controller: SandboxController,
}

impl UpdateSandboxOperationExecutor {
    pub fn new(pool: impl Into<Db>, controller: SandboxController) -> Self {
        Self {
            pool: pool.into(),
            controller,
        }
    }

    pub async fn execute(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> PublicOperationExecutionResult {
        match self.execute_inner(operation).await {
            Ok(result) => result,
            Err(error) => error.into_result(operation),
        }
    }

    async fn execute_inner(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> Result<PublicOperationExecutionResult, UpdateSandboxExecutionError> {
        let payload: UpdateSandboxOperationPayload =
            serde_json::from_value(operation.payload.clone())
                .map_err(UpdateSandboxExecutionError::InvalidPayload)?;
        if payload
            .request
            .resources
            .as_ref()
            .and_then(|resources| resources.disk_mib)
            .is_some()
        {
            return Err(UpdateSandboxExecutionError::RequiresRestartResource);
        }
        let target_id = operation
            .target_id
            .as_deref()
            .ok_or(UpdateSandboxExecutionError::MissingTargetId)?;
        if target_id != payload.sandbox_id.to_string() {
            return Err(UpdateSandboxExecutionError::TargetMismatch {
                target_id: target_id.to_string(),
                payload_sandbox_id: payload.sandbox_id,
            });
        }

        let sandbox_uuid = payload.sandbox_id;
        let Some(sandbox) = fetch_sandbox(&self.pool, sandbox_uuid.into()).await? else {
            return Err(UpdateSandboxExecutionError::SandboxNotFound);
        };
        if sandbox.org_id != operation.org_id {
            return Err(UpdateSandboxExecutionError::TargetOrgMismatch);
        }

        self.controller
            .update(
                &self.pool,
                &sandbox,
                sandbox_uuid.into(),
                controller_update_request(payload.request, payload.legacy_guest_config),
                None,
            )
            .await?;

        let updated = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
        let state = updated
            .as_ref()
            .map(|sandbox| public_lifecycle_state(&sandbox.lifecycle))
            .transpose()?
            .unwrap_or(SandboxLifecycleState::Deleted);

        Ok(PublicOperationExecutionResult::succeeded(
            "sandbox update applied",
            PublicOperationResult::Sandbox(PublicSandboxOperationResult {
                sandbox_id: payload.sandbox_id,
                state,
                action: None,
                controller_response: Some(serde_json::json!({
                    "ok": true,
                    "sandbox_id": payload.sandbox_id.to_string(),
                    "updated": true,
                })),
            }),
        ))
    }
}

fn operation_sandbox_id(operation: &ClaimedPublicOperation) -> Option<String> {
    operation.sandbox_id()
}

#[derive(Clone)]
pub struct CreateSandboxOperationExecutor {
    pool: Db,
    controller: SandboxController,
}

impl CreateSandboxOperationExecutor {
    pub fn new(pool: impl Into<Db>, controller: SandboxController) -> Self {
        Self {
            pool: pool.into(),
            controller,
        }
    }

    pub async fn execute(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> PublicOperationExecutionResult {
        let span = tracing::info_span!(
            "sandbox_lifecycle_operation",
            operation_id = %operation.id,
            claim_generation = operation.claim_generation,
            operation_kind = operation.kind.as_str(),
            target_id = operation.target_id.as_deref().unwrap_or("none"),
            sandbox_id = operation_sandbox_id(operation),
        );
        match self.execute_inner(operation).instrument(span).await {
            Ok(result) => result,
            Err(error) => error.into_result(operation),
        }
    }

    async fn execute_inner(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> Result<PublicOperationExecutionResult, CreateSandboxExecutionError> {
        let payload: CreateSandboxOperationPayload =
            serde_json::from_value(operation.payload.clone())
                .map_err(CreateSandboxExecutionError::InvalidPayload)?;
        let client_id = persisted_client_id_tag(payload.metric_client_id.as_deref());
        scope_request_client_id(client_id, self.execute_create(operation, payload)).await
    }

    async fn execute_create(
        &self,
        operation: &ClaimedPublicOperation,
        payload: CreateSandboxOperationPayload,
    ) -> Result<PublicOperationExecutionResult, CreateSandboxExecutionError> {
        let target_id = operation
            .target_id
            .as_deref()
            .ok_or(CreateSandboxExecutionError::MissingTargetId)?;
        if target_id != payload.sandbox_id.to_string() {
            return Err(CreateSandboxExecutionError::TargetMismatch {
                target_id: target_id.to_string(),
                payload_sandbox_id: payload.sandbox_id,
            });
        }

        if let Some(existing) = fetch_sandbox(&self.pool, payload.sandbox_id.into()).await? {
            if existing.org_id != operation.org_id
                || (payload.federated_create.is_some()
                    && Some(existing.user_id) != operation.actor_user_id)
                || payload.federated_create.as_ref().is_some_and(|context| {
                    !crate::controllers::sandbox::sandbox_matches_federated_owner(
                        &existing,
                        &context.owner(),
                    )
                })
            {
                return Err(CreateSandboxExecutionError::TargetOrgMismatch);
            }
            // A retry can renew the grant after an earlier attempt persisted
            // the row; completion scrubs the payload, so persist it now.
            if let Some(context) = &payload.federated_create {
                let (owner, grant) = context
                    .restore()
                    .map_err(CreateSandboxExecutionError::InvalidFederatedContext)?;
                self.controller
                    .upsert_federated_service_grant(&self.pool, existing.id, &owner, &grant)
                    .await?;
            }
            // A failed adoption can leave its row behind for the pool's
            // cleanup to tear down; that row is not a created sandbox.
            if payload.pool_claim.is_some()
                && self
                    .controller
                    .admitted_pool_cleanup_pending(existing.id)
                    .await?
            {
                return Ok(PublicOperationExecutionResult::workflow_progress(
                    "waiting for a failed warm-pool adoption to be cleaned up",
                    CREATE_RETRY_AFTER,
                ));
            }
            let lifecycle = existing.lifecycle.parse::<SandboxLifecycle>()?;
            ensure_existing_row_confirms_create(existing.active_node_id, lifecycle)?;
            return Ok(create_success_result(
                payload.sandbox_id,
                lifecycle,
                "sandbox already exists for create operation",
            ));
        }

        let actor_user_id = operation
            .actor_user_id
            .ok_or(CreateSandboxExecutionError::MissingActor)?;
        let actor = fetch_actor(&self.pool, actor_user_id, operation.org_id).await?;
        let federated = payload
            .federated_create
            .as_ref()
            .map(crate::fork_operations::ForkFederatedCreateContext::restore)
            .transpose()
            .map_err(CreateSandboxExecutionError::InvalidFederatedContext)?;
        if let Some((owner, _)) = &federated {
            let effective =
                pplx_space_federated_identity_resolver::materialize_owner(&self.pool, owner)
                    .await
                    .map_err(materialize_owner_error)?;
            if effective.org_id != operation.org_id || effective.user_id != actor.id {
                return Err(CreateSandboxExecutionError::TargetOrgMismatch);
            }
        }
        let planned_sandbox_id = SandboxId::from(payload.sandbox_id);
        let controller_request = controller_create_request(payload.request, payload.node_pool);
        // Legacy queued creates predate profiles; never apply execution-time defaults.
        let empty_profiles = crate::egress_profiles::EgressProfileSelection::default();
        let federated_context = FederatedSandboxCreateContext::new(
            federated.as_ref().map(|(owner, _)| owner),
            federated.as_ref().map(|(_, grant)| grant),
            payload.tenant,
        )
        .with_egress_profiles(Some(
            payload
                .federated_create
                .as_ref()
                .and_then(|context| context.egress_profiles.as_ref())
                .unwrap_or(&empty_profiles),
        ));
        let response = match payload.pool_claim {
            None => {
                self.controller
                    .create_with_sandbox_id(
                        &self.pool,
                        &actor,
                        &controller_request,
                        SandboxApiMetricIdentity::native("create"),
                        planned_sandbox_id,
                        federated_context,
                    )
                    .await?
            }
            Some(pool_claim) => {
                // Adoption always waits for readiness; `wait_until_ready` on
                // the request still governs only the cold path.
                self.controller
                    .create_with_admitted_pool_claim(
                        &self.pool,
                        &actor,
                        &controller_request,
                        SandboxApiMetricIdentity::native("create"),
                        planned_sandbox_id,
                        pool_claim.into(),
                        federated_context,
                    )
                    .await?
            }
        };
        let lifecycle = response
            .lifecycle
            .as_deref()
            .map(str::parse)
            .transpose()?
            .unwrap_or(SandboxLifecycle::Creating);

        Ok(create_success_result(
            payload.sandbox_id,
            lifecycle,
            "sandbox create dispatched",
        ))
    }
}

#[derive(Clone)]
pub struct SandboxLifecycleOperationExecutor {
    pool: Db,
    controller: SandboxController,
}

impl SandboxLifecycleOperationExecutor {
    pub fn new(pool: impl Into<Db>, controller: SandboxController) -> Self {
        Self {
            pool: pool.into(),
            controller,
        }
    }

    pub async fn execute(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> PublicOperationExecutionResult {
        match self.execute_inner(operation).await {
            Ok(result) => result,
            Err(error) => error.into_result(operation),
        }
    }

    /// A delete refused for an in-flight snapshot upload.
    ///
    /// A native request waits for the upload. Native deletes carry an
    /// Idempotency-Key, and a failed operation is immutable, so a terminal
    /// conflict would leave a caller's cleanup delete failed for the key's
    /// lifetime. ECW deletes carry no key, so an ECW caller can retry after
    /// the 409. Admin force-deletes keep the 409 for the operator to act on.
    /// An ECW delete is told apart by its missing actor
    /// ([`crate::public_operations::PublicOperationStore::create_or_join_active_sandbox_delete`]).
    /// `actor_user_id` is cleared if the user row is deleted, so a native
    /// delete whose user is deleted while it waits fails at its next check.
    ///
    /// The wait ends with the conflict once the stalest blocking upload has
    /// gone [`SNAPSHOT_UPLOAD_WAIT_LIMIT`] without activity, or once that long
    /// has passed since the delete's first claim. That clock also counts
    /// retries before the delete first met an upload.
    async fn snapshot_upload_result(
        &self,
        operation: &ClaimedPublicOperation,
        sandbox_id: SandboxId,
        upload: SnapshotUploadInFlight,
        error: ControllerError,
    ) -> PublicOperationExecutionResult {
        let conflict = controller_error_result(operation, error);
        if operation.api_product == ApiProduct::Native && operation.actor_user_id.is_some() {
            let waited = crate::public_operations::PublicOperationStore::new(self.pool.clone())
                .time_since_first_claim(operation.id)
                .await;
            match waited {
                Ok(waited) => {
                    let waited = waited.unwrap_or_default();
                    if upload.idle_for() < SNAPSHOT_UPLOAD_WAIT_LIMIT
                        && waited < SNAPSHOT_UPLOAD_WAIT_LIMIT
                    {
                        return waiting_for_snapshot_upload(operation, conflict, waited);
                    }
                    tracing::warn!(
                        operation_id = %operation.id,
                        sandbox_id = %sandbox_id,
                        upload_idle_for_secs = upload.idle_for().as_secs(),
                        waited_secs = waited.as_secs(),
                        "snapshot upload outlasted the delete's wait; failing the delete"
                    );
                }
                Err(error) => {
                    tracing::warn!(
                        operation_id = %operation.id,
                        sandbox_id = %sandbox_id,
                        error = %error,
                        "retrying sandbox delete after database error reading its wait"
                    );
                    return PublicOperationExecutionResult::retry(
                        "database unavailable while checking the snapshot upload",
                        CREATE_RETRY_AFTER,
                    );
                }
            }
        }
        SandboxEvent::new(
            sandbox_id,
            SandboxEventType::DeleteFailed,
            SandboxEventSource::Api,
        )
        .emit_with(
            SandboxEventDetails::default()
                .action("delete")
                .reason(match upload.check {
                    SnapshotUploadCheck::Preflight => "in_flight_suspend_upload",
                    SnapshotUploadCheck::Locked => "in_flight_suspend_upload_locked",
                })
                .routine()
                .trigger(SandboxEventTrigger::User),
        );
        conflict
    }

    async fn execute_inner(
        &self,
        operation: &ClaimedPublicOperation,
    ) -> Result<PublicOperationExecutionResult, SandboxLifecycleExecutionError> {
        let payload: SandboxLifecycleOperationPayload =
            serde_json::from_value(operation.payload.clone())
                .map_err(SandboxLifecycleExecutionError::InvalidPayload)?;
        let target_id = operation
            .target_id
            .as_deref()
            .ok_or(SandboxLifecycleExecutionError::MissingTargetId)?;
        if target_id != payload.sandbox_id.to_string() {
            return Err(SandboxLifecycleExecutionError::TargetMismatch {
                target_id: target_id.to_string(),
                payload_sandbox_id: payload.sandbox_id,
            });
        }
        if payload.action.operation_kind() != operation.kind {
            return Err(SandboxLifecycleExecutionError::KindMismatch {
                operation_kind: operation.kind,
                action: payload.action,
            });
        }

        let sandbox_uuid = payload.sandbox_id;
        let mut sandbox = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
        if payload.action == SandboxLifecycleAction::Delete
            && sandbox.is_none()
            && operation.api_product != ApiProduct::Admin
        {
            // A create can answer before its sandbox has a row. Without the
            // dispatcher's keyed claim, which holds a delete behind its
            // sandbox's create, this delete can run while that create builds
            // the sandbox. Finishing now would report a sandbox the create
            // then records, so wait for it to end.
            if !crate::public_operations::PublicOperationStore::new(self.pool.clone())
                .sandbox_creates_in_flight(operation.org_id, payload.sandbox_id)
                .await?
                .is_empty()
            {
                return Ok(PublicOperationExecutionResult::workflow_progress(
                    "waiting for the sandbox's create to finish",
                    CREATE_RETRY_AFTER,
                ));
            }
            // A create that succeeds commits its row before it leaves queued
            // or running, so one that finished since the first read has a
            // row by now.
            sandbox = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
        }
        if let Some(sandbox) = sandbox.as_ref()
            && sandbox.org_id != operation.org_id
        {
            return Err(SandboxLifecycleExecutionError::TargetOrgMismatch);
        }

        if payload.action == SandboxLifecycleAction::Delete {
            admit_user_lifecycle(sandbox_uuid.into(), UserLifecycleRequest::Delete);
            if sandbox.is_none() && operation.api_product != ApiProduct::Admin {
                return Ok(lifecycle_success_result(
                    payload.sandbox_id,
                    payload.action,
                    SandboxLifecycleState::Deleted,
                    serde_json::json!({
                        "ok": true,
                        "action": payload.action.as_str(),
                        "sandbox_id": payload.sandbox_id.to_string(),
                    }),
                    "sandbox already deleted",
                ));
            }
            if let Err(error) = self
                .controller
                .delete_control_plane_with_guard(
                    &self.pool,
                    sandbox_uuid.into(),
                    sandbox.as_ref(),
                    payload.delete_if_idle.map(|condition| IdleDeleteGuard {
                        idle_since: condition.idle_since,
                        org_id: operation.org_id,
                        operation_id: operation.id,
                    }),
                )
                .await
            {
                let Some(upload) = error.snapshot_upload_in_flight_details() else {
                    return Err(error.into());
                };
                return Ok(self
                    .snapshot_upload_result(operation, sandbox_uuid.into(), upload, error)
                    .await);
            }
            return Ok(lifecycle_success_result(
                payload.sandbox_id,
                payload.action,
                SandboxLifecycleState::Deleted,
                serde_json::json!({
                    "ok": true,
                    "action": payload.action.as_str(),
                    "sandbox_id": payload.sandbox_id.to_string(),
                }),
                "sandbox delete dispatched",
            ));
        }

        let Some(sandbox) = sandbox.as_ref() else {
            return Err(SandboxLifecycleExecutionError::SandboxNotFound);
        };
        let current_state = public_lifecycle_state(&sandbox.lifecycle)?;
        if let Some(state) = completed_lifecycle_target_state(payload.action, current_state.clone())
        {
            record_external_lifecycle_timestamp(
                &self.pool,
                sandbox_uuid.into(),
                external_lifecycle_timestamp_for_action(payload.action, None),
            )
            .await?;
            return Ok(lifecycle_success_result(
                payload.sandbox_id,
                payload.action,
                state,
                serde_json::json!({
                    "ok": true,
                    "action": payload.action.as_str(),
                    "sandbox_id": payload.sandbox_id.to_string(),
                    "already_completed": true,
                }),
                "sandbox lifecycle action already completed",
            ));
        }
        if payload.action == SandboxLifecycleAction::Pause
            && pause_cannot_succeed(sandbox.lifecycle.parse()?)
        {
            return Err(SandboxLifecycleExecutionError::NotRunning {
                sandbox_id: payload.sandbox_id,
                action: payload.action,
                state: current_state,
            });
        }
        if payload.action == SandboxLifecycleAction::Rollback {
            admit_user_lifecycle(sandbox_uuid.into(), UserLifecycleRequest::Rollback);
            let rollback = payload
                .rollback
                .ok_or(SandboxLifecycleExecutionError::MissingRollbackRequest)?;
            if rollback.snapshot_name.trim().is_empty() {
                return Err(SandboxLifecycleExecutionError::MissingRollbackSnapshotName);
            }
            let auto_restart = rollback.auto_restart;
            if auto_restart {
                // Record activation intent before dispatching rollback so a
                // transient DB failure aborts before the destructive RPC runs
                // and never triggers a post-rollback replay.
                record_external_lifecycle_timestamp(
                    &self.pool,
                    sandbox_uuid.into(),
                    Some(ExternalLifecycleTimestamp::Activated),
                )
                .await?;
            }
            let body = self
                .controller
                .rollback(
                    &self.pool,
                    sandbox,
                    sandbox_uuid.into(),
                    rollback.snapshot_name,
                    auto_restart,
                )
                .await?;
            if !auto_restart {
                // Rollback has no already-completed short-circuit; once the
                // controller acknowledges it, do not requeue the operation on a
                // transient timestamp write failure.
                record_post_rollback_stop_timestamp(&self.pool, sandbox_uuid.into()).await;
            }
            let state = post_rollback_state(&self.pool, sandbox_uuid.into(), auto_restart).await;
            return Ok(lifecycle_success_result(
                payload.sandbox_id,
                payload.action,
                state,
                body,
                "sandbox rollback completed",
            ));
        }
        // A system wake acts for the sandbox's recorded client; a caller's
        // own native operation is native.
        let (controller_action, activating_client) = if is_implicit_wake(operation, payload.action)
        {
            let activity = implicit_wake_activity(payload.wake_activity);
            if !activity.allows_implicit_wake(&sandbox.auto_lifecycle) {
                return Err(SandboxLifecycleExecutionError::ImplicitWakeNotAllowed);
            }
            (
                SandboxAction::ImplicitWake(activity),
                pplx_space_substrate::ActivationClient::Inherit,
            )
        } else {
            (
                sandbox_action(payload.action)?,
                pplx_space_substrate::ActivationClient::Native,
            )
        };
        let timestamp = external_lifecycle_timestamp_for_action(payload.action, None);
        if timestamp == Some(ExternalLifecycleTimestamp::Activated) {
            // Record activation intent before dispatching Start/Wake/Restore so
            // a transient DB failure aborts before transitioning the sandbox.
            record_external_lifecycle_timestamp(&self.pool, sandbox_uuid.into(), timestamp).await?;
        }
        let body = self
            .controller
            .action(
                &self.pool,
                sandbox_uuid.into(),
                Some(sandbox),
                SandboxApiMetricIdentity::native(payload.action.as_str()),
                controller_action,
                None,
                activating_client,
            )
            .await?;
        if timestamp == Some(ExternalLifecycleTimestamp::Stopped) {
            record_external_lifecycle_timestamp(&self.pool, sandbox_uuid.into(), timestamp).await?;
        }
        let updated = fetch_sandbox(&self.pool, sandbox_uuid.into()).await?;
        let state = updated
            .as_ref()
            .map(|sandbox| public_lifecycle_state(&sandbox.lifecycle))
            .transpose()?
            .unwrap_or(SandboxLifecycleState::Deleted);

        Ok(lifecycle_success_result(
            payload.sandbox_id,
            payload.action,
            state,
            body,
            "sandbox lifecycle action dispatched",
        ))
    }
}

/// How long a Native create waits for its guest to answer. One that does not
/// answer in time still succeeds with the sandbox `running`, and the first
/// call waits for the guest, as every Native create did before it waited. A
/// cold create holds a dispatcher execution slot while it waits, so this stays
/// well below the 30 s an ECW create may wait.
pub(crate) const NATIVE_CREATE_COMMAND_READY_WAIT: std::time::Duration =
    std::time::Duration::from_secs(5);

pub(crate) fn controller_create_request(
    request: pplx_space_public_api::CreateSandboxRequest,
    node_pool: Option<NodePoolName>,
) -> ControllerCreateSandboxRequest {
    let resources = request
        .resources
        .unwrap_or(pplx_space_public_api::SandboxResources {
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
        });
    ControllerCreateSandboxRequest {
        name: request.name,
        template: Some(request.template),
        runtime: request.runtime.map(|runtime| runtime.alias().to_string()),
        boot_mode: None,
        env: request.env,
        metadata: controller_metadata(request.metadata),
        vcpu: resources.vcpu,
        memory_mib: resources.memory_mib,
        disk_mib: resources.disk_mib,
        file_changes: None,
        auto_lifecycle: request.auto_lifecycle,
        // The operation succeeds once the guest answers, so a client that
        // waited for it can run a command or a file call at once, as an ECW
        // create answers. The pinned sandbox ID keeps this from adopting a
        // warm-pool slot, which only the admission-time claim does.
        wait_until_ready: true,
        command_ready_wait: Some(NATIVE_CREATE_COMMAND_READY_WAIT),
        network_policy: request.network_policy,
        guest_config: request.guest_config,
        // Placement pin carried from the operator (admin) create surface; the
        // public API never sets it.
        node_pool,
        gpu_count: None,
        gpu_queue_name: None,
        gpu_priority_class: None,
    }
}

fn controller_update_request(
    request: PublicUpdateSandboxRequest,
    legacy_guest_config: Option<pplx_space_guest_config::GuestConfigPatch>,
) -> ControllerUpdateSandboxRequest {
    let resources = request
        .resources
        .unwrap_or(pplx_space_public_api::SandboxResources {
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
        });
    ControllerUpdateSandboxRequest {
        metadata: request.metadata.map(controller_metadata),
        vcpu: resources.vcpu,
        memory_mib: resources.memory_mib,
        pids_max: None,
        auto_lifecycle: request.auto_lifecycle,
        network_policy: request.network_policy.map(|patch| match patch {
            PublicSandboxNetworkPolicyPatch::Set { policy } => {
                ControllerSandboxNetworkPolicyPatch::Set { policy }
            }
            PublicSandboxNetworkPolicyPatch::InheritTemplateDefault => {
                ControllerSandboxNetworkPolicyPatch::InheritTemplateDefault
            }
        }),
        guest_config: legacy_guest_config,
    }
}

fn controller_metadata(metadata: pplx_space_public_api::PublicSandboxMetadata) -> SandboxMetadata {
    metadata
        .into_iter()
        .map(|(key, value)| {
            let value = match value {
                pplx_space_public_api::PublicSandboxMetadataValue::String(value) => {
                    ControllerSandboxMetadataValue::String(value)
                }
                pplx_space_public_api::PublicSandboxMetadataValue::Number(value) => {
                    ControllerSandboxMetadataValue::Number(value)
                }
                pplx_space_public_api::PublicSandboxMetadataValue::Bool(value) => {
                    ControllerSandboxMetadataValue::Bool(value)
                }
            };
            (key, value)
        })
        .collect()
}

async fn fetch_actor(
    db: &Db,
    user_id: UserId,
    org_id: OrgId,
) -> Result<User, CreateSandboxExecutionError> {
    let actor = pplx_space_accounts_store::users::organization_user(db, org_id, user_id).await?;
    actor.ok_or(CreateSandboxExecutionError::ActorNotFound)
}

/// A private copy of `crate::controllers::materialize_owner_error`, so this
/// module can leave the crate; change both together until one is deleted.
fn materialize_owner_error(error: MaterializeOwnerError) -> ControllerError {
    db_contention_error(error.context(), error.database_error())
}

pub(crate) fn create_success_result(
    sandbox_id: PublicSandboxId,
    lifecycle: SandboxLifecycle,
    progress_message: &'static str,
) -> PublicOperationExecutionResult {
    PublicOperationExecutionResult::succeeded(
        progress_message,
        PublicOperationResult::Sandbox(PublicSandboxOperationResult {
            sandbox_id,
            state: SandboxLifecycleState::from(lifecycle),
            action: None,
            controller_response: None,
        }),
    )
}

/// Accept only existing-row states that prove the sandbox was dispatched or
/// progressed beyond creation. Ambiguous failure/cleanup states count as
/// retries so the operation can never claim success for a sandbox that did not
/// finish creating. The explicit match makes new lifecycle variants fail to
/// compile until their create-operation disposition is chosen deliberately.
fn ensure_existing_row_confirms_create(
    active_node_id: Option<NodeId>,
    lifecycle: SandboxLifecycle,
) -> Result<(), CreateSandboxExecutionError> {
    match lifecycle {
        SandboxLifecycle::Creating if active_node_id.is_none() => Err(
            CreateSandboxExecutionError::ExistingRowNotCreateSuccess(lifecycle),
        ),
        SandboxLifecycle::Deleting | SandboxLifecycle::Quarantined | SandboxLifecycle::Failed => {
            Err(CreateSandboxExecutionError::ExistingRowNotCreateSuccess(
                lifecycle,
            ))
        }
        SandboxLifecycle::Created
        | SandboxLifecycle::Creating
        | SandboxLifecycle::Starting
        | SandboxLifecycle::Started
        | SandboxLifecycle::Restoring
        | SandboxLifecycle::Pausing
        | SandboxLifecycle::Paused
        | SandboxLifecycle::Resuming
        | SandboxLifecycle::Suspending
        | SandboxLifecycle::Suspended
        | SandboxLifecycle::Stopping
        | SandboxLifecycle::Stopped
        | SandboxLifecycle::Checkpointing => Ok(()),
    }
}

fn lifecycle_success_result(
    sandbox_id: PublicSandboxId,
    action: SandboxLifecycleAction,
    state: SandboxLifecycleState,
    controller_response: serde_json::Value,
    progress_message: &'static str,
) -> PublicOperationExecutionResult {
    PublicOperationExecutionResult::succeeded(
        progress_message,
        PublicOperationResult::Sandbox(PublicSandboxOperationResult {
            sandbox_id,
            state,
            action: Some(action),
            controller_response: Some(controller_response),
        }),
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExternalLifecycleTimestamp {
    Stopped,
    Activated,
}

fn external_lifecycle_timestamp_for_action(
    action: SandboxLifecycleAction,
    rollback_auto_restart: Option<bool>,
) -> Option<ExternalLifecycleTimestamp> {
    match action {
        SandboxLifecycleAction::Stop | SandboxLifecycleAction::Kill => {
            Some(ExternalLifecycleTimestamp::Stopped)
        }
        SandboxLifecycleAction::Start
        | SandboxLifecycleAction::Wake
        | SandboxLifecycleAction::Restore => Some(ExternalLifecycleTimestamp::Activated),
        SandboxLifecycleAction::Rollback => Some(if rollback_auto_restart.unwrap_or(false) {
            ExternalLifecycleTimestamp::Activated
        } else {
            ExternalLifecycleTimestamp::Stopped
        }),
        SandboxLifecycleAction::Pause
        | SandboxLifecycleAction::Resume
        | SandboxLifecycleAction::Suspend
        | SandboxLifecycleAction::Checkpoint
        | SandboxLifecycleAction::EnableSnapshots
        | SandboxLifecycleAction::DisableSnapshots
        | SandboxLifecycleAction::Delete => None,
    }
}

async fn record_external_lifecycle_timestamp(
    db: &Db,
    sandbox_id: SandboxId,
    timestamp: Option<ExternalLifecycleTimestamp>,
) -> Result<(), DbError> {
    match timestamp {
        Some(ExternalLifecycleTimestamp::Stopped) => {
            pplx_space_sandbox_store::external_lifecycle_timestamps::record_external_stopped(
                db, sandbox_id,
            )
            .await?;
        }
        Some(ExternalLifecycleTimestamp::Activated) => {
            pplx_space_sandbox_store::external_lifecycle_timestamps::record_external_activated(
                db, sandbox_id,
            )
            .await?;
        }
        None => {}
    }
    Ok(())
}

async fn record_post_rollback_stop_timestamp(db: &Db, sandbox_id: SandboxId) {
    if let Err(error) = record_external_lifecycle_timestamp(
        db,
        sandbox_id,
        Some(ExternalLifecycleTimestamp::Stopped),
    )
    .await
    {
        tracing::warn!(
            sandbox_id = %sandbox_id,
            error = %error,
            "failed to record external sandbox stop timestamp after rollback; continuing without requeuing rollback"
        );
    }
}

/// The node has answered by now and rollback has no already-completed
/// short-circuit, so failing on this read would get the sandbox rolled back a
/// second time. Without it, report the state the request asked for.
async fn post_rollback_state(
    db: &Db,
    sandbox_id: SandboxId,
    auto_restart: bool,
) -> SandboxLifecycleState {
    let read = async {
        let updated = fetch_sandbox(db, sandbox_id).await?;
        let state = updated
            .as_ref()
            // A tombstone is a deleted sandbox whose row is still kept.
            .filter(|sandbox| !pplx_space_sandbox_model::is_tombstone(&sandbox.lifecycle))
            .map(|sandbox| public_lifecycle_state(&sandbox.lifecycle))
            .transpose()?;
        Ok::<_, SandboxLifecycleExecutionError>(state.unwrap_or(SandboxLifecycleState::Deleted))
    };
    read.await.unwrap_or_else(|error| {
        tracing::warn!(
            sandbox_id = %sandbox_id,
            error = %error,
            "failed to read the sandbox after rollback; reporting the requested state"
        );
        if auto_restart {
            SandboxLifecycleState::Running
        } else {
            SandboxLifecycleState::Stopped
        }
    })
}

fn completed_lifecycle_target_state(
    action: SandboxLifecycleAction,
    current_state: SandboxLifecycleState,
) -> Option<SandboxLifecycleState> {
    match action {
        SandboxLifecycleAction::Start
        | SandboxLifecycleAction::Wake
        | SandboxLifecycleAction::Resume
        | SandboxLifecycleAction::Restore
            if current_state == SandboxLifecycleState::Running =>
        {
            Some(SandboxLifecycleState::Running)
        }
        SandboxLifecycleAction::Pause if current_state == SandboxLifecycleState::Paused => {
            Some(SandboxLifecycleState::Paused)
        }
        SandboxLifecycleAction::Suspend if current_state == SandboxLifecycleState::Suspended => {
            Some(SandboxLifecycleState::Suspended)
        }
        SandboxLifecycleAction::Stop | SandboxLifecycleAction::Kill
            if current_state == SandboxLifecycleState::Stopped =>
        {
            Some(SandboxLifecycleState::Stopped)
        }
        _ => None,
    }
}

/// Whether a pause of a sandbox in `lifecycle` can only fail: it needs the
/// resident runtime these lifecycles lack or are giving up, and no retry
/// brings it back. A checkpoint returns the sandbox to the state it left, so
/// it reaches the node like the other transient lifecycles, and the node
/// pauses a running sandbox or answers why it cannot.
fn pause_cannot_succeed(lifecycle: SandboxLifecycle) -> bool {
    match lifecycle {
        SandboxLifecycle::Suspending
        | SandboxLifecycle::Suspended
        | SandboxLifecycle::Stopping
        | SandboxLifecycle::Stopped
        | SandboxLifecycle::Deleting
        | SandboxLifecycle::Failed
        | SandboxLifecycle::Quarantined => true,
        SandboxLifecycle::Created
        | SandboxLifecycle::Creating
        | SandboxLifecycle::Starting
        | SandboxLifecycle::Started
        | SandboxLifecycle::Restoring
        | SandboxLifecycle::Pausing
        | SandboxLifecycle::Paused
        | SandboxLifecycle::Resuming
        | SandboxLifecycle::Checkpointing => false,
    }
}

/// A native wake operation with no actor is the system's wake for a session
/// (`create_or_join_active_sandbox_wake`): no caller asked for it, so it runs
/// only while the sandbox's wake policy, read now, still lets the session's
/// activity wake it (see [`implicit_wake_activity`]). Nothing else creates one,
/// with one exception: `public_operations.actor_user_id` is `ON DELETE SET
/// NULL`, so a caller's queued `:wake` whose user is deleted before it runs is
/// recognized here too, and refused if the policy forbids a command wake; no
/// caller remains to want it. A controller without this check runs it as the
/// plain `:wake` the policy allowed at enqueue. A caller's `:wake` joins the
/// system's wake only while it is queued, giving it that caller as its actor,
/// so the claim that takes it reads that actor and it runs as their `:wake`.
fn is_implicit_wake(operation: &ClaimedPublicOperation, action: SandboxLifecycleAction) -> bool {
    action == SandboxLifecycleAction::Wake
        && operation.kind == OperationKind::WakeSandbox
        && operation.api_product == ApiProduct::Native
        && operation.actor_user_id.is_none()
}

/// The activity the system's wake is judged for when it runs: the one it
/// records, or, for a wake without one, a command. Such a wake was queued by
/// an API from before the field or with [`IMPLICIT_WAKE_ACTIVITY_ENV`] off,
/// and an executor from before the field runs it by the command rule too, so
/// no wake an older executor would run is refused here.
fn implicit_wake_activity(recorded: Option<ImplicitWakeActivity>) -> ExecutionActivityKind {
    recorded.map_or(ExecutionActivityKind::Command, ExecutionActivityKind::from)
}

fn sandbox_action(
    action: SandboxLifecycleAction,
) -> Result<SandboxAction, SandboxLifecycleExecutionError> {
    SandboxAction::try_from(action)
        .map_err(|_| SandboxLifecycleExecutionError::UnsupportedAction(action))
}

fn public_lifecycle_state(
    lifecycle: &str,
) -> Result<SandboxLifecycleState, SandboxLifecycleParseError> {
    Ok(SandboxLifecycleState::from(
        lifecycle.parse::<SandboxLifecycle>()?,
    ))
}

#[derive(Debug, thiserror::Error)]
enum UpdateSandboxExecutionError {
    #[error("invalid update_sandbox operation payload: {0}")]
    InvalidPayload(#[source] serde_json::Error),
    #[error("update_sandbox operation is missing target_id")]
    MissingTargetId,
    #[error(
        "update_sandbox operation target_id '{target_id}' does not match payload sandbox_id '{payload_sandbox_id}'"
    )]
    TargetMismatch {
        target_id: String,
        payload_sandbox_id: PublicSandboxId,
    },
    #[error("update_sandbox operation target belongs to a different org")]
    TargetOrgMismatch,
    #[error("disk_mib is not mutable in place")]
    RequiresRestartResource,
    #[error("sandbox not found")]
    SandboxNotFound,
    #[error("unknown sandbox lifecycle: {0}")]
    UnknownLifecycle(#[from] SandboxLifecycleParseError),
    #[error("database error: {0}")]
    Sql(#[from] DbError),
    #[error("sandbox update failed: {0}")]
    Controller(#[from] ControllerError),
}

impl UpdateSandboxExecutionError {
    fn into_result(self, operation: &ClaimedPublicOperation) -> PublicOperationExecutionResult {
        match self {
            Self::InvalidPayload(_)
            | Self::MissingTargetId
            | Self::TargetMismatch { .. }
            | Self::TargetOrgMismatch
            | Self::RequiresRestartResource
            | Self::UnknownLifecycle(_) => PublicOperationExecutionResult::failed(
                "sandbox update operation is invalid",
                PublicErrorCode::InvalidRequest,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::SandboxNotFound => PublicOperationExecutionResult::failed(
                "sandbox not found",
                PublicErrorCode::NotFound,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::Sql(error) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    error = %error,
                    "retrying update_sandbox operation after database error"
                );
                PublicOperationExecutionResult::retry(
                    "database unavailable while updating sandbox",
                    CREATE_RETRY_AFTER,
                )
            }
            Self::Controller(error) => controller_error_result(operation, error),
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum SandboxLifecycleExecutionError {
    #[error("invalid sandbox lifecycle operation payload: {0}")]
    InvalidPayload(#[source] serde_json::Error),
    #[error("sandbox lifecycle operation is missing target_id")]
    MissingTargetId,
    #[error(
        "sandbox lifecycle operation target_id '{target_id}' does not match payload sandbox_id '{payload_sandbox_id}'"
    )]
    TargetMismatch {
        target_id: String,
        payload_sandbox_id: PublicSandboxId,
    },
    #[error("sandbox lifecycle operation kind '{operation_kind}' does not match action '{action}'")]
    KindMismatch {
        operation_kind: OperationKind,
        action: SandboxLifecycleAction,
    },
    #[error("sandbox lifecycle operation target belongs to a different org")]
    TargetOrgMismatch,
    #[error("sandbox not found")]
    SandboxNotFound,
    #[error("rollback action is missing rollback request")]
    MissingRollbackRequest,
    #[error("rollback action is missing snapshot_name")]
    MissingRollbackSnapshotName,
    #[error("unsupported sandbox lifecycle action '{0}'")]
    UnsupportedAction(SandboxLifecycleAction),
    #[error("the sandbox's wake policy no longer lets the waiting session's activity wake it")]
    ImplicitWakeNotAllowed,
    #[error("cannot {action} a sandbox that is {state}")]
    NotRunning {
        sandbox_id: PublicSandboxId,
        action: SandboxLifecycleAction,
        state: SandboxLifecycleState,
    },
    #[error("unknown sandbox lifecycle: {0}")]
    UnknownLifecycle(#[from] SandboxLifecycleParseError),
    #[error("database error: {0}")]
    Sql(#[from] DbError),
    #[error("sandbox lifecycle action failed: {0}")]
    Controller(#[from] ControllerError),
}

impl SandboxLifecycleExecutionError {
    fn into_result(self, operation: &ClaimedPublicOperation) -> PublicOperationExecutionResult {
        match self {
            Self::InvalidPayload(_)
            | Self::MissingTargetId
            | Self::TargetMismatch { .. }
            | Self::KindMismatch { .. }
            | Self::TargetOrgMismatch
            | Self::MissingRollbackRequest
            | Self::MissingRollbackSnapshotName
            | Self::UnsupportedAction(_)
            | Self::UnknownLifecycle(_) => PublicOperationExecutionResult::failed(
                "sandbox lifecycle operation is invalid",
                PublicErrorCode::InvalidRequest,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::SandboxNotFound => PublicOperationExecutionResult::failed(
                "sandbox not found",
                PublicErrorCode::NotFound,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::ImplicitWakeNotAllowed => PublicOperationExecutionResult::failed(
                "sandbox wake policy no longer allows this wake",
                PublicErrorCode::Conflict,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::NotRunning {
                sandbox_id,
                ref state,
                ..
            } => {
                let mut terminal_error = terminal_error_json(operation, self.to_string());
                if let Some(fields) = terminal_error.as_object_mut() {
                    for detail in
                        pplx_space_public_api::sandbox_not_running_details(sandbox_id, state)
                    {
                        fields.insert(detail.key, detail.value.into());
                    }
                }
                PublicOperationExecutionResult::failed(
                    "sandbox is not running",
                    PublicErrorCode::Conflict,
                    terminal_error,
                )
            }
            Self::Sql(error) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    error = %error,
                    "retrying sandbox lifecycle operation after database error"
                );
                PublicOperationExecutionResult::retry(
                    "database unavailable while applying sandbox lifecycle action",
                    CREATE_RETRY_AFTER,
                )
            }
            Self::Controller(error) => controller_error_result(operation, error),
        }
    }
}

/// Requeues a delete behind a snapshot upload, carrying `conflict`'s error as
/// the one to record if the operation cannot be requeued again.
///
/// The wait is workflow progress, so it spends no attempt. It is spaced like a
/// deferred retry, by how long the delete has `waited`, so a long wait checks
/// about once a minute.
fn waiting_for_snapshot_upload(
    operation: &ClaimedPublicOperation,
    conflict: PublicOperationExecutionResult,
    waited: Duration,
) -> PublicOperationExecutionResult {
    let retry_after = crate::public_operation_driver::deferred_retry_delay(
        operation.id,
        waited,
        SNAPSHOT_UPLOAD_RETRY_AFTER,
    );
    PublicOperationExecutionResult {
        terminal_error_code: conflict.terminal_error_code,
        terminal_error_json: conflict.terminal_error_json,
        ..PublicOperationExecutionResult::workflow_progress(
            "waiting for the snapshot upload to finalize before deleting",
            retry_after,
        )
    }
}

#[derive(Debug, thiserror::Error)]
enum CreateSandboxExecutionError {
    #[error("invalid create_sandbox operation payload: {0}")]
    InvalidPayload(#[source] serde_json::Error),
    #[error("invalid federated create context")]
    InvalidFederatedContext(#[source] crate::fork_operations::ForkFederatedCreateContextError),
    #[error("create_sandbox operation is missing target_id")]
    MissingTargetId,
    #[error(
        "create_sandbox operation target_id '{target_id}' does not match payload sandbox_id '{payload_sandbox_id}'"
    )]
    TargetMismatch {
        target_id: String,
        payload_sandbox_id: PublicSandboxId,
    },
    #[error("create_sandbox operation target belongs to a different org")]
    TargetOrgMismatch,
    #[error("create_sandbox operation has no actor_user_id")]
    MissingActor,
    #[error("create_sandbox operation actor was not found")]
    ActorNotFound,
    #[error(
        "sandbox create's existing row in lifecycle '{0}' does not confirm create success; retrying"
    )]
    ExistingRowNotCreateSuccess(SandboxLifecycle),
    #[error("unknown sandbox lifecycle: {0}")]
    UnknownLifecycle(#[from] SandboxLifecycleParseError),
    #[error("database error: {0}")]
    Sql(#[from] DbError),
    #[error("sandbox create failed: {0}")]
    Controller(#[from] ControllerError),
}

impl CreateSandboxExecutionError {
    fn into_result(self, operation: &ClaimedPublicOperation) -> PublicOperationExecutionResult {
        match self {
            Self::InvalidPayload(_)
            | Self::InvalidFederatedContext(_)
            | Self::MissingTargetId
            | Self::TargetMismatch { .. }
            | Self::TargetOrgMismatch
            | Self::MissingActor
            | Self::ActorNotFound
            | Self::UnknownLifecycle(_) => PublicOperationExecutionResult::failed(
                "sandbox create operation is invalid",
                PublicErrorCode::InvalidRequest,
                terminal_error_json(operation, self.to_string()),
            ),
            Self::ExistingRowNotCreateSuccess(lifecycle) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    lifecycle = %lifecycle,
                    "existing sandbox row does not confirm create success; retrying create \
                     instead of reporting it as success"
                );
                PublicOperationExecutionResult::retry(
                    Self::ExistingRowNotCreateSuccess(lifecycle).to_string(),
                    CREATE_RETRY_AFTER,
                )
            }
            Self::Sql(error) => {
                tracing::warn!(
                    operation_id = %operation.id,
                    sandbox_id = operation_sandbox_id(operation),
                    error = %error,
                    "retrying create_sandbox operation after database error"
                );
                PublicOperationExecutionResult::retry(
                    "database unavailable while creating sandbox",
                    CREATE_RETRY_AFTER,
                )
            }
            Self::Controller(error) => controller_error_result(operation, error),
        }
    }
}

/// `terminal_error.cause` an operation carries while a v2 node drain refuses
/// it, recorded if the driver fails it instead of requeueing it. A `cause`,
/// not a `reason`: the driver's envelope keeps its own `reason`, naming the
/// bound that ended the wait.
pub(crate) const NODE_DRAINING_V2_CAUSE: &str = "node_draining_v2";

/// `terminal_error.reason` of an operation that named a template the caller
/// may use but that has no published release at all.
pub(crate) const TEMPLATE_HAS_NO_RELEASE_REASON: &str = "template_has_no_release";

/// `terminal_error.reason` of an operation that named a template the caller
/// may use, with releases, none of which matches the requested tag or digest
/// and runtime. `terminal_error.message` names what matched nothing.
pub(crate) const TEMPLATE_RELEASE_NOT_FOUND_REASON: &str = "template_release_not_found";

fn controller_error_result(
    operation: &ClaimedPublicOperation,
    error: ControllerError,
) -> PublicOperationExecutionResult {
    if let Some(retry_after) = error.retry_after_header()
        && error.retry_after_cause() == Some(ControllerRetryAfterCause::PoolSlotRelease)
    {
        // Waiting for the pool to collect a slot holding this create's ID is
        // bounded by the pool's own sweep, so it is progress, not a failure.
        return PublicOperationExecutionResult::workflow_progress(error.to_string(), retry_after);
    }
    // A wait for the drain to make the sandbox durable routinely outlasts the
    // attempt budget, so it is deferred: it spends no attempt and is bounded
    // instead by the driver's deferral window, and by the kind's age deadline
    // where it has one. A wait for the node's undrain spends the budget.
    let node_drain_requeue = match error.retry_after_cause() {
        Some(ControllerRetryAfterCause::NodeDrain) => {
            Some(PublicOperationRequeueReason::RetryDeferred)
        }
        Some(ControllerRetryAfterCause::NodeDrainUntilUndrained) => {
            Some(PublicOperationRequeueReason::TransientFailure)
        }
        _ => None,
    };
    if let Some(retry_after) = error.retry_after_header()
        && let Some(requeue_reason) = node_drain_requeue
    {
        // Whichever bound ends the wait records the drain's error rather
        // than `internal`.
        let mut terminal_error = terminal_error_json(operation, error.to_string());
        if let Some(fields) = terminal_error.as_object_mut() {
            fields.insert("cause".into(), NODE_DRAINING_V2_CAUSE.into());
        }
        return PublicOperationExecutionResult {
            terminal_error_code: Some(PublicErrorCode::ServiceUnavailable),
            terminal_error_json: Some(terminal_error),
            requeue_reason,
            ..PublicOperationExecutionResult::retry(error.to_string(), retry_after)
        };
    }
    if let Some(retry_after) = error.retry_after_header() {
        let result = PublicOperationExecutionResult::retry(error.to_string(), retry_after);
        // A cluster activation admission 429 is backpressure, not a failure:
        // re-queue behind the limiter without burning the retry budget. Key off
        // the admission cause specifically — not the generic 429 status — so an
        // unrelated controller 429 (e.g. a downstream quota) can't get retried
        // forever without ever exhausting the transient-error budget.
        return if error.retry_after_cause()
            == Some(ControllerRetryAfterCause::ClusterActivationAdmission)
        {
            result.with_backpressure()
        } else {
            result
        };
    }

    if let Some(miss) = error.template_release_miss() {
        let (progress, reason) = match miss {
            TemplateReleaseMiss::NoRelease => (
                "template has no published release",
                TEMPLATE_HAS_NO_RELEASE_REASON,
            ),
            TemplateReleaseMiss::NoMatchingRelease => (
                "no template release matches the requested tag or digest and runtime",
                TEMPLATE_RELEASE_NOT_FOUND_REASON,
            ),
        };
        let mut terminal_error = terminal_error_json(operation, error.to_string());
        if let Some(fields) = terminal_error.as_object_mut() {
            fields.insert("reason".into(), reason.into());
        }
        return PublicOperationExecutionResult::failed(
            progress,
            PublicErrorCode::FailedPrecondition,
            terminal_error,
        );
    }

    match error.status() {
        StatusCode::BAD_REQUEST => PublicOperationExecutionResult::failed(
            "sandbox create request is invalid",
            PublicErrorCode::InvalidRequest,
            terminal_error_json(operation, error.to_string()),
        ),
        StatusCode::NOT_FOUND => PublicOperationExecutionResult::failed(
            "sandbox create dependency was not found",
            PublicErrorCode::NotFound,
            terminal_error_json(operation, error.to_string()),
        ),
        StatusCode::CONFLICT => PublicOperationExecutionResult::failed(
            "sandbox create conflicted",
            PublicErrorCode::Conflict,
            terminal_error_json(operation, error.to_string()),
        ),
        StatusCode::PRECONDITION_FAILED => PublicOperationExecutionResult::failed(
            "sandbox create precondition failed",
            PublicErrorCode::FailedPrecondition,
            terminal_error_json(operation, error.to_string()),
        ),
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
            PublicOperationExecutionResult::retry(error.to_string(), CREATE_RETRY_AFTER)
        }
        status if status.is_server_error() && is_non_retryable_create_controller_error(&error) => {
            PublicOperationExecutionResult::failed(
                "sandbox create cannot start from the selected template snapshot",
                PublicErrorCode::FailedPrecondition,
                terminal_error_json(operation, error.to_string()),
            )
        }
        status if status.is_server_error() => {
            tracing::warn!(
                operation_id = %operation.id,
                sandbox_id = operation_sandbox_id(operation),
                status = status.as_u16(),
                error = %error,
                "retrying create_sandbox operation after controller error"
            );
            PublicOperationExecutionResult::retry(error.to_string(), CREATE_RETRY_AFTER)
        }
        _ => PublicOperationExecutionResult::failed(
            "sandbox create failed",
            PublicErrorCode::OperationFailed,
            terminal_error_json(operation, error.to_string()),
        ),
    }
}

pub(crate) fn is_non_retryable_create_controller_error(error: &ControllerError) -> bool {
    let message = error.to_string().to_ascii_lowercase();
    message.contains("load snapshot failed")
        && (message.contains("failed to set kvm vcpu xcrs")
            || message.contains("failed to restore vcpus")
            || message.contains("firecracker api put /snapshot/load: 400 bad request"))
}

fn terminal_error_json(operation: &ClaimedPublicOperation, message: String) -> serde_json::Value {
    serde_json::json!({
        "operation_id": operation.id.to_string(),
        "kind": operation.kind.as_str(),
        "message": message,
    })
}

pub(crate) mod inline;

#[cfg(test)]
mod golden_tests;
#[cfg(test)]
mod tests;
