use crate::client_live_cap::LiveReservation;
use crate::controllers::substrate::{
    ActivationAttribution, ActivationClient, ActivationOptions, ActorRef, AdoptionLabelOutcome,
    AdoptionLabelTransient, CapPolicy, CreateExecutionRequest, RecoveryCharge, SandboxResources,
    SubstrateAdapter, TemplateRef,
};
use pplx_space_accounts::{ClientId, Email, OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;

use super::lifecycle::requested_size_metrics::{self, stored_resource};
use super::responses::{
    fetch_observed_only_sandboxes, fetch_sandbox_observed_states, observed_only_sandbox_response,
    sandbox_to_cached_response, sandbox_to_response, update_and_fetch_post_wake_sandbox,
};
use super::{
    AdmissionPoolPlan, DEFAULT_BLOCKING_WAIT_TIMEOUT, ReleaseMissReport, ResolvedCreateTemplate,
    SandboxController, SandboxObservedState, create_auto_lifecycle_policy, duration_from_millis,
    load_create_template_defaults, resolve_create_release, sandbox_store_db_error,
};
use crate::controllers::substrate::{
    AdmissionPoolClaim, AdmittedPoolClaim, AdmittedPoolClaimLookup, CreateBootMode,
    PooledClaimRefusal, PooledExecutionClaim, PooledExecutionClaimRequest,
    PooledExecutionPoolShape, PooledPrepareFailureCleanup, SubstrateCapabilities,
};
#[cfg(test)]
use crate::controllers::substrate::{
    ExecutionActivityKind, NodeApiTarget, NodeInventoryEntry, RuntimeClient, SubstrateError,
};
use crate::controllers::{
    ControllerError, ControllerRetryAfterCause, db_contention_error, internal_error,
    pool_store_error,
};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::{CreateSandboxRequest, Sandbox, SandboxResponse, User};
use crate::reconcile_queue::{ReconcileRef, enqueue_node_reconcile_refs_and_trigger_tx};
use axum::http::StatusCode;
use pplx_space_accounts::NodeId;
use pplx_space_api_route::wait_ready_lifecycle_request;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_cluster_pool::WarmPoolStore;
use pplx_space_cpu_arch::Arch;
use pplx_space_events::{
    CreateShapeSource, SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventTrigger,
    SandboxEventType,
};
use pplx_space_execution_spec::{DiskIoLimits, RuntimeKind};
use pplx_space_guest_process::{EnvMap, EnvSanitizationIssue};
use pplx_space_net_common::{NetworkPolicyV1, TlsInterception};
use pplx_space_postgres_pool::{Db, DbError, Tx};
use pplx_space_public_api::OperationId;
use pplx_space_sandbox_store::{self as sandbox_store, delete::delete_with_dependents};
use pplx_space_sbx_mgr_client::operations as spaced_ops;
use pplx_space_sbx_mgr_client::proto::{SpacedEnableFileChangesRequest, SpacedWaitReadyRequest};
use pplx_space_state_reconciliation::{NetworkPolicyTarget, ReconcileReason};
use pplx_space_substrate::fetch_sandbox;
use pplx_space_template_model::{TemplateName, TemplateReference};
use pplx_space_tenant::Tenant;
use std::collections::{BTreeMap, HashMap};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};
use tracing::Instrument;
use uuid::Uuid;

const MAX_POOLED_PREPARE_RECLAIM_ATTEMPTS: usize = 3;
const MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS: usize = 2;
const POOLED_PREPARE_IN_PLACE_RETRY_DELAY_MS: u64 = 50;
const POOLED_PREPARE_RECLAIMABLE_ERROR_FRAGMENTS: &[&str] = &[
    "connection reset",
    "connection refused",
    "deadline exceeded",
    "goaway",
    "h2 protocol error",
    "http2 error",
    "node-api not reachable",
    "rst_stream",
    "service is currently unavailable",
    "socket closed",
    "transport error",
    "transport is closing",
];

use crate::controllers::substrate::ActivationLeaseCompletion;
use pplx_space_sandbox_model::SandboxActivationAttemptId;

fn resolve_create_execution_fence(
    lease_completion: Option<ActivationLeaseCompletion>,
    rollback_attempt: Option<(i64, SandboxActivationAttemptId)>,
    binding_generation: Option<u64>,
) -> (Option<i64>, Option<SandboxActivationAttemptId>) {
    let attempt = lease_completion
        .map(|c| (c.generation, c.attempt_id))
        .or(rollback_attempt);
    let generation = attempt
        .map(|(g, _)| g)
        .or_else(|| binding_generation?.try_into().ok());
    (generation, attempt.map(|(_, id)| id))
}

async fn finalize_created_sandbox(
    db: &Db,
    sandbox_id: SandboxId,
    lifecycle: &str,
    placement: &str,
    active_node_id: Option<NodeId>,
    command_ready: bool,
    restore_operation_id: Option<OperationId>,
) -> Result<bool, DbError> {
    sandbox_store::create::finalize_created(
        db,
        sandbox_id,
        lifecycle,
        placement,
        active_node_id,
        command_ready,
        restore_operation_id.map(|operation_id| operation_id.as_uuid()),
    )
    .await
}

struct PooledCreateInput<'a> {
    federated_grant_audience: pplx_space_accounts::FederatedGrantAudience,
    db: &'a Db,
    req: &'a CreateSandboxRequest,
    env: &'a BTreeMap<String, String>,
    metric_identity: SandboxApiMetricIdentity,
    planned_sandbox_id: SandboxId,
    /// The caller already published `planned_sandbox_id` (for example in an
    /// accepted create operation), so the sandbox must be created under exactly
    /// that ID. A warm-pool slot carries its own pre-reserved ID, so a pinned
    /// create cannot adopt one.
    sandbox_id_pinned: bool,
    create_owner: &'a SandboxCreateOwner,
    tenant: Tenant,
    auto_lifecycle: &'a AutoLifecyclePolicy,
    backend: &'a str,
    requested_template: &'a TemplateReference,
    template: &'a str,
    content_hash: &'a str,
    template_release_id: Uuid,
    template_network_policy: &'a NetworkPolicyV1,
    template_network_policy_generation: u64,
    network_policy_override: Option<&'a NetworkPolicyV1>,
    sources: Option<&'a pplx_space_sandbox_store::intent::NetworkSources>,
    egress_profiles: crate::egress_profiles::EgressProfileSelection,
    boot_mode: CreateBootMode,
    federated_owner: Option<&'a crate::federated_identity::FederatedOwner>,
    federated_service_grant: Option<&'a crate::federated_identity::FederatedServiceGrant>,
    /// The create's client id, recorded and labeled on the adopted sandbox.
    client_id: Option<&'a ClientId>,
    /// This create will produce an encrypted sandbox (org enrollment ∧ the
    /// global volume-encryption switch). See the pool bypass in
    /// `try_create_from_pool_with_substrate` for why these cold-create today.
    volume_encryption: bool,
    /// The create's live-cap reservation, moved to each claimed pool sandbox
    /// before its label patch, so the adopted sandbox counts once: as the
    /// labeled pod once the reflectors see it, and as the pending member
    /// until then.
    live_cap: Option<&'a tokio::sync::Mutex<LiveReservation>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PoolCreateObservation {
    outcome: crate::metrics::warm_pool::CreatePathOutcome,
}

impl PoolCreateObservation {
    const fn cold_direct() -> Self {
        Self {
            outcome: crate::metrics::warm_pool::CreatePathOutcome::ColdDirect,
        }
    }

    const fn error() -> Self {
        Self {
            outcome: crate::metrics::warm_pool::CreatePathOutcome::Error,
        }
    }

    const fn after_pool_miss() -> Self {
        Self {
            outcome: crate::metrics::warm_pool::CreatePathOutcome::OrdinaryMiss,
        }
    }

    const fn after_pool_recovery_failure() -> Self {
        Self {
            outcome: crate::metrics::warm_pool::CreatePathOutcome::ColdFallback,
        }
    }
}

const MAX_SANDBOX_GPU_COUNT: u32 = 8;

// Qualify the build, not the boot mode. Its warm donors and base snapshots
// must still be waiting for the first ConfigureGuest when handed off.
fn check_confinement_build(
    template: &str,
    content_hash: &str,
    qualified: &str,
    runtime: RuntimeKind,
    restoring: bool,
) -> Result<(), ControllerError> {
    if !matches!(
        runtime,
        RuntimeKind::Firecracker | RuntimeKind::CloudHypervisor
    ) || restoring
    {
        return Err(ControllerError::bad_request(
            "sandbox confinement requires a hardware VM without a disk fork",
        ));
    }
    // Placement can resolve another environment twin after admission. Qualify
    // the entire build carried by TemplateRef, never just one release UUID.
    let digest = content_hash
        .parse::<pplx_space_template_model::TemplateArtifactDigest>()
        .map_err(|_| ControllerError::bad_request("confinement requires a full build digest"))?;
    let build = format!("{template}@{digest}");
    if !qualified.split(',').any(|entry| entry.trim() == build) {
        return Err(ControllerError::bad_request(
            "template build is not qualified for sandbox confinement",
        ));
    }
    Ok(())
}

// A runtime alone does not identify the guest: Cloud Hypervisor also boots
// Windows. Only historical Firecracker builds may lack a binding. Check the
// selected release and every alternative placement could choose for this hash.
fn check_confinement_guest(
    runtime: RuntimeKind,
    execution: Option<&pplx_space_execution_spec::ExecutionMetadata>,
    bindings: &[String],
) -> Result<(), ControllerError> {
    use pplx_space_execution_catalog::catalog::CompiledEnvironment;
    use pplx_space_execution_catalog::guest::{GuestProfile, QualifiedGuestAgent};
    use pplx_space_execution_spec::guest_image::GuestImageContract;

    let unsupported =
        || ControllerError::bad_request("confinement requires a qualified Linux guest");
    let image = GuestImageContract::default();
    if execution.is_some_and(|e| e.runtime().kind != runtime)
        || (runtime != RuntimeKind::Firecracker
            && execution.and_then(|e| e.environment()).is_none())
        || GuestProfile::resolve_optional(execution, image)
            .map_err(|_| unsupported())?
            .agent_protocol()
            != QualifiedGuestAgent::LinuxV1
    {
        return Err(unsupported());
    }
    if !bindings.is_empty() {
        let arch = execution.map_or(Arch::X86_64, |e| e.guest().architecture);
        let catalog = CompiledEnvironment::cached_for_architecture(arch)
            .map_err(|e| internal_error("execution catalog unavailable", e))?;
        for binding in bindings {
            let reference = binding.parse().map_err(|_| unsupported())?;
            if !catalog.iter().any(|env| {
                env.definition().reference() == reference
                    && env.release().release.kind == runtime
                    && env.supports_guest_image(image)
                    && env.guest_agent_protocol(image) == QualifiedGuestAgent::LinuxV1
            }) {
                return Err(unsupported());
            }
        }
    }
    Ok(())
}

async fn check_create_confinement(
    db: &Db,
    req: &CreateSandboxRequest,
    template: &str,
    release: &ResolvedCreateTemplate,
    runtime: RuntimeKind,
    restoring: bool,
) -> Result<(), ControllerError> {
    use pplx_space_template_release_store::{lookup::bound_release_environments, release_subject};
    if !req
        .guest_config
        .as_ref()
        .is_some_and(|c| c.has_confinement())
    {
        return Ok(());
    }
    check_confinement_build(
        template,
        &release.content_hash,
        &std::env::var("SPACE_CONFINEMENT_TEMPLATE_BUILDS").unwrap_or_default(),
        runtime,
        restoring,
    )?;
    let (selected, bindings) = tokio::try_join!(
        release_subject(db, release.template_release_id),
        bound_release_environments(
            db,
            template,
            &release.content_hash,
            pplx_space_execution_catalog::catalog::initial_environment_reference(),
        ),
    )
    .map_err(|e| db_contention_error("failed to qualify confinement guest", &e))?;
    let selected = selected
        .filter(|s| s.template_present)
        .ok_or_else(|| ControllerError::bad_request("confinement release unavailable"))?;
    let execution = selected
        .execution_metadata
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| ControllerError::bad_request("invalid confinement execution metadata"))?;
    check_confinement_guest(runtime, execution.as_ref(), &bindings)
}

fn pool_bypass_observation(
    placement_requested: bool,
    restore_requested: bool,
    gpu_requested: bool,
) -> Option<PoolCreateObservation> {
    (placement_requested || restore_requested || gpu_requested)
        .then_some(PoolCreateObservation::cold_direct())
}

fn validate_create_gpu_request(
    req: &CreateSandboxRequest,
    boot_mode: CreateBootMode,
    restore_requested: bool,
) -> Result<Option<pplx_space_substrate::GpuExecutionSpec>, ControllerError> {
    match req.gpu_count {
        Some(gpu_count) if gpu_count > MAX_SANDBOX_GPU_COUNT => Err(ControllerError::bad_request(
            format!("gpu_count must be at most {MAX_SANDBOX_GPU_COUNT}"),
        )),
        Some(gpu_count) if gpu_count > 0 => {
            if restore_requested {
                return Err(ControllerError::bad_request(
                    "GPU execution is not supported for fork disk restores",
                ));
            }
            if matches!(
                boot_mode,
                CreateBootMode::Pool | CreateBootMode::BaseSnapshot
            ) {
                return Err(ControllerError::bad_request(
                    "GPU execution is incompatible with boot_mode=pool or boot_mode=snapshot",
                ));
            }
            Ok(Some(pplx_space_substrate::GpuExecutionSpec {
                gpu_count,
                queue_name: req.gpu_queue_name.clone(),
                priority_class_name: req.gpu_priority_class.clone(),
                active_deadline_seconds: None,
            }))
        }
        _ => {
            if req.gpu_queue_name.is_some() || req.gpu_priority_class.is_some() {
                return Err(ControllerError::bad_request(
                    "gpu_queue_name and gpu_priority_class require gpu_count > 0",
                ));
            }
            Ok(None)
        }
    }
}

struct PoolCreateResult {
    response: Option<SandboxResponse>,
    observation: PoolCreateObservation,
}

struct CreatePathEmitter<'a> {
    template: &'a str,
    content_hash: &'a str,
    surface: &'a str,
    started_at: Instant,
    observation: PoolCreateObservation,
    claim_duration_nanos: Arc<AtomicU64>,
    request_succeeded: bool,
}

impl CreatePathEmitter<'_> {
    fn set_observation(&mut self, observation: PoolCreateObservation) {
        if self.observation.outcome != crate::metrics::warm_pool::CreatePathOutcome::Error {
            return;
        }
        self.observation = observation;
    }

    fn mark_request_succeeded(&mut self) {
        self.request_succeeded = true;
    }
}

impl Drop for CreatePathEmitter<'_> {
    fn drop(&mut self) {
        let outcome = if self.request_succeeded {
            self.observation.outcome
        } else {
            crate::metrics::warm_pool::CreatePathOutcome::Error
        };
        crate::metrics::warm_pool::create_path(crate::metrics::warm_pool::CreatePath {
            template: self.template,
            content_hash: self.content_hash,
            surface: self.surface,
            outcome,
            started_at: self.started_at,
            claim_duration_ms: claim_duration_ms(&self.claim_duration_nanos),
        });
    }
}

struct ClaimDurationGuard {
    started_at: Instant,
    accumulated_nanos: Arc<AtomicU64>,
}

impl ClaimDurationGuard {
    fn start(accumulated_nanos: Arc<AtomicU64>) -> Self {
        Self {
            started_at: Instant::now(),
            accumulated_nanos,
        }
    }
}

impl Drop for ClaimDurationGuard {
    fn drop(&mut self) {
        let elapsed_nanos = u64::try_from(self.started_at.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.accumulated_nanos
            .fetch_add(elapsed_nanos, Ordering::Relaxed);
    }
}

fn claim_duration_ms(accumulated_nanos: &AtomicU64) -> f64 {
    accumulated_nanos.load(Ordering::Relaxed) as f64 / 1_000_000.0
}

impl PoolCreateResult {
    fn warm(
        response: SandboxResponse,
        outcome: crate::metrics::warm_pool::CreatePathOutcome,
    ) -> Self {
        Self {
            response: Some(response),
            observation: PoolCreateObservation { outcome },
        }
    }

    fn cold(observation: PoolCreateObservation) -> Self {
        Self {
            response: None,
            observation,
        }
    }
}

struct PooledPrepareAttemptError {
    error: ControllerError,
    attempts: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PooledPrepareFailureDisposition {
    Propagate,
    FallbackToOnDemand,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PooledPrepareFailureAction {
    Propagate,
    ReclaimPool,
    FallbackToOnDemand,
}

/// The template a create resolves: the request's, or `seed:latest`.
fn create_template_reference(req: &CreateSandboxRequest) -> TemplateReference {
    req.template.clone().unwrap_or_else(|| {
        "seed:latest"
            .parse::<TemplateReference>()
            .expect("seed:latest is a valid template reference")
    })
}

/// The auto-lifecycle policy a create runs with: the request's, or the
/// resolved template's default.
fn effective_create_auto_lifecycle(
    req: &CreateSandboxRequest,
    resolved_template: &ResolvedCreateTemplate,
) -> Result<AutoLifecyclePolicy, ControllerError> {
    match req.auto_lifecycle.as_ref() {
        Some(policy) => create_auto_lifecycle_policy(Some(policy.clone())),
        None => {
            create_auto_lifecycle_policy(Some(resolved_template.default_auto_lifecycle.clone()))
        }
    }
}

fn create_runtime_from_request(
    runtime: Option<&str>,
) -> Result<(RuntimeKind, &'static str), ControllerError> {
    let requested_runtime = runtime.unwrap_or("fc");
    let runtime = RuntimeKind::parse(requested_runtime)
        .map_err(|error| ControllerError::bad_request(format!("invalid runtime: {error}")))?;
    Ok((runtime, runtime.alias()))
}

#[derive(Debug, Clone)]
pub(crate) struct SandboxCreateOwner {
    pub(crate) user_id: UserId,
    pub(crate) org_id: OrgId,
    pub(crate) email: String,
}

impl SandboxCreateOwner {
    fn local(actor: &User) -> Self {
        Self {
            user_id: actor.id,
            org_id: actor.org_id,
            email: actor.email.clone(),
        }
    }
}

impl From<crate::federated_identity::FederatedOwnerRecord> for SandboxCreateOwner {
    fn from(owner: crate::federated_identity::FederatedOwnerRecord) -> Self {
        Self {
            user_id: owner.user_id,
            org_id: owner.org_id,
            email: owner.email,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct FederatedSandboxCreateContext<'a> {
    owner: Option<&'a crate::federated_identity::FederatedOwner>,
    service_grant: Option<&'a crate::federated_identity::FederatedServiceGrant>,
    egress_profiles: Option<&'a crate::egress_profiles::EgressProfileSelection>,
    tenant: Tenant,
}

impl<'a> FederatedSandboxCreateContext<'a> {
    pub fn new(
        owner: Option<&'a crate::federated_identity::FederatedOwner>,
        service_grant: Option<&'a crate::federated_identity::FederatedServiceGrant>,
        tenant: Tenant,
    ) -> Self {
        Self {
            owner,
            service_grant,
            egress_profiles: None,
            tenant,
        }
    }

    pub(crate) fn with_egress_profiles(
        mut self,
        profiles: Option<&'a crate::egress_profiles::EgressProfileSelection>,
    ) -> Self {
        self.egress_profiles = profiles;
        self
    }
}

pub struct RestoreForkDiskAsNewContext<'a> {
    pub sandbox_id: SandboxId,
    pub federated: FederatedSandboxCreateContext<'a>,
    pub snapshot: crate::controllers::substrate::SnapshotRef<'a>,
    pub operation_id: OperationId,
    pub restore_lease_seconds: u32,
    pub volume_encryption: bool,
    /// Only an unresolved base needs incremental composition.
    pub(crate) added_egress_profiles: Option<&'a crate::egress_profiles::EgressProfileSelection>,
    /// Whose fork this is, from the persisted operation.
    pub activating_client: ActivationClient,
}

/// Whether the owner org has BYOK (per-sandbox volume encryption) enabled.
/// BYOK sandboxes must cold-create with an encrypted rootfs, so they bypass the
/// warm pool — see [`crate::controllers::substrate::pool_eligible_for_create`].
/// A missing org row defaults to `false` (pool-eligible); the create's own
/// owner resolution is the authority on whether the org exists.
pub(crate) async fn org_byok_enabled(db: &Db, org_id: OrgId) -> Result<bool, ControllerError> {
    let enabled = pplx_space_accounts_store::organizations::organization_byok_enabled(db, org_id)
        .await
        .map_err(|err| db_contention_error("failed to read org BYOK flag", &err))?;
    Ok(enabled.unwrap_or(false))
}

/// Cluster-wide opt-in for stamping `volume_encryption` on new sandboxes.
/// `organizations.byok_enabled` is an advisory flag shared with the
/// credential-encryption feature, so volume encryption additionally requires
/// this opt-in — otherwise flipping an org's advisory bit would silently start
/// encrypting its sandboxes. Parsed with the shared flag vocabulary: `0`/`false`
/// are off like unset, empty, and unrecognized values. Only consulted at
/// create: the flag stamped on the row is immutable, so toggling this never
/// changes how an existing sandbox starts, suspends, or restores.
fn byok_volume_encryption_engaged() -> bool {
    pplx_space_env_vars::env_flag_var("SPACE_BYOK_VOLUME_ENCRYPTION", false)
}

#[derive(Debug, thiserror::Error)]
enum PooledCreateRollbackError {
    #[error("failed to clean failed pooled execution claim: {0}")]
    ClaimCleanup(#[source] ControllerError),
    #[error("failed to begin pooled sandbox rollback cleanup transaction: {0}")]
    BeginCleanup(#[source] DbError),
    #[error("failed to clean pooled sandbox rollback database state: {0}")]
    Cleanup(#[source] DbError),
}

/// Why a read of the sandbox row a create just published failed.
#[derive(Debug, thiserror::Error)]
enum CreatedSandboxFetchError {
    #[error(transparent)]
    Database(#[from] DbError),
    /// The row is gone. Displays as the driver's `RowNotFound` did when this
    /// was one, so the internal error's message is unchanged.
    #[error("no rows returned by a query that expected to return at least one row")]
    Missing,
}

fn pooled_prepare_failure_disposition(
    boot_mode: CreateBootMode,
) -> PooledPrepareFailureDisposition {
    match boot_mode {
        CreateBootMode::Fallthrough => PooledPrepareFailureDisposition::FallbackToOnDemand,
        CreateBootMode::Pool | CreateBootMode::Cold | CreateBootMode::BaseSnapshot => {
            PooledPrepareFailureDisposition::Propagate
        }
    }
}

/// The error a terminal pooled-create arm hands back, given whether the claim
/// was actually *released* — not merely whether cleanup returned `Ok`.
///
/// The distinction is load-bearing and substrate-specific. The trait default
/// rolls the claim back and deletes the `sandboxes` row
/// (`PooledPrepareFailureCleanup::FinalizeSandboxDbDelete`); the Kubernetes
/// override only marks the slot `cleanup_pending` and returns
/// `DeferredToReconciler`, which the caller early-returns on, leaving a
/// `paused` row behind. `paused` is durable, so no transient-lifecycle sweeper
/// ages it out. Treating that `Ok` as a release is what this parameter exists
/// to prevent.
///
/// Where the claim was not released the answer must not be retryable: `create`
/// mints a fresh `SandboxId` and carries no idempotency key, so the retry buys
/// a second warm slot and a second row while the first stays under an id the
/// caller never learns.
///
/// `without_retry_after` is not sufficient on its own — it clears the hint
/// fields but leaves `kind`, and both surface translators rebuild a retryable
/// answer from the kind alone before they ever look at the status
/// (`public::sandboxes::controller_error`, `e2b::translate::controller_error`).
fn pooled_create_terminal_error(error: ControllerError, claim_released: bool) -> ControllerError {
    if claim_released {
        error
    } else {
        error.demoted_after_side_effect()
    }
}

fn on_demand_create_terminal_error(
    error: crate::controllers::substrate::SubstrateError,
    removed: bool,
) -> ControllerError {
    use crate::controllers::substrate::SubstrateError;
    if removed {
        let preserve_capacity_retry_after_header =
            matches!(error, SubstrateError::GpuCapacityUnavailable { .. });
        let controller_error = ControllerError::from(error);
        return if preserve_capacity_retry_after_header {
            controller_error.without_convergence_retry_after()
        } else {
            controller_error.without_retry_after()
        };
    }
    let collapsed = match error {
        SubstrateError::Unavailable { message }
        | SubstrateError::KubeApiUnavailable { message }
        | SubstrateError::SandboxNoPod { message }
        | SubstrateError::Unschedulable { message }
        | SubstrateError::GpuCapacityUnavailable { message }
        | SubstrateError::NodeSealed { message, .. }
        | SubstrateError::Timeout { message, .. }
        | SubstrateError::RestoreUploadSettling { message }
        | SubstrateError::RestoreSourcePending { message }
        | SubstrateError::RestoreInFlight { message, .. }
        | SubstrateError::SuspendInFlight { message }
        | SubstrateError::NodeDeleteNotAdmitted { message }
        | SubstrateError::ActivationInFlight { message, .. }
        | SubstrateError::AdmissionRejected { message, .. }
        | SubstrateError::Cancelled { message }
        | SubstrateError::LockContention { message } => SubstrateError::Failed {
            message: message
                .strip_suffix("; retry")
                .unwrap_or(&message)
                .to_string(),
        },
        deterministic @ (SubstrateError::Conflict { .. }
        | SubstrateError::FailedPrecondition { .. }
        | SubstrateError::Failed { .. }
        | SubstrateError::NotFound { .. }
        | SubstrateError::InvalidRequest { .. }
        | SubstrateError::RestoreContextUnavailable { .. }
        | SubstrateError::RetainedFilesystemOnlyCopy { .. }
        | SubstrateError::Unsupported { .. }
        | SubstrateError::NodeTombstoned { .. }
        | SubstrateError::EvacuationClaimLost { .. }) => deterministic.demoted_after_side_effect(),
    };
    ControllerError::from(collapsed).demoted_after_side_effect()
}

fn post_rollback_controller_error(error: ControllerError, removed: bool) -> ControllerError {
    if removed {
        return error.without_retry_after();
    }
    if matches!(
        error.status(),
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::TOO_MANY_REQUESTS
    ) || error.is_lock_contention()
        || error.is_cluster_admission_rejection()
        || error.is_live_cap_refusal()
        || error.is_refused_before_start()
    {
        ControllerError::internal(error.to_string())
    } else {
        error.demoted_after_side_effect()
    }
}

async fn check_create_rollback_ownership(
    db: &Db,
    sandbox_id: SandboxId,
    fence: sandbox_store::create::CreateRollbackFence,
) -> Result<Option<bool>, ControllerError> {
    let current = pplx_space_sandbox_store::get(db, sandbox_id)
        .await
        .map_err(|err| internal_error("CAS fetch failed", sandbox_store_db_error(err)))?;
    Ok(current.map(|record| {
        let owned = sandbox_store::create::create_rollback_row_matches(&record, fence);
        if !owned {
            log_create_ownership_winner(sandbox_id, &record, fence);
        }
        owned
    }))
}

/// Name the row state that took a create's sandbox away: a lost-ownership
/// 409 otherwise leaves no record of which writer won or what it wrote.
fn log_create_ownership_winner(
    sandbox_id: SandboxId,
    record: &pplx_space_sandbox_store::SandboxRecord,
    fence: sandbox_store::create::CreateRollbackFence,
) {
    tracing::warn!(
        %sandbox_id,
        lifecycle = %record.lifecycle,
        placement = %record.placement,
        active_node_id = ?record.active_node_id,
        target_node_id = ?record.target_node_id,
        restore_lease_token = ?record.restore_lease_token,
        lifecycle_changed_at = %record.lifecycle_changed_at,
        updated_at = %record.updated_at,
        created_at_matches = record.created_at == fence.created_at,
        fence_active_node_id = ?fence.active_node_id,
        fence_restore_lease_token = ?fence.restore_lease_token,
        fence_execution_generation = ?fence.execution_generation,
        fence_activation_attempt_id = ?fence.activation_attempt_id,
        fence_only_failed = fence.only_failed,
        "sandbox create lost ownership: another writer moved the row out of this create's fence"
    );
}

async fn try_delete_unclaimed_failed_create(
    db: &Db,
    sandbox_id: SandboxId,
    restore_lease_token: Option<Uuid>,
    context: &'static str,
) -> bool {
    let result: Result<bool, DbError> = async {
        let mut tx = db.begin().await?;
        let deleted = sandbox_store::create::delete_failed_create_if_unclaimed(
            &mut tx,
            sandbox_id,
            restore_lease_token,
        )
        .await?;
        tx.commit().await?;
        Ok(deleted)
    }
    .await;
    match result {
        Ok(removed) => removed,
        Err(error) => {
            tracing::warn!(%sandbox_id, %error, "{context}");
            false
        }
    }
}

pub(crate) fn pooled_prepare_error_is_reclaimable(error: &ControllerError) -> bool {
    // Ahead of the fragment match, because a lost lock race is the most
    // retryable outcome on this path and would never match it. The fragment
    // list names transport signatures ("connection reset", "transport
    // error", ...); the contention message is
    // "operation conflicted with a concurrent change; retry the request",
    // which contains none of them. Without this a contention abort would be
    // labelled `non_retryable_service_unavailable` and fall straight through
    // to a cold create.
    //
    // This predicate gates two loops, and the contention arm is right for
    // both: `prepare_pooled_execution_with_retries` retries in place on the
    // same claim and the same pod after a fixed delay — which is the whole
    // remedy for a transient row-lock collision, since nothing about the slot
    // was wrong — and `pooled_prepare_failure_action` then re-claims a
    // different slot.
    //
    // What it does not fix: an abort caused by DDL holding `ACCESS EXCLUSIVE`
    // on `sandboxes` or `sandbox_k8s_executions` is a property of the table,
    // not the slot, so both loops re-hit it and the request spends its
    // attempts before falling back. That is a latency cost during a migration,
    // not a correctness one, and the alternative — treating contention as
    // non-retryable — gives up the in-place retry that resolves the common
    // row-level case.
    if error.is_lock_contention() {
        return true;
    }
    if !matches!(
        error.status(),
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::REQUEST_TIMEOUT
    ) {
        return false;
    }

    let message = error.to_string().to_ascii_lowercase();
    POOLED_PREPARE_RECLAIMABLE_ERROR_FRAGMENTS
        .iter()
        .any(|fragment| message.contains(fragment))
}

fn pooled_prepare_failure_reason(error: &ControllerError) -> &'static str {
    match (error.status(), pooled_prepare_error_is_reclaimable(error)) {
        (StatusCode::SERVICE_UNAVAILABLE, true) => "transient_service_unavailable",
        (StatusCode::REQUEST_TIMEOUT, true) => "transient_request_timeout",
        (StatusCode::SERVICE_UNAVAILABLE, false) => "non_retryable_service_unavailable",
        (StatusCode::REQUEST_TIMEOUT, false) => "non_retryable_request_timeout",
        (StatusCode::GATEWAY_TIMEOUT, _) => "non_retryable_gateway_timeout",
        (StatusCode::CONFLICT, _) => "non_retryable_conflict",
        (StatusCode::INTERNAL_SERVER_ERROR, _) => "non_retryable_internal",
        _ => "non_retryable_other",
    }
}

fn pooled_prepare_failure_action(
    boot_mode: CreateBootMode,
    error: &ControllerError,
    prepare_attempt: usize,
) -> PooledPrepareFailureAction {
    match pooled_prepare_failure_disposition(boot_mode) {
        PooledPrepareFailureDisposition::Propagate => PooledPrepareFailureAction::Propagate,
        PooledPrepareFailureDisposition::FallbackToOnDemand
            if prepare_attempt < MAX_POOLED_PREPARE_RECLAIM_ATTEMPTS
                && pooled_prepare_error_is_reclaimable(error) =>
        {
            PooledPrepareFailureAction::ReclaimPool
        }
        PooledPrepareFailureDisposition::FallbackToOnDemand => {
            PooledPrepareFailureAction::FallbackToOnDemand
        }
    }
}

struct KubernetesPoolAssignment {
    resources: SandboxResources,
    disk_io_limits: DiskIoLimits,
    source: CreateShapeSource,
}

/// The source explains how the request was resolved, not what the node
/// applied. Forks have no source and can still have an observed allocation.
fn completed_create_details(
    details: SandboxEventDetails,
    source: Option<CreateShapeSource>,
    applied: Option<pplx_space_substrate::AppliedSandboxResources>,
    runtime: &str,
    template: &str,
) -> SandboxEventDetails {
    let shape = applied.unwrap_or_default();
    let details = details.applied_shape(shape.vcpu, shape.memory_mib);
    let Some(source) = source else {
        return details;
    };
    crate::metrics::sandbox::api::create_shape_source(source.as_str(), runtime, template);
    details.shape_source(source)
}

struct ColdCreateShapeInput<'a> {
    capabilities: SubstrateCapabilities,
    runtime: RuntimeKind,
    boot_mode: CreateBootMode,
    template: &'a TemplateName,
    content_hash: &'a str,
    template_release_id: Uuid,
    requested: SandboxResources,
    /// A fork restores the source snapshot, whose shape is fixed.
    restoring: bool,
}

/// Resources for a create that did not adopt a warm-pool sandbox.
///
/// A Kubernetes fallthrough create takes a configured pool's shape, or the
/// shape of the template's preferred enabled warm-pool policy when the release
/// has no materialized pool config. Otherwise
/// a Kubernetes create fills the vCPU and memory the request left unset from
/// the template's build shape, so the row and the pod's annotations carry
/// them; the shim leaves unset values to sandbox-manager, which takes them
/// from the template's metadata on the node. The filled values do not make
/// the request a custom shape; the boot mode was already chosen from the
/// request alone. Forks and direct
/// creates are unchanged: a snapshot fixes their shape on the node, and a
/// direct cold boot already falls back to the template's metadata.
async fn resolve_cold_create_resources(
    db: &Db,
    input: ColdCreateShapeInput<'_>,
) -> Result<(SandboxResources, DiskIoLimits, Option<CreateShapeSource>), ControllerError> {
    let ColdCreateShapeInput {
        capabilities,
        runtime,
        boot_mode,
        template,
        content_hash,
        template_release_id,
        requested,
        restoring,
    } = input;
    // Direct's lack of this shape resolution is its "Cold create shape" gap
    // row (`crates/l40_api/substrate/direct/src/lib.rs`).
    if !capabilities.resolves_cold_create_shape || runtime != RuntimeKind::Firecracker {
        return Ok((requested, DiskIoLimits::default(), None));
    }
    if boot_mode == CreateBootMode::Fallthrough
        && let Some(pool_assignment) =
            resolve_kubernetes_pool_configured_resources(db, template.as_str(), template_release_id)
                .await?
    {
        tracing::debug!(
            template = %template,
            content_hash,
            template_release_id = %template_release_id,
            vcpu = ?pool_assignment.resources.vcpu,
            memory_mib = ?pool_assignment.resources.memory_mib,
            "using Kubernetes pool resources for cold fallthrough create"
        );
        return Ok((
            pool_assignment.resources,
            pool_assignment.disk_io_limits,
            Some(pool_assignment.source),
        ));
    }
    if restoring {
        return Ok((requested, DiskIoLimits::default(), None));
    }
    if requested.vcpu.is_some() && requested.memory_mib.is_some() {
        return Ok((
            requested,
            DiskIoLimits::default(),
            Some(CreateShapeSource::Request),
        ));
    }
    let shape =
        crate::template_inventory_store::release_build_shape(db, template, content_hash, runtime)
            .await
            .map_err(|err| db_contention_error("failed to load template build shape", &err))?;
    let Some(shape) = shape else {
        return Ok((
            requested,
            DiskIoLimits::default(),
            Some(CreateShapeSource::Default),
        ));
    };
    let resources = SandboxResources {
        vcpu: requested.vcpu.or(Some(shape.vcpu.get().get())),
        memory_mib: requested
            .memory_mib
            .or(u32::try_from(shape.memory.as_mib_floor()).ok()),
        disk_mib: requested.disk_mib,
    };
    tracing::debug!(
        template = %template,
        content_hash,
        vcpu = ?resources.vcpu,
        memory_mib = ?resources.memory_mib,
        "using the template's build shape for unset create resources"
    );
    Ok((
        resources,
        DiskIoLimits::default(),
        Some(CreateShapeSource::Build),
    ))
}

fn validate_inherited_pool_disk(disk_mib: Option<u32>) -> Result<(), ControllerError> {
    if let Some(disk_mib) = disk_mib {
        pplx_space_sandbox_model::sandbox_storage::validate_rootfs_mib(disk_mib).map_err(|error| {
            ControllerError::conflict(format!(
                "configured warm-pool disk_mib is unsupported: {error}; an administrator must update or disable the pool configuration"
            ))
        })?;
    }
    Ok(())
}

// The policy fallback deliberately mirrors the zero-demand policy priority in
// `pplx-space-cluster-pool`. `retain_releases` controls which releases receive
// warm slots; it must not limit miss sizing. Any enabled template policy
// supplies the shape for every cold fallthrough create so the persisted shape
// counts as demand for that policy. Without a policy, a twin with no config
// takes its original's ([`original_pool_assignment`]).
async fn resolve_kubernetes_pool_configured_resources(
    db: &Db,
    template_name: &str,
    template_release_id: Uuid,
) -> Result<Option<KubernetesPoolAssignment>, ControllerError> {
    if let Some(assignment) = enabled_pool_assignment(db, template_release_id).await? {
        return Ok(Some(assignment));
    }

    let policy_assignment = WarmPoolStore::new(db.clone())
        .preferred_enabled_policy_assignment(template_name)
        .await
        .map_err(|err| pool_store_error("failed to load warm-pool policy resources", &err))?;
    let Some(policy_assignment) = policy_assignment else {
        return original_pool_assignment(db, template_release_id).await;
    };

    // Prefer a config materialized while the policy lookups were in flight.
    if let Some(assignment) = enabled_pool_assignment(db, template_release_id).await? {
        return Ok(Some(assignment));
    }
    parse_kubernetes_pool_assignment(policy_assignment, CreateShapeSource::Policy).map(Some)
}

/// For a template with no enabled warm-pool policy, the enabled plaintext
/// config of `template_release_id`'s original when the release is a twin
/// with none of its own: its shape, disk size and disk I/O limits. The pool config upsert writes a twin's config only
/// when an operator upserts while that twin resolves, and without a policy
/// the autoscaler gives it none, so a twin that won resolution later would
/// otherwise drop the operator's shape for the request's or the build's.
/// With a policy, the policy shapes the create instead, as for any release
/// without a config, so its demand counts for the policy, and the twin gets a
/// policy-shaped config when the autoscaler selects it as for any release.
async fn original_pool_assignment(
    db: &Db,
    template_release_id: Uuid,
) -> Result<Option<KubernetesPoolAssignment>, ControllerError> {
    let original = pplx_space_template_release_store::twin_original(
        db,
        template_release_id,
        pplx_space_execution_catalog::catalog::initial_environment_reference(),
    )
    .await
    .map_err(|err| db_contention_error("failed to read the release's original", &err))?;
    match original {
        Some(original) => enabled_pool_assignment(db, original).await,
        None => Ok(None),
    }
}

async fn enabled_pool_assignment(
    db: &Db,
    template_release_id: Uuid,
) -> Result<Option<KubernetesPoolAssignment>, ControllerError> {
    WarmPoolStore::new(db.clone())
        .preferred_enabled_plaintext_assignment(template_release_id)
        .await
        .map_err(|err| pool_store_error("failed to load Kubernetes pool resources", &err))?
        .map(|assignment| {
            parse_kubernetes_pool_assignment(assignment, CreateShapeSource::PoolConfig)
        })
        .transpose()
}

fn parse_kubernetes_pool_assignment(
    assignment: pplx_space_cluster_pool::PoolAssignment,
    source: CreateShapeSource,
) -> Result<KubernetesPoolAssignment, ControllerError> {
    validate_inherited_pool_disk(assignment.disk_mib)?;
    let memory_mib = u32::try_from(assignment.memory.as_mib_floor())
        .map_err(|_| ControllerError::internal("Kubernetes pool config has invalid memory_mib"))?;
    Ok(KubernetesPoolAssignment {
        resources: SandboxResources {
            vcpu: Some(assignment.vcpu.get().get()),
            memory_mib: Some(memory_mib),
            disk_mib: assignment.disk_mib,
        },
        disk_io_limits: assignment.disk_io_limits,
        source,
    })
}

/// The TLS interception mode a create resolves to: a sandbox override takes
/// precedence over the resolved template default.
fn effective_tls_interception(
    network_policy_override: Option<&NetworkPolicyV1>,
    template_network_policy: &NetworkPolicyV1,
) -> TlsInterception {
    network_policy_override
        .unwrap_or(template_network_policy)
        .tls_interception
}

impl PooledCreateInput<'_> {
    fn tls_interception(&self) -> TlsInterception {
        effective_tls_interception(self.network_policy_override, self.template_network_policy)
    }
}

fn emit_create_sandbox_event(
    sandbox_id: SandboxId,
    event_type: SandboxEventType,
    details: SandboxEventDetails,
) {
    SandboxEvent::new(sandbox_id, event_type, SandboxEventSource::Api).emit_with(details);
}

struct SandboxCreateEventContext<'a> {
    requested_template: &'a TemplateReference,
    template: &'a str,
    content_hash: &'a str,
    runtime: &'a str,
    boot_mode: CreateBootMode,
    resources: &'a SandboxResources,
    federated_owner: Option<&'a crate::federated_identity::FederatedOwner>,
    volume_encryption: bool,
    tls_interception: TlsInterception,
}

impl SandboxCreateEventContext<'_> {
    fn details(&self) -> SandboxEventDetails {
        // Stamp the immutable per-sandbox encryption decision on every create
        // event so a create timeline alone says whether the sandbox was
        // provisioned on an encrypted rootfs.
        let mut details = SandboxEventDetails::default()
            .trigger(SandboxEventTrigger::User)
            .bool_field(
                pplx_space_events::SandboxEventBoolField::VolumeEncryption,
                self.volume_encryption,
            )
            .owner_source(if self.federated_owner.is_some() {
                pplx_space_accounts::SandboxOwnerSource::FederatedIdentity.as_str()
            } else {
                pplx_space_accounts::SandboxOwnerSource::Local.as_str()
            })
            .requested_template(self.requested_template.to_string())
            .template_id(self.template)
            .template_content_hash(self.content_hash)
            .runtime(self.runtime)
            .boot_type(self.boot_mode.as_str())
            .tls_interception(self.tls_interception.as_str());

        if let Some(owner) = self.federated_owner {
            details = details
                .upstream_issuer(owner.issuer.as_str())
                .upstream_org_id(owner.org_id.as_str())
                .upstream_subject_id(owner.subject_id.as_str());
        }

        if let Some(vcpu) = self.resources.vcpu {
            details = details.vcpu(vcpu.to_string());
        }
        if let Some(memory_mib) = self.resources.memory_mib {
            details = details.memory_mib(memory_mib.to_string());
        }
        if let Some(disk_mib) = self.resources.disk_mib {
            details = details.disk_mib(disk_mib.to_string());
        }

        details
    }
}

fn federated_service_grant_store_error(
    err: crate::federated_identity::FederatedGrantStoreError,
) -> ControllerError {
    match err {
        crate::federated_identity::FederatedGrantStoreError::OwnerMismatch => {
            ControllerError::bad_request(
                "federated service grant owner does not match sandbox owner",
            )
        }
        crate::federated_identity::FederatedGrantStoreError::StaleRenewalOfExpiredGrant => {
            // The offered grant is not newer than a stored grant that has
            // already expired: nothing usable can be persisted. Retryable —
            // the caller's next mint produces a genuinely newer grant.
            ControllerError::service_unavailable(
                "grant renewal is older than the stored, already-expired grant; re-mint and retry",
            )
        }
        crate::federated_identity::FederatedGrantStoreError::Upsert(err) => {
            db_contention_error("failed to upsert sandbox federated service grant", &err)
        }
    }
}

fn pool_slot_claimed_event_details(
    claim: &PooledExecutionClaim,
    context: &SandboxCreateEventContext<'_>,
) -> SandboxEventDetails {
    let mut details = context
        .details()
        .claim_id(claim.claim_id.to_string())
        .pod_name(&claim.pod_name)
        .execution_generation(claim.execution_generation.to_string());

    if let Some(pool_slot_id) = claim.pool_slot_id {
        details = details.pool_slot_id(pool_slot_id.to_string());
    }
    if !claim.pod_ip.is_empty() {
        details = details.pod_ip(&claim.pod_ip);
    }

    details
}

struct ForkDiskRestore<'a> {
    snapshot: crate::controllers::substrate::SnapshotRef<'a>,
    volume_encryption: bool,
    added_egress_profiles: Option<&'a crate::egress_profiles::EgressProfileSelection>,
}

struct SandboxCreateExecutionMode<'a> {
    sandbox_id: SandboxId,
    /// `sandbox_id` is visible to the caller and must be the created ID.
    sandbox_id_pinned: bool,
    /// The warm-pool slot this create was admitted against. Its reserved ID is
    /// `sandbox_id`, so this is the one way a pinned create may adopt a slot.
    admitted_pool_claim: Option<AdmittedPoolClaim>,
    federated: FederatedSandboxCreateContext<'a>,
    restore_from: Option<ForkDiskRestore<'a>>,
    restore_operation_id: Option<OperationId>,
    restore_lease_seconds: u32,
    /// Whose activation this create is. A new sandbox has no record, so an
    /// inheriting create (a fork queued before forks carried their client)
    /// has no client id to label or record.
    attribution: ActivationAttribution,
}

fn pool_attempt_resources(pool_shape: Option<PooledExecutionPoolShape>) -> SandboxResources {
    SandboxResources {
        vcpu: pool_shape.map(|shape| shape.vcpu),
        memory_mib: pool_shape.map(|shape| shape.memory_mib),
        disk_mib: pool_shape.and_then(|shape| shape.disk_mib),
    }
}

impl SandboxController {
    pub async fn list_responses(
        &self,
        db: &Db,
        db_sandboxes: &[Sandbox],
        include_observed_only: bool,
    ) -> Result<Vec<SandboxResponse>, ControllerError> {
        let ids = db_sandboxes
            .iter()
            .map(|sandbox| sandbox.id)
            .collect::<Vec<_>>();
        let observed = fetch_sandbox_observed_states(db, &ids).await?;
        let mut responses = db_sandboxes
            .iter()
            .map(|sandbox| sandbox_to_cached_response(sandbox, observed.get(&sandbox.id)))
            .collect::<Vec<_>>();
        if include_observed_only {
            let observed_only = fetch_observed_only_sandboxes(db, &ids).await?;
            responses.extend(observed_only_responses(db, &observed_only).await?);
        }
        Ok(responses)
    }

    pub async fn upsert_federated_service_grant(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        owner: &crate::federated_identity::FederatedOwner,
        grant: &crate::federated_identity::FederatedServiceGrant,
    ) -> Result<(), ControllerError> {
        crate::federated_identity::upsert_sandbox_federated_service_grant(
            db,
            sandbox_id,
            owner,
            grant,
            self.federated_grant_audience.as_str(),
            crate::federated_identity::FEDERATED_OWNER_GRANT_PURPOSE,
        )
        .await
        .map_err(federated_service_grant_store_error)
    }

    pub async fn create(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        federated: FederatedSandboxCreateContext<'_>,
        activating_client: ActivationClient,
    ) -> Result<SandboxResponse, ControllerError> {
        let sandbox_id = SandboxId::new();
        super::lifecycle::user_admission::admit_user_lifecycle(
            sandbox_id,
            super::lifecycle::user_admission::UserLifecycleRequest::Create,
        );
        self.create_with_sandbox_id_inner(
            db,
            actor,
            req,
            metric_identity,
            SandboxCreateExecutionMode {
                sandbox_id,
                attribution: ActivationAttribution::resolve(activating_client, None),
                sandbox_id_pinned: false,
                admitted_pool_claim: None,
                federated,
                restore_from: None,
                restore_operation_id: None,
                restore_lease_seconds: 0,
            },
        )
        .await
    }

    pub async fn create_with_sandbox_id(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        federated: FederatedSandboxCreateContext<'_>,
    ) -> Result<SandboxResponse, ControllerError> {
        self.create_with_sandbox_id_inner(
            db,
            actor,
            req,
            metric_identity,
            SandboxCreateExecutionMode {
                sandbox_id,
                sandbox_id_pinned: true,
                admitted_pool_claim: None,
                federated,
                restore_from: None,
                restore_operation_id: None,
                restore_lease_seconds: 0,
                // Native `/v1` creates.
                attribution: ActivationAttribution::native(),
            },
        )
        .await
    }

    /// Create under `sandbox_id`, which is the reserved ID of the warm-pool
    /// slot `admitted` claimed when the create was admitted. Adopts that slot
    /// when it is still claimed for this create and fit to adopt; otherwise
    /// builds cold under the same ID, past the slot pod's generation. While a
    /// slot this create will not adopt still owns a pod under the ID, answers
    /// a retryable error carrying [`ControllerRetryAfterCause::PoolSlotRelease`].
    // `create_with_sandbox_id`'s arguments plus the admitted claim.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_with_admitted_pool_claim(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        admitted: AdmittedPoolClaim,
        federated: FederatedSandboxCreateContext<'_>,
    ) -> Result<SandboxResponse, ControllerError> {
        self.create_with_sandbox_id_inner(
            db,
            actor,
            req,
            metric_identity,
            SandboxCreateExecutionMode {
                sandbox_id,
                sandbox_id_pinned: true,
                admitted_pool_claim: Some(admitted),
                federated,
                restore_from: None,
                restore_operation_id: None,
                restore_lease_seconds: 0,
                // Native `/v1` creates.
                attribution: ActivationAttribution::native(),
            },
        )
        .await
    }

    /// Whether a failed adoption under `sandbox_id` still owes a pool cleanup
    /// that will tear the sandbox down, so its row does not confirm a create.
    pub async fn admitted_pool_cleanup_pending(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<bool, ControllerError> {
        self.lifecycle
            .substrate
            .admitted_pool_cleanup_pending(sandbox_id)
            .await
    }

    /// Decide, before a create is recorded, whether it may be admitted
    /// against a warm-pool slot, and of which template release.
    ///
    /// Eligible only for a request the executor would adopt the slot for
    /// ([`Self::admitted_pool_adoption_eligible`]) and that the slot's shape
    /// already serves: no custom vcpu, memory, or disk, and no node-pool pin.
    /// Fails closed: anything this cannot establish here (the org's row, its
    /// encryption setting, the runtime, the template release, the lifecycle
    /// policy) answers ineligible, and the create runs cold as it would
    /// without admission. An org with encryption enabled is always
    /// ineligible, whatever the cluster's encryption opt-in says, because
    /// every warm-pool slot is plaintext.
    pub async fn plan_admission_pool_claim(
        &self,
        db: &Db,
        org_id: OrgId,
        req: &CreateSandboxRequest,
    ) -> AdmissionPoolPlan {
        if req.vcpu.is_some()
            || req.memory_mib.is_some()
            || req.disk_mib.is_some()
            || req.node_pool.is_some()
            || req.gpu_count.is_some_and(|count| count > 0)
        {
            return AdmissionPoolPlan::Ineligible;
        }
        let Ok((runtime, backend)) = create_runtime_from_request(req.runtime.as_deref()) else {
            return AdmissionPoolPlan::Ineligible;
        };
        let Ok(boot_mode) = CreateBootMode::from_api(req.boot_mode.as_deref(), false) else {
            return AdmissionPoolPlan::Ineligible;
        };
        // Fails closed on an unknown org, unlike `org_byok_enabled`.
        match pplx_space_accounts_store::organizations::organization_byok_enabled(db, org_id).await
        {
            Ok(Some(false)) => {}
            Ok(Some(true) | None) => return AdmissionPoolPlan::Ineligible,
            Err(error) => {
                tracing::warn!(
                    %error,
                    "failed to read the org encryption flag; admitting without a pool claim"
                );
                return AdmissionPoolPlan::Ineligible;
            }
        }
        let template_reference = create_template_reference(req);
        let Ok(resolved_template) = self
            .resolve_create_template(
                db,
                &template_reference,
                runtime,
                org_id,
                ReleaseMissReport::Classified,
            )
            .await
        else {
            return AdmissionPoolPlan::TemplateMiss;
        };
        let Ok(auto_lifecycle) = effective_create_auto_lifecycle(req, &resolved_template) else {
            return AdmissionPoolPlan::Ineligible;
        };
        if !self.admitted_pool_adoption_eligible(req, &auto_lifecycle, boot_mode, backend)
            || check_create_confinement(
                db,
                req,
                template_reference.name().as_str(),
                &resolved_template,
                runtime,
                false,
            )
            .await
            .is_err()
        {
            return AdmissionPoolPlan::Ineligible;
        }
        AdmissionPoolPlan::Eligible {
            template_release_id: resolved_template.template_release_id,
        }
    }

    /// Claim a ready slot of `template_release_id` inside `tx`, the
    /// transaction that records the create. See
    /// [`SubstrateAdapter::claim_admission_pool_slot`].
    pub async fn claim_admission_pool_slot(
        &self,
        tx: &mut pplx_space_postgres_pool::Tx<'_>,
        template_release_id: Uuid,
    ) -> Result<Option<AdmissionPoolClaim>, ControllerError> {
        self.lifecycle
            .substrate
            .claim_admission_pool_slot(tx, template_release_id)
            .await
    }

    pub async fn restore_fork_disk_as_new(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        restore: RestoreForkDiskAsNewContext<'_>,
    ) -> Result<SandboxResponse, ControllerError> {
        self.create_with_sandbox_id_inner(
            db,
            actor,
            req,
            metric_identity,
            SandboxCreateExecutionMode {
                sandbox_id: restore.sandbox_id,
                sandbox_id_pinned: true,
                admitted_pool_claim: None,
                federated: restore.federated,
                restore_from: Some(ForkDiskRestore {
                    snapshot: restore.snapshot,
                    volume_encryption: restore.volume_encryption,
                    added_egress_profiles: restore.added_egress_profiles,
                }),
                restore_operation_id: Some(restore.operation_id),
                restore_lease_seconds: restore.restore_lease_seconds,
                attribution: ActivationAttribution::resolve(restore.activating_client, None),
            },
        )
        .await
    }

    async fn create_with_sandbox_id_inner(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        mode: SandboxCreateExecutionMode<'_>,
    ) -> Result<SandboxResponse, ControllerError> {
        Box::pin(self.create_with_sandbox_id_unboxed(db, actor, req, metric_identity, mode)).await
    }

    async fn create_with_sandbox_id_unboxed(
        &self,
        db: &Db,
        actor: &User,
        req: &CreateSandboxRequest,
        metric_identity: SandboxApiMetricIdentity,
        mode: SandboxCreateExecutionMode<'_>,
    ) -> Result<SandboxResponse, ControllerError> {
        if let Some(size_mib) = req.disk_mib {
            pplx_space_sandbox_model::sandbox_storage::validate_rootfs_mib(size_mib)
                .map_err(|error| ControllerError::bad_request(format!("disk_mib: {error}")))?;
        }
        let SandboxCreateExecutionMode {
            sandbox_id,
            sandbox_id_pinned,
            admitted_pool_claim,
            federated,
            restore_from,
            restore_operation_id,
            restore_lease_seconds,
            attribution,
        } = mode;
        // Off, the create records no client and its pod is unlabeled, cold or
        // adopted.
        let client_id = self
            .lifecycle
            .substrate
            .activation_client_attribution()
            .gate(attribution.key().pod_label(None));
        let fork_volume_encryption = restore_from
            .as_ref()
            .map(|restore| restore.volume_encryption);
        let fork_added_egress_profiles = restore_from
            .as_ref()
            .and_then(|restore| restore.added_egress_profiles);
        let restore_from = restore_from.map(|restore| restore.snapshot);
        let egress_profiles = if let Some(selected) = federated.egress_profiles {
            selected.clone()
        } else if restore_from.is_some() {
            return Err(ControllerError::internal(
                "fork restore requires an explicit egress profile selection",
            ));
        } else {
            self.egress_profiles
                .select(None, federated.owner.is_some())
                .map_err(|error| ControllerError::bad_request(error.to_string()))?
        };
        if restore_from.is_some() && req.node_pool.is_some() {
            return Err(ControllerError::bad_request(
                "node-pool placement is not supported for fork disk restores",
            ));
        }
        let federated_owner = federated.owner;
        let federated_service_grant = federated.service_grant;
        if federated_owner.is_some() != federated_service_grant.is_some() {
            return Err(ControllerError::bad_request(
                "federated sandbox creates require a federated service grant",
            ));
        }
        let env = sanitize_create_env(&req.env);
        let (runtime, backend) = create_runtime_from_request(req.runtime.as_deref())?;
        let backend = backend.to_string();
        let template_reference = create_template_reference(req);
        let template_name = template_reference.name().clone();
        let template = template_name.as_str();
        let sandbox_uuid = sandbox_id;
        let create_owner = match federated_owner {
            Some(owner) => crate::federated_identity::materialize_owner(db, owner)
                .await
                .map_err(crate::controllers::materialize_owner_error)?
                .into(),
            None => SandboxCreateOwner::local(actor),
        };
        let resolved_template = self
            .resolve_create_template(
                db,
                &template_reference,
                runtime,
                create_owner.org_id,
                ReleaseMissReport::Classified,
            )
            .await?;
        let resolved_template_release_id = resolved_template.template_release_id;
        let resolved_content_hash = resolved_template.content_hash.clone();
        let create_path_started_at = Instant::now();
        let create_path_claim_duration_nanos = Arc::new(AtomicU64::new(0));
        let mut create_path = CreatePathEmitter {
            template,
            content_hash: &resolved_content_hash,
            surface: metric_identity.surface.as_str(),
            started_at: create_path_started_at,
            observation: PoolCreateObservation::error(),
            claim_duration_nanos: Arc::clone(&create_path_claim_duration_nanos),
            request_succeeded: false,
        };
        let auto_lifecycle = effective_create_auto_lifecycle(req, &resolved_template)?;
        check_create_confinement(
            db,
            req,
            template,
            &resolved_template,
            runtime,
            restore_from.is_some(),
        )
        .await?;
        let template_network_policy = resolved_template.default_network_policy;
        // Never subtract a guessed profile from an unresolved source.
        let mut sources = None;
        let selected = if let Some(added) = fork_added_egress_profiles {
            if added.is_empty() {
                crate::egress_profiles::EgressProfiles::default()
            } else {
                self.egress_profiles.resolve(added)?
            }
        } else {
            let selected = self.egress_profiles.resolve(&egress_profiles)?;
            if self.live_network_policy {
                sources = Some(crate::egress_profiles::sources(
                    req.network_policy.as_ref(),
                    Some(resolved_template.default_network_policy_generation as i64),
                    &selected,
                )?);
            }
            selected
        };
        let network_policy_override = crate::egress_profiles::compose_override(
            &selected,
            req.network_policy.clone(),
            Some(&template_network_policy),
            self.tls_interception_exemptions.as_ref(),
        )?;
        drop(selected);
        if let Some(policy) = network_policy_override.as_ref() {
            crate::controllers::ensure_no_egress_forward_rules(
                policy,
                ControllerError::bad_request,
            )?;
        }
        if let Some(guest_config) = req.guest_config.as_ref() {
            pplx_space_guest_config::admit_guest_config(
                guest_config,
                pplx_space_guest_config::create_environment(runtime),
            )
            .map_err(|err| ControllerError::bad_request(format!("guest_config rejected: {err}")))?;
        }
        let tls_interception =
            effective_tls_interception(network_policy_override.as_ref(), &template_network_policy);
        let tls_interception_on = !tls_interception.is_off();
        let network_policy_override_json = network_policy_override
            .as_ref()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|error| {
                ControllerError::internal(format!("failed to serialize network policy: {error}"))
            })?;
        let template_network_policy_generation =
            resolved_template.default_network_policy_generation;
        let requested_resources = SandboxResources {
            vcpu: req.vcpu,
            memory_mib: req.memory_mib,
            disk_mib: req.disk_mib,
        };
        let boot_mode = CreateBootMode::from_api(
            req.boot_mode.as_deref(),
            requested_resources.has_custom_vm_shape(),
        )?;

        // Immutable per-sandbox encryption stamp: decided exactly once, here.
        // It gates the pool bypass below, lands on the control-plane row, and
        // rides the substrate create to the node row.
        let org_byok = org_byok_enabled(db, create_owner.org_id).await?;
        let encryption_required = org_byok && byok_volume_encryption_engaged();
        let volume_encryption = match fork_volume_encryption {
            Some(frozen) => {
                if (frozen && !org_byok) || (!frozen && encryption_required) {
                    return Err(ControllerError::bad_request(
                        "fork encryption no longer satisfies the organization's policy",
                    ));
                }
                frozen
            }
            None => encryption_required,
        };
        // A placed create must land in its pool. Warm-pool pods are pre-created
        // on general nodes, so a pin can't adopt one — bypass the warm pool when
        // a pin is set, and reject the incompatible `boot_mode=pool` + pin combo.
        let placement_requested = req.node_pool.is_some();
        if placement_requested && boot_mode == CreateBootMode::Pool {
            return Err(ControllerError::bad_request(
                "node_pool placement is incompatible with boot_mode=pool",
            ));
        }
        let gpu_spec = validate_create_gpu_request(req, boot_mode, restore_from.is_some())?;
        let gpu_requested = gpu_spec.is_some();
        // The live cap runs before the create branches between an admitted
        // claim, a pool bypass and a pool attempt, so forks and pinned creates
        // are capped too and a warm pod isn't claimed only to be refused. A
        // refusal comes before any cluster token is spent.
        let live = super::lifecycle::reserve_live_cap(
            self.lifecycle.cluster_admission.as_ref(),
            sandbox_uuid,
            &attribution,
        )
        .await?
        .map(tokio::sync::Mutex::new);
        // The warm-pool attempt can run under a different mode than the
        // create: a shaped default create tries the pool (`Fallthrough`) but
        // stays `Cold`, so a miss below boots cold at the requested shape
        // rather than at the pool config's shape.
        let pool_attempt_boot_mode =
            boot_mode.for_pool_attempt(req.boot_mode.as_deref(), &requested_resources);
        let pooled_input = PooledCreateInput {
            federated_grant_audience: self.federated_grant_audience.clone(),
            db,
            req,
            env: &env,
            metric_identity,
            planned_sandbox_id: sandbox_id,
            sandbox_id_pinned,
            create_owner: &create_owner,
            tenant: federated.tenant,
            auto_lifecycle: &auto_lifecycle,
            backend: &backend,
            requested_template: &template_reference,
            template,
            content_hash: &resolved_content_hash,
            template_release_id: resolved_template_release_id,
            egress_profiles: egress_profiles.clone(),
            template_network_policy: &template_network_policy,
            template_network_policy_generation,
            network_policy_override: network_policy_override.as_ref(),
            sources: sources.as_ref(),
            boot_mode: pool_attempt_boot_mode,
            federated_owner,
            federated_service_grant,
            volume_encryption,
            client_id: client_id.as_ref(),
            live_cap: live.as_ref(),
        };
        // Set when this create was admitted against a warm-pool slot and is
        // building cold instead: the slot's pod used this ID's generation 1.
        let mut skip_pool_reserved_generation = false;
        if let Some(admitted) = admitted_pool_claim {
            let adoption_eligible = restore_from.is_none()
                && self.admitted_pool_adoption_eligible(req, &auto_lifecycle, boot_mode, &backend);
            let PoolCreateResult {
                response,
                observation,
            } = Self::try_create_from_admitted_pool_claim_with_substrate(
                &self.lifecycle.substrate,
                pooled_input,
                admitted,
                adoption_eligible,
                Arc::clone(&create_path_claim_duration_nanos),
            )
            .await?;
            create_path.set_observation(observation);
            if let Some(response) = response {
                // The pool attempt already moved the member to the adopted
                // sandbox's id.
                super::lifecycle::keep_live(live.map(tokio::sync::Mutex::into_inner));
                create_path.mark_request_succeeded();
                crate::metrics::sandbox::api::sandbox_created(tls_interception_on);
                return Ok(response);
            }
            skip_pool_reserved_generation = true;
        } else if let Some(observation) =
            pool_bypass_observation(placement_requested, restore_from.is_some(), gpu_requested)
        {
            create_path.set_observation(observation);
        } else {
            let PoolCreateResult {
                response,
                observation,
            } = self
                .try_create_from_pool(pooled_input, Arc::clone(&create_path_claim_duration_nanos))
                .await?;
            create_path.set_observation(observation);
            if let Some(response) = response {
                // The pool attempt already moved the member to the adopted
                // sandbox's id.
                super::lifecycle::keep_live(live.map(tokio::sync::Mutex::into_inner));
                create_path.mark_request_succeeded();
                crate::metrics::sandbox::api::sandbox_created(tls_interception_on);
                return Ok(response);
            }
        }
        let live = live.map(tokio::sync::Mutex::into_inner);
        // A pool attempt that fell back to cold may have moved the member to
        // a claimed pool sandbox: it counts under this create's own id again,
        // and no pod exists for it until the cold create makes one.
        let live = match live {
            Some(mut live) => {
                live.swap(sandbox_uuid).await;
                live.no_pod_yet();
                Some(live)
            }
            None => None,
        };
        if boot_mode == CreateBootMode::Pool {
            return Err(ControllerError::service_unavailable(
                "boot_mode=pool requested but no warm-pool sandbox is available",
            ));
        }
        let requested_memory_mib = requested_resources.memory_mib;
        let (resources, disk_io_limits, shape_source) = resolve_cold_create_resources(
            db,
            ColdCreateShapeInput {
                capabilities: self.lifecycle.substrate.capabilities(),
                runtime,
                boot_mode,
                template: &template_name,
                content_hash: &resolved_content_hash,
                template_release_id: resolved_template_release_id,
                requested: requested_resources,
                restoring: restore_from.is_some(),
            },
        )
        .await?;
        // Only a size the caller asked for may be refused by a node; a pool,
        // template or snapshot shape is clamped as before.
        let memory_declared = restore_from.is_none()
            && requested_memory_mib.is_some()
            && resources.memory_mib == requested_memory_mib;

        // A warm-pool hit returned above, so this create builds a new pod.
        let admission = self.admit_cluster_cold_create().await;
        // A fork's size comes from its source snapshot, not this request.
        if restore_from.is_none()
            && let Some(sample) = requested_size_metrics::admission(&admission)
        {
            requested_size_metrics::record_create(
                metric_identity.surface,
                sample,
                template,
                &resources,
                shape_source,
            );
        }
        admission?;

        // Store the resolved hash as the sandbox's immutable build pin; wake and restore
        // keep using it even if a tag moves later.
        let egress_profile_names = egress_profiles.as_names();
        let insert = pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_uuid,
            name: req.name.as_deref(),
            user_id: create_owner.user_id,
            org_id: create_owner.org_id,
            managed_by: self.lifecycle.substrate.managed_by(),
            template,
            content_hash: &resolved_content_hash,
            vcpu: stored_resource(resources.vcpu, "vcpu")?,
            memory_mib: stored_resource(resources.memory_mib, "memory_mib")?,
            disk_mib: stored_resource(resources.disk_mib, "disk_mib")?,
            disk_io_limits,
            env: &env,
            metadata: &req.metadata,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override_json: network_policy_override_json.as_ref(),
            egress_profiles: &egress_profile_names,
            activating_client_id: client_id.as_ref(),
        };
        let inserted_at = match (federated_owner, federated_service_grant) {
            (None, None) => {
                if let Some(guest_config) = req.guest_config.clone() {
                    let mut tx = db.begin().await.map_err(|err| {
                        db_contention_error("failed to start sandbox create transaction", &err)
                    })?;
                    let inserted_at = pplx_space_sandbox_store::create::insert_unplaced_at(
                        &mut tx,
                        &insert,
                        federated.tenant,
                        volume_encryption,
                        restore_operation_id.map(|operation_id| operation_id.as_uuid()),
                        i64::from(restore_lease_seconds),
                        sources.as_ref(),
                    )
                    .await
                    .map_err(|err| sandbox_insert_error(sandbox_store_db_error(err)))?;
                    pplx_space_sandbox_store::guest_config::set_override(
                        &mut tx,
                        sandbox_id,
                        Some(&guest_config.for_create_at(time::OffsetDateTime::now_utc())),
                    )
                    .await
                    .map_err(|err| {
                        db_contention_error(
                            "failed to persist guest_config override on sandbox create",
                            &sandbox_store_db_error(err),
                        )
                    })?;
                    tx.commit().await.map_err(|err| {
                        db_contention_error("failed to commit sandbox create transaction", &err)
                    })?;
                    inserted_at
                } else {
                    pplx_space_sandbox_store::create::insert_unplaced_at(
                        db,
                        &insert,
                        federated.tenant,
                        volume_encryption,
                        restore_operation_id.map(|operation_id| operation_id.as_uuid()),
                        i64::from(restore_lease_seconds),
                        sources.as_ref(),
                    )
                    .await
                    .map_err(|err| sandbox_insert_error(sandbox_store_db_error(err)))?
                }
            }
            (Some(owner), Some(grant)) => {
                let mut tx = db.begin().await.map_err(|err| {
                    db_contention_error(
                        "failed to start federated sandbox create transaction",
                        &err,
                    )
                })?;
                let inserted_at = pplx_space_sandbox_store::create::insert_unplaced_at(
                    &mut tx,
                    &insert,
                    federated.tenant,
                    volume_encryption,
                    restore_operation_id.map(|operation_id| operation_id.as_uuid()),
                    i64::from(restore_lease_seconds),
                    sources.as_ref(),
                )
                .await
                .map_err(|err| sandbox_insert_error(sandbox_store_db_error(err)))?;
                if let Some(guest_config) = req.guest_config.clone() {
                    pplx_space_sandbox_store::guest_config::set_override(
                        &mut tx,
                        sandbox_id,
                        Some(&guest_config.for_create_at(time::OffsetDateTime::now_utc())),
                    )
                    .await
                    .map_err(|err| {
                        db_contention_error(
                            "failed to persist guest_config override on federated sandbox create",
                            &sandbox_store_db_error(err),
                        )
                    })?;
                }
                crate::federated_identity::upsert_sandbox_federated_service_grant_tx(
                    &mut tx,
                    sandbox_uuid,
                    owner,
                    grant,
                    self.federated_grant_audience.as_str(),
                    crate::federated_identity::FEDERATED_OWNER_GRANT_PURPOSE,
                )
                .await
                .map_err(federated_service_grant_store_error)?;
                tx.commit().await.map_err(|err| {
                    db_contention_error(
                        "failed to commit federated sandbox create transaction",
                        &err,
                    )
                })?;
                inserted_at
            }
            _ => {
                return Err(ControllerError::bad_request(
                    "federated sandbox creates require a federated service grant",
                ));
            }
        };
        if skip_pool_reserved_generation
            && let Err(error) = self
                .lifecycle
                .substrate
                .skip_admitted_pool_generation(sandbox_id)
                .await
        {
            // Nothing has been created yet; remove the row if still unclaimed so
            // a retry starts clean rather than allocating the slot pod's generation.
            if !try_delete_unclaimed_failed_create(
                db,
                sandbox_uuid,
                restore_operation_id.map(|id| id.as_uuid()),
                "failed to delete sandbox row after reserving its execution generation failed",
            )
            .await
            {
                return Err(post_rollback_controller_error(error, false));
            }
            return Err(error);
        }
        let create_event_context = SandboxCreateEventContext {
            requested_template: &template_reference,
            template,
            content_hash: &resolved_content_hash,
            runtime: &backend,
            boot_mode,
            resources: &resources,
            federated_owner,
            volume_encryption,
            tls_interception,
        };
        let create_event_details = || create_event_context.details();
        emit_create_sandbox_event(
            sandbox_id,
            SandboxEventType::CreateRequested,
            create_event_details(),
        );

        let template_ref = TemplateRef {
            template: &template_name,
            content_hash: Some(&resolved_content_hash),
            boot_mode,
            runtime: &backend,
        };
        let actor_email = Email::parse(create_owner.email.clone()).map_err(|error| {
            ControllerError::bad_request(format!("invalid actor email: {error}"))
        })?;
        let actor_ref = ActorRef::new(create_owner.user_id, create_owner.org_id, actor_email);

        // The substrate may persist the pod even when the call then fails (an
        // ambiguous create, or an error after the pod exists), so from here a
        // failure lets the member lapse. The cap bounds what failed creates
        // can hold this way: once they fill it, the next reserve refuses
        // before reaching here.
        let mut live = live;
        if let Some(live) = live.as_mut() {
            live.pod_may_exist();
        }
        let outcome = match self
            .lifecycle
            .substrate
            .create_execution(CreateExecutionRequest {
                metric_identity,
                sandbox_id,
                actor: &actor_ref,
                template_ref: &template_ref,
                resources: &resources,
                memory_declared,
                disk_io_limits,
                env: &env,
                auto_lifecycle: &auto_lifecycle,
                network_policy_override: network_policy_override.as_ref(),
                network_policy_generation: 1,
                template_network_policy: &template_network_policy,
                template_network_policy_generation,
                restore_from,
                wait_until_ready: req.wait_until_ready,
                command_ready_wait: req.command_ready_wait,
                volume_encryption,
                node_pool: req.node_pool.as_ref(),
                gpu: gpu_spec.as_ref(),
                client_id: client_id.as_ref(),
            })
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                crate::metrics::sandbox::api::lifecycle_error(
                    sandbox_uuid,
                    metric_identity,
                    "substrate",
                );
                emit_create_sandbox_event(
                    sandbox_id,
                    SandboxEventType::CreateFailed,
                    create_event_details().error(err.to_string()),
                );
                let row_removal_confirmed = try_delete_unclaimed_failed_create(
                    db,
                    sandbox_uuid,
                    restore_operation_id.map(|id| id.as_uuid()),
                    "failed to delete sandbox row after substrate create failure",
                )
                .await
                    // The node can give the create up, which fails its row,
                    // while this waits. The rollback claims a row this create
                    // inserted only once it is `failed`.
                    || (restore_operation_id.is_none()
                        && self
                            .rollback_created_sandbox_fenced(
                                db,
                                sandbox_uuid,
                                sandbox_store::create::CreateRollbackFence {
                                    created_at: inserted_at,
                                    active_node_id: None,
                                    restore_lease_token: None,
                                    execution_generation: None,
                                    activation_attempt_id: None,
                                    only_failed: true,
                                },
                            )
                            .await);
                // With the row gone, this create did NOT leave node work
                // converging (a timeout here failed the substrate's preserve
                // check, e.g. the pod never scheduled), so strip any retry
                // marker — ECW/native clients must not retry/resume a deleted
                // sandbox. When the delete itself failed (or stepped aside for
                // an active execution) the row survives, and every retryable
                // status or marker must demote so a `create` retry cannot add a
                // second row alongside it.
                return Err(on_demand_create_terminal_error(err, row_removal_confirmed));
            }
        };

        // The runtime exists from here on, so a later error still leaves a
        // live sandbox: the member lapses after one TTL rather than being
        // released, covering the reflectors' watch delay.
        super::lifecycle::keep_live(live);

        let outcome_sandbox_uuid = outcome.sandbox_id;
        let mut lifecycle = outcome.initial_lifecycle;
        let mut placement = outcome.initial_placement;
        let mut lease_completion = outcome.lease_completion;
        let (mut execution_generation, mut activation_attempt_id) = resolve_create_execution_fence(
            lease_completion,
            outcome.rollback_attempt,
            outcome.binding.as_ref().map(|b| b.execution_generation),
        );
        let restore_lease_token = restore_operation_id.map(|operation_id| operation_id.as_uuid());
        let mk_rollback_fence = |execution_generation, activation_attempt_id, only_failed| {
            sandbox_store::create::CreateRollbackFence {
                created_at: inserted_at,
                active_node_id: outcome.active_node_id,
                restore_lease_token,
                execution_generation,
                activation_attempt_id,
                only_failed,
            }
        };
        let rb_and_release =
            |f, l| self.rollback_created_and_release_lease(db, outcome_sandbox_uuid, f, l);
        let complete_lease = |l| {
            self.lifecycle
                .substrate
                .complete_activation_lease(outcome_sandbox_uuid, l)
        };

        if restore_operation_id.is_none()
            && let Some(active_node_id) = outcome.active_node_id
        {
            sandbox_store::create::record_created_placement_if_unplaced_creating(
                db,
                outcome_sandbox_uuid,
                active_node_id,
            )
            .await
            .map_err(|err| {
                // Not classified, deliberately: the sandbox is already
                // started. `create` mints a fresh `SandboxId::new()` per
                // request with no idempotency key, so telling the caller to
                // retry provisions a *second* sandbox while this one stays
                // live and unknown to them. A 500 is the correct answer after
                // irreversible work — see `db_contention_error`'s exception.
                internal_error("Sandbox started but DB placement update failed", err)
            })?;
        }

        // A budget-exhausted slow create is preserved before the guest is
        // command-ready (`command_ready == false`). File-change tracking needs
        // a command-ready guest; enabling it here would start *another*
        // readiness wait past the ALB budget, and returning the sandbox
        // without it would silently miss changes the caller asked to track.
        // So for a file-change create that didn't reach readiness, roll back
        // and return a retryable error — a fast retry of the create sets
        // tracking up. (file_changes is native-only; ECW never sets it, and
        // the non-file-change slow create still gets the preserve path below.)
        if req
            .file_changes
            .as_ref()
            .is_some_and(|file_changes| file_changes.enabled)
            && !outcome.command_ready
        {
            emit_create_sandbox_event(
                outcome.sandbox_id,
                SandboxEventType::CreateFailed,
                create_event_details().error(
                    "create exceeded its readiness budget before file-change tracking \
                     could be enabled",
                ),
            );
            let fence = mk_rollback_fence(execution_generation, activation_attempt_id, false);
            let removed = rb_and_release(fence, lease_completion).await;
            let msg = "sandbox create exceeded its readiness budget before file-change tracking could be enabled; retry";
            return Err(on_demand_create_terminal_error(
                crate::controllers::substrate::SubstrateError::Unavailable {
                    message: msg.into(),
                },
                removed,
            ));
        }

        if let Some(file_changes) = req.file_changes.clone()
            && file_changes.enabled
            && outcome.command_ready
        {
            // `binding.is_none()` here means a genuinely unstarted execution
            // (e.g. a non-blocking create) that must be started before
            // file-change tracking can be wired up.
            if outcome.binding.is_none() {
                let started = match self
                    .lifecycle
                    .substrate
                    .start_execution(
                        metric_identity,
                        outcome.sandbox_id,
                        ActivationOptions {
                            blocking: true,
                            ready_timeout: DEFAULT_BLOCKING_WAIT_TIMEOUT,
                        },
                        // Charged as this create's cold activation.
                        RecoveryCharge::paid(
                            self.lifecycle.cluster_admission.as_ref(),
                            CapPolicy::Skip,
                            attribution.clone(),
                        ),
                    )
                    .await
                {
                    Ok(started) => started,
                    Err(err) => {
                        emit_create_sandbox_event(
                            outcome.sandbox_id,
                            SandboxEventType::CreateFailed,
                            create_event_details().error(err.to_string()),
                        );
                        complete_lease(lease_completion).await;
                        // The one arm in this block that does *not* roll back, so
                        // the sandbox created above is still there. Every retryable
                        // status or marker must demote so a `create` retry cannot
                        // provision a second sandbox while this one runs until the
                        // transient-lifecycle sweeper ages it out.
                        return Err(on_demand_create_terminal_error(err, false));
                    }
                };
                if started.lease_completion.is_some() {
                    complete_lease(lease_completion).await;
                    lease_completion = started.lease_completion;
                    activation_attempt_id = lease_completion.map(|lease| lease.attempt_id);
                }
                execution_generation = lease_completion
                    .map(|lease| lease.generation)
                    .or_else(|| started.binding.execution_generation.try_into().ok())
                    .or(execution_generation);
                lifecycle = "started";
                placement = "on_node";
            }

            let rollback_fence =
                mk_rollback_fence(execution_generation, activation_attempt_id, false);

            let mut client = match self
                .lifecycle
                .substrate
                .runtime_client(
                    outcome.sandbox_id,
                    RecoveryCharge::paid(
                        self.lifecycle.cluster_admission.as_ref(),
                        CapPolicy::Skip,
                        attribution.clone(),
                    ),
                )
                .await
            {
                Ok(client) => client,
                Err(err) => {
                    emit_create_sandbox_event(
                        outcome.sandbox_id,
                        SandboxEventType::CreateFailed,
                        create_event_details().error(err.to_string()),
                    );
                    let removed = rb_and_release(rollback_fence, lease_completion).await;
                    return Err(post_rollback_controller_error(err, removed));
                }
            };
            if let Err(err) = client
                .spaced_wait_ready(wait_ready_lifecycle_request(SpacedWaitReadyRequest {
                    sandbox_id: outcome.sandbox_id.to_string(),
                    timeout: Some(duration_from_millis(30_000)),
                }))
                .await
            {
                emit_create_sandbox_event(
                    outcome.sandbox_id,
                    SandboxEventType::CreateFailed,
                    create_event_details().error(err.to_string()),
                );
                rb_and_release(rollback_fence, lease_completion).await;
                return Err(ControllerError::internal(format!(
                    "sandbox file-change tracking could not wait for readiness: {err}"
                )));
            }

            if let Err(err) = client
                .spaced_enable_file_changes(SpacedEnableFileChangesRequest {
                    sandbox_id: outcome.sandbox_id.to_string(),
                    operation: Some(spaced_ops::EnableFileChangesRequest {
                        roots: file_changes.roots,
                        include_globs: file_changes.include_globs,
                        exclude_globs: file_changes.exclude_globs,
                        use_default_excludes: file_changes.use_default_excludes,
                        user: None,
                    }),
                })
                .await
            {
                emit_create_sandbox_event(
                    outcome.sandbox_id,
                    SandboxEventType::CreateFailed,
                    create_event_details().error(err.to_string()),
                );
                rb_and_release(rollback_fence, lease_completion).await;
                return Err(ControllerError::internal(format!(
                    "sandbox file-change tracking could not be enabled: {err}"
                )));
            }
        }

        // The finalizer owns `creating -> started`, but a matching durable
        // activation-completion receipt may converge the same execution to
        // `started` while this request is still waiting for command readiness.
        // Accept that exact started/on-node/same-node state as idempotent.
        // Every other transition remains a CAS loss: in particular, a drain
        // sweep may flip the row to `failed`, which must not be resurrected.
        // `command_ready_pending` records "reported started before the guest
        // command API was confirmed ready" — set when the substrate preserved a
        // slow create (`command_ready == false`). The node's activation-completion
        // receipt for this create's attempt clears it once the guest passes its
        // readiness gate, and the access path confirms and clears it on first
        // use; until then data-plane ops get the SDK-recoverable
        // `sandbox_timeout`.
        let finalized = finalize_created_sandbox(
            db,
            outcome.sandbox_id,
            lifecycle,
            placement,
            outcome.active_node_id,
            outcome.command_ready,
            restore_operation_id,
        )
        .await
        // Not classified: post-side-effect, as above.
        .map_err(|err| internal_error("Sandbox started but DB update failed", err))?;

        if !finalized {
            tracing::warn!(
                sandbox_id = %outcome.sandbox_id,
                "sandbox create lost the lifecycle CAS — the drain abandon-stuck-creating \
                 sweep (or another supervisor) flipped the row out of 'creating' while \
                 this create was in flight; rolling back substrate-side state"
            );
            emit_create_sandbox_event(
                outcome.sandbox_id,
                SandboxEventType::CreateFailed,
                create_event_details()
                    .error("lifecycle CAS lost during create")
                    .logged_by_caller(),
            );
            let lost_cas_fence =
                mk_rollback_fence(execution_generation, activation_attempt_id, true);
            let own =
                check_create_rollback_ownership(db, outcome_sandbox_uuid, lost_cas_fence).await;
            let removed = match own {
                Ok(Some(true)) | Err(_) => rb_and_release(lost_cas_fence, lease_completion).await,
                Ok(None) => {
                    complete_lease(lease_completion).await;
                    true
                }
                Ok(Some(false)) => {
                    complete_lease(lease_completion).await;
                    return Err(ControllerError::conflict("create lost ownership"));
                }
            };
            let msg = "sandbox create was abandoned while in flight (node likely draining); retry";
            return Err(on_demand_create_terminal_error(
                crate::controllers::substrate::SubstrateError::Unavailable {
                    message: msg.into(),
                },
                removed,
            ));
        }

        // The substrate's readiness return precedes lifecycle publication.
        // Release only this request's completed lease now; otherwise an
        // immediate STOP/START can join CREATE's lease and reuse its dead pod.
        complete_lease(lease_completion).await;

        let sandbox = fetch_sandbox(db, outcome_sandbox_uuid)
            .await
            .map_err(CreatedSandboxFetchError::from)
            .and_then(|opt| opt.ok_or(CreatedSandboxFetchError::Missing))
            // Not classified: post-side-effect, as above.
            .map_err(|err| internal_error("Sandbox started but DB fetch failed", err))?;

        // The node can still give up a create preserved before its guest was
        // ready. Report that as a failure, whether or not it can be removed. A
        // create whose guest was ready may already hold data, so it is left as
        // it is.
        if restore_operation_id.is_none()
            && !outcome.command_ready
            && sandbox.lifecycle == pplx_space_sandbox_model::SandboxLifecycle::Failed.as_str()
        {
            // This create's lease is complete, which can clear the attempt the
            // fence would compare. The generation is enough: starts and
            // restores refuse a `failed` row.
            let removed = self
                .rollback_created_sandbox_fenced(
                    db,
                    outcome_sandbox_uuid,
                    mk_rollback_fence(execution_generation, None, true),
                )
                .await;
            let message = "the sandbox failed before its guest was ready; retry";
            emit_create_sandbox_event(
                outcome.sandbox_id,
                SandboxEventType::CreateFailed,
                create_event_details().error(message),
            );
            return Err(on_demand_create_terminal_error(
                crate::controllers::substrate::SubstrateError::Unavailable {
                    message: message.into(),
                },
                removed,
            ));
        }

        // When the readiness wait exhausted its ALB-aware budget the substrate
        // returns `command_ready: false`: the pod is running and the row is now
        // `started` (non-sweepable), but the runtime is still converging, so
        // record `create_pending` rather than `create_completed`. The client
        // gets the sandbox id and its data-plane retry reaches the runtime once
        // ready.
        let details = create_event_details()
            .lifecycle_state(&sandbox.lifecycle)
            .placement(&sandbox.placement);
        let (create_event, details) = if outcome.command_ready {
            let details = completed_create_details(
                details,
                shape_source,
                outcome.effective_shape,
                &backend,
                template,
            );
            (SandboxEventType::CreateCompleted, details)
        } else {
            (SandboxEventType::CreatePending, details)
        };
        emit_create_sandbox_event(sandbox.id, create_event, details);

        create_path.mark_request_succeeded();
        crate::metrics::sandbox::api::sandbox_created(tls_interception_on);
        Ok(sandbox_to_response(&sandbox, None))
    }

    async fn try_create_from_pool(
        &self,
        input: PooledCreateInput<'_>,
        claim_duration_nanos: Arc<AtomicU64>,
    ) -> Result<PoolCreateResult, ControllerError> {
        Self::try_create_from_pool_with_substrate(
            &self.lifecycle.substrate,
            input,
            claim_duration_nanos,
        )
        .await
    }

    async fn try_create_from_pool_with_substrate<A: SubstrateAdapter + ?Sized>(
        substrate: &A,
        input: PooledCreateInput<'_>,
        claim_duration_nanos: Arc<AtomicU64>,
    ) -> Result<PoolCreateResult, ControllerError> {
        // A warm member already runs on a plaintext rootfs and dm-crypt is set
        // up pre-boot, so adoption cannot encrypt it in place; an encryptable
        // member is only safe to adopt once claim-time re-homing stamps and
        // applies volume_encryption. Until that orchestration exists, encrypted
        // creates always cold-create, recorded as a direct cold create rather
        // than a pool miss.
        if input.volume_encryption {
            tracing::debug!(
                org_id = %input.create_owner.org_id,
                template = input.template,
                "BYOK create: bypassing warm pool, cold-creating an encrypted sandbox"
            );
            return Ok(PoolCreateResult::cold(PoolCreateObservation::cold_direct()));
        }

        // A warm-pool slot is booted under its own pre-reserved sandbox ID
        // (pod name, pod metadata, and guest runtime all carry it), and
        // adoption returns that ID. When the caller has already published the
        // planned ID, adopting a slot would create the sandbox under a
        // different ID than the one the caller tracks. Cold-create instead.
        if input.sandbox_id_pinned {
            tracing::debug!(
                sandbox_id = %input.planned_sandbox_id,
                template = input.template,
                "pinned sandbox ID: bypassing warm pool, cold-creating"
            );
            return Ok(PoolCreateResult::cold(PoolCreateObservation::cold_direct()));
        }

        let file_changes_enabled = input
            .req
            .file_changes
            .as_ref()
            .is_some_and(|file_changes| file_changes.enabled);
        let implicit_wake_enabled =
            input.auto_lifecycle.wake_on_access() || input.auto_lifecycle.wake_on_command();

        // Substrates that can apply env to a pooled sandbox at adoption stay
        // eligible for env-bearing creates. Without this guard, a substrate that
        // cannot set env before wake would claim a warm pod and silently drop
        // the variables relative to a cold create.
        let has_request_env = !input.req.env.is_empty();
        let eligible = crate::controllers::substrate::pool_eligible_with_env(
            substrate.pool_eligible_for_request(
                input.boot_mode,
                input.backend,
                input.req.wait_until_ready,
                input.req.disk_mib,
                file_changes_enabled,
                implicit_wake_enabled,
            ),
            substrate.pool_supports_request_env(),
            has_request_env,
        );
        if !eligible {
            tracing::debug!(
                backend = input.backend,
                template = input.template,
                content_hash = input.content_hash,
                boot_mode = ?input.boot_mode,
                wait_until_ready = input.req.wait_until_ready,
                disk_mib = ?input.req.disk_mib,
                file_changes_enabled,
                implicit_wake_enabled,
                has_request_env,
                "sandbox create is not warm-pool eligible"
            );
            return Ok(PoolCreateResult::cold(PoolCreateObservation::cold_direct()));
        }

        let actor_email = Email::parse(input.create_owner.email.clone()).map_err(|error| {
            ControllerError::bad_request(format!("invalid actor email: {error}"))
        })?;
        let actor_ref = ActorRef::new(
            input.create_owner.user_id,
            input.create_owner.org_id,
            actor_email,
        );
        let claim_request = pooled_execution_claim_request(&input, &actor_ref);

        let mut prepare_attempt = 1;
        loop {
            let claim_span = tracing::info_span!(
                "api.create_sandbox.warm_pool.claim",
                template = input.template,
                content_hash = input.content_hash,
                vcpu = ?input.req.vcpu,
                memory_mib = ?input.req.memory_mib,
                prepare_attempt,
                result = tracing::field::Empty,
                claim_id = tracing::field::Empty,
                sandbox_id = tracing::field::Empty,
            );
            let claim_started_at = Instant::now();
            let claim_duration_guard = ClaimDurationGuard::start(Arc::clone(&claim_duration_nanos));
            let claim_result = substrate
                .claim_pooled_execution(&claim_request)
                .instrument(claim_span.clone())
                .await;
            drop(claim_duration_guard);
            let claim_attempt = match claim_result {
                Ok(claim_attempt) => claim_attempt,
                Err(error) => {
                    claim_span.record("result", "error");
                    crate::metrics::warm_pool::acquire_duration(
                        input.template,
                        crate::metrics::warm_pool::AcquireOutcome::Error,
                        claim_started_at,
                    );
                    crate::metrics::sandbox::api::create_step_error(
                        SandboxId::from_uuid(Uuid::nil()),
                        input.metric_identity,
                        "fc",
                        Some(input.template),
                        "warm_pool_claim",
                        "claim_failed",
                        None,
                    );
                    return Err(error);
                }
            };
            let claim = match claim_attempt.claim {
                Some(claim) => {
                    claim_span.record("result", "claimed");
                    claim_span.record("claim_id", tracing::field::display(claim.claim_id));
                    claim_span.record("sandbox_id", tracing::field::display(claim.sandbox_id));
                    crate::metrics::sandbox::api::create_step_latency(
                        claim.sandbox_id,
                        crate::metrics::sandbox::api::CreateStep {
                            identity: input.metric_identity,
                            backend: "fc",
                            template: Some(input.template),
                            step: "warm_pool_claim",
                            result: "claimed",
                            started_at: claim_started_at,
                            phase: None,
                        },
                    );
                    claim
                }
                None => {
                    claim_span.record("result", "miss");
                    claim_span.record(
                        "sandbox_id",
                        tracing::field::display(input.planned_sandbox_id),
                    );
                    crate::metrics::warm_pool::acquire_duration(
                        input.template,
                        crate::metrics::warm_pool::AcquireOutcome::Miss,
                        claim_started_at,
                    );
                    crate::metrics::sandbox::api::create_step_latency(
                        SandboxId::from_uuid(Uuid::nil()),
                        crate::metrics::sandbox::api::CreateStep {
                            identity: input.metric_identity,
                            backend: "fc",
                            template: Some(input.template),
                            step: "warm_pool_claim",
                            result: "miss",
                            started_at: claim_started_at,
                            phase: None,
                        },
                    );
                    emit_create_sandbox_event(
                        input.planned_sandbox_id,
                        SandboxEventType::PoolSlotMissed,
                        SandboxCreateEventContext {
                            requested_template: input.requested_template,
                            template: input.template,
                            content_hash: input.content_hash,
                            runtime: input.backend,
                            boot_mode: input.boot_mode,
                            resources: &pool_attempt_resources(claim_attempt.pool_shape),
                            federated_owner: input.federated_owner,
                            volume_encryption: input.volume_encryption,
                            tls_interception: input.tls_interception(),
                        }
                        .details()
                        .result("miss"),
                    );
                    if prepare_attempt > 1 {
                        tracing::warn!(
                            attempts = prepare_attempt - 1,
                            max_attempts = MAX_POOLED_PREPARE_RECLAIM_ATTEMPTS,
                            "warm-pool re-claim found no replacement after transient prepare failure; falling back to on-demand create"
                        );
                    }
                    // A strict `boot_mode=pool` create has no cold path to
                    // fall through to — `queries.rs`'s caller turns this miss
                    // into a 503 — so a refusal no retry can clear has to be
                    // named here or the client is told to try again forever.
                    // Every other boot mode builds cold and re-resolves the
                    // same boundary, which is where the error belongs for
                    // those.
                    if input.boot_mode == CreateBootMode::Pool {
                        validate_inherited_pool_disk(
                            claim_attempt.pool_shape.and_then(|shape| shape.disk_mib),
                        )?;
                        // The substrate chose the class; this only renders it.
                        // Hardcoding `conflict` here is what made a reaped
                        // `templates` row answer 409 for a control-plane fault.
                        match &claim_attempt.refusal {
                            Some(PooledClaimRefusal::PlacementIncompatible { message }) => {
                                return Err(ControllerError::conflict(message.clone()));
                            }
                            Some(PooledClaimRefusal::PlacementUnresolvable { message }) => {
                                return Err(ControllerError::internal(message.clone()));
                            }
                            None => {}
                        }
                    }
                    let observation = if prepare_attempt == 1 {
                        PoolCreateObservation::after_pool_miss()
                    } else {
                        PoolCreateObservation::after_pool_recovery_failure()
                    };
                    return Ok(PoolCreateResult::cold(observation));
                }
            };

            // The create counts under the claimed sandbox from here on, so
            // the labeled pool pod isn't counted twice. A fallback to cold
            // moves the member back to the planned id.
            //
            // From the label patch on, the pod may carry this client's label
            // even when the patch reports an error, so a later failure lets
            // the member lapse rather than releasing it.
            if let Some(live) = input.live_cap {
                let mut live = live.lock().await;
                live.swap(claim.sandbox_id).await;
                live.pod_may_exist();
            }
            // Adoption is the pool pod's activation, so it takes the
            // adopter's label before the adoption commits. A pod that can't be
            // labeled isn't adopted: the create builds cold, which labels its
            // pod when it creates it, and a strict pool create gets the miss's
            // existing 503. A transient apiserver failure gives up the slot
            // (back to the pool only if the patch never ran, as under
            // throttling) and fails the create retryably instead: under
            // throttling a cold build would add writes while the apiserver is
            // struggling.
            let labeled = match substrate
                .label_adopted_execution(
                    &claim,
                    input.client_id,
                    AdoptionLabelTransient::ReleaseSlot,
                )
                .await
            {
                Ok(labeled) => labeled,
                Err(error) => {
                    // The label step failed to record what it did with the
                    // slot, which may still be claimed. Take it out of the
                    // inventory as a failed commit below does; the rollback
                    // is best-effort and a no-op for a slot already given up.
                    if let Err(rollback_error) =
                        substrate.rollback_pooled_execution_claim(&claim).await
                    {
                        tracing::warn!(
                            sandbox_id = %claim.sandbox_id,
                            %rollback_error,
                            "failed to roll back substrate pool claim after a label failure"
                        );
                    }
                    // Like a failed commit below, this runs after the claim, so
                    // it may not tell the caller to retry and claim a second
                    // slot.
                    return Err(error.demoted_after_side_effect());
                }
            };
            match labeled {
                AdoptionLabelOutcome::Labeled => {}
                // The outcome doesn't say whether the patch ran: a throttled
                // slot went back unlabeled, but after any other transient
                // failure the label may stay (its best-effort removal can
                // fail, or the write can land after it). So the member lapses
                // rather than releasing, which over-counts a throttled retry
                // for one TTL.
                AdoptionLabelOutcome::Transient => return Err(adoption_label_transient()),
                AdoptionLabelOutcome::Invalidated => {
                    return Ok(PoolCreateResult::cold(
                        PoolCreateObservation::after_pool_recovery_failure(),
                    ));
                }
            }

            let sandbox_uuid = match commit_pooled_sandbox_claim(
                input.db,
                substrate,
                &input,
                input.create_owner,
                &claim_request,
                &claim,
                substrate.managed_by(),
            )
            .await
            {
                Ok(sandbox_uuid) => sandbox_uuid,
                Err(error) => {
                    if let Err(rollback_error) =
                        substrate.rollback_pooled_execution_claim(&claim).await
                    {
                        tracing::warn!(
                            sandbox_id = %claim.sandbox_id,
                            %rollback_error,
                            "failed to roll back substrate pool claim after API commit failure"
                        );
                    }
                    // Every statement inside `commit_pooled_sandbox_claim` runs
                    // after `claim_pooled_execution` fired the substrate's
                    // adopt/prepare, and the rollback above is best-effort — it
                    // logs and drops its own failure. So none of them may tell
                    // the caller to retry: `create` mints a fresh `SandboxId`
                    // with no idempotency key, and a retry would claim a second
                    // warm slot while the first stays live under an id the
                    // caller never learns. Demoted here, once, rather than
                    // statement by statement inside — the hazard belongs to the
                    // path, not to any one statement on it.
                    return Err(error.demoted_after_side_effect());
                }
            };
            let resources = pool_attempt_resources(claim_attempt.pool_shape);
            let create_event_context = SandboxCreateEventContext {
                requested_template: input.requested_template,
                template: input.template,
                content_hash: input.content_hash,
                runtime: input.backend,
                boot_mode: input.boot_mode,
                resources: &resources,
                federated_owner: input.federated_owner,
                volume_encryption: input.volume_encryption,
                tls_interception: input.tls_interception(),
            };
            let create_event_details = || create_event_context.details();
            emit_create_sandbox_event(
                sandbox_uuid,
                SandboxEventType::CreateRequested,
                create_event_details(),
            );
            emit_create_sandbox_event(
                sandbox_uuid,
                SandboxEventType::PoolSlotClaimed,
                pool_slot_claimed_event_details(&claim, &create_event_context),
            );

            let prepared = Self::prepare_pooled_execution_with_retries(
                substrate,
                input.metric_identity,
                &claim_request,
                &claim,
                input.db,
                input.req.wait_until_ready,
                prepare_attempt,
            )
            .await;
            let (in_place_prepare_attempts, effective_shape) = match prepared {
                Ok(result) => result,
                Err(PooledPrepareAttemptError {
                    error,
                    attempts: in_place_prepare_attempts,
                }) => {
                    // The failed claim is not resumable by the caller, so drop
                    // the "converging, retry this resource" marker here. This
                    // only covers the arms below where the rollback succeeds;
                    // where it fails the claim may still be live, and those two
                    // arms demote further — stripping the marker leaves `kind`
                    // set, which is enough for a translator to rebuild a
                    // retryable answer.
                    let error = error.without_retry_after();
                    let reason = pooled_prepare_failure_reason(&error);
                    let num_retries = in_place_prepare_attempts.saturating_sub(1);
                    crate::metrics::sandbox::api::create_step_error(
                        claim.sandbox_id,
                        input.metric_identity,
                        "fc",
                        Some(input.template),
                        "warm_pool_prepare",
                        "prepare_failed",
                        None,
                    );
                    emit_create_sandbox_event(
                        sandbox_uuid,
                        SandboxEventType::CreateFailed,
                        create_event_details()
                            .error(error.to_string())
                            .logged_by_caller(),
                    );
                    let rollback_result = Self::rollback_failed_pooled_create_with_substrate(
                        substrate, input.db, &claim,
                    )
                    .await;
                    match (
                        pooled_prepare_failure_action(input.boot_mode, &error, prepare_attempt),
                        rollback_result,
                    ) {
                        (PooledPrepareFailureAction::ReclaimPool, Ok(_)) => {
                            tracing::warn!(
                                sandbox_id = %claim.sandbox_id,
                                claim_id = %claim.claim_id,
                                reason,
                                num_retries,
                                max_retries = MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS - 1,
                                reclaim_attempt = prepare_attempt,
                                max_reclaim_attempts = MAX_POOLED_PREPARE_RECLAIM_ATTEMPTS,
                                error = %error,
                                error_debug = ?error,
                                "warm pool claim failed, retrying"
                            );
                            prepare_attempt += 1;
                            continue;
                        }
                        (PooledPrepareFailureAction::FallbackToOnDemand, Ok(_)) => {
                            tracing::warn!(
                                sandbox_id = %claim.sandbox_id,
                                claim_id = %claim.claim_id,
                                reason,
                                num_retries,
                                max_retries = MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS - 1,
                                reclaim_attempts = prepare_attempt,
                                terminal_action = "fallback_to_on_demand",
                                retryable_prepare_error = pooled_prepare_error_is_reclaimable(&error),
                                error = %error,
                                error_debug = ?error,
                                "warm pool claim failed terminally"
                            );
                            return Ok(PoolCreateResult::cold(
                                PoolCreateObservation::after_pool_recovery_failure(),
                            ));
                        }
                        (
                            action @ (PooledPrepareFailureAction::ReclaimPool
                            | PooledPrepareFailureAction::FallbackToOnDemand),
                            Err(rollback_error),
                        ) => {
                            let terminal_action = match action {
                                PooledPrepareFailureAction::ReclaimPool => {
                                    "reclaim_rollback_failed"
                                }
                                PooledPrepareFailureAction::FallbackToOnDemand => {
                                    "fallback_rollback_failed"
                                }
                                PooledPrepareFailureAction::Propagate => unreachable!(),
                            };
                            tracing::warn!(
                                sandbox_id = %claim.sandbox_id,
                                claim_id = %claim.claim_id,
                                reason,
                                num_retries,
                                max_retries = MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS - 1,
                                reclaim_attempts = prepare_attempt,
                                terminal_action,
                                error = %error,
                                error_debug = ?error,
                                rollback_error = %rollback_error,
                                "warm pool claim failed terminally"
                            );
                            return Err(pooled_create_terminal_error(error, false));
                        }
                        (PooledPrepareFailureAction::Propagate, Ok(cleanup)) => {
                            tracing::warn!(
                                sandbox_id = %claim.sandbox_id,
                                claim_id = %claim.claim_id,
                                reason,
                                num_retries,
                                max_retries = MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS - 1,
                                reclaim_attempts = prepare_attempt,
                                terminal_action = "propagate",
                                error = %error,
                                error_debug = ?error,
                                "warm pool claim failed terminally"
                            );
                            // Only a `FinalizeSandboxDbDelete` cleanup is a
                            // release. The Kubernetes override defers to the
                            // reconciler and leaves the `paused` row, so its
                            // `Ok` is not grounds to advertise a retry.
                            return Err(pooled_create_terminal_error(
                                error,
                                cleanup == PooledPrepareFailureCleanup::FinalizeSandboxDbDelete,
                            ));
                        }
                        (PooledPrepareFailureAction::Propagate, Err(rollback_error)) => {
                            tracing::warn!(
                                sandbox_id = %claim.sandbox_id,
                                claim_id = %claim.claim_id,
                                reason,
                                num_retries,
                                max_retries = MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS - 1,
                                reclaim_attempts = prepare_attempt,
                                terminal_action = "propagate_rollback_failed",
                                error = %error,
                                error_debug = ?error,
                                rollback_error = %rollback_error,
                                "warm pool claim failed terminally"
                            );
                            return Err(pooled_create_terminal_error(error, false));
                        }
                    }
                }
            };

            if in_place_prepare_attempts > 1 {
                tracing::info!(
                    sandbox_id = %claim.sandbox_id,
                    claim_id = %claim.claim_id,
                    num_retries = in_place_prepare_attempts - 1,
                    max_retries = MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS - 1,
                    reclaim_attempt = prepare_attempt,
                    "warm-pool sandbox prepare recovered after retrying claimed pod"
                );
            }

            let sandbox = if input.req.wait_until_ready {
                update_and_fetch_post_wake_sandbox(input.db, sandbox_uuid, claim.active_node_id)
                    .await?
            } else {
                fetch_sandbox(input.db, sandbox_uuid)
                    .await
                    .map_err(CreatedSandboxFetchError::from)
                    .and_then(|opt| opt.ok_or(CreatedSandboxFetchError::Missing))
                    .map_err(|err| {
                        // Not classified: the pooled sandbox is already
                        // claimed and bound, so a retry takes another slot.
                        internal_error("pooled sandbox created but DB fetch failed", err)
                    })?
            };
            let completed_details = completed_create_details(
                create_event_details()
                    .lifecycle_state(&sandbox.lifecycle)
                    .placement(&sandbox.placement),
                Some(CreateShapeSource::PoolConfig),
                effective_shape,
                input.backend,
                input.template,
            );
            emit_create_sandbox_event(
                sandbox.id,
                SandboxEventType::CreateCompleted,
                completed_details,
            );
            requested_size_metrics::record_pool_claim(
                input.metric_identity.surface,
                input.template,
                &sandbox,
            );

            if prepare_attempt > 1 {
                tracing::info!(
                    sandbox_id = %claim.sandbox_id,
                    claim_id = %claim.claim_id,
                    attempts = prepare_attempt,
                    "warm-pool sandbox claim recovered after transient prepare failure"
                );
            }

            // A hit means the request actually received warm capacity, so it is
            // emitted only here: bind committed, prepare succeeded, and the
            // adopted sandbox is being returned. Emitting it at the claim above
            // counted reclaimed and failed handoffs as hits. The sample keeps
            // the claim clock so hit, miss, and error stay comparable.
            crate::metrics::warm_pool::acquire_duration(
                input.template,
                crate::metrics::warm_pool::AcquireOutcome::Hit,
                claim_started_at,
            );

            let outcome = match (prepare_attempt, in_place_prepare_attempts) {
                (1, 1) => crate::metrics::warm_pool::CreatePathOutcome::WarmHit,
                (1, _) => crate::metrics::warm_pool::CreatePathOutcome::SameClaimRetry,
                (_, _) => crate::metrics::warm_pool::CreatePathOutcome::LaterWarmRecovery,
            };
            return Ok(PoolCreateResult::warm(
                sandbox_to_response(&sandbox, None),
                outcome,
            ));
        }
    }

    /// Whether this create's request is one a warm-pool slot can serve, by
    /// the same eligibility test an ordinary pooled create uses. An admitted
    /// create always waits for readiness, so that is what is asked.
    ///
    /// Shared by admission ([`Self::plan_admission_pool_claim`]), which
    /// claims a slot only when this holds, and by the executor, which adopts
    /// the claimed slot only when it still holds. A node-pool pin never
    /// adopts: warm-pool pods are pre-created on general nodes.
    fn admitted_pool_adoption_eligible(
        &self,
        req: &CreateSandboxRequest,
        auto_lifecycle: &AutoLifecyclePolicy,
        boot_mode: CreateBootMode,
        backend: &str,
    ) -> bool {
        if req.node_pool.is_some() || req.gpu_count.is_some_and(|count| count > 0) {
            return false;
        }
        let file_changes_enabled = req
            .file_changes
            .as_ref()
            .is_some_and(|file_changes| file_changes.enabled);
        let implicit_wake_enabled =
            auto_lifecycle.wake_on_access() || auto_lifecycle.wake_on_command();
        crate::controllers::substrate::pool_eligible_with_env(
            self.lifecycle.substrate.pool_eligible_for_request(
                boot_mode,
                backend,
                true,
                req.disk_mib,
                file_changes_enabled,
                implicit_wake_enabled,
            ),
            self.lifecycle.substrate.pool_supports_request_env(),
            !req.env.is_empty(),
        )
    }

    /// Adopt the slot this create was admitted against, or report that the
    /// create must build cold under the same ID.
    ///
    /// Never claims a different slot: the create's public ID is this slot's
    /// reserved ID. Returns a warm response on adoption, a cold result when no
    /// pool slot owns a pod under the ID any more, and a retryable
    /// [`ControllerRetryAfterCause::PoolSlotRelease`] error while one still
    /// does (including after a failed adoption, whose slot the pool collects
    /// before the retry builds cold). An admitted create always adopts with
    /// `wait_until_ready`, so a returned sandbox is running and command-ready.
    async fn try_create_from_admitted_pool_claim_with_substrate<A: SubstrateAdapter + ?Sized>(
        substrate: &A,
        input: PooledCreateInput<'_>,
        admitted: AdmittedPoolClaim,
        adoption_eligible: bool,
        claim_duration_nanos: Arc<AtomicU64>,
    ) -> Result<PoolCreateResult, ControllerError> {
        let actor_email = Email::parse(input.create_owner.email.clone()).map_err(|error| {
            ControllerError::bad_request(format!("invalid actor email: {error}"))
        })?;
        let actor_ref = ActorRef::new(
            input.create_owner.user_id,
            input.create_owner.org_id,
            actor_email,
        );
        let claim_request = pooled_execution_claim_request(&input, &actor_ref);

        let claim_started_at = Instant::now();
        let claim_duration_guard = ClaimDurationGuard::start(claim_duration_nanos);
        let lookup = substrate
            .lookup_admitted_pooled_execution(&claim_request, admitted, input.planned_sandbox_id)
            .await;
        drop(claim_duration_guard);
        let (claim, pool_shape) = match lookup? {
            AdmittedPoolClaimLookup::Released => {
                tracing::info!(
                    sandbox_id = %input.planned_sandbox_id,
                    claim_id = %admitted.claim_id,
                    "admitted warm-pool slot is gone; building cold under the same ID"
                );
                return Ok(PoolCreateResult::cold(
                    PoolCreateObservation::after_pool_recovery_failure(),
                ));
            }
            AdmittedPoolClaimLookup::ReleasePending => {
                return Err(admitted_pool_slot_release_pending());
            }
            AdmittedPoolClaimLookup::Transient => {
                return Err(admitted_pool_lookup_transient());
            }
            AdmittedPoolClaimLookup::Adoptable { claim, pool_shape } => (*claim, pool_shape),
        };

        if claim.sandbox_id != input.planned_sandbox_id
            || input.volume_encryption
            || !adoption_eligible
        {
            tracing::info!(
                sandbox_id = %input.planned_sandbox_id,
                claim_id = %claim.claim_id,
                volume_encryption = input.volume_encryption,
                adoption_eligible,
                "not adopting the admitted warm-pool slot; releasing it"
            );
            substrate.rollback_pooled_execution_claim(&claim).await?;
            return Err(admitted_pool_slot_release_pending());
        }

        // A slot that can't be labeled is invalidated, unless the failure is
        // transient, when the claim is kept for the retry. The admitted
        // slot reserves this operation's planned id, so after an invalidation
        // the create waits for the pool to collect it, then builds cold under
        // that id. As in the pool loop, the label may land even when the
        // patch reports an error, so from here a failure lets the member
        // lapse; a transient retry reserves the same id, so it's one member.
        if let Some(live) = input.live_cap {
            live.lock().await.pod_may_exist();
        }
        match substrate
            .label_adopted_execution(&claim, input.client_id, AdoptionLabelTransient::KeepClaim)
            .await
        {
            Ok(AdoptionLabelOutcome::Labeled) => {}
            // The claim is kept, so the retry adopts the same slot.
            Ok(AdoptionLabelOutcome::Transient) => {
                return Err(admitted_adoption_label_transient());
            }
            // The retry waits for the pool to collect the invalidated slot.
            Ok(AdoptionLabelOutcome::Invalidated) => {
                return Err(admitted_pool_slot_release_pending());
            }
            Err(error) => {
                // The slot may still be claimed; the retry looks it up again
                // under this ID.
                tracing::warn!(
                    sandbox_id = %claim.sandbox_id,
                    claim_id = %claim.claim_id,
                    %error,
                    "admitted warm-pool slot could not be labeled"
                );
                return Err(admitted_pool_slot_release_pending());
            }
        }

        let sandbox_uuid = match commit_pooled_sandbox_claim(
            input.db,
            substrate,
            &input,
            input.create_owner,
            &claim_request,
            &claim,
            substrate.managed_by(),
        )
        .await
        {
            Ok(sandbox_uuid) => sandbox_uuid,
            Err(error) => {
                // The sandbox row did not commit, so nothing references the
                // slot. Take it out of the inventory; the retry waits for the
                // pool to collect it and then builds cold under this ID.
                if let Err(rollback_error) = substrate.rollback_pooled_execution_claim(&claim).await
                {
                    tracing::warn!(
                        sandbox_id = %claim.sandbox_id,
                        %rollback_error,
                        "failed to roll back admitted pool claim after API commit failure"
                    );
                }
                tracing::warn!(
                    sandbox_id = %claim.sandbox_id,
                    claim_id = %claim.claim_id,
                    %error,
                    "admitted warm-pool slot bind failed"
                );
                return Err(admitted_pool_slot_release_pending());
            }
        };
        let resources = pool_attempt_resources(Some(pool_shape));
        let create_event_context = SandboxCreateEventContext {
            requested_template: input.requested_template,
            template: input.template,
            content_hash: input.content_hash,
            runtime: input.backend,
            boot_mode: input.boot_mode,
            resources: &resources,
            federated_owner: input.federated_owner,
            volume_encryption: input.volume_encryption,
            tls_interception: input.tls_interception(),
        };
        let create_event_details = || create_event_context.details();
        emit_create_sandbox_event(
            sandbox_uuid,
            SandboxEventType::CreateRequested,
            create_event_details(),
        );
        emit_create_sandbox_event(
            sandbox_uuid,
            SandboxEventType::PoolSlotClaimed,
            pool_slot_claimed_event_details(&claim, &create_event_context),
        );

        let prepared = Self::prepare_pooled_execution_with_retries(
            substrate,
            input.metric_identity,
            &claim_request,
            &claim,
            input.db,
            true,
            1,
        )
        .await;
        let (in_place_prepare_attempts, effective_shape) = match prepared {
            Ok(result) => result,
            Err(PooledPrepareAttemptError { error, attempts }) => {
                let error = error.without_retry_after();
                crate::metrics::sandbox::api::create_step_error(
                    claim.sandbox_id,
                    input.metric_identity,
                    "fc",
                    Some(input.template),
                    "warm_pool_prepare",
                    "prepare_failed",
                    None,
                );
                emit_create_sandbox_event(
                    sandbox_uuid,
                    SandboxEventType::CreateFailed,
                    create_event_details()
                        .error(error.to_string())
                        .logged_by_caller(),
                );
                let rollback =
                    Self::rollback_failed_pooled_create_with_substrate(substrate, input.db, &claim)
                        .await;
                tracing::warn!(
                    sandbox_id = %claim.sandbox_id,
                    claim_id = %claim.claim_id,
                    attempts,
                    error = %error,
                    rollback_ok = rollback.is_ok(),
                    "admitted warm-pool slot failed to prepare"
                );
                // A completed rollback either removed the sandbox row or left
                // it to the pool's cleanup, which removes it; both end with
                // no slot under this ID, so the retry builds cold. A failed
                // rollback may leave the claim live, so stop here.
                return match rollback {
                    Ok(_) => Err(admitted_pool_slot_release_pending()),
                    Err(_) => Err(pooled_create_terminal_error(error, false)),
                };
            }
        };

        let sandbox =
            update_and_fetch_post_wake_sandbox(input.db, sandbox_uuid, claim.active_node_id)
                .await?;
        let completed_details = completed_create_details(
            create_event_details()
                .lifecycle_state(&sandbox.lifecycle)
                .placement(&sandbox.placement),
            Some(CreateShapeSource::PoolConfig),
            effective_shape,
            input.backend,
            input.template,
        );
        emit_create_sandbox_event(
            sandbox.id,
            SandboxEventType::CreateCompleted,
            completed_details,
        );
        requested_size_metrics::record_pool_claim(
            input.metric_identity.surface,
            input.template,
            &sandbox,
        );
        crate::metrics::warm_pool::acquire_duration(
            input.template,
            crate::metrics::warm_pool::AcquireOutcome::Hit,
            claim_started_at,
        );
        let outcome = if in_place_prepare_attempts == 1 {
            crate::metrics::warm_pool::CreatePathOutcome::WarmHit
        } else {
            crate::metrics::warm_pool::CreatePathOutcome::SameClaimRetry
        };
        Ok(PoolCreateResult::warm(
            sandbox_to_response(&sandbox, None),
            outcome,
        ))
    }

    async fn prepare_pooled_execution_with_retries<A: SubstrateAdapter + ?Sized>(
        substrate: &A,
        metric_identity: SandboxApiMetricIdentity,
        claim_request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
        db: &Db,
        wait_until_ready: bool,
        reclaim_attempt: usize,
    ) -> Result<
        (usize, Option<pplx_space_substrate::AppliedSandboxResources>),
        PooledPrepareAttemptError,
    > {
        let mut in_place_attempt = 1;
        loop {
            let prepare = async {
                // The claim publishes execution ownership before preparation.
                // A policy accepted before that boundary must not be replaced
                // by the create request's earlier snapshot, including on retry.
                let policy = pplx_space_sandbox_store::auto_lifecycle_policy(db, claim.sandbox_id)
                    .await
                    .map_err(|error| {
                        db_contention_error(
                            "failed to reload pooled lifecycle policy",
                            &sandbox_store_db_error(error),
                        )
                    })?
                    .ok_or_else(|| ControllerError::not_found("sandbox"))?;
                substrate
                    .prepare_pooled_execution(
                        metric_identity,
                        claim_request,
                        claim,
                        &policy,
                        wait_until_ready,
                        DEFAULT_BLOCKING_WAIT_TIMEOUT,
                    )
                    .await
            };
            match prepare.await {
                Ok(effective_shape) => return Ok((in_place_attempt, effective_shape)),
                Err(error)
                    if in_place_attempt < MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS
                        && pooled_prepare_error_is_reclaimable(&error) =>
                {
                    let reason = pooled_prepare_failure_reason(&error);
                    tracing::warn!(
                        sandbox_id = %claim.sandbox_id,
                        claim_id = %claim.claim_id,
                        reason,
                        retry_number = in_place_attempt,
                        max_retries = MAX_POOLED_PREPARE_IN_PLACE_ATTEMPTS - 1,
                        reclaim_attempt,
                        error = %error,
                        error_debug = ?error,
                        "warm pool prepare failed, retrying claimed pod"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(
                        POOLED_PREPARE_IN_PLACE_RETRY_DELAY_MS,
                    ))
                    .await;
                    in_place_attempt += 1;
                }
                Err(error) => {
                    return Err(PooledPrepareAttemptError {
                        error,
                        attempts: in_place_attempt,
                    });
                }
            }
        }
    }

    /// Returns *which* cleanup ran, not just that one did. The two outcomes
    /// are not interchangeable for the caller's disposition: the trait default
    /// rolls the claim back and this function then deletes the `sandboxes`
    /// row, while the Kubernetes override only marks the slot
    /// `cleanup_pending` and leaves a `paused` row for the reconciler. Only
    /// the former is a release.
    async fn rollback_failed_pooled_create_with_substrate<A: SubstrateAdapter + ?Sized>(
        substrate: &A,
        db: &Db,
        claim: &PooledExecutionClaim,
    ) -> Result<PooledPrepareFailureCleanup, PooledCreateRollbackError> {
        let sandbox_id = claim.sandbox_id;
        let cleanup = substrate
            .cleanup_failed_pooled_prepare(claim)
            .await
            .map_err(PooledCreateRollbackError::ClaimCleanup)?;
        if cleanup == PooledPrepareFailureCleanup::DeferredToReconciler {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                claim_id = %claim.claim_id,
                "warm-pool sandbox boot failed after claim; marked slot cleanup_pending"
            );
            return Ok(cleanup);
        }

        let mut tx = db
            .begin()
            .await
            .map_err(PooledCreateRollbackError::BeginCleanup)?;
        delete_with_dependents(&mut tx, sandbox_id)
            .await
            .map_err(PooledCreateRollbackError::Cleanup)?;
        tx.commit()
            .await
            .map_err(PooledCreateRollbackError::Cleanup)?;
        Ok(cleanup)
    }

    async fn resolve_create_template(
        &self,
        db: &Db,
        template: &TemplateReference,
        runtime: RuntimeKind,
        caller_org: OrgId,
        miss_report: ReleaseMissReport,
    ) -> Result<ResolvedCreateTemplate, ControllerError> {
        let runtime_alias = runtime.alias();
        let (template_release_id, content_hash) = resolve_create_release(
            db,
            template,
            runtime,
            caller_org,
            miss_report,
            self.boots_template_twins(),
        )
        .await?;
        let defaults = load_create_template_defaults(
            db,
            template.name().as_str(),
            &content_hash,
            runtime_alias,
        )
        .await?;
        let policy = create_auto_lifecycle_policy(defaults.default_auto_lifecycle)?;

        let default_network_policy = defaults.network_policy;

        Ok(ResolvedCreateTemplate {
            template_release_id,
            content_hash,
            default_auto_lifecycle: policy,
            default_network_policy,
            default_network_policy_generation: u64::try_from(defaults.network_policy_generation)
                .unwrap_or(0),
        })
    }

    pub(super) async fn template_default_auto_lifecycle(
        &self,
        db: &Db,
        template: &str,
        content_hash: Option<&str>,
        runtime: RuntimeKind,
        caller_org: OrgId,
    ) -> Result<AutoLifecyclePolicy, ControllerError> {
        let template = TemplateName::parse(template)
            .map_err(|error| ControllerError::bad_request(format!("invalid template: {error}")))?;
        let template = if let Some(content_hash) = content_hash {
            format!("{template}@{content_hash}")
                .parse::<TemplateReference>()
                .map_err(|error| {
                    ControllerError::bad_request(format!("invalid template: {error}"))
                })?
        } else {
            TemplateReference::latest(template)
        };

        // `sandboxes` records no runtime, so the update passes Firecracker
        // whatever the sandbox runs. A classified miss would then say the
        // template has no matching release when it may have one for the
        // sandbox's real runtime, so a miss here stays the plain not-found.
        Ok(self
            .resolve_create_template(
                db,
                &template,
                runtime,
                caller_org,
                ReleaseMissReport::NotFound,
            )
            .await?
            .default_auto_lifecycle)
    }

    pub async fn tracked_response(
        &self,
        db: &Db,
        sandbox: Sandbox,
    ) -> Result<SandboxResponse, ControllerError> {
        let sandbox = fetch_sandbox(db, sandbox.id)
            .await
            .ok()
            .flatten()
            .unwrap_or(sandbox);
        let observed = fetch_sandbox_observed_states(db, &[sandbox.id]).await?;
        Ok(sandbox_to_cached_response(
            &sandbox,
            observed.get(&sandbox.id),
        ))
    }

    pub async fn untracked_response(
        &self,
        db: &Db,
        id: SandboxId,
    ) -> Result<Option<SandboxResponse>, ControllerError> {
        let observed = fetch_sandbox_observed_states(db, &[id]).await?;
        let observed = observed.into_values().collect::<Vec<_>>();
        Ok(observed_only_responses(db, &observed).await?.pop())
    }
}

/// The responses of sandboxes nodes report with no sandbox row, each with the
/// warm pool whose slot reserves its ID, read for all of them at once.
async fn observed_only_responses(
    db: &Db,
    observed: &[SandboxObservedState],
) -> Result<Vec<SandboxResponse>, ControllerError> {
    if observed.is_empty() {
        return Ok(Vec::new());
    }
    let ids = observed
        .iter()
        .map(|observed| observed.sandbox_id)
        .collect::<Vec<_>>();
    let pool_ids = WarmPoolStore::new(db.clone())
        .pool_reservations(&ids)
        .await
        .map_err(|error| {
            pool_store_error(
                "query the warm-pool slots of node-reported sandboxes",
                &error,
            )
        })?
        .into_iter()
        .map(|reservation| (reservation.sandbox_id, reservation.config_id))
        .collect::<HashMap<_, _>>();
    Ok(observed
        .iter()
        .map(|observed| {
            observed_only_sandbox_response(observed, pool_ids.get(&observed.sandbox_id).copied())
        })
        .collect())
}

fn sanitize_create_env(env: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let (env, issues) = EnvMap::sanitize(env);
    warn_env_sanitization_issues("api_sandbox_create", &issues);
    env.into()
}

fn warn_env_sanitization_issues(context: &'static str, issues: &[EnvSanitizationIssue]) {
    if issues.is_empty() {
        return;
    }
    tracing::warn!(
        context = context,
        env_issue_count = issues.len(),
        env_issues = ?issues,
        "dropped invalid env entries"
    );
}

fn sandbox_insert_error(error: DbError) -> ControllerError {
    let sandbox_id_conflict =
        error.sqlstate() == Some("23505") && error.constraint() == Some("sandboxes_pkey");
    if sandbox_id_conflict {
        ControllerError::sandbox_already_exists()
    } else {
        db_contention_error("failed to insert sandbox record", &error)
    }
}

async fn insert_pooled_sandbox(
    tx: &mut Tx<'_>,
    input: &PooledCreateInput<'_>,
    create_owner: &SandboxCreateOwner,
    claim: &PooledExecutionClaim,
    managed_by: &str,
) -> Result<SandboxId, ControllerError> {
    if input
        .req
        .guest_config
        .as_ref()
        .is_some_and(|c| c.has_confinement())
        && claim.content_hash.trim_prefix("sha256:") != input.content_hash.trim_prefix("sha256:")
    {
        return Err(ControllerError::bad_request(
            "pool claim does not match the qualified build",
        ));
    }
    let vcpu_i32 = claim.vcpu.map(i32::try_from).transpose().map_err(|err| {
        ControllerError::bad_request(format!("vcpu is too large for pool: {err}"))
    })?;
    let memory_mib_i32 = claim
        .memory_mib
        .map(i32::try_from)
        .transpose()
        .map_err(|err| {
            ControllerError::bad_request(format!("memory_mib is too large for pool: {err}"))
        })?;
    let disk_mib_i32 = claim
        .disk_mib
        .map(i32::try_from)
        .transpose()
        .map_err(|err| {
            ControllerError::bad_request(format!("disk_mib is too large for pool: {err}"))
        })?;
    let network_policy_override_json = input
        .network_policy_override
        .map(serde_json::to_value)
        .transpose()
        .map_err(|error| {
            ControllerError::internal(format!("failed to serialize network policy: {error}"))
        })?;

    pplx_space_sandbox_store::create::insert_pooled_with_tenant(
        &mut *tx,
        &pplx_space_sandbox_store::SandboxCreate {
            id: claim.sandbox_id,
            name: input.req.name.as_deref(),
            user_id: create_owner.user_id,
            org_id: create_owner.org_id,
            managed_by,
            template: input.template,
            content_hash: &claim.content_hash,
            vcpu: vcpu_i32,
            memory_mib: memory_mib_i32,
            disk_mib: disk_mib_i32,
            disk_io_limits: claim.disk_io_limits,
            env: input.env,
            metadata: &input.req.metadata,
            auto_lifecycle: input.auto_lifecycle,
            network_policy_override_json: network_policy_override_json.as_ref(),
            egress_profiles: &input.egress_profiles.as_names(),
            activating_client_id: input.client_id,
        },
        claim.active_node_id,
        input.tenant,
        input.sources,
    )
    .await
    // Classified like its five siblings in this transaction. The
    // post-side-effect hazard is handled once by the caller, which applies
    // `demoted_after_side_effect` — see `try_create_from_pool`.
    .map_err(|err| {
        db_contention_error(
            "failed to insert pooled sandbox",
            &sandbox_store_db_error(err),
        )
    })?;

    if let Some(guest_config) = input.req.guest_config.clone() {
        let pooled_id = claim.sandbox_id;
        pplx_space_sandbox_store::guest_config::set_override(
            &mut *tx,
            pooled_id,
            Some(&guest_config.for_create_at(time::OffsetDateTime::now_utc())),
        )
        .await
        .map_err(|err| {
            db_contention_error(
                "failed to persist guest_config override on pooled sandbox",
                &sandbox_store_db_error(err),
            )
        })?;
        crate::reconcile_queue::enqueue_sandbox_reconcile_and_trigger_tx(
            &mut *tx,
            pooled_id,
            &[crate::reconcile_queue::ReconcileRef::sandbox_desired_state(
                pooled_id,
            )],
            crate::reconcile_queue::ReconcileReason::SandboxDesiredStateUpdated,
        )
        .await
        .map_err(|err| {
            db_contention_error(
                "failed to enqueue guest_config reconcile on pooled sandbox",
                &err,
            )
        })?;
    }

    Ok(claim.sandbox_id)
}

fn pooled_execution_claim_request<'a>(
    input: &PooledCreateInput<'a>,
    actor: &'a ActorRef,
) -> PooledExecutionClaimRequest<'a> {
    PooledExecutionClaimRequest {
        metric_identity: input.metric_identity,
        actor,
        template: input.template,
        content_hash: Some(input.content_hash),
        template_release_id: Some(input.template_release_id),
        runtime: input.backend,
        vcpu: input.req.vcpu,
        memory_mib: input.req.memory_mib,
        env: input.env,
        auto_lifecycle: input.auto_lifecycle,
        network_policy_override: input.network_policy_override,
        network_policy_generation: 1,
        template_network_policy: input.template_network_policy,
        template_network_policy_generation: input.template_network_policy_generation,
        volume_encryption: input.volume_encryption,
        client_id: input.client_id,
    }
}

/// How long an admitted create waits before re-checking a pool slot that
/// still owns a pod under its ID.
const ADMITTED_POOL_SLOT_RELEASE_RETRY: Duration = Duration::from_secs(15);

/// How long a create whose adoption label failed transiently waits before
/// retrying.
const ADOPTION_LABEL_TRANSIENT_RETRY: Duration = Duration::from_secs(2);

/// A pool create whose adoption label failed transiently. The slot was given
/// up, back to the pool or invalidated for cleanup, so a retry doesn't leave it
/// held.
fn adoption_label_transient() -> ControllerError {
    ControllerError::service_unavailable(
        "the Kubernetes apiserver failed transiently; retry the create",
    )
    .with_retry_after_header(ADOPTION_LABEL_TRANSIENT_RETRY)
}

/// An admitted create whose adoption label failed transiently. Its
/// claim is kept, so the retry adopts the same slot; like a pending release,
/// that's workflow progress rather than a failed attempt.
fn admitted_adoption_label_transient() -> ControllerError {
    ControllerError::service_unavailable(
        "the Kubernetes apiserver failed transiently; the retry adopts the same warm-pool slot",
    )
    .with_retry_after_header(ADOPTION_LABEL_TRANSIENT_RETRY)
    .with_retry_after_cause(ControllerRetryAfterCause::PoolSlotRelease)
}

/// An admitted create whose warm-pool pod couldn't be verified yet (the
/// reflector cache still shows the pod pre-`Running` or a transient apiserver
/// or catalog read failed). Its claim is kept, so the retry adopts the same
/// slot; like a pending release, that's workflow progress rather than a failed
/// attempt.
fn admitted_pool_lookup_transient() -> ControllerError {
    ControllerError::service_unavailable(
        "the admitted warm-pool pod could not be verified yet; the retry adopts the same warm-pool slot",
    )
    .with_retry_after_header(ADOPTION_LABEL_TRANSIENT_RETRY)
    .with_retry_after_cause(ControllerRetryAfterCause::PoolSlotRelease)
}

fn admitted_pool_slot_release_pending() -> ControllerError {
    ControllerError::service_unavailable(
        "a warm-pool slot still holds this sandbox ID; waiting for the pool to release it",
    )
    .with_retry_after_header(ADMITTED_POOL_SLOT_RELEASE_RETRY)
    .with_retry_after_cause(ControllerRetryAfterCause::PoolSlotRelease)
}

async fn commit_pooled_sandbox_claim<A: SubstrateAdapter + ?Sized>(
    db: &Db,
    substrate: &A,
    input: &PooledCreateInput<'_>,
    create_owner: &SandboxCreateOwner,
    claim_request: &PooledExecutionClaimRequest<'_>,
    claim: &PooledExecutionClaim,
    managed_by: &str,
) -> Result<SandboxId, ControllerError> {
    let mut tx = db
        .begin()
        .await
        .map_err(|err| db_contention_error("failed to start pooled sandbox commit", &err))?;
    let sandbox_uuid =
        insert_pooled_sandbox(&mut tx, input, create_owner, claim, managed_by).await?;
    upsert_pooled_federated_service_grant(&mut tx, sandbox_uuid, input).await?;
    substrate
        .persist_pooled_execution_claim(&mut tx, claim_request, claim)
        .await?;
    enqueue_pooled_network_policy_reconcile_if_needed(
        &mut tx,
        input.network_policy_override,
        sandbox_uuid,
        claim.active_node_id,
    )
    .await
    .map_err(|err| {
        db_contention_error("failed to enqueue pooled network policy reconcile", &err)
    })?;
    tx.commit()
        .await
        .map_err(|err| db_contention_error("failed to commit pool claim", &err))?;
    Ok(sandbox_uuid)
}

async fn upsert_pooled_federated_service_grant(
    tx: &mut Tx<'_>,
    sandbox_uuid: SandboxId,
    input: &PooledCreateInput<'_>,
) -> Result<(), ControllerError> {
    match (input.federated_owner, input.federated_service_grant) {
        (Some(owner), Some(grant)) => {
            crate::federated_identity::upsert_sandbox_federated_service_grant_tx(
                &mut *tx,
                sandbox_uuid,
                owner,
                grant,
                input.federated_grant_audience.as_str(),
                crate::federated_identity::FEDERATED_OWNER_GRANT_PURPOSE,
            )
            .await
            .map_err(federated_service_grant_store_error)
        }
        (None, None) => Ok(()),
        _ => Err(ControllerError::bad_request(
            "federated sandbox creates require a federated service grant",
        )),
    }
}

async fn enqueue_pooled_network_policy_reconcile_if_needed(
    tx: &mut Tx<'_>,
    network_policy: Option<&NetworkPolicyV1>,
    sandbox_id: SandboxId,
    active_node_id: Option<NodeId>,
) -> Result<(), DbError> {
    if network_policy.is_none() {
        return Ok(());
    }

    let Some(active_node_id) = active_node_id else {
        return Ok(());
    };

    let refs = [ReconcileRef::network_policy(NetworkPolicyTarget::sandbox(
        sandbox_id,
    ))];
    enqueue_node_reconcile_refs_and_trigger_tx(
        &mut *tx,
        active_node_id,
        &refs,
        ReconcileReason::SandboxNetworkPolicyUpdated,
    )
    .await
    .map(|_| ())?;

    Ok(())
}

#[cfg(test)]
mod create_env_tests;
#[cfg(test)]
mod create_postgres_tests;
#[cfg(test)]
mod pooled_create_fallback_tests;
#[cfg(test)]
mod pooled_event_details_tests;
