//! The substrate core: the [`SubstrateAdapter`] contract each substrate
//! implements, and the vocabulary shared code and the substrates pass across
//! it: execution bindings and activations, [`SubstrateError`], execution
//! fences, capabilities and the node-api client. It also holds the
//! request-scoped state substrate work reads across detached tasks
//! ([`wake_trace`], [`retry_deferral`]), the mark a Native data-plane request
//! puts on its own task ([`native_access`]), the per-client live cap's
//! reservation handles ([`client_live_cap`]), the `Retry-After` hints substrate
//! refusals carry ([`retry_after`]), the class a cluster activation token is
//! charged as ([`activation_class`]), and [`ControllerError`], the error
//! substrate callers answer with.

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use pplx_space_accounts::{Email, NodeId, OrgId, SandboxOwner, UserId};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_k8s_ids::{PodName, PodResourceVersion, PodUid};
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_net_common::proto::NetworkPolicyV1 as NetworkPolicyProto;
use pplx_space_node_model::{NodeAddress, NodeManagedBy, NodePoolName, NodeRole};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxId, SandboxLifecycle, SandboxRouteIdentity,
};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, BackupAttemptId, BackupSource, LocalArtifactId,
};
use pplx_space_template_model::TemplateName;

/// Convert a request override at the V1-only sandbox-manager boundary.
pub fn override_request_policy(policy: Option<&NetworkPolicyV1>) -> Option<NetworkPolicyProto> {
    policy.map(NetworkPolicyProto::from)
}

/// Check the same generation the worker will apply before thaw. A changed
/// source is owned by the ordinary network reconciler, not the wake caller.
pub async fn activation_policy(
    db: &Db,
    id: SandboxId,
    client: &RuntimeClient,
    observed: Option<u64>,
) -> Result<AutoLifecyclePolicy, SubstrateError> {
    let (policy, required) = activation_snapshot(db, id).await?;
    if let Some(required) = required {
        verify_projection(id, client, required, observed).await?;
    }
    Ok(policy)
}

fn pending_projection() -> SubstrateError {
    SubstrateError::Unavailable {
        message: "network source reconciliation pending".into(),
    }
}

pub async fn activation_snapshot(
    db: &Db,
    id: SandboxId,
) -> Result<(AutoLifecyclePolicy, Option<u64>), SubstrateError> {
    let missing = || SubstrateError::NotFound {
        message: format!("sandbox not found: {id}"),
    };
    if !pplx_space_env_vars::env_flag_var("SPACE_LIVE_NETWORK_POLICY", false) {
        return pplx_space_sandbox_store::auto_lifecycle_policy(db, id)
            .await
            .map_err(|pplx_space_sandbox_store::SandboxStoreError::Database(error)| error)
            .db_context("failed to reload activation auto lifecycle policy")?
            .map(|policy| (policy, None))
            .ok_or_else(missing);
    }
    use pplx_space_net_egress_profiles::{ENV_VAR, EgressProfiles};
    static REVISIONS: std::sync::OnceLock<Option<std::collections::BTreeMap<String, String>>> =
        std::sync::OnceLock::new();
    let revisions = REVISIONS
        .get_or_init(|| {
            EgressProfiles::from_environment(std::env::var(ENV_VAR))
                .ok()?
                .revisions()
                .ok()
        })
        .as_ref()
        .ok_or_else(pending_projection)?;
    let policy = pplx_space_sandbox_store::intent::activation_policy(db, id, revisions)
        .await
        .db_context("read activation policy and source revisions")?
        .ok_or_else(missing)?;
    if !policy.current {
        return Err(pending_projection());
    }
    let required = policy
        .required_generation
        .map(u64::try_from)
        .transpose()
        .map_err(|_| pending_projection())?;
    Ok((policy.lifecycle.0, required))
}

/// A missing identity on a reported row is not a missing sandbox. Require
/// positive evidence before an activation may switch restore destinations.
pub async fn activation_resident(
    id: SandboxId,
    client: &RuntimeClient,
) -> Result<Option<pplx_space_sbx_mgr_client::proto::SandboxInfo>, SubstrateError> {
    let key = id.to_string();
    let response = match client
        .clone()
        .sandbox_state(pplx_space_sbx_mgr_client::proto::StateRequest {
            sandbox_ids: vec![key.clone()],
        })
        .await
    {
        Ok(response) => response.into_inner(),
        Err(status) if status.code() == tonic::Code::NotFound => return Ok(None),
        Err(_) => return Err(pending_projection()),
    };
    match (
        response.sandboxes.as_slice(),
        response.missing_ids.as_slice(),
    ) {
        ([row], []) if row.sandbox_id == key => Ok(response.sandboxes.into_iter().next()),
        ([], [missing]) if *missing == key => Ok(None),
        _ => Err(pending_projection()),
    }
}

pub async fn verify_projection(
    id: SandboxId,
    client: &RuntimeClient,
    required: u64,
    observed: Option<u64>,
) -> Result<(), SubstrateError> {
    let generation = match observed {
        Some(generation) => generation,
        None => {
            activation_resident(id, client)
                .await?
                .ok_or_else(pending_projection)?
                .network_policy_generation
        }
    };
    if generation != required {
        return Err(pending_projection());
    }
    Ok(())
}
use pplx_space_node_api_client::{NodeApiClient, WorkerApiClient as RetryingWorkerApiClient};
use pplx_space_public_api::OperationId;
use time::OffsetDateTime;
use tonic::transport::Endpoint;
use uuid::Uuid;

use crate::models::{ClusterPoolConfigRequest, ClusterPoolConfigResponse, PoolConfigDisableScope};
use pplx_space_sandbox_store::direct::sandbox_listing::Sandbox;

use pplx_space_postgres_pool::{Db, Executor};

pub mod activation_class;
pub mod client_live_cap;
pub mod controller_error;
pub mod metrics;
pub mod models;
pub mod native_access;
pub mod retry_after;
pub mod retry_deferral;
mod runtime_rpc;
pub mod wake_trace;

pub use controller_error::{ControllerError, ControllerRetryAfterCause};
pub use runtime_rpc::{RuntimeCall, RuntimeRpcError};

mod execution_fence;
mod local_artifact;
pub mod node_api_client;
mod pool_claims;
mod recovery_charge;
pub mod restore_upgrade_auto_disable;
pub mod runtime_upgrade;
pub mod runtime_upgrade_dispatch;
mod sandbox_state_probe;
mod slot_headroom;
mod unscheduled_backlog;

pub use execution_fence::*;
pub use local_artifact::*;
pub use node_api_client::*;
pub use pool_claims::*;
pub use recovery_charge::*;
pub use runtime_upgrade_dispatch::{ObserveRuntimeUpgradeRequest, WorkerRuntimeUpgradeObservation};
pub use sandbox_state_probe::*;
pub use slot_headroom::*;
pub use unscheduled_backlog::*;

pub use pplx_space_sandbox_admission_model::{
    ActivationAdmissionClass, CountedIds, LiveCountExclusions, LiveSandboxCount,
    LiveSandboxCountUnknown,
};
pub use retry_after::GATEWAY_RETRY_AFTER;

/// `Retry-After` for a request that lost a race for a database lock.
///
/// Both extremes are wrong here. The 5s [`GATEWAY_RETRY_AFTER`] is written for
/// a sandbox converging on a node and is ~20x the sub-second bound the request
/// actually hit. But omitting the hint is worse than it looks: before the
/// bound, a contending caller was *paced by the lock wait itself*, and an
/// immediate retryable 503 with no hint replaces one 9s wait with dozens of
/// round-trips against the row that is already contended — the drained-node
/// terminator holding `nodes` for ~9s is the documented case.
///
/// One second is the floor of what the header can express, not a tuned value:
/// `Retry-After` in delay-seconds form is an integer number of seconds, so no
/// hint below 1s is representable and anything larger is a choice to make the
/// caller wait longer than the bound it hit. Note this does *not* claim the
/// peer has released by then — the bound and the hint are independent, and a
/// second collision is answered by another 503 rather than by a longer wait.
pub const LOCK_CONTENTION_RETRY_AFTER: Duration =
    pplx_space_public_api_http::LOCK_CONTENTION_RETRY_AFTER;
/// Lower bound for the lease-derived `Retry-After` on restore-lease
/// collisions. Even a nearly-expired lease must not advertise an immediate
/// retry, or hot-retrying clients collapse into a busy loop against the
/// claim CAS.
pub const RESTORE_RETRY_AFTER_FLOOR: Duration = Duration::from_secs(1);

/// Whether a `create_execution` wait error means "the pod is still coming up,
/// leave it running so the node converges" (preserve node-side work) rather
/// than "creation genuinely failed, tear it down". Only a [`SubstrateError::
/// Timeout`] — the budget-exhausted slow tail — is preservable; every other
/// error is a real failure that should clean up the pod.
///
/// Only the Kubernetes substrate's create path preserves node-side work, so
/// this is gated to that feature to stay dead-code-free in default builds.
#[cfg(feature = "kubernetes")]
pub fn create_wait_should_preserve_node_work(err: &SubstrateError) -> bool {
    matches!(err, SubstrateError::Timeout { .. })
}

/// Runtime endpoint for the active execution object backing a stable sandbox.
///
/// A sandbox ID is durable. Execution objects are not: an execution object
/// may be terminated and replaced during restore, and the endpoint belongs
/// to that active execution object rather than to the sandbox forever.
#[derive(Debug, Clone)]
pub struct ExecutionBinding {
    pub execution_object_id: String,
    pub runtime_endpoint: Endpoint,
    pub execution_generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationCompletion {
    Owned,
    Joined,
}

impl ActivationCompletion {
    pub fn should_finalize_lifecycle(self) -> bool {
        self == Self::Owned
    }
}

pub use pplx_space_sandbox_model::AbandonedRestoreRetirement;

/// Whether SPACE records which client's activation created a sandbox's
/// runtime: the `sandboxes.activating_client_id` record, the
/// `space.pplx.net/client-id` pod label and the label patch at warm-pool
/// adoption.
///
/// Off, none of the three happens: new pods are unlabeled, adoption sends no
/// patch, and nothing writes the record. The client is still carried in
/// process (charges, fork payloads), which changes nothing outside it. The
/// switch ships off and is turned on per deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ActivationClientAttribution {
    #[default]
    Disabled,
    Enabled,
}

impl ActivationClientAttribution {
    /// The switch both the API and the cluster controller read
    /// ([`Self::from_env`]): `1`, `true`, `yes`, `on` or `enabled`, in any
    /// case, turns attribution on; unset or anything else keeps it off.
    pub const ENV: &'static str = "SPACE_ACTIVATION_CLIENT_ATTRIBUTION_ENABLED";

    pub fn from_enabled(enabled: bool) -> Self {
        if enabled {
            Self::Enabled
        } else {
            Self::Disabled
        }
    }

    pub fn from_env() -> Self {
        Self::from_enabled(pplx_space_env_vars::env_flag_var(Self::ENV, false))
    }

    pub fn is_enabled(self) -> bool {
        self == Self::Enabled
    }

    /// `client_id` when attribution is on, else `None`.
    pub fn gate<T>(self, client_id: Option<T>) -> Option<T> {
        client_id.filter(|_| self.is_enabled())
    }
}

/// Exact operation lease to release after the controller publishes its lifecycle.
/// A later owner or execution must never be released by this completion.
#[derive(Debug, Clone, Copy)]
pub struct ActivationLeaseCompletion {
    pub generation: i64,
    pub attempt_id: SandboxActivationAttemptId,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AppliedSandboxResources {
    pub vcpu: Option<u32>,
    pub memory_mib: Option<u32>,
}

impl AppliedSandboxResources {
    pub fn from_proto(
        shape: Option<pplx_space_sbx_mgr_client::proto::SandboxEffectiveShape>,
    ) -> Option<Self> {
        let shape = shape?;
        let vcpu = shape.applied_vcpu.filter(|v| *v > 0);
        let memory_mib = shape.applied_memory_mib.filter(|v| *v > 0);
        (vcpu.is_some() || memory_mib.is_some()).then_some(Self { vcpu, memory_mib })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoreExecutionOutcome {
    pub completion: ActivationCompletion,
    pub effective_shape: Option<AppliedSandboxResources>,
}

impl RestoreExecutionOutcome {
    pub const fn owned(effective_shape: Option<AppliedSandboxResources>) -> Self {
        Self {
            completion: ActivationCompletion::Owned,
            effective_shape,
        }
    }

    pub const JOINED: Self = Self {
        completion: ActivationCompletion::Joined,
        effective_shape: None,
    };
}

#[derive(Debug, Clone)]
pub struct ExecutionActivation {
    pub binding: ExecutionBinding,
    pub completion: ActivationCompletion,
    pub lease_completion: Option<ActivationLeaseCompletion>,
    pub effective_shape: Option<AppliedSandboxResources>,
}

impl ExecutionActivation {
    pub fn owned(binding: ExecutionBinding) -> Self {
        Self {
            binding,
            completion: ActivationCompletion::Owned,
            lease_completion: None,
            effective_shape: None,
        }
    }

    pub fn joined(binding: ExecutionBinding) -> Self {
        Self {
            binding,
            completion: ActivationCompletion::Joined,
            lease_completion: None,
            effective_shape: None,
        }
    }

    pub fn with_effective_shape(
        mut self,
        effective_shape: Option<AppliedSandboxResources>,
    ) -> Self {
        self.effective_shape = effective_shape;
        self
    }
}

impl std::ops::Deref for ExecutionActivation {
    type Target = ExecutionBinding;

    fn deref(&self) -> &Self::Target {
        &self.binding
    }
}

pub struct TemplateRef<'a> {
    pub template: &'a TemplateName,
    pub content_hash: Option<&'a str>,
    pub boot_mode: CreateBootMode,
    pub runtime: &'a str,
}

pub struct SandboxResources {
    pub vcpu: Option<u32>,
    pub memory_mib: Option<u32>,
    pub disk_mib: Option<u32>,
}

impl SandboxResources {
    pub fn has_custom_vm_shape(&self) -> bool {
        self.vcpu.is_some() || self.memory_mib.is_some() || self.disk_mib.is_some()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateBootMode {
    /// Try pool, then base snapshot, then cold.
    Fallthrough,
    Cold,
    BaseSnapshot,
    Pool,
}

impl CreateBootMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fallthrough => "fallthrough",
            Self::Cold => "cold",
            Self::BaseSnapshot => "base-snapshot",
            Self::Pool => "pool",
        }
    }

    pub fn from_api(
        requested: Option<&str>,
        has_custom_vm_shape: bool,
    ) -> Result<Self, ControllerError> {
        match requested {
            None if has_custom_vm_shape => Ok(Self::Cold),
            None => Ok(Self::Fallthrough),
            Some("cold") => Ok(Self::Cold),
            Some("snapshot" | "base-snapshot") if has_custom_vm_shape => {
                Err(ControllerError::bad_request(
                    "custom vcpu, memory_mib, or disk_mib require cold boot; boot_mode=snapshot is not supported",
                ))
            }
            Some("pool") if has_custom_vm_shape => Err(ControllerError::bad_request(
                "custom vcpu, memory_mib, or disk_mib require cold boot; boot_mode=pool is not supported",
            )),
            Some("snapshot" | "base-snapshot") => Ok(Self::BaseSnapshot),
            Some("pool") => Ok(Self::Pool),
            Some(other) => Err(ControllerError::bad_request(format!(
                "boot_mode must be one of cold, snapshot, base-snapshot, pool; got {other:?}"
            ))),
        }
    }

    /// The mode a create's warm-pool attempt runs under, given the mode
    /// [`Self::from_api`] chose for its cold boot. A create that leaves the
    /// boot mode unset and names both vCPU and memory boots cold, but a ready
    /// slot of exactly that shape for its release serves it first; the claim
    /// matches the shape, and a miss still boots cold at the requested shape.
    /// A disk size keeps it cold: a slot's rootfs is sized when it is
    /// materialized.
    pub fn for_pool_attempt(self, requested: Option<&str>, resources: &SandboxResources) -> Self {
        let pool_matchable_shape = resources.vcpu.is_some()
            && resources.memory_mib.is_some()
            && resources.disk_mib.is_none();
        match (self, requested) {
            (Self::Cold, None) if pool_matchable_shape => Self::Fallthrough,
            _ => self,
        }
    }
}

#[cfg(test)]
mod pool_eligibility_tests;

#[derive(Debug, Clone, Copy)]
pub struct ActivationOptions {
    pub blocking: bool,
    pub ready_timeout: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnqueuedArtifactBackup {
    pub artifact: PublishedLocalArtifact,
    pub attempt_id: BackupAttemptId,
}

pub async fn persist_optional_current_local_artifact(
    db: &Db,
    sandbox_id: SandboxId,
    published_artifact: Option<PublishedLocalArtifact>,
    origin: ArtifactOrigin,
) -> Result<(), SubstrateError> {
    let mut tx = db
        .begin()
        .await
        .db_context("failed to start current local artifact transaction")?;
    let sandbox_exists = pplx_space_sandbox_store::row_locks::lock_id(&mut tx, sandbox_id)
        .await
        .db_context("failed to lock sandbox for current local artifact")?
        .is_some();
    if !sandbox_exists {
        tx.rollback()
            .await
            .db_context("failed to close missing-sandbox artifact transaction")?;
        return Ok(());
    }
    if let Some(artifact) = published_artifact {
        reject_deleting_current_local_artifact(&mut tx, sandbox_id, artifact).await?;
    }
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut tx,
        sandbox_id,
        published_artifact.map(|artifact| (artifact.id, artifact.kind)),
        origin,
    )
    .await
    .db_context("failed to persist current local artifact identity")?;
    tx.commit()
        .await
        .db_context("failed to commit current local artifact identity")?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionActivityKind {
    Access,
    Command,
}

impl ExecutionActivityKind {
    pub fn wake_source(self) -> i32 {
        use pplx_space_sbx_mgr_client::proto::AutoLifecycleWakeSource;
        match self {
            Self::Access => AutoLifecycleWakeSource::Access as i32,
            Self::Command => AutoLifecycleWakeSource::Command as i32,
        }
    }

    pub fn allows_implicit_wake(self, policy: &AutoLifecyclePolicy) -> bool {
        match self {
            Self::Access => policy.wake_on_access(),
            Self::Command => policy.wake_on_access() || policy.wake_on_command(),
        }
    }
}

pub struct ActorRef {
    pub user_id: UserId,
    pub org_id: OrgId,
    pub email: Email,
    pub sandbox_owner: SandboxOwner,
}

impl ActorRef {
    pub fn new(user_id: UserId, org_id: OrgId, email: Email) -> Self {
        let sandbox_owner = SandboxOwner::platform_user(user_id);
        Self {
            user_id,
            org_id,
            email,
            sandbox_owner,
        }
    }
}

#[derive(Clone, Copy)]
pub struct SnapshotRef<'a> {
    pub snapshot_id: &'a str,
    pub storage_uri: Option<&'a str>,
    pub source_sandbox_id: SandboxId,
}

/// Runtime-agnostic GPU execution request carried from sandbox creation to a
/// substrate capable of scheduling GPU pods.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GpuExecutionSpec {
    /// Number of GPUs requested (`0` means no GPU).
    pub gpu_count: u32,
    /// Optional Kueue LocalQueue name override (falls back to cluster config).
    pub queue_name: Option<String>,
    /// Optional Kueue workload priority class override (falls back to cluster config).
    pub priority_class_name: Option<String>,
    /// Optional pod `activeDeadlineSeconds` override (falls back to cluster config).
    pub active_deadline_seconds: Option<i64>,
}

impl GpuExecutionSpec {
    pub fn new(gpu_count: u32) -> Self {
        Self {
            gpu_count,
            queue_name: None,
            priority_class_name: None,
            active_deadline_seconds: None,
        }
    }

    pub const fn is_enabled(&self) -> bool {
        self.gpu_count > 0
    }
}

pub struct CreateExecutionRequest<'a> {
    pub metric_identity: SandboxApiMetricIdentity,
    pub sandbox_id: SandboxId,
    pub actor: &'a ActorRef,
    pub template_ref: &'a TemplateRef<'a>,
    pub resources: &'a SandboxResources,
    /// `resources.memory_mib` is the caller's own request rather than a
    /// template, pool or default shape, so a node may refuse it instead of
    /// clamping it.
    pub memory_declared: bool,
    pub disk_io_limits: pplx_space_execution_spec::DiskIoLimits,
    pub env: &'a BTreeMap<String, String>,
    pub auto_lifecycle: &'a AutoLifecyclePolicy,
    pub network_policy_override: Option<&'a NetworkPolicyV1>,
    pub network_policy_generation: u64,
    pub template_network_policy: &'a NetworkPolicyV1,
    pub template_network_policy_generation: u64,
    pub restore_from: Option<SnapshotRef<'a>>,
    pub wait_until_ready: bool,
    /// The caller's cap on a `wait_until_ready` create's wait for its guest,
    /// below the substrate's own bound; see
    /// `pplx_space_api::models::CreateSandboxRequest::command_ready_wait`.
    pub command_ready_wait: Option<Duration>,
    /// BYOK: create this sandbox on dm-crypt encrypted volumes. Immutable for
    /// the sandbox's lifetime; the control plane stamps it on the `sandboxes`
    /// row and the substrate must carry it to the node create (or fail closed
    /// if it cannot).
    pub volume_encryption: bool,
    /// Create-time isolation node pool pin. When `Some`, the k8s substrate adds
    /// a `nodeSelector` + toleration for the pool to the cold-create PodSpec;
    /// substrates without a node-pool scheduling primitive reject the request.
    /// PodSpec-only and not persisted, so it applies at create and does not
    /// survive to a later reconcile/restore.
    pub node_pool: Option<&'a NodePoolName>,
    /// The create's client id: the ECW caller's, or `native`. The sandbox
    /// pod is labeled with it as `space.pplx.net/client-id`; `None` creates
    /// it unlabeled.
    pub client_id: Option<&'a pplx_space_accounts::ClientId>,
    /// Optional GPU execution request (`gpu_count > 0`). Independent of runtime
    /// selection (`template_ref.runtime`); substrates without GPU scheduling
    /// reject enabled GPU requests.
    pub gpu: Option<&'a GpuExecutionSpec>,
}

pub struct CreateExecutionOutcome {
    pub lease_completion: Option<ActivationLeaseCompletion>,
    /// Attempt fence `(generation, attempt_id)` when no `lease_completion` was issued.
    pub rollback_attempt: Option<(i64, SandboxActivationAttemptId)>,
    pub sandbox_id: SandboxId,
    pub binding: Option<ExecutionBinding>,
    pub initial_lifecycle: &'static str,
    pub initial_placement: &'static str,
    pub active_node_id: Option<NodeId>,
    /// Effective runtime shape reported by the node when known at create time.
    pub effective_shape: Option<AppliedSandboxResources>,
    /// Whether the runtime reached command-readiness before create returned.
    /// `false` on the slow-tail path where the readiness wait exhausted its
    /// ALB-aware budget: the pod is left running and the sandbox is reported
    /// `started` (so the transient-lifecycle sweeper won't age out a healthy
    /// create), but the runtime is still converging and the caller emits a
    /// `create_pending` event instead of `create_completed`.
    pub command_ready: bool,
}

/// Inputs to resolve a node-api gRPC endpoint regardless of substrate.
///
/// Substrates that store an endpoint directly populate `direct_endpoint`;
/// substrates that resolve nodes by an opaque identifier populate
/// `substrate_node_id`. The concrete substrate decodes the identifier.
pub struct NodeApiTarget<'a> {
    pub managed_by: NodeManagedBy,
    pub role: NodeRole,
    pub direct_endpoint: Option<&'a str>,
    pub substrate_node_id: Option<&'a str>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedNodeApiTarget {
    pub managed_by: NodeManagedBy,
    pub role: NodeRole,
    pub direct_endpoint: Option<String>,
    pub substrate_node_id: Option<String>,
}

impl OwnedNodeApiTarget {
    pub fn as_target(&self) -> NodeApiTarget<'_> {
        NodeApiTarget {
            managed_by: self.managed_by,
            role: self.role,
            direct_endpoint: self.direct_endpoint.as_deref(),
            substrate_node_id: self.substrate_node_id.as_deref(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishedDurableSnapshot {
    pub storage_uri: String,
    pub bytes_published: u64,
}

pub struct CopyDurableArtifact {
    pub operation_id: OperationId,
    pub source_sandbox_id: SandboxId,
    pub target_sandbox_id: SandboxId,
    pub source_storage_uri: String,
    pub destination_storage_uri: String,
}

/// Substrate-synthesized inventory row. The direct substrate never produces
/// this (the database is the source of truth); substrates that own their own
/// node view synthesize entries so builder-only nodes and idle workers stay
/// visible.
#[derive(Debug, Clone)]
pub struct NodeInventoryEntry {
    pub id: NodeId,
    pub name: Option<String>,
    pub address: Option<NodeAddress>,
    pub role: NodeRole,
    pub managed_by: NodeManagedBy,
    pub state: Option<String>,
    pub last_heartbeat: Option<OffsetDateTime>,
    pub created_at: OffsetDateTime,
    pub substrate_node_id: Option<String>,
}

/// Which readiness wait a substrate timeout fired in. Carried on
/// [`SubstrateError::Timeout`] so consumers (timeout messages, and the
/// `phase` tag of `node_drain.restore_converging`, where node-drain's cohort
/// restore counts these timeouts rather than on `node_drain.failures`)
/// attribute the timeout to the step that actually stalled instead of a blanket "node-mgr unavailable" label —
/// node-mgr is named only when a probe really returned gRPC `Unavailable`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitReadyTimeoutPhase {
    /// The pod never reached scheduled / IP-assigned within the window.
    PodNeverReady,
    /// The pod had an IP but TCP connects to the sandbox proxy port never
    /// succeeded.
    ProxyUnreachable,
    /// The sandbox proxy accepted connections but the guest never reported
    /// command readiness.
    GuestNotReady,
}

impl WaitReadyTimeoutPhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PodNeverReady => "pod_never_ready",
            Self::ProxyUnreachable => "proxy_unreachable",
            Self::GuestNotReady => "guest_not_ready",
        }
    }
}

impl std::fmt::Display for WaitReadyTimeoutPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

// `Clone` is deliberate: every variant is plain data (no `#[source]` chains),
// and the wake path shares one coalesced run's failure with every caller that
// joined it, each of which needs an owned error to return.
#[derive(Debug, Clone, thiserror::Error)]
pub enum SubstrateError {
    #[error("{message}")]
    Unavailable { message: String },
    /// `kube-apiserver` failed (`408`, `429`, `5xx`, or transport error)
    /// during an uncached pre-IP readiness fallback pod read before the
    /// sandbox had a confirmed worker endpoint. Surfaces as the same unmarked
    /// 503 as [`Self::Unavailable`], while staying distinct from worker /
    /// `node-mgr` transport failures so `kubernetes::support::is_nodemgr_unreachable`,
    /// `delete_can_skip_runtime_cleanup`, and node-client eviction exclude it
    /// by type rather than matching message text.
    #[error("{message}")]
    KubeApiUnavailable { message: String },
    /// Suspend found no pod to suspend: the sandbox has no active execution,
    /// or its active execution never bound a pod. Callers outside node drain
    /// see the same 503 as [`Self::Unavailable`]. Node drain matches the type
    /// so it can hand the sandbox to its pod-less give-up instead of retrying
    /// a suspend that can't succeed.
    #[error("{message}")]
    SandboxNoPod { message: String },
    /// kube-scheduler marked the sandbox pod `Unschedulable`: no node it may
    /// use can take it, usually because their network slots are full. Raised
    /// where the substrate reads that verdict off a pod. Code that handles a
    /// failed pod read treats it like [`Self::Unavailable`]; the transport
    /// classifiers (node-client eviction, node-mgr reachability) leave it out,
    /// since no connection failed. Its HTTP answer carries the same jittered
    /// `Retry-After` as the limiter's capacity refusals, except where a create
    /// rolls back and strips every retry hint from its error.
    #[error("{message}")]
    Unschedulable { message: String },
    /// A Kueue-gated GPU sandbox pod remained scheduling-gated past the
    /// configured Kueue admission timeout, so the pod was cleaned up and the
    /// request is rejected as capacity-unavailable.
    ///
    /// Distinct from [`Self::Unschedulable`] (kube-scheduler verdict on an
    /// ungated pod) and generic runtime/5xx failures; surfaces as a 503 with a
    /// header-only capacity `Retry-After` (not a converging-operation timeout).
    #[error("{message}")]
    GpuCapacityUnavailable { message: String },
    #[error("{message}")]
    Conflict { message: String },
    /// The node refused the activation because a node drain sealed it
    /// ([`pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER`]),
    /// before any VM work. Answered as the drain gate's retryable 503: the
    /// node refuses it until the drain has made the sandbox durable, after
    /// which the call lands elsewhere, or until the node is undrained.
    /// `orphaned` when the node was found sealed with no v2 drain, nor one
    /// this build doesn't know, recorded: nothing ends that seal on its own,
    /// so the wait is one until the node is undrained
    /// ([`ControllerError::node_draining_until_undrained`]).
    #[error("{message}")]
    NodeSealed { message: String, orphaned: bool },
    #[error("{message}")]
    FailedPrecondition { message: String },
    #[error("{message}")]
    Failed { message: String },
    #[error("{message}")]
    NotFound { message: String },
    /// The node refused the request as invalid, a verdict every retry and
    /// every node would repeat, such as a disk smaller than the template's
    /// rootfs. Callers report it as the caller's error instead of retrying.
    #[error("{message}")]
    InvalidRequest { message: String },
    /// A readiness wait exhausted its window. `phase` is `Some` when the
    /// timeout fired inside a specific readiness wait (see
    /// [`WaitReadyTimeoutPhase`]); `None` for outer budgets that wrap the
    /// whole operation.
    #[error("{message}")]
    Timeout {
        message: String,
        phase: Option<WaitReadyTimeoutPhase>,
    },
    /// A replacement execution requires restore state that is not available.
    /// This attempt cannot materialize safely without intervention or new
    /// restore evidence. Pending publication uses `RestoreSourcePending`.
    #[error("{message}")]
    RestoreContextUnavailable { message: String },
    /// Started recovery found no restore source, but a suspend upload from
    /// the sandbox's node that could become one started its latest attempt
    /// within the settle window (a wake racing the node's own suspend). Retryable like
    /// `RestoreSourcePending`, but the attempt completes as
    /// `recovery_failed` rather than staying `recovering`, as the 412 it
    /// replaces does, so the next wake re-claims it.
    #[error("{message}")]
    RestoreUploadSettling { message: String },
    /// Started recovery found current local suspend state, but it cannot yet
    /// restore from the source node or durable storage.
    #[error("{message}")]
    RestoreSourcePending { message: String },
    /// Another request owns the bounded restore lease and this caller's join
    /// window elapsed before that owner published completion. The restore may
    /// still converge, so callers should retry the same sandbox.
    #[error("{message}")]
    RestoreInFlight {
        message: String,
        /// Time left on the owner's restore lease when the collision was
        /// observed, when the emitter knows it. Drives the client-facing
        /// `Retry-After` so retry cadence tracks the lease instead of the
        /// flat gateway constant.
        lease_remaining: Option<Duration>,
    },
    /// Teardown owns the current execution while it durably suspends and
    /// retires the exact Kubernetes pod. Activation callers must retry the
    /// same sandbox without allocating a successor execution.
    #[error("{message}")]
    SuspendInFlight { message: String },
    /// Node-local deletion was refused because the retained filesystem may
    /// be the sandbox's only copy. Cluster deletion must preserve its row for
    /// recovery, but node drain must report the sandbox as stuck rather than
    /// treating it as an in-flight suspend that will converge unaided.
    #[error("{message}")]
    RetainedFilesystemOnlyCopy { message: String },
    /// The node had not yet admitted a node-local delete when the teardown
    /// stopped waiting for it, or could not say whether it had, so the
    /// delete's refusals have not run. Cluster deletion must preserve its row
    /// and retry the delete, within the operation's retry budget.
    #[error("{message}")]
    NodeDeleteNotAdmitted { message: String },
    /// Another request owns the bounded activation lease for this execution.
    /// Same-target callers may join its result; different-target callers must
    /// retry after the lease lapses.
    #[error("{message}")]
    ActivationInFlight {
        message: String,
        lease_remaining: Duration,
        same_target: bool,
        owner_attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
    },
    /// Cluster activation admission rejected a freshly-won restore claim.
    /// The claim has already been released; the caller should retry after
    /// the hint.
    #[error("{message}")]
    AdmissionRejected {
        message: String,
        retry_after: Option<Duration>,
        /// Decides the status and whether the async dispatcher waits it out
        /// as backpressure or retries it against a bounded budget.
        kind: ActivationRejectionKind,
        /// The client's live-sandbox cap refused the activation, not cluster
        /// admission: a per-client refusal, never `rate_limited`.
        live_cap: bool,
    },
    #[error("{message}")]
    Cancelled { message: String },
    /// The operation isn't implemented by the active substrate (e.g. setting
    /// node schedulability against a substrate that has no concept of it).
    #[error("{message}")]
    Unsupported { message: String },
    /// A node that was already admin-terminated still appears in substrate
    /// state and an upsert was attempted against it, or a registration was
    /// deferred, as a Node under a new UID that reports no instance yet for
    /// a row with a v2 drain in any phase, its cancel included. Inventory callers should
    /// skip; pod-placement callers should treat as a conflict.
    #[error("{message}")]
    NodeTombstoned { message: String },
    /// A marker-guarded evacuation restore claim
    /// (`begin_evacuation_restore_lifecycle`) found nothing it may take on
    /// this attempt. The cases are listed where the claim's miss is
    /// classified, in `restore_lease.rs`. Distinct from [`Self::Conflict`] so
    /// the node-drain cohort restore can treat it as a clean deferral rather
    /// than a restore failure — without swallowing genuine `Conflict`s (e.g. a
    /// real wake-RPC failure on the rebuilt pod) that must stay visible to
    /// `node_drain.failures`.
    #[error("{message}")]
    EvacuationClaimLost { message: String },
    /// A database statement lost a race for a lock: `40001`
    /// (`serialization_failure`), `40P01` (`deadlock_detected`), or `55P03`
    /// (`lock_not_available`). The identical statement can succeed on retry.
    ///
    /// Distinct from [`Self::Unavailable`] in both directions, which is why it
    /// is a variant rather than a reuse. Outward, `Unavailable` reaches
    /// [`ControllerError`] as an unmarked 503 and the public and ECW
    /// translators re-label every unmarked 503 as a fleet condition, blaming
    /// the sandbox fleet for a Postgres lock race. Inward, the substrate's own
    /// predicates read `Unavailable` as "this pod has no reachable runtime"
    /// (`delete_execution` swallows it and skips in-VM cleanup) or as
    /// "node-mgr is unreachable" (which arms the cascade-amplifier defer
    /// path); a contended read must trigger neither.
    #[error("{message}")]
    LockContention { message: String },
}

#[derive(Debug, thiserror::Error)]
pub enum DurableSnapshotError {
    /// No staging or transfer work started; retry the same durable operation.
    #[error("durable snapshot copy admission is busy")]
    Backpressure,
    #[error("node-api durable snapshot creation error: {0}")]
    NodeRpc(#[source] tonic::Status),
    #[error(transparent)]
    Substrate(#[from] SubstrateError),
}

pub fn durable_snapshot_rpc_error(error: tonic::Status) -> DurableSnapshotError {
    if error.code() == tonic::Code::ResourceExhausted
        && pplx_space_common_grpc::is_refused_before_start(&error)
    {
        return DurableSnapshotError::Backpressure;
    }
    DurableSnapshotError::NodeRpc(error)
}

/// Classify a database error raised by one of the substrate's own statements.
///
/// A contention SQLSTATE means the statement lost a race and can succeed on
/// retry, so it becomes a [`SubstrateError::LockContention`] (a marked 503)
/// rather than a [`SubstrateError::Failed`] (a 500). Which statements can
/// contend is wider than it looks — see [`controller_error::db_contention_error`],
/// whose reasoning about `INSERT ... ON CONFLICT`, plain `UPDATE`/`DELETE`,
/// and classifying every statement on a path rather than only the guard
/// applies here unchanged.
///
/// Unlike the retry predicates in `direct`, this does *not* fold in
/// `Io`, `PoolTimedOut` or `57014`. Those gate bounded
/// in-process retries, where one more attempt on a fresh connection is cheap.
/// This is a client-facing disposition: telling every caller stalled behind a
/// drained pool to retry turns pool exhaustion into a synchronised retry wave.
///
/// The `warn` lives here so the level tracks the disposition — a bounded lock
/// wait is the expected outcome of enabling the bound, not a page.
///
/// It takes a store's `DbError` ([`crate::controller_error::DbErrorLike`]). A
/// caller still holding the driver's error converts it with `DbError::from`
/// first, which changes neither the rendered message nor the disposition.
pub fn substrate_db_error(
    what: &str,
    error: &impl crate::controller_error::DbErrorLike,
) -> SubstrateError {
    let message = format!("{what}: {error}");
    if error.is_lock_contention() {
        // `what` rather than `message`, which already interpolates `error`.
        tracing::warn!(%error, what, "substrate statement lost a lock race; retryable");
        return SubstrateError::LockContention { message };
    }
    SubstrateError::Failed { message }
}

/// Classify a restore claim that returned no outcome.
///
/// A claim refused because a registered capture, or the last placement, is
/// stamped at or ahead of the database clock wrote nothing and lands once the
/// clock has passed it. That's a retry of this sandbox, not a fleet
/// condition, so it's [`SubstrateError::LockContention`]: the marked,
/// retryable 503 with a short `Retry-After`, which the substrate's own
/// predicates don't read as an unreachable runtime or node, as they do
/// [`SubstrateError::Unavailable`].
pub fn restore_claim_error(
    what: &str,
    error: pplx_space_sandbox_store::restore_lease::RestoreClaimError,
) -> SubstrateError {
    use pplx_space_sandbox_store::restore_lease::RestoreClaimError;
    match error {
        RestoreClaimError::CaptureAheadOfClock { .. } => {
            tracing::warn!(%error, "restore claim refused; retryable");
            SubstrateError::LockContention {
                message: error.to_string(),
            }
        }
        RestoreClaimError::ImplicitWakePolicyDenied { .. } => SubstrateError::FailedPrecondition {
            message: "automatic wake is disabled for the suspended sandbox".to_owned(),
        },
        RestoreClaimError::Database(error) => substrate_db_error(what, &error),
    }
}

/// Postfix [`substrate_db_error`], so classifying a call site is a one-line
/// change rather than a closure rewrite.
///
/// An extension trait rather than an inherent method because `Result` is
/// foreign: the orphan rule permits `impl LocalTrait for ForeignType` in the
/// crate that owns the trait, which is what makes `.db_context(..)` available
/// on a database result here. It is implemented only for postgres-pool's
/// `DbError` (which store verbs, `Db` and `Tx` return) and the warm-pool
/// store's `PoolError` (which wraps a `DbError`), so reaching for it on a
/// `kube` or `tonic` result does not compile. The type checker, not review, is
/// what keeps the classification on database errors. A caller holding a
/// driver error converts it with `DbError::from` first, then uses
/// [`DbContext::db_context`] or, when its message interpolates,
/// [`DbContext::db_context_with`].
pub trait DbContext<T> {
    /// Classify, prefixing `what` onto the message. Phrase `what` as the
    /// existing messages are — `"failed to load the sandbox row"` — since the
    /// rendered error is `"{what}: {error}"`.
    fn db_context(self, what: &'static str) -> Result<T, SubstrateError>;

    /// [`Self::db_context`] for a message that has to interpolate. The closure
    /// runs only on the error path, so the `format!` costs nothing on success.
    fn db_context_with<F: FnOnce() -> String>(self, what: F) -> Result<T, SubstrateError>;
}

impl<T> DbContext<T> for Result<T, pplx_space_postgres_pool::DbError> {
    fn db_context(self, what: &'static str) -> Result<T, SubstrateError> {
        self.map_err(|error| substrate_db_error(what, &error))
    }

    fn db_context_with<F: FnOnce() -> String>(self, what: F) -> Result<T, SubstrateError> {
        self.map_err(|error| substrate_db_error(&what(), &error))
    }
}

/// Classify a warm-pool store error.
///
/// `PoolError::Sql` is `#[error(transparent)]`, so routing it through
/// [`substrate_db_error`] leaves the rendered message unchanged and only moves
/// the disposition. The other variants are slot-state and parse failures,
/// which are genuine 500s: a slot that is not `warming` does not become
/// `warming` on retry.
///
/// A free function rather than only a [`DbContext`] impl because two call
/// sites cannot use the trait — `kubernetes::pool` maps
/// `PoolError::EncryptableConfigFenced` to a 400 in a `match` whose fallback
/// arm this is, and one site returns the mapped result as a tail expression
/// with no `?` to convert through. [`pool_store_error`]
/// wraps this for them, so the variant split is written once.
pub fn pool_error(what: &str, error: &pplx_space_cluster_pool::PoolError) -> SubstrateError {
    match error {
        pplx_space_cluster_pool::PoolError::Sql(sql) => substrate_db_error(what, sql),
        other => SubstrateError::Failed {
            message: format!("{what}: {other}"),
        },
    }
}

/// [`controller_error::db_contention_error`] for the warm-pool store's errors.
///
/// Used mostly in the Kubernetes adapter's `pool`, and in the API's
/// `sandbox::queries` and the admin sandbox list. A `.map_err(…)?` call site
/// could equally call [`DbContext::db_context`], since
/// `From<SubstrateError> for ControllerError` converts; this function exists
/// for those that cannot (see [`pool_error`] for why).
///
/// The variant split lives once, on [`pool_error`]; this only
/// converts. The two are equivalent because
/// `From<SubstrateError> for ControllerError` maps `Failed { message }` to
/// `internal(message)` and `LockContention` to
/// [`ControllerError::lock_contention`] — the same two outcomes
/// [`controller_error::db_contention_error`] produces.
pub fn pool_store_error(
    message: &str,
    error: &pplx_space_cluster_pool::PoolError,
) -> ControllerError {
    pool_error(message, error).into()
}

impl<T> DbContext<T> for Result<T, pplx_space_cluster_pool::PoolError> {
    fn db_context(self, what: &'static str) -> Result<T, SubstrateError> {
        self.map_err(|error| pool_error(what, &error))
    }

    fn db_context_with<F: FnOnce() -> String>(self, what: F) -> Result<T, SubstrateError> {
        self.map_err(|error| pool_error(&what(), &error))
    }
}

impl SubstrateError {
    pub fn suspend_in_flight(sandbox_id: SandboxId) -> Self {
        Self::SuspendInFlight {
            message: format!(
                "sandbox {sandbox_id} suspend finalization is in flight; retry activation after \
                 the current execution is retired"
            ),
        }
    }

    pub fn restore_in_flight(message: impl Into<String>) -> Self {
        Self::RestoreInFlight {
            message: message.into(),
            lease_remaining: None,
        }
    }

    pub fn restore_source_pending(sandbox_id: SandboxId) -> Self {
        Self::RestoreSourcePending {
            message: format!(
                "sandbox {sandbox_id} restore source is not yet portable; waiting for snapshot \
                 upload or an eligible source node"
            ),
        }
    }

    pub fn restore_in_flight_with_lease(
        message: impl Into<String>,
        lease_remaining: Duration,
    ) -> Self {
        Self::RestoreInFlight {
            message: message.into(),
            lease_remaining: Some(lease_remaining),
        }
    }

    /// Strip the retryable disposition from an error raised *after*
    /// irreversible work landed, turning [`Self::LockContention`] back into
    /// [`Self::Failed`].
    ///
    /// The [`ControllerError`] twin of this carries the full rationale. The
    /// short version: once a pod exists or a warm slot is adopted, telling the
    /// caller to retry makes it do that again under a new id, so the hazard is
    /// a property of the *path* and not of any one statement on it. Applied to
    /// a whole result at the boundary rather than statement by statement —
    /// which is what left five siblings of an exempted statement still
    /// answering retryable.
    pub fn demoted_after_side_effect(self) -> Self {
        match self {
            Self::LockContention { message } => Self::Failed { message },
            other => other,
        }
    }

    /// The readiness phase a [`Self::Timeout`] fired in, when known.
    pub fn wait_ready_timeout_phase(&self) -> Option<WaitReadyTimeoutPhase> {
        match self {
            Self::Timeout { phase, .. } => *phase,
            _ => None,
        }
    }
}

impl From<WaitReadyTimeoutPhase> for ControllerRetryAfterCause {
    fn from(phase: WaitReadyTimeoutPhase) -> Self {
        match phase {
            WaitReadyTimeoutPhase::PodNeverReady => Self::PodNeverReady,
            WaitReadyTimeoutPhase::ProxyUnreachable => Self::ProxyUnreachable,
            WaitReadyTimeoutPhase::GuestNotReady => Self::GuestNotReady,
        }
    }
}

impl From<SubstrateError> for ControllerError {
    fn from(err: SubstrateError) -> Self {
        match err {
            SubstrateError::Unavailable { message }
            | SubstrateError::KubeApiUnavailable { message }
            | SubstrateError::SandboxNoPod { message } => {
                ControllerError::service_unavailable(message)
            }
            // Slots free as sandboxes stop, which nothing here can predict, so
            // this spreads the retries rather than sizing the wait.
            SubstrateError::Unschedulable { message }
            | SubstrateError::GpuCapacityUnavailable { message } => {
                ControllerError::service_unavailable(message)
                    .with_retry_after_header(crate::retry_after::capacity_retry_after())
            }
            SubstrateError::Conflict { message } => {
                ControllerError::new(axum::http::StatusCode::CONFLICT, message)
            }
            SubstrateError::NodeSealed {
                message,
                orphaned: false,
            } => ControllerError::node_draining(message),
            SubstrateError::NodeSealed {
                message,
                orphaned: true,
            } => ControllerError::node_draining_until_undrained(message),
            SubstrateError::FailedPrecondition { message } => {
                ControllerError::new(axum::http::StatusCode::PRECONDITION_FAILED, message)
            }
            SubstrateError::Failed { message } => ControllerError::internal(message),
            SubstrateError::NotFound { message } => ControllerError::not_found(message),
            SubstrateError::InvalidRequest { message } => ControllerError::bad_request(message),
            // A substrate wait that exhausted its ALB-aware budget is not a
            // dead end: the node keeps converging, so surface a retryable
            // 503 + `Retry-After` rather than an opaque 504. The
            // `retry_after` marker is also what the ECW boundary keys off to
            // return the E2B SDK's recoverable `sandbox_timeout` (502) shape.
            SubstrateError::Timeout { message, phase } => {
                let retry_after_cause = phase.map(ControllerRetryAfterCause::from);
                let error = ControllerError::service_unavailable(message)
                    .with_retry_after(GATEWAY_RETRY_AFTER);
                if let Some(cause) = retry_after_cause {
                    error.with_retry_after_cause(cause)
                } else {
                    error
                }
            }
            SubstrateError::RestoreContextUnavailable { message } => {
                // No verified state supports this recovery attempt. Advertising
                // convergence would make clients repeatedly resume the same
                // execution, without any work that can satisfy the request.
                ControllerError::restore_context_unavailable(message)
            }
            SubstrateError::RestoreSourcePending { message }
            | SubstrateError::RestoreUploadSettling { message } => {
                ControllerError::service_unavailable(message)
                    .with_retry_after(GATEWAY_RETRY_AFTER)
                    .with_retry_after_cause(ControllerRetryAfterCause::RestoreInFlight)
            }
            SubstrateError::RestoreInFlight {
                message,
                lease_remaining,
            } => {
                let retry_after = lease_remaining
                    .map(|remaining| {
                        remaining.clamp(RESTORE_RETRY_AFTER_FLOOR, GATEWAY_RETRY_AFTER)
                    })
                    .unwrap_or(GATEWAY_RETRY_AFTER);
                ControllerError::service_unavailable(message)
                    .with_retry_after(retry_after)
                    .with_retry_after_cause(ControllerRetryAfterCause::RestoreInFlight)
            }
            SubstrateError::SuspendInFlight { message } => {
                ControllerError::service_unavailable(message)
                    .with_retry_after(GATEWAY_RETRY_AFTER)
                    .with_retry_after_cause(ControllerRetryAfterCause::RestoreInFlight)
            }
            SubstrateError::RetainedFilesystemOnlyCopy { message } => {
                ControllerError::new(axum::http::StatusCode::CONFLICT, message)
            }
            SubstrateError::NodeDeleteNotAdmitted { message } => {
                ControllerError::service_unavailable(message).with_retry_after(GATEWAY_RETRY_AFTER)
            }
            SubstrateError::ActivationInFlight {
                message,
                lease_remaining,
                ..
            } => ControllerError::service_unavailable(message)
                .with_retry_after(
                    lease_remaining.clamp(RESTORE_RETRY_AFTER_FLOOR, GATEWAY_RETRY_AFTER),
                )
                .with_retry_after_cause(ControllerRetryAfterCause::RestoreInFlight),
            SubstrateError::AdmissionRejected {
                message,
                retry_after,
                live_cap: true,
                ..
            } => ControllerError::live_cap_refused(message, retry_after),
            SubstrateError::AdmissionRejected {
                message,
                retry_after,
                kind,
                live_cap: false,
            } => kind.controller_error(message, retry_after),
            SubstrateError::Cancelled { message } => ControllerError::service_unavailable(message),
            SubstrateError::Unsupported { message } => {
                ControllerError::new(axum::http::StatusCode::NOT_IMPLEMENTED, message)
            }
            SubstrateError::NodeTombstoned { message } => {
                ControllerError::new(axum::http::StatusCode::CONFLICT, message)
            }
            SubstrateError::EvacuationClaimLost { message } => {
                ControllerError::new(axum::http::StatusCode::CONFLICT, message)
            }
            // The message is dropped rather than forwarded: it names the
            // statement and carries the SQLSTATE, a 503 body reaches the
            // client verbatim, and `substrate_db_error` already logged it.
            SubstrateError::LockContention { .. } => ControllerError::lock_contention(),
        }
    }
}

/// Map a node suspend RPC error onto a [`SubstrateError`], preserving the
/// suspend-vs-wake arbitration signal: sbx-mgr returns `Aborted` when the
/// suspend queued behind a concurrent wake and was rejected as superseded.
/// That is a caller-resolvable conflict (re-issue the pause if the sandbox
/// should still be suspended), not an internal failure — surface it as a 409,
/// not a 500, and never retry it inside the substrate.
pub fn suspend_rpc_error(err: tonic::Status) -> SubstrateError {
    if err.code() == tonic::Code::Aborted {
        return SubstrateError::Conflict {
            message: format!("sandbox suspend superseded: {}", err.message()),
        };
    }
    SubstrateError::Failed {
        message: format!("sandbox suspend failed: {err}"),
    }
}

/// How the substrate addresses a node for node-api calls: which field of a
/// [`NodeApiTarget`] must be present. Must match the field the substrate's
/// [`SubstrateAdapter::resolve_node_api_endpoint`] requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeAddressing {
    /// The node row's stored node-api endpoint (`direct_endpoint`).
    DirectEndpoint,
    /// An opaque substrate node identifier (`substrate_node_id`) that the
    /// substrate resolves to an endpoint.
    SubstrateNodeId,
}

/// Static facts about the substrate. A new field states an infrastructure
/// fact, never that a SPACE feature is off here: a missing feature is a gap
/// row in the substrate's module doc, and an existing field that gates one is
/// debt, not precedent (see the substrate contract in
/// `crates/l40_api/api/src/controllers/substrate/AGENTS.md`). Shared code reads
/// these instead of matching on which substrate is active. Each substrate
/// returns one of the constants below; behavior that needs the substrate to
/// act stays a [`SubstrateAdapter`] method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubstrateCapabilities {
    /// Every restore-shaped wake (from `suspended` or `restoring`) claims
    /// `restoring` before its node call and leaves `restoring -> started` to
    /// the caller's completion CAS. The caller can then treat a `suspended`
    /// row at completion as a newer, finalized suspend and fence it, and must
    /// shield that CAS against request cancellation.
    ///
    /// On Kubernetes the owner of a user restore, the wake holding its lease
    /// token, also commits `started` itself before it returns, so a user
    /// request never dials a `restoring` pod and the access path, which runs
    /// no completion CAS, doesn't wait on the node's published state. The
    /// caller's CAS then finds the row `started` and completes as before; it
    /// still covers every wake whose owner commit didn't land.
    ///
    /// `false` does not mean the substrate's rows are never `restoring`.
    /// Direct's worker-local wake leaves its pre-wake lifecycle (`suspended`,
    /// or `restoring` kept by an earlier lease restore) for the completion CAS
    /// to advance; its lease restore claims `restoring` and writes `started`
    /// itself.
    pub caller_completes_claimed_restore: bool,
    /// A start of a `suspended` row claims `restoring` through the wake
    /// before its node call, so the start's own stamp may find that claim,
    /// and a `suspended` it finds is a newer suspend's. Without it, a start
    /// cold-boots a `suspended` row on its node and leaves the row
    /// `suspended` until its stamp (see the `action_stamp` module of
    /// `pplx-space-sandbox-store`).
    pub start_of_suspended_claims_restoring: bool,
    /// How node-api targets are addressed.
    pub node_addressing: NodeAddressing,
    /// Nodes are registered through the admin API's node registry, not
    /// discovered by the substrate: the registry's register and update routes
    /// store each node's `node_api_endpoint` in its registry row, and the node
    /// template pull and delete routes use the endpoints stored there. Without
    /// it, the register, update and delete routes and the node template pull
    /// and delete routes answer 501 after the admin check, before reading a
    /// node.
    pub registers_nodes_via_admin_api: bool,
    /// The control plane resolves a cold Firecracker create's shape before
    /// launch. A fallthrough create takes the vCPU, memory, disk size and disk
    /// I/O limits of an enabled, non-encryptable pool config for its release,
    /// or else of the template's preferred enabled warm-pool policy, when there
    /// is one. Otherwise a create that is not a fork fills the vCPU and memory
    /// it left unset from the template's build shape, when the template
    /// inventory records one, so the sandbox row and the pod's annotations
    /// carry them. Without it, the requested shape goes to the node unchanged;
    /// Direct sends a custom vCPU or memory on its separate start call (see the
    /// `direct` module doc).
    ///
    /// This is a SPACE feature, not an infrastructure fact: on a cold boot,
    /// sandbox-manager takes the vCPU and memory a launch left unset from the
    /// template's metadata on either substrate (2 vCPU and 1024 MiB when the
    /// metadata has none). The field is debt; Direct's lack of the feature is
    /// the "Cold create shape" gap row in the `direct` module doc.
    pub resolves_cold_create_shape: bool,
    /// The substrate has a node scheduling primitive for
    /// `Substrate::set_node_schedulability` to patch, and the cluster
    /// controller has a node-drain reconciler for it (opt-in through
    /// `SPACE_NODE_DRAIN_ENABLED`; the controller picks its loops by
    /// substrate, not from this field). When false, the admin drain, cordon
    /// and force-upload actions refuse before reading the node, except
    /// `:undrain`, which only clears a `drain_phase` an earlier drain left.
    /// A node row's counterpart is
    /// [`SubstrateKind::has_node_drain_reconciler`](pplx_space_node_model::SubstrateKind::has_node_drain_reconciler).
    pub supports_node_drain: bool,
    /// The adapter drives sandboxes through a Kubernetes apiserver, with a
    /// client the process builds from its environment (an in-cluster config
    /// or a kubeconfig). The cluster controller can therefore reach a leader
    /// `Lease` on that apiserver wherever it runs, and may share the cluster
    /// with in-cluster replicas, so it contends for the `Lease` even outside
    /// a pod.
    pub uses_kubernetes_api: bool,
    /// A successful [`SubstrateAdapter::suspend_execution`] has already
    /// committed `lifecycle = 'suspended'`, under the fence of the execution
    /// it suspended. The caller then writes no lifecycle of its own: an
    /// unfenced trailing `suspended` write would land after a wake that
    /// claimed the row in between and put a live, routed sandbox back to
    /// `suspended` with its execution still active.
    ///
    /// Direct's suspend leaves the lifecycle to that caller write.
    pub suspend_commits_lifecycle: bool,
    /// With the environment placement gate `on`, a create of bound work hands
    /// its environment to the worker (`CreateRequest.required_environment`),
    /// which boots that environment's build of the template. A Kubernetes pod
    /// carries the requirement in its environment annotation.
    ///
    /// Direct's create names no environment: its worker boots the build a
    /// create without a preference resolves, the legacy partition's (a gap
    /// row in `direct.rs`).
    pub boots_required_environment: bool,
    /// The substrate can recover a `started` sandbox that has no active node
    /// through its wake path (Kubernetes recreates a pod via its started
    /// recovery claim; Direct's wake requires an assigned worker for a
    /// `started` row and returns `Unavailable` without one).
    pub recovers_unplaced_started_execution: bool,
}

impl SubstrateCapabilities {
    pub const DIRECT: Self = Self {
        caller_completes_claimed_restore: false,
        start_of_suspended_claims_restoring: false,
        node_addressing: NodeAddressing::DirectEndpoint,
        registers_nodes_via_admin_api: true,
        resolves_cold_create_shape: false,
        supports_node_drain: false,
        uses_kubernetes_api: false,
        suspend_commits_lifecycle: false,
        boots_required_environment: false,
        recovers_unplaced_started_execution: false,
    };

    pub const KUBERNETES: Self = Self {
        caller_completes_claimed_restore: true,
        start_of_suspended_claims_restoring: true,
        node_addressing: NodeAddressing::SubstrateNodeId,
        registers_nodes_via_admin_api: false,
        resolves_cold_create_shape: true,
        supports_node_drain: true,
        uses_kubernetes_api: true,
        suspend_commits_lifecycle: true,
        boots_required_environment: true,
        recovers_unplaced_started_execution: true,
    };
}

/// What [`SubstrateAdapter::ensure_routable_execution`] found for a sandbox's
/// active execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionRoutabilityCheck {
    /// The substrate's `started` makes no pod-routability promise, so the row
    /// is routable as written. Nothing was checked or written.
    Unconditional,
    /// A live pod matching the active execution backed it, and its identity
    /// was copied onto the execution row. The execution is now routable.
    Hydrated,
    /// The execution row was already routable.
    AlreadyRoutable,
    /// The execution is not routable. At most, the pod identity was recorded
    /// on an execution row that is not running.
    NotRoutable,
}

impl ExecutionRoutabilityCheck {
    /// Whether a caller may treat the execution as routable.
    pub const fn is_routable(self) -> bool {
        match self {
            Self::Unconditional | Self::Hydrated | Self::AlreadyRoutable => true,
            Self::NotRoutable => false,
        }
    }
}

/// Each substrate and this trait follow the contract in
/// `crates/l40_api/api/src/controllers/substrate/AGENTS.md`.
#[allow(
    async_fn_in_trait,
    reason = "implementors and callers are in this workspace, and none needs a bound on the future"
)]
pub trait SubstrateAdapter: Send + Sync {
    /// Stable label written to control-plane metadata for this substrate.
    ///
    /// This is descriptive metadata. Runtime routing should use the active
    /// execution binding, not this label.
    fn managed_by(&self) -> &'static str;

    /// What this substrate supports. Required, so every substrate (and the
    /// `Substrate` forwarding impl) states its answer.
    fn capabilities(&self) -> SubstrateCapabilities;

    /// Whether this substrate accepts a create pinned to a node pool, so a
    /// caller can refuse the create before enqueueing it. A substrate
    /// without node-pool placement returns [`SubstrateError::Unsupported`],
    /// the refusal [`Self::create_execution`] gives a create that carries a
    /// pin. `Ok` does not mean `node_pool` exists or has room for the
    /// execution.
    fn check_node_pool_placement(&self, node_pool: &NodePoolName) -> Result<(), SubstrateError>;

    /// Whether this substrate enforces runtime-environment memory retirement on
    /// restore. Substrates without restore-time memory retirement return
    /// [`SubstrateError::Unsupported`] so admin retirement refuses with 501.
    fn check_environment_memory_retirement(&self) -> Result<(), SubstrateError>;

    /// Create the active execution object for a newly-created sandbox.
    ///
    /// Implementations may return a binding if the endpoint is known
    /// immediately, but callers must tolerate placement happening
    /// asynchronously.
    async fn create_execution<'a>(
        &'a self,
        request: CreateExecutionRequest<'a>,
    ) -> Result<CreateExecutionOutcome, SubstrateError>;

    /// Finish an owned operation only after its target lifecycle is published.
    async fn complete_activation_lease(
        &self,
        _sandbox_id: SandboxId,
        _completion: Option<ActivationLeaseCompletion>,
    ) {
    }

    /// Delete the active execution object for a sandbox.
    ///
    /// This removes substrate-owned runtime state and any substrate-owned
    /// binding/cache rows. The stable sandbox row is deleted by the controller.
    async fn delete_execution(&self, sandbox_id: SandboxId) -> Result<(), SubstrateError>;

    /// Retire the active execution object for a sandbox while preserving
    /// node-local sandbox state.
    ///
    /// Issues an in-VM stop and releases substrate-owned pod/binding state,
    /// but never sends the sbx-mgr delete that removes the sandbox's
    /// filesystem and local-artifact rows. Kubernetes also enqueues a
    /// stopped-disk backup between the stop and the release when the pod has
    /// a reachable runtime, and keeps the execution tracked for the
    /// failed-cleanup retry when a retryable enqueue fails; a terminal
    /// refusal (no sbx-mgr row, a failed sandbox, a full suspend snapshot)
    /// lets the retire finish without a backup. Direct enqueues none (see the
    /// `direct` module doc): the stopped disk stays on its node.
    /// Failure reconcilers must use this instead of [`Self::delete_execution`]:
    /// a sandbox that reached `failed` mid-suspend may hold its only
    /// up-to-date copy on the node, and retire keeps that copy salvageable
    /// before releasing the execution binding.
    ///
    /// Callers reach this after their own probe and CAS, both of which are
    /// point-in-time. [`RetireExecutionRequest::fence`] pins the teardown to
    /// the pod identity the caller observed, so a pod that recovered or was
    /// replaced in that window yields
    /// [`RetireExecutionOutcome::PodIdentityChanged`] instead of a live
    /// sandbox losing its pod. Callers must treat that outcome as *defer*, not
    /// as an error to retry immediately, and must read its
    /// [`TeardownProgress`] before undoing anything of their own.
    async fn retire_execution(
        &self,
        request: RetireExecutionRequest,
    ) -> Result<RetireExecutionOutcome, SubstrateError>;

    /// Whether a retire carrying this fence would be permitted right now,
    /// without tearing anything down.
    ///
    /// A caller that must commit a state transition before it can retire
    /// otherwise learns the fence was lost only after that transition is
    /// durable. Asking first turns "commit, then discover" into "discover,
    /// then commit". It does not close the window between the two, which is
    /// why [`RetireExecutionOutcome::PodIdentityChanged`] also reports how far
    /// a refused teardown got.
    ///
    /// Not a pure read: the Kubernetes implementation records the UID of a pod
    /// it finds but cannot fence against, so the caller's *next* attempt has
    /// an enforceable fence. That write is guarded on the execution's
    /// generation and attempt and only fills a UID the row is missing, so it
    /// cannot land on a successor and changes nothing a caller has to undo.
    ///
    /// Answers `None` when the fence holds, and the mismatch otherwise. A
    /// substrate with no pod object to fence against always answers `None`.
    async fn retire_fence_mismatch(
        &self,
        _sandbox_id: SandboxId,
        _fence: &RetireFence,
    ) -> Result<Option<PodFenceMismatch>, SubstrateError> {
        Ok(None)
    }

    /// Snapshot how the substrate currently sees these pods.
    ///
    /// This is what lets a caller fence on more than a name and a persisted
    /// UID. A UID alone cannot tell a pod that has *moved* — Pending becoming
    /// Running is the same object — so a caller whose evidence is about
    /// runtime state, not identity, needs a resourceVersion captured at the
    /// moment it formed that evidence. Implementations must answer from cached
    /// state: this is called per candidate over a batch, and an apiserver
    /// round trip each would be its own outage. A pod the substrate cannot see
    /// is simply absent from the result.
    async fn observe_pod_identities(
        &self,
        _pod_names: &[PodName],
    ) -> HashMap<PodName, ObservedPodIdentity> {
        HashMap::new()
    }

    /// Delete a node-observed execution that has no API sandbox row.
    ///
    /// The control plane has no stable sandbox row to route through, so the
    /// caller supplies the observed node target.
    async fn delete_observed_execution(
        &self,
        sandbox_id: SandboxId,
        target: &NodeApiTarget<'_>,
    ) -> Result<(), SubstrateError> {
        delete_observed_execution_via_node_api(self, sandbox_id, target).await
    }

    /// Ensure the active execution object exists and is usable for runtime calls.
    ///
    /// This is the substrate reconciliation point for start: it may create,
    /// start, refresh, or wait for substrate-owned execution state as needed.
    async fn start_execution(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError>;

    /// Upgrade a stopped sandbox's runtime to the cluster default without
    /// starting it: decide the move as a start would, boot the disk under the
    /// default on a short-lived execution and stop it again. The sandbox's
    /// row stays `stopped` throughout. A rollback, or a boot refused before
    /// it began, leaves it on its old environment and answers retryably: the
    /// node deletes a rolled-back upgrade, so a retry under the same
    /// operation boots it again and may succeed. Any other failure may come
    /// after the node reached the default and published it there: say the
    /// backup enqueue or the execution's retire failed. That leaves the
    /// sandbox stopped on the default on its node, with the durable copy not
    /// yet replaced, and keeps the execution and its pod for a retry, which
    /// names the same operation (`FailedPrecondition` when the node
    /// permanently refuses the disk backup or holds no such sandbox, `Failed`
    /// for an execution whose pod name doesn't parse, and retryable otherwise).
    /// Nothing in this decision reads the at-activation setting: the caller
    /// decides when to run it. `timeout` bounds the boot and its outcome
    /// wait; the backup enqueue, pod delete and execution update that follow
    /// a settled boot run after it, each under its own RPC or database
    /// bound, so the call can return later than `timeout` by their duration.
    /// Direct answers `Unsupported` (the gap row in `direct.rs`).
    async fn upgrade_stopped_runtime(
        &self,
        sandbox_id: SandboxId,
        timeout: Duration,
    ) -> Result<runtime_upgrade::StoppedRuntimeUpgrade, SubstrateError>;

    /// Restore a suspended sandbox through the active execution object.
    ///
    /// This is separate from `start_execution` because restore may use
    /// checkpoint or snapshot behavior that is specific to the substrate.
    async fn restore_execution(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        charge: RecoveryCharge,
    ) -> Result<RestoreExecutionOutcome, SubstrateError>;

    /// Verify, and repair where the substrate can, that a `restoring`
    /// sandbox's active execution is routable before a caller converges the
    /// row to `started`.
    ///
    /// On a substrate whose `started` promises a routable execution row that
    /// may need hydrating from a live pod (Kubernetes), this checks the
    /// execution against the substrate and copies a live matching pod's
    /// identity onto a row a dead wake handler never finished. `budget`
    /// bounds the apiserver read; a timeout or transport error is returned as
    /// an error, never as `NotRoutable`. The answer is advisory: a caller's
    /// lifecycle CAS must still re-check routability inside its own write.
    ///
    /// The default is for a substrate whose `started` makes no such promise
    /// (Direct): it answers `Unconditional` without checking anything.
    async fn ensure_routable_execution(
        &self,
        _sandbox_id: SandboxId,
        _budget: Duration,
    ) -> Result<ExecutionRoutabilityCheck, SubstrateError> {
        Ok(ExecutionRoutabilityCheck::Unconditional)
    }

    /// Suspend a sandbox through the active execution object.
    ///
    /// Substrates own any post-suspend execution-object bookkeeping, such as
    /// retaining or replacing the execution object after sandbox-manager has
    /// persisted suspend state. Returns once the suspend has been requested;
    /// the snapshot upload itself runs asynchronously on the node and
    /// registers its storage location with the cluster API separately.
    async fn suspend_execution(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<PublishedLocalArtifact>, SubstrateError>;

    /// Wake to command readiness. An activity source makes this implicit and
    /// requires the worker's effective policy to allow that source; `None` is
    /// explicit operator lifecycle control.
    async fn wake_execution(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        sandbox: &Sandbox,
        timeout: Duration,
        wake_activity: Option<ExecutionActivityKind>,
        charge: RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError>;

    /// Connect to the sandbox runtime API for the active execution object.
    ///
    /// Higher-level lifecycle reconciliation should live on explicit substrate
    /// methods, not in controller-side runtime-client setup.
    /// `admission` charges the cluster limiter when this call has to recreate a
    /// missing pod for a recoverable non-dormant sandbox (the control-wake
    /// path). Callers that must not be shed as activations — stop/kill/pause and
    /// other teardown/read paths — pass `None`.
    async fn runtime_client(
        &self,
        sandbox_id: SandboxId,
        charge: RecoveryCharge,
    ) -> Result<RuntimeClient, ControllerError>;

    /// Connect without creating or waking execution; stale routing evidence may be cleared.
    ///
    /// This is used for best-effort live metadata fan-out, where missing or
    /// dormant execution must not create pods or change lifecycle state.
    async fn reachable_runtime_client(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RuntimeClient>, ControllerError>;

    /// Probe without mutating routing evidence, except Direct's adoption
    /// below, or deleting execution objects. On Direct, the lookup may place
    /// a `started` row that has no active node back on the node still running
    /// it. It changes no lifecycle and reserves no generation.
    /// Cancellable ingress preparation uses this before assigning an activation owner.
    async fn probe_runtime_client(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<RuntimeClient>, ControllerError>;

    /// Connect to the runtime API for a guest-facing access path.
    ///
    /// This may reconcile substrate-owned execution state, including
    /// recreating the execution object, but must still honor auto-wake
    /// policy for dormant sandboxes.
    async fn access_runtime_client(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        sandbox: &Sandbox,
        activity: ExecutionActivityKind,
        timeout: Duration,
        charge: RecoveryCharge,
    ) -> Result<RuntimeClient, ControllerError>;

    /// Connect to the node-api builder surface for substrate-level template work.
    ///
    /// The substrate owns where this client points; callers own the common
    /// template/build/pool RPC behavior.
    async fn builder_client(&self) -> Result<BuilderClient, ControllerError>;

    /// Connect to the builder node that accepted a template build.
    async fn builder_client_for_node(
        &self,
        node_id: NodeId,
    ) -> Result<BuilderClient, ControllerError>;

    fn pool_eligible_for_request(
        &self,
        _boot_mode: CreateBootMode,
        _backend: &str,
        _wait_until_ready: bool,
        _disk_mib: Option<u32>,
        _file_changes_enabled: bool,
        _implicit_wake_enabled: bool,
    ) -> bool {
        false
    }

    /// Whether this substrate can apply a create's process env to a sandbox
    /// adopted from the warm pool. A cold create bakes `req.env` into the
    /// sandbox at boot; a substrate that can't reproduce that on an
    /// already-pooled sandbox must treat env-bearing creates as pool-ineligible
    /// (see [`pool_eligible_with_env`]).
    ///
    /// Defaults to `false` — the safe assumption that a substrate can't set env
    /// on a booted pooled sandbox, so env-bearing creates fall back to the cold
    /// path rather than silently dropping the requested variables. A substrate
    /// that genuinely can apply env at adoption overrides this to `true`.
    fn pool_supports_request_env(&self) -> bool {
        false
    }

    /// Attempt to claim a substrate-owned warm-pool execution.
    ///
    /// This runs outside the API sandbox-row transaction because substrates
    /// may claim resources in their own stores or through node-local RPCs.
    /// The result includes the exact release-and-shape pool selected by the
    /// attempt even when no ready execution is claimable. Callers must either
    /// persist a returned claim with
    /// `persist_pooled_execution_claim` or compensate it with
    /// `rollback_pooled_execution_claim`.
    async fn claim_pooled_execution(
        &self,
        _request: &PooledExecutionClaimRequest<'_>,
    ) -> Result<PooledExecutionClaimAttempt, ControllerError> {
        Ok(PooledExecutionClaimAttempt::missed(None))
    }

    /// Look up the slot a create was admitted against. Substrates without
    /// admission-time pool claims own no slot under the ID, so the default
    /// answers [`AdmittedPoolClaimLookup::Released`] and the create builds
    /// cold.
    async fn lookup_admitted_pooled_execution(
        &self,
        _request: &PooledExecutionClaimRequest<'_>,
        _admitted: AdmittedPoolClaim,
        _sandbox_id: SandboxId,
    ) -> Result<AdmittedPoolClaimLookup, ControllerError> {
        Ok(AdmittedPoolClaimLookup::Released)
    }

    /// Before a cold create under an ID whose admitted slot was not adopted,
    /// record that the slot's pod used this ID's first execution generation,
    /// so the cold execution is allocated the next one and cannot share a
    /// name with a pod that may still be shutting down. Default: nothing to
    /// skip.
    async fn skip_admitted_pool_generation(
        &self,
        _sandbox_id: SandboxId,
    ) -> Result<(), ControllerError> {
        Ok(())
    }

    /// Whether a failed adoption under this ID still owes a pool cleanup that
    /// will tear the sandbox down. A create that finds its row in that state
    /// has not succeeded yet. Default: no such cleanup exists.
    async fn admitted_pool_cleanup_pending(
        &self,
        _sandbox_id: SandboxId,
    ) -> Result<bool, ControllerError> {
        Ok(false)
    }

    /// Claim a ready, plaintext, default-shape warm-pool slot of
    /// `template_release_id` inside `tx`, the transaction that records the
    /// create being admitted. The claim commits or rolls back with that
    /// transaction. `None` is a miss. Default: substrates without a warm pool
    /// always miss.
    async fn claim_admission_pool_slot(
        &self,
        _tx: &mut pplx_space_postgres_pool::Tx<'_>,
        _template_release_id: Uuid,
    ) -> Result<Option<AdmissionPoolClaim>, ControllerError> {
        Ok(None)
    }

    /// Persist substrate metadata for a previously claimed pool execution.
    ///
    /// This is called inside the API transaction that inserts the sandbox row,
    /// so the sandbox record and any substrate binding commit together.
    ///
    /// `tx` is the caller's open transaction: a `Tx`, or a driver
    /// transaction's connection as `&mut *tx`.
    async fn persist_pooled_execution_claim<C>(
        &self,
        _tx: &mut C,
        _request: &PooledExecutionClaimRequest<'_>,
        _claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError>
    where
        for<'a> &'a mut C: Executor<'a>,
    {
        Ok(())
    }

    async fn rollback_pooled_execution_claim(
        &self,
        _claim: &PooledExecutionClaim,
    ) -> Result<(), ControllerError> {
        Ok(())
    }

    /// Label an adopted pool sandbox's runtime with its adopter's client id,
    /// before the adoption commits. A pool runtime is built before it has an
    /// adopter, and adoption is its activation. No runtime waiting in the pool
    /// carries a label. On failure the adoption must not proceed: a
    /// transient failure gives up the slot or keeps the claim as
    /// `on_transient` says, and any other failure invalidates it. A slot goes
    /// back to the pool only when its patch never ran, and
    /// `rollback_pooled_execution_claim` removes the label from a slot it
    /// takes out of the inventory.
    async fn label_adopted_execution(
        &self,
        claim: &PooledExecutionClaim,
        client_id: Option<&pplx_space_accounts::ClientId>,
        on_transient: AdoptionLabelTransient,
    ) -> Result<AdoptionLabelOutcome, ControllerError>;

    async fn cleanup_failed_pooled_prepare(
        &self,
        claim: &PooledExecutionClaim,
    ) -> Result<PooledPrepareFailureCleanup, ControllerError> {
        self.rollback_pooled_execution_claim(claim).await?;
        Ok(PooledPrepareFailureCleanup::FinalizeSandboxDbDelete)
    }

    async fn prepare_pooled_execution(
        &self,
        metric_identity: SandboxApiMetricIdentity,
        request: &PooledExecutionClaimRequest<'_>,
        claim: &PooledExecutionClaim,
        policy: &AutoLifecyclePolicy,
        wait_until_ready: bool,
        timeout: Duration,
    ) -> Result<Option<AppliedSandboxResources>, ControllerError>;

    async fn list_pool_configs(&self) -> Result<Vec<ClusterPoolConfigResponse>, ControllerError> {
        Err(SubstrateError::Unsupported {
            message: "cluster pools are not supported by this substrate".to_string(),
        }
        .into())
    }

    async fn upsert_pool_config(
        &self,
        _request: ClusterPoolConfigRequest,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        Err(SubstrateError::Unsupported {
            message: "cluster pools are not supported by this substrate".to_string(),
        }
        .into())
    }

    async fn disable_pool_config(
        &self,
        _id: Uuid,
        _scope: PoolConfigDisableScope,
    ) -> Result<ClusterPoolConfigResponse, ControllerError> {
        Err(SubstrateError::Unsupported {
            message: "cluster pools are not supported by this substrate".to_string(),
        }
        .into())
    }

    /// Resolve the node-api gRPC endpoint (`host:port`) for a node row.
    ///
    /// The direct substrate returns the endpoint stored in the database;
    /// substrates that resolve addresses dynamically synthesize one from
    /// their own address store, off the hot path of the control plane.
    async fn resolve_node_api_endpoint(
        &self,
        target: &NodeApiTarget<'_>,
    ) -> Result<String, SubstrateError>;

    /// Select a ready worker for node-local control-plane work using the
    /// substrate's placement and readiness policy.
    async fn select_ready_worker_node_api_target(
        &self,
    ) -> Result<OwnedNodeApiTarget, SubstrateError> {
        Err(SubstrateError::Unsupported {
            message: "ready worker selection is not supported by this substrate".to_string(),
        })
    }

    /// Substrate-synthesized inventory. The direct substrate returns `None`
    /// (the database is the source of truth); substrates that own their own
    /// node view return `Some(entries)`.
    async fn list_inventory_nodes(
        &self,
        role_filter: Option<&str>,
    ) -> Result<Option<Vec<NodeInventoryEntry>>, SubstrateError>;

    /// Observe or fence a persisted runtime upgrade dispatch on its pinned
    /// worker after the execution's pod disappeared from the substrate.
    async fn observe_or_fence_runtime_upgrade(
        &self,
        request: runtime_upgrade_dispatch::ObserveRuntimeUpgradeRequest,
    ) -> Result<runtime_upgrade_dispatch::WorkerRuntimeUpgradeObservation, SubstrateError>;
}

pub async fn delete_observed_execution_via_node_api<A>(
    substrate: &A,
    sandbox_id: SandboxId,
    target: &NodeApiTarget<'_>,
) -> Result<(), SubstrateError>
where
    A: SubstrateAdapter + ?Sized,
{
    let endpoint_addr = substrate.resolve_node_api_endpoint(target).await?;
    let mut node_api = retrying_worker_node_api(&endpoint_addr, NODE_RPC_TIMEOUT)?;
    let mut client = RetryingWorkerApiClient::new(&mut node_api);

    match client
        .delete_sandbox(
            pplx_space_sbx_mgr_client::proto::DeleteRequest {
                sandbox_id: sandbox_id.to_string(),
                template_filter: None,
                blocking: true,
                discard_retained_filesystem_reason: None,
            },
            NODE_RPC_TIMEOUT,
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(err) if err.code() == tonic::Code::NotFound => Ok(()),
        Err(err) => Err(SubstrateError::Failed {
            message: format!("node-api delete observed sandbox error: {err}"),
        }),
    }
}

/// Desired scheduling state of a node, applied via `set_node_schedulability`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum NodeSchedulability {
    /// New placements are allowed.
    Schedulable,
    /// New placements are blocked.
    Unschedulable,
}

/// Inputs required to identify a node when toggling its scheduling primitive.
///
/// This substrate-agnostic module deliberately stays generic about what
/// `substrate_node_id` means: it is an opaque string that the concrete
/// substrate decodes.
pub struct NodeSchedulabilityRequest<'a> {
    pub substrate_node_id: &'a str,
}

pub async fn enqueue_artifact_backup_with_client(
    client: &mut RuntimeClient,
    endpoint_addr: &str,
    sandbox_id: SandboxId,
    expected_kind: ArtifactKind,
    source: BackupSource,
) -> Result<EnqueuedArtifactBackup, SubstrateError> {
    enqueue_artifact_backup_status_with_client(client, sandbox_id, expected_kind, source)
        .await
        .map_err(|status| match status {
            EnqueueArtifactBackupFailure::Refused(status) => {
                artifact_backup_refusal(&status, sandbox_id, endpoint_addr)
            }
            EnqueueArtifactBackupFailure::Response(error) => error,
        })
}

/// Why [`enqueue_artifact_backup_status_with_client`] enqueued nothing.
#[derive(Debug)]
pub enum EnqueueArtifactBackupFailure {
    /// Sandbox-manager, or the transport to it, refused the call with this
    /// status, as it came.
    Refused(tonic::Status),
    /// Sandbox-manager answered with a response that doesn't describe the
    /// backup asked for.
    Response(SubstrateError),
}

/// [`enqueue_artifact_backup_with_client`], with a refusal's status as
/// sandbox-manager answered it, for a caller that tells a refusal no retry
/// changes from one that may clear.
pub async fn enqueue_artifact_backup_status_with_client(
    client: &mut RuntimeClient,
    sandbox_id: SandboxId,
    expected_kind: ArtifactKind,
    source: BackupSource,
) -> Result<EnqueuedArtifactBackup, EnqueueArtifactBackupFailure> {
    let source = backup_source_to_proto(source);
    let response = client
        .enqueue_sandbox_artifact_backup(
            pplx_space_sbx_mgr_client::proto::EnqueueArtifactBackupRequest {
                sandbox_id: sandbox_id.to_string(),
                expected_artifact_kind: match expected_kind {
                    ArtifactKind::Disk => {
                        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk as i32
                    }
                    ArtifactKind::Full => {
                        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32
                    }
                },
                source: Some(source),
            },
        )
        .await
        .map_err(EnqueueArtifactBackupFailure::Refused)?
        .into_inner();
    parse_enqueued_artifact_backup(response, expected_kind)
        .map_err(EnqueueArtifactBackupFailure::Response)
}

/// The [`SubstrateError`] a refused `EnqueueArtifactBackup` answers with, on
/// both enqueue paths: [`enqueue_artifact_backup_with_client`] and
/// [`enqueue_artifact_backup_with_node_api`].
pub fn artifact_backup_refusal(
    err: &tonic::Status,
    sandbox_id: SandboxId,
    endpoint_addr: &str,
) -> SubstrateError {
    match err.code() {
        tonic::Code::NotFound => SubstrateError::NotFound {
            message: format!("sandbox {sandbox_id} not present on node-api at {endpoint_addr}"),
        },
        // `Aborted` is a sandbox not yet stopped or suspended, which may
        // still get there; callers treat it like `FailedPrecondition`. A
        // caller that tells the two apart reads the status itself
        // ([`enqueue_artifact_backup_status_with_client`]).
        tonic::Code::FailedPrecondition | tonic::Code::Aborted => SubstrateError::Conflict {
            message: format!("node-api refused artifact backup: {}", err.message()),
        },
        // The node or its connection can't take the backup now, for one
        // while another host mutation holds the sandbox's disk; a caller may
        // retry.
        tonic::Code::Unavailable => SubstrateError::Unavailable {
            message: format!("node-api artifact backup unavailable: {err}"),
        },
        _ => SubstrateError::Failed {
            message: format!("node-api artifact backup error: {err}"),
        },
    }
}

fn parse_enqueued_artifact_backup(
    response: pplx_space_sbx_mgr_client::proto::EnqueueArtifactBackupResponse,
    expected_kind: ArtifactKind,
) -> Result<EnqueuedArtifactBackup, SubstrateError> {
    let artifact_id = response
        .local_artifact_id
        .parse()
        .map_err(|err| SubstrateError::Failed {
            message: format!("node-api returned invalid local_artifact_id: {err}"),
        })?;
    let artifact_kind =
        match pplx_space_sbx_mgr_client::proto::ArtifactKind::try_from(response.artifact_kind) {
            Ok(pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk) => ArtifactKind::Disk,
            Ok(pplx_space_sbx_mgr_client::proto::ArtifactKind::Full) => ArtifactKind::Full,
            _ => {
                return Err(SubstrateError::Failed {
                    message: "node-api returned invalid artifact_kind".to_string(),
                });
            }
        };
    if artifact_kind != expected_kind {
        return Err(SubstrateError::Failed {
            message: format!(
                "node-api enqueued {artifact_kind} artifact, expected {expected_kind}"
            ),
        });
    }
    let attempt_id = response
        .backup_attempt_id
        .parse()
        .map_err(|err| SubstrateError::Failed {
            message: format!("node-api returned invalid backup_attempt_id: {err}"),
        })?;
    Ok(EnqueuedArtifactBackup {
        artifact: PublishedLocalArtifact {
            id: artifact_id,
            kind: artifact_kind,
        },
        attempt_id,
    })
}

pub async fn enqueue_artifact_backup_via_retrying_node_api(
    endpoint_addr: &str,
    sandbox_id: SandboxId,
    expected_kind: ArtifactKind,
    source: BackupSource,
) -> Result<EnqueuedArtifactBackup, SubstrateError> {
    let mut node_api = retrying_worker_node_api(endpoint_addr, Duration::from_secs(30))?;
    enqueue_artifact_backup_with_node_api(
        &mut node_api,
        endpoint_addr,
        sandbox_id,
        expected_kind,
        source,
    )
    .await
}

/// **Known cost, deliberately left.** Both callers resolve a `NodeApiTarget`
/// from a three-table join before calling in, and the cached client is returned
/// before that target is read — so on every call after the first for a node, the
/// join was paid for nothing. Making the target lazy would fix it, and would
/// also route the lookup's failure through one channel instead of the two the
/// callers classify it into today (`Publish` vs `Lookup`, which is the `phase`
/// tag on `node_drain.failures`). Left because the cost is three primary-key
/// lookups on small tables, incurred only while a drain is in flight, and the
/// fix touches every caller including the pre-existing suspend path. Revisit if
/// the lookup ever grows anything that is not a PK read.
pub async fn enqueue_artifact_backup_with_node_api(
    client: &mut NodeApiClient,
    endpoint_addr: &str,
    sandbox_id: SandboxId,
    expected_kind: ArtifactKind,
    source: BackupSource,
) -> Result<EnqueuedArtifactBackup, SubstrateError> {
    let source = backup_source_to_proto(source);
    let mut client = RetryingWorkerApiClient::new(client);
    let response = client
        .enqueue_sandbox_artifact_backup(
            pplx_space_sbx_mgr_client::proto::EnqueueArtifactBackupRequest {
                sandbox_id: sandbox_id.to_string(),
                expected_artifact_kind: match expected_kind {
                    ArtifactKind::Disk => {
                        pplx_space_sbx_mgr_client::proto::ArtifactKind::Disk as i32
                    }
                    ArtifactKind::Full => {
                        pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32
                    }
                },
                source: Some(source),
            },
            Duration::from_secs(30),
        )
        .await
        .map_err(|err| artifact_backup_refusal(&err, sandbox_id, endpoint_addr))?
        .into_inner();
    parse_enqueued_artifact_backup(response, expected_kind)
}

/// What the node itself reports for one sandbox: its status, and the artifact
/// its own row currently pins.
///
/// The pin is the part that matters. sbx-mgr decides whether to mint a fresh
/// disk artifact or reuse an existing one from *this* value, and nothing keeps
/// it in step with Postgres' column of the same name for a `stopped` sandbox —
/// the projection that would carry it up is gated to the suspend population.
/// So a caller that needs to know "will the next enqueue mint, or reuse?" has to
/// ask the node.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NodeReportedArtifact {
    /// The node has a row for this sandbox at all. `false` means its local
    /// state is already gone, so there is nothing to publish or tear down.
    pub present: bool,
    /// The node's own `current_local_artifact_id`, if it holds one and it could
    /// be read. `None` with [`Self::pin_unreadable`] set is *not* "pinless".
    pub pinned_artifact: Option<LocalArtifactId>,
    /// The node reported a pin, and it could not be parsed.
    ///
    /// Separate from [`Self::pinned_artifact`] so an unreadable value never
    /// travels as a nil UUID: that would reach a refusal's outcome and log line
    /// looking like a real artifact id, which is the objection
    /// `tear_down_stopped_local_copy` already raises for its own impossible
    /// case. A caller must treat this exactly as it treats a readable pin —
    /// refuse — because the whole point is that the bytes cannot be attributed.
    pub pin_unreadable: bool,
    /// The node reports the sandbox's lifecycle as `stopped`.
    ///
    /// **Not sufficient on its own** — see [`Self::vm_alive`]. The node's status
    /// classifier only overrides a persisted state when it can report `paused`
    /// (`pid_alive && vm_state == Paused`); every other combination returns the
    /// SQLite state as-is. So a row that says `stopped` while its Firecracker
    /// process is running reports `STOPPED` here.
    pub reports_stopped: bool,
    /// The Firecracker process is alive.
    ///
    /// This outranks [`Self::reports_stopped`], and the existing observation
    /// path treats it the same way — `sandbox_states_with_client` classifies
    /// `VmAlive` before it looks at the status or the artifact at all. A caller
    /// that acts on "the node says stopped" without checking this can capture
    /// and then destroy a rootfs that a running guest is still writing to.
    ///
    /// **Two node-side signals feed it, and either one is enough.** The node
    /// reports `runtime_alive` from the watchdog's cached health record,
    /// falling back to a live `is_sandbox_running(id)` probe only when the
    /// watchdog has no record, and it sets `namespace` only when that same
    /// live probe succeeds (`live_sandbox_namespace` in
    /// `sbx/mgr/server/src/service/grpc_state_snapshot.rs`). A stale-`false`
    /// health record would otherwise read as `reports_stopped = true, vm_alive
    /// = false` while the process runs, so this is the OR of the two. `pid`
    /// would not do: the node reports it only when the row also holds one,
    /// and a row that went through a stop path that clears it holds none.
    pub vm_alive: bool,
    /// The node flagged its answer as degraded. Three paths set it
    /// (`grpc_state_snapshot.rs`): the node couldn't read its row, or couldn't
    /// build an answer from it, and published a stub carrying the raw
    /// lifecycle with the pin and liveness at their defaults; or the row was
    /// fine but its route provenance wasn't. In the stub an absent pin, a dead
    /// VM and `reports_stopped` aren't answers, and read literally they're the
    /// one shape a fresh evacuation may open on: present, stopped, pinless, not
    /// alive. A caller must treat any of the three as the node disagreeing and
    /// defer. That's fail-closed, and for the
    /// provenance case it holds the node for as long as the provenance stays
    /// unreadable.
    pub state_degraded: bool,
    /// When the node's row last stamped its state. The writers in
    /// `local_artifacts.rs`, `cleanup_episodes.rs` and `state_write.rs` that
    /// move a row into `stopped` stamp it only on a state change, and
    /// `transfer.rs` reaches `stopped` only from `creating`, so for a row one
    /// of them stopped it is the current stopped episode's start rather than a
    /// last-touch. Startup recovery restamps without a state change, but never
    /// a `stopped` row.
    ///
    /// For a stopped sandbox this is the instant its rootfs froze: a start
    /// that boots the guest and fails moves the row out of `stopped` and back,
    /// restamping it. That makes it half of [`Self::pin_capture_order`];
    /// [`Self::pin_captured_at`] is the other.
    pub stopped_since: Option<prost_types::Timestamp>,
    /// When the node recorded [`Self::pinned_artifact`], from the node's
    /// `local_artifacts.created_at`: stamped when the catalog row is inserted
    /// and never rewritten. Same clock as [`Self::stopped_since`]. A `stopped`
    /// sandbox's pin is recorded just after its snapshot is taken, either as
    /// the row enters `stopped` or later on the already-stopped row (the
    /// ordinary stop-time mint), or, for a disk a stopped evacuation restored
    /// onto this node, as the rootfs is materialized from it, so the rootfs is
    /// that artifact. Compare it only
    /// when [`Self::reports_stopped`]; other recordings (a suspend artifact
    /// adopted at backup time, a restored suspend checkpoint) can lag the
    /// capture.
    ///
    /// `None` whenever there's no readable pin, and also when the node doesn't
    /// report it: older nodes don't, and a node omits it for a pin whose
    /// catalog row is missing, unreadable, or recorded by an older node. Read
    /// `None` as unknown, never as old or new.
    pub pin_captured_at: Option<prost_types::Timestamp>,
}

impl NodeReportedArtifact {
    /// How the pinned artifact's capture time compares with the instant the
    /// row entered its current state, or `None` when either is unknown.
    ///
    /// Both are the node's own clock, which is what makes the comparison
    /// meaningful at all; a cluster timestamp against either would let clock
    /// skew accept a stale artifact. They're whole epoch seconds, and the
    /// clock is the wall clock rather than a monotonic one, so the orderings
    /// mean:
    ///
    /// * `Greater`: captured in a later second than the row stopped, so the
    ///   artifact describes the rootfs as it stands.
    /// * `Equal`: same second, which is the ordinary case: the execution
    ///   retire stops the sandbox and enqueues its disk backup straight after,
    ///   so the stop-time mint usually lands in the stop's own second. On its
    ///   own the second can't separate that from a mint followed by a start
    ///   that boots, writes and fails within it. The node closes that case
    ///   instead: it drops a `stopped` row's pin when a start that launched
    ///   fails and before a process-snapshot rollback rewrites the disk, and
    ///   it refuses to pin a disk backup whose row has started since the
    ///   backup took its snapshot, so a pin that survives on a `stopped` row
    ///   was taken after the last write. A node reports a capture time only for
    ///   an artifact it recorded under all three, which shipped before the
    ///   capture time did; an artifact recorded by an older node has none.
    /// * `Less`: captured before the row's current stopped episode began, so
    ///   the rootfs may have changed since. Reusing it is the data-loss case.
    ///   Not every `Less` pin is stale: a start refused before it launched
    ///   rolls the row back to `stopped`, restamping it, and keeps the pin of
    ///   a rootfs nothing touched. Such a sandbox isn't evacuated, which fails
    ///   closed.
    ///
    /// A backward step of the node's clock between a mint and a later restamp
    /// can make a stale artifact read as current. That residual isn't
    /// closable from a wall-clock second, and is accepted.
    ///
    /// A time before the Unix epoch, or with nanos outside `0..1_000_000_000`,
    /// is unknown too. The node never writes one, so it can only come from a
    /// corrupt row, and read literally a negative stop time is older than every
    /// capture, which would make any pin look current.
    pub fn pin_capture_order(&self) -> Option<std::cmp::Ordering> {
        let valid = |time: &prost_types::Timestamp| {
            time.seconds >= 0 && (0..1_000_000_000).contains(&time.nanos)
        };
        let captured = self.pin_captured_at.as_ref().filter(|time| valid(time))?;
        let stopped = self.stopped_since.as_ref().filter(|time| valid(time))?;
        Some((captured.seconds, captured.nanos).cmp(&(stopped.seconds, stopped.nanos)))
    }

    /// The node shows its pin was captured during the current stopped
    /// episode: `Greater` or `Equal` (see [`Self::pin_capture_order`]). The
    /// only orders on which a fresh stopped evacuation may reuse a pin. An
    /// unknown order proves nothing, so it's refused.
    pub fn pin_shown_current(&self) -> bool {
        matches!(
            self.pin_capture_order(),
            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
        )
    }
}

/// Which of three things the node's `current_local_artifact_id` says, given that
/// the wire type is an `optional string` and two of the three are unreadable.
///
/// **The empty string belongs with the malformed value, not with the absent
/// one.** `None` means the node reported no pin — a real answer, and the only
/// one a fresh evacuation may proceed on. Anything present but unreadable, `""`
/// included, is a pin we cannot identify, and reporting *that* as pinless would
/// let a teardown run on evidence nobody could read.
///
/// Unreadable is signalled by the returned flag rather than by a nil UUID. A nil
/// id would travel into the refusal's outcome and its log line in a form
/// indistinguishable from a real artifact — the exact objection
/// `tear_down_stopped_local_copy` raises for its own impossible case, and it
/// would be inconsistent to accept the shape here after rejecting it there.
///
/// Extracted from the RPC so the table above is testable without a node.
pub fn parse_reported_pin(
    raw: Option<&str>,
    sandbox_id: SandboxId,
) -> (Option<LocalArtifactId>, bool) {
    // Matching the `Option` rather than flattening it, because that is the whole
    // distinction: `unwrap_or_default()` turns an absent field and an empty
    // string into the same `""`, which forces empty to be read as pinless to
    // keep absent working — reintroducing exactly the asymmetry this function
    // exists to remove.
    let Some(raw) = raw else {
        return (None, false);
    };
    match raw.parse::<LocalArtifactId>() {
        Ok(id) => (Some(id), false),
        Err(_) => {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                raw,
                "node reported an unreadable current local artifact id; treating the \
                 sandbox as pinned so nothing is destroyed on evidence we cannot read"
            );
            (None, true)
        }
    }
}

/// Read one sandbox's node-local state through the same connection the publish
/// uses. `SandboxState` returns `SandboxInfo`, which carries the node's artifact
/// identity; a sandbox the node does not know about comes back in `missing_ids`.
pub async fn sandbox_state_with_node_api(
    client: &mut NodeApiClient,
    endpoint_addr: &str,
    sandbox_id: SandboxId,
) -> Result<NodeReportedArtifact, SubstrateError> {
    let mut client = RetryingWorkerApiClient::new(client);
    let response = client
        .sandbox_state(
            pplx_space_sbx_mgr_client::proto::StateRequest {
                sandbox_ids: vec![sandbox_id.to_string()],
            },
            Duration::from_secs(30),
        )
        .await
        .map_err(|err| match err.code() {
            tonic::Code::NotFound => SubstrateError::NotFound {
                message: format!("sandbox {sandbox_id} not present on node-api at {endpoint_addr}"),
            },
            _ => SubstrateError::Failed {
                message: format!("node-api sandbox state error: {err}"),
            },
        })?
        .into_inner();
    let Some(info) = response
        .sandboxes
        .into_iter()
        .find(|info| info.sandbox_id == sandbox_id.to_string())
    else {
        // Either explicitly in `missing_ids` or simply absent. Both mean the
        // node has no row, which is a refusal rather than a pinless yes: a
        // sandbox the node does not know about has no rootfs there to publish.
        return Ok(NodeReportedArtifact::default());
    };
    Ok(node_reported_artifact_from_info(info, sandbox_id))
}

/// What the node's `SandboxInfo` says about the evacuation guard's inputs.
/// Extracted from the RPC so the mapping is testable without a node.
pub fn node_reported_artifact_from_info(
    info: pplx_space_sbx_mgr_client::proto::SandboxInfo,
    sandbox_id: SandboxId,
) -> NodeReportedArtifact {
    let (pinned_artifact, pin_unreadable) =
        parse_reported_pin(info.current_local_artifact_id.as_deref(), sandbox_id);
    // Only beside a readable pin: a time with no artifact to attach it to is
    // evidence about nothing.
    let pin_captured_at = info
        .current_local_artifact_created_at
        .filter(|_| pinned_artifact.is_some());
    NodeReportedArtifact {
        present: true,
        pinned_artifact,
        pin_unreadable,
        // An undecodable lifecycle reads as not stopped, which the caller
        // treats as the node disagreeing: a deferral, never a teardown.
        reports_stopped: info.observed_status().is_ok_and(|status| {
            status.is_unowned(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Stopped)
        }),
        // `namespace`, not `pid`: the node sets `namespace` from its live
        // process probe alone, while `pid` also needs the row's persisted pid,
        // which every write into `stopped` clears.
        vm_alive: info.runtime_alive || info.namespace.is_some(),
        state_degraded: info.state_degraded,
        stopped_since: info.state_changed_at,
        pin_captured_at,
    }
}

fn backup_source_to_proto(
    source: BackupSource,
) -> pplx_space_sbx_mgr_client::proto::enqueue_artifact_backup_request::Source {
    match source {
        BackupSource::CurrentInstance => {
            pplx_space_sbx_mgr_client::proto::enqueue_artifact_backup_request::Source::CurrentInstance(
                pplx_space_sbx_mgr_client::proto::CurrentInstanceSource {},
            )
        }
        BackupSource::Snapshot(snapshot_name) => {
            pplx_space_sbx_mgr_client::proto::enqueue_artifact_backup_request::Source::SnapshotName(
                snapshot_name.to_string(),
            )
        }
        BackupSource::LocalArtifact(local_artifact_id) => {
            pplx_space_sbx_mgr_client::proto::enqueue_artifact_backup_request::Source::LocalArtifactId(
                local_artifact_id.to_string(),
            )
        }
    }
}

/// The sandbox's response row; `None` when there is no row.
pub async fn fetch_sandbox(
    executor: impl pplx_space_postgres_pool::Executor<'_>,
    id: SandboxId,
) -> Result<Option<Sandbox>, pplx_space_postgres_pool::DbError> {
    pplx_space_sandbox_store::direct::sandbox_listing::by_id(executor, id).await
}

#[cfg(test)]
mod actor_ref_tests {
    use pplx_space_accounts::{Email, OrgId, SandboxOwnerKind, UserId};

    use super::ActorRef;

    /// The control plane names a user's sandbox through `ActorRef::new`. Its
    /// owner label must read as a platform user, or that sandbox could never
    /// hold a volume. This does not cover a warm pool member before a user
    /// adopts it, or a caller of the node API from outside this repository.
    #[test]
    fn an_actor_sandbox_owner_reads_as_a_platform_user() {
        let user_id = UserId::new();
        let email = Email::parse("user@example.com").unwrap();
        let actor = ActorRef::new(user_id, OrgId::new(), email);
        assert_eq!(
            actor.sandbox_owner.kind(),
            SandboxOwnerKind::PlatformUser(user_id)
        );
    }
}
