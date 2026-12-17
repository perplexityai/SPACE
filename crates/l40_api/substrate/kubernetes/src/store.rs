//! Postgres access for the Kubernetes substrate.
//!
//! Every database error here is classified through `DbContext::db_context`
//! (`pplx_space_substrate::substrate_db_error`): a contention SQLSTATE becomes a
//! `SubstrateError::LockContention` — a 503 the public and ECW translators
//! keep attributed to this database — and everything else stays a
//! `SubstrateError::Failed` 500. `db_context` is the only mapper any
//! statement here should need; a bare `SubstrateError::Failed` on a database
//! result is a call site that will report a lost lock race as permanent.
//!
//! Two deliberate departures remain: `persist_fenced_pod_node_placement`
//! demotes a contention error to `Failed` where a retry would duplicate the
//! execution (`SubstrateError::demoted_after_side_effect`), and best-effort
//! statements, such as releasing a finished activation, log their error
//! instead of returning it.

use std::{collections::HashMap, time::Duration};
use tokio::time::{Instant as TInst, sleep, sleep_until, timeout_at};

use super::PodIp;
use crate::metrics::sandbox::api::RouteIdentityDecisionReason;
use pplx_space_accounts::{NodeId, SandboxOwner, UserId};
use pplx_space_artifact_model::{ExactStorageUri, StorageUri};
use pplx_space_cluster_pool::WarmPoolStore;
use pplx_space_events::{
    SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_k8s_node_id::Ec2InstanceId;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_node_model::NodeRole;
use pplx_space_postgres_pool::{Db, Executor, Tx};
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxId, SandboxLifecycle,
    SandboxTransitionTargetState,
};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotState};
#[cfg(test)]
use pplx_space_sql_locator::sql;
use pplx_space_substrate::ExecutionIdentity;
use uuid::Uuid;

use pplx_space_sandbox_store::direct::sandbox_listing::Sandbox;
use pplx_space_substrate::fetch_sandbox as fetch_api_sandbox;

use pplx_space_substrate::{
    DbContext, PublishedLocalArtifact, SubstrateError, reject_deleting_current_local_artifact,
    restore_claim_error,
};

mod activation_fence;
mod environment_placement;
mod execution_rows;
mod node_inventory;
mod pod_placement;
pub(super) use pod_placement::{
    ExpectedExecutionPod, ExpectedPodFence, FencedPodMetadataOutcome,
    sandbox_allows_fenced_node_placement,
};
mod pod_tracking;
pub(crate) use pod_tracking::StalePodCreateErrorCleanup;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CreatedPodCleanupOwnership {
    Owned(tokio::time::Instant),
    ExecutionChanged,
    LeaseLost,
    Unmatched,
}

async fn lower_rem_lt(
    tx: &mut pplx_space_postgres_pool::Tx<'_>,
    dl: Option<std::time::Instant>,
) -> Result<(), SubstrateError> {
    let Some(d) = dl.map(|t| t.saturating_duration_since(std::time::Instant::now())) else {
        return Ok(());
    };
    if d.as_millis() == 0 {
        return Err(SubstrateError::Timeout {
            message: "lt".into(),
            phase: None,
        });
    }
    tx.lower_local_lock_timeout(d)
        .await
        .db_context("lt")
        .map(|_| ())
}
pub(super) use pod_tracking::{REVOKED_POD_TTL, is_non_terminal_lc};
mod pool_template_lock;
mod restore_lease;
mod restore_source;
mod runtime_attribution;
pub(super) use runtime_attribution::attribution_update;
mod restore_dispatch_fence;
pub(crate) use restore_dispatch_fence::RestoreDispatch;
mod runtime_upgrade;
mod started_recovery;
mod stopped_evacuation;
mod suspend;

pub(super) use activation_fence::{
    RecordedRuntimeUpgrade, StoppedRuntimeUpgradeClaim, StoppedUpgradeRecord,
};
pub(super) use restore_lease::{
    is_memory_drop_in_progress, memory_drop_in_progress, memory_dropped_restore_pending,
};
pub(super) use restore_source::RestoreSnapshotChoice;
pub use stopped_evacuation::{LeftoverStoppedUpgrade, StoppedEvacuationOpening};

type RevTs = time::OffsetDateTime;
type RevMap = HashMap<(SandboxId, i64, String), (RevTs, RevTs, std::time::Instant)>;

#[derive(Clone)]
pub(super) struct K8sStore {
    pool: Db,
    namespace: String,
    /// Off, pod tracking never writes the sandbox's record.
    attribution: pplx_space_substrate::ActivationClientAttribution,
    /// Off, user restores write no dispatch fence and claims take none over.
    restore_dispatch_fence: super::RestoreDispatchFence,
    pub(super) revoked_pods: std::sync::Arc<std::sync::Mutex<RevMap>>,
    revoke_db_sem: std::sync::Arc<tokio::sync::Semaphore>,
    cancel_delete_sem: std::sync::Arc<tokio::sync::Semaphore>,
    pub(super) cleanup_worker_sem: std::sync::Arc<tokio::sync::Semaphore>,
    #[cfg(test)]
    pub(super) revoked_cleanup_notify: std::sync::Arc<tokio::sync::Notify>,
    #[cfg(test)]
    pub(super) revoked_cleanup_max_delay: Option<std::time::Duration>,
}

/// Where a sandbox's pod landed. Groups the identity columns
/// [`K8sStore::persist_fenced_pod_node_placement`] writes so adding
/// the retry disposition keeps its signature under clippy's
/// `too_many_arguments` ceiling, as `PodProxyWaitTarget` does for the
/// proxy-reachability wait.
pub(super) struct PodNodePlacement<'a> {
    pub sandbox_id: SandboxId,
    pub node_name: &'a str,
    pub node_uid: &'a str,
    pub node_id: NodeId,
    pub role: NodeRole,
    pub address: Option<&'a str>,
    /// The EC2 instance the Node's `providerID` names. `None` keeps the
    /// recorded instance while the Node's UID is unchanged; on a UID change
    /// it clears it, since a new Node may be another machine.
    pub instance_id: Option<&'a Ec2InstanceId>,
}

/// What a caller's retry of the *whole operation* would do, for statements that
/// run after its pod already exists.
///
/// Only the calling operation knows this, which is why it is a parameter rather
/// than a property of the statement: the same `UPDATE` is safe to report
/// retryable on a wake and unsafe on a create.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PlacementRetryDisposition {
    /// The operation mints a fresh `SandboxId` on retry and carries no
    /// idempotency key (`create`), so a retryable answer once the pod is live
    /// buys a second sandbox under an id the caller never learns.
    RetryDuplicatesExecution,
    /// The operation names an existing sandbox (`start`, `wake`, `access`), so
    /// a retry re-drives that same row and converges. Contention here stays a
    /// retryable 503.
    RetryConverges,
}

/// The retryable 503 a user `start` or wake gets while a stopped evacuation
/// owns the sandbox, before or during its re-placement. Unphased: no
/// readiness wait ran.
pub(super) fn stopped_evacuation_pending() -> SubstrateError {
    SubstrateError::Timeout {
        message: "cannot restart stopped sandbox while it is being migrated off a draining \
                  node; its disk is durable and re-placement is pending"
            .to_string(),
        phase: None,
    }
}

/// The restore source for a stopped sandbox: the node name a pod would be
/// pinned to, and whether a stopped evacuation is why the row has no placement.
///
/// Defaults to "no node, not evacuating" so a vanished row gives the safe answer
/// on both counts: nothing to bind a pod to, and no refusal for a sandbox that
/// no longer exists.
#[derive(Debug, Clone, Default)]
pub(super) struct UnplacedRestoreSource {
    pub(super) node_name: Option<String>,
    pub(super) stopped_evacuation_unplaced: bool,
}

/// Where an evacuated `stopped` sandbox is re-placed from: the exact storage
/// URI of its durable disk artifact and the artifact id that URI holds.
///
/// sandbox-manager needs both for a `WAKE_TARGET_STATE_STOPPED` wake. The URI
/// says what to stage; the id is what the node compares its local row against,
/// so a `stopped` row left over from an earlier life on that node is refused
/// instead of being reported as this placement. They come from one row of one
/// statement so they can't describe different artifacts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StoppedEvacuationRestoreSource {
    pub(super) storage_uri: String,
    pub(super) local_artifact_id: LocalArtifactId,
}

struct CommittedSuspendArtifactRow {
    execution_state: ActiveExecutionState,
    artifact_id: Option<LocalArtifactId>,
    artifact_kind: Option<ArtifactKind>,
    artifact_origin: Option<ArtifactOrigin>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SuspendExecutionClaim {
    Claimed,
    Existing,
    Completed(PublishedLocalArtifact),
}

impl SuspendExecutionClaim {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Claimed => "claimed",
            Self::Existing => "existing",
            Self::Completed(_) => "completed",
        }
    }
}

impl std::fmt::Display for SuspendExecutionClaim {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Why generation-scoped pod-tracking cleanup is running. Only a
/// missing/terminal-pod *observation* defers to a suspend, the sandbox's own
/// or its node's v2 drain's (`K8sStore::suspend_or_v2_drain_owns_pod_teardown`):
/// explicit teardown and activation-attempt cleanup delete the pod
/// themselves and have no suspend finalizer behind them, so they must
/// always retire tracking.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PodTrackingCleanupCause {
    ExplicitTeardown,
    MissingPodObservation,
}

/// Who owns the teardown of a missing or terminal pod, so that its tracking
/// cleanup leaves the execution active and the row placed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PodTeardownOwner {
    /// The sandbox's own suspend: the row reads `suspending`.
    Suspend,
    /// The drain of the node a `started` or `paused` row is active on, which
    /// may be suspending the sandbox there.
    NodeDrain(NodeId),
}

/// What a generation-scoped pod-tracking cleanup did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PodTrackingCleanup {
    /// It retired the execution and cleared the row's pod tracking.
    Retired,
    /// The row is absent, or no active execution at the generation was left
    /// to retire.
    Unmatched,
    /// The active execution changed after the caller's missing-pod observation,
    /// so retirement was refused.
    ExecutionChanged,
    /// It left the execution active and the row placed for the pod's
    /// teardown owner.
    Deferred(PodTeardownOwner),
}

impl PodTrackingCleanup {
    /// Whether it retired the execution.
    pub(super) fn retired(self) -> bool {
        self == Self::Retired
    }
}

/// Whether a pod-tracking teardown bumps `sandboxes.placement_changed_at`.
///
/// Delete-shaped teardowns (`delete_execution`, failed/cancelled create
/// cleanup) [`Bump`](Self::Bump) it — placement genuinely ended and there is
/// nothing to keep recoverable. The recoverability-preserving retire path
/// (`retire_execution`, used by the failure reconcilers) [`Preserve`](Self::Preserve)s
/// it: a row with no `current_local_artifact_id` falls into the legacy branch
/// of `fresh_ready_snapshot_exists`, which gates a `state='ready'` snapshot on
/// `sn.timestamp >= placement_changed_at`. Bumping the column to `NOW()` while
/// retiring would push it past the snapshot's (older) creation timestamp and
/// flip an already-selectable ready snapshot to "stale" — making a recoverable
/// sandbox unrecoverable even though the snapshot rows are untouched. Mirrors
/// the same preservation in `suspended_execution_reaper::retire_stale_execution`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PlacementClock {
    Bump,
    Preserve,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartedSuspendRecoveryOperation {
    PodTrackingCleanup,
    TerminalPodCleanup,
    StalePodReplacementCleanup,
    StartedRecoveryFailure,
}

impl StartedSuspendRecoveryOperation {
    const fn as_str(self) -> &'static str {
        match self {
            Self::PodTrackingCleanup => "pod_tracking_cleanup",
            Self::TerminalPodCleanup => "terminal_pod_cleanup",
            Self::StalePodReplacementCleanup => "stale_pod_replacement_cleanup",
            Self::StartedRecoveryFailure => "started_recovery_failure",
        }
    }
}

impl std::fmt::Display for StartedSuspendRecoveryOperation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Lifecycle state a readiness observer asserts for a Kubernetes node.
///
/// The readiness-derived writers only ever assert these two states:
/// `kube_node_sync` from Kubernetes Node readiness and the admin inventory
/// listing from node-api pod readiness. The other `nodes.state` values
/// (`draining`, `terminating`, …) are owned by the drain reconciler and
/// demotion through their own writes, never through the role upsert — so this
/// closed set keeps the upsert path from re-encoding the string vocabulary at
/// every call site and makes invalid states unrepresentable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NodeLifecycleState {
    Ready,
    Registered,
}

impl NodeLifecycleState {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            NodeLifecycleState::Ready => "ready",
            NodeLifecycleState::Registered => "registered",
        }
    }

    /// Map a readiness signal to the lifecycle state it asserts.
    pub(super) fn from_ready(ready: bool) -> Self {
        if ready {
            NodeLifecycleState::Ready
        } else {
            NodeLifecycleState::Registered
        }
    }
}

impl std::fmt::Display for NodeLifecycleState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("unknown node lifecycle state: {0:?}")]
pub(super) struct ParseNodeLifecycleStateError(String);

impl std::str::FromStr for NodeLifecycleState {
    type Err = ParseNodeLifecycleStateError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "ready" => Ok(NodeLifecycleState::Ready),
            "registered" => Ok(NodeLifecycleState::Registered),
            other => Err(ParseNodeLifecycleStateError(other.to_string())),
        }
    }
}

/// Which caller owns the node lifecycle `state` column on a role upsert.
///
/// The lifecycle owner (`kube_node_sync`, which derives state from Kubernetes
/// Node readiness) uses `Manage`: it writes `state` on both insert and
/// conflict-update. Every other writer — pod placement, and the admin
/// inventory listing (which derives state from node-api *pod* readiness) —
/// uses `InsertOnly`: it supplies the initial state only when inserting a
/// brand-new row and must never overwrite an existing node's state, or it
/// races the sync loop and oscillates live `ready` nodes back to `registered`.
#[derive(Debug, Clone, Copy)]
pub(super) enum NodeStateWrite {
    /// Write `state` on both insert and conflict-update (lifecycle owner).
    Manage(NodeLifecycleState),
    /// Write `state` only when inserting a new row; preserve it on conflict.
    InsertOnly(NodeLifecycleState),
}

pub(super) struct K8sNodeRoleUpsert<'a> {
    pub node_name: &'a str,
    pub node_uid: &'a str,
    pub node_id: NodeId,
    pub role: NodeRole,
    pub address: Option<&'a str>,
    pub state: NodeStateWrite,
    pub instance_id: Option<&'a Ec2InstanceId>,
}

#[derive(Debug)]
pub(super) struct ActiveExecutionStatusRow {
    pub(super) generation: i64,
    pub(super) pod_name: String,
    pub(super) pod_uid: Option<PodUid>,
    pub(super) pod_ip: Option<String>,
    pub(super) k8s_node_name: Option<String>,
    pub(super) current_node_id: Option<NodeId>,
    pub(super) pod_node_placed: bool,
    pub(super) state: ActiveExecutionState,
    pub(super) lifecycle: String,
    pub(super) create_age_expired: bool,
    pub(super) updated_at: time::OffsetDateTime,
    pub(super) activation_attempt_id: Option<SandboxActivationAttemptId>,
    pub(super) route_activation_id: Option<SandboxActivationAttemptId>,
    /// The sandbox's record of whose activation created its runtime.
    pub(super) activating_client_id: Option<pplx_space_accounts::ClientId>,
    /// Whether this execution records a stay-stopped runtime upgrade.
    pub(super) records_stopped_runtime_upgrade: bool,
}

impl ActiveExecutionStatusRow {
    pub(super) fn pod_fence(&self) -> ExpectedPodFence<'_> {
        ExpectedPodFence(
            self.pod_uid.as_ref().map(PodUid::as_str),
            Some(self.updated_at),
        )
    }

    pub(super) fn placed_worker_node(&self) -> Option<String> {
        let node_name = self.k8s_node_name.as_deref()?;
        let expected_id = super::space_k8s_node_id(node_name, NodeRole::Worker.as_str());
        (self.pod_node_placed && self.current_node_id == Some(expected_id))
            .then(|| node_name.to_owned())
    }
}

impl TryFrom<pplx_space_sandbox_store::k8s_executions::ActiveExecutionStatus>
    for ActiveExecutionStatusRow
{
    type Error = RowDecodeError;

    /// Parses `state`, failing with [`RowDecodeError::Column`] for the
    /// `state` column.
    fn try_from(
        status: pplx_space_sandbox_store::k8s_executions::ActiveExecutionStatus,
    ) -> Result<Self, Self::Error> {
        let state = ActiveExecutionState::try_from(status.state).map_err(|error| {
            RowDecodeError::Column {
                column: "state",
                source: Box::new(error),
            }
        })?;
        Ok(Self {
            generation: status.generation,
            pod_name: status.pod_name,
            pod_uid: status.pod_uid,
            pod_ip: status.pod_ip,
            k8s_node_name: status.k8s_node_name,
            current_node_id: status.current_node_id,
            pod_node_placed: status.pod_node_placed,
            state,
            lifecycle: status.lifecycle,
            create_age_expired: status.create_age_expired,
            updated_at: status.updated_at,
            activation_attempt_id: status.activation_attempt_id,
            route_activation_id: status.route_activation_id,
            activating_client_id: status.activating_client_id,
            records_stopped_runtime_upgrade: status.records_stopped_runtime_upgrade,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ActivationFenceOwnership {
    Owned(SandboxActivationAttemptId),
    Joined(SandboxActivationAttemptId),
    Completed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ActivationRoutePublication {
    PreserveExisting,
    InitializeFirst,
    AdoptLegacyResident,
}

pub(super) struct ReconciledActivationFence {
    pub(super) execution: ActiveExecutionStatusRow,
    ownership: ActivationFenceOwnership,
}

impl ReconciledActivationFence {
    pub(super) const fn ownership(&self) -> ActivationFenceOwnership {
        self.ownership
    }

    pub(super) const fn owned_attempt_id(&self) -> Option<SandboxActivationAttemptId> {
        match self.ownership {
            ActivationFenceOwnership::Owned(id) => Some(id),
            ActivationFenceOwnership::Joined(_) | ActivationFenceOwnership::Completed => None,
        }
    }

    /// The attempt this wake ran under, whether it took it or joined one still
    /// inside its lease; `None` when the execution had already completed.
    pub(super) const fn driving_attempt_id(&self) -> Option<SandboxActivationAttemptId> {
        match self.ownership {
            ActivationFenceOwnership::Owned(id) | ActivationFenceOwnership::Joined(id) => Some(id),
            ActivationFenceOwnership::Completed => None,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct SandboxExecutionRow {
    pub(super) generation: i64,
    pub(super) pod_name: String,
    pub(super) pod_uid: Option<String>,
    pub(super) pod_materialized: bool,
    pub(super) state: ActiveExecutionState,
    pub(super) create_age_expired: bool,
    pub(super) updated_at: time::OffsetDateTime,
    pub(super) activation_attempt_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    pub(super) route_activation_id: Option<SandboxActivationAttemptId>,
    pub(super) activation_attempt_expires_at: Option<time::OffsetDateTime>,
}

/// Parses `state`, failing with a `state` column-decode error, so a stored
/// state this crate does not know fails the store read as an undecodable
/// column does.
impl TryFrom<pplx_space_sandbox_store::k8s_executions::ActiveExecutionRecord>
    for SandboxExecutionRow
{
    type Error = RowDecodeError;

    fn try_from(
        record: pplx_space_sandbox_store::k8s_executions::ActiveExecutionRecord,
    ) -> Result<Self, Self::Error> {
        let pplx_space_sandbox_store::k8s_executions::ActiveExecutionRecord {
            generation,
            pod_name,
            pod_uid,
            pod_materialized,
            state,
            create_age_expired,
            updated_at,
            activation_attempt_id,
            route_activation_id,
            activation_attempt_expires_at,
        } = record;
        let state =
            ActiveExecutionState::try_from(state).map_err(|error| RowDecodeError::Column {
                column: "state",
                source: Box::new(error),
            })?;
        Ok(Self {
            generation,
            pod_name,
            pod_uid,
            pod_materialized,
            state,
            create_age_expired,
            updated_at,
            activation_attempt_id,
            route_activation_id,
            activation_attempt_expires_at,
        })
    }
}

impl SandboxExecutionRow {
    pub(super) fn bootstrap_route_activation_id(&self) -> Option<SandboxActivationAttemptId> {
        // Published route wins; the operation is a fallback only for legacy rows.
        self.route_activation_id.or(self.activation_attempt_id)
    }

    pub(super) fn pod_fence(&self) -> ExpectedPodFence<'_> {
        ExpectedPodFence(self.pod_uid.as_deref(), Some(self.updated_at))
    }
}

pub(super) fn classify_activation_route_publication(
    row: &SandboxExecutionRow,
    created: bool,
) -> Result<ActivationRoutePublication, SubstrateError> {
    if row.route_activation_id.is_some() {
        return Ok(ActivationRoutePublication::PreserveExisting);
    }
    if !row.pod_materialized
        && (created
            || matches!(
                row.state,
                ActiveExecutionState::Creating | ActiveExecutionState::Recovering
            ))
    {
        return Ok(ActivationRoutePublication::InitializeFirst);
    }
    if row.pod_materialized {
        return Ok(ActivationRoutePublication::AdoptLegacyResident);
    }
    // Neither proof of a resident nor authority to materialize a new route.
    // The Started access-recovery owner must first claim Recovering; do not
    // send a pod-less row to the resident adoption UPDATE's pod-UID guard.
    // Centralize this counter here so both allocation entry points emit once.
    crate::metrics::sandbox::api::route_identity_decision(
        RouteIdentityDecisionReason::RotationRequiredUnclassified,
    );
    Err(SubstrateError::Unavailable {
        message: format!(
            "route-less unmaterialized execution in {} requires a lifecycle recovery claim before route initialization",
            row.state,
        ),
    })
}

fn normalize_pod_uid(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

#[derive(Debug)]
pub(super) struct SandboxExecutionClaim {
    pub(super) row: SandboxExecutionRow,
    pub(super) created: bool,
    route_publication: Option<ActivationRoutePublication>,
}

fn record_route_identity_decision(claim: &SandboxExecutionClaim, replaced: bool) {
    let reason = if replaced && claim.route_publication.is_some() {
        Some(RouteIdentityDecisionReason::ExecutionReplaced)
    } else {
        match claim.route_publication {
            Some(ActivationRoutePublication::InitializeFirst) => {
                Some(RouteIdentityDecisionReason::FirstIdentityInitialized)
            }
            Some(ActivationRoutePublication::AdoptLegacyResident) => {
                Some(RouteIdentityDecisionReason::ExistingExecutionTransition)
            }
            Some(ActivationRoutePublication::PreserveExisting) | None => None,
        }
    };
    if let Some(reason) = reason {
        crate::metrics::sandbox::api::route_identity_decision(reason);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum StartedRecoveryRestoreSource {
    Local { source_node_name: String },
    Remote { storage_uri: ExactStorageUri },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum StartedRecoveryRestoreContext {
    Ready(StartedRecoveryRestoreSource),
    Pending,
    Unavailable,
}

#[derive(Debug)]
pub(super) enum StartedRecoveryReplacement {
    Replaced {
        claim: Box<SandboxExecutionClaim>,
        source: StartedRecoveryRestoreSource,
    },
    Pending,
    Unavailable,
    OwnershipLost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StartedRecoveryClaim {
    CreatedExecution {
        generation: i64,
    },
    ExistingExecution {
        generation: i64,
    },
    InFlight {
        generation: i64,
        lease_remaining: Duration,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StartedRecoveryCompletion {
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ActiveExecutionState {
    Creating,
    Created,
    Recovering,
    RecoveryFailed,
    Running,
    Suspended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FailedRecoveryPodAbsenceOutcome {
    NotMatched,
    ClaimPreserved,
    ConvergedSuspended,
}

impl ActiveExecutionState {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Creating => "creating",
            Self::Created => "created",
            Self::Recovering => "recovering",
            Self::RecoveryFailed => "recovery_failed",
            Self::Running => "running",
            Self::Suspended => "suspended",
        }
    }
}

impl std::fmt::Display for ActiveExecutionState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A store record's value this crate could not parse. Its text follows the
/// driver's decode errors, `error occurred while decoding column {column}: …`
/// and `error occurred while decoding: …`, so a malformed stored value is
/// reported in the same form whether this crate or the driver rejects it.
#[derive(Debug, thiserror::Error)]
pub(super) enum RowDecodeError {
    /// The value of the named column.
    #[error("error occurred while decoding column {column}: {source}")]
    Column {
        column: &'static str,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    /// A value whose column the error does not name.
    #[error("error occurred while decoding: {0}")]
    Value(#[source] Box<dyn std::error::Error + Send + Sync>),
}

impl RowDecodeError {
    /// The [`SubstrateError::Failed`] a read reports, its message prefixed
    /// with `what` as [`DbContext::db_context`] prefixes a database error's.
    /// A value that does not parse is not a lost race, so this is never
    /// [`SubstrateError::LockContention`].
    pub(super) fn failed(self, what: &str) -> SubstrateError {
        SubstrateError::Failed {
            message: format!("{what}: {self}"),
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("unknown active execution state: {0}")]
pub(super) struct ParseActiveExecutionStateError(String);

impl std::str::FromStr for ActiveExecutionState {
    type Err = ParseActiveExecutionStateError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "creating" => Ok(Self::Creating),
            "created" => Ok(Self::Created),
            "recovering" => Ok(Self::Recovering),
            "recovery_failed" => Ok(Self::RecoveryFailed),
            "running" => Ok(Self::Running),
            "suspended" => Ok(Self::Suspended),
            other => Err(ParseActiveExecutionStateError(other.to_string())),
        }
    }
}

impl TryFrom<pplx_space_sandbox_store::suspend_reads::CommittedSuspendMarker>
    for CommittedSuspendArtifactRow
{
    type Error = RowDecodeError;

    fn try_from(
        marker: pplx_space_sandbox_store::suspend_reads::CommittedSuspendMarker,
    ) -> Result<Self, Self::Error> {
        let execution_state = marker
            .execution_state
            .try_into()
            .map_err(|error| RowDecodeError::Value(Box::new(error)))?;
        let artifact_id = marker.artifact_id.map(LocalArtifactId::from_uuid);
        let artifact_kind = marker
            .artifact_kind
            .map(ArtifactKind::try_from)
            .transpose()
            .map_err(|error| RowDecodeError::Value(Box::new(error)))?;
        let artifact_origin = marker
            .artifact_origin
            .map(ArtifactOrigin::try_from)
            .transpose()
            .map_err(|error| RowDecodeError::Value(Box::new(error)))?;
        Ok(Self {
            execution_state,
            artifact_id,
            artifact_kind,
            artifact_origin,
        })
    }
}

impl TryFrom<String> for ActiveExecutionState {
    type Error = ParseActiveExecutionStateError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl StartedRecoveryCompletion {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "running",
            Self::Failed => "recovery_failed",
        }
    }
}

impl std::fmt::Display for StartedRecoveryCompletion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum StartedRecoveryObservation {
    Pending,
    Succeeded {
        generation: i64,
        pod_name: String,
        pod_ip: String,
    },
    Failed,
}

/// What a caller that lost the user restore-lease CAS observes while it
/// waits for the lease owner's outcome, instead of surfacing every collision
/// to clients as an immediate error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum UserRestoreObservation {
    /// The owner finished: the row is `started` and the active execution is
    /// routable. Followers can bind to it directly.
    Routable {
        generation: i64,
        pod_name: String,
        pod_ip: String,
    },
    /// A restore owner still holds the lease (or is mid-completion); keep
    /// polling. `memory_drop_sealed` is true when a control-plane memory drop
    /// holds the lease on a `suspended` row rather than an active restore.
    InFlight {
        lease_remaining: Duration,
        memory_drop_sealed: bool,
    },
    /// No live lease guards the row; the caller may retry its own claim and
    /// let the claim CAS adjudicate the current lifecycle.
    Claimable,
    /// A memory drop parked the row back on `suspended` with a durable disk
    /// artifact (`pplx_space_sandbox_store::memory_drop`), and no restore path
    /// boots a disk-only suspended sandbox yet.
    MemoryDropped,
    /// The row reached `started` without a routable execution and no lease
    /// is live — the started-without-restore-context shape. Neither joining
    /// nor claiming can converge it; callers must not drive a fresh pod.
    StartedUnroutable,
}

pub(super) struct PreparedWakeSandbox {
    pub(super) sandbox: Sandbox,
    pub(super) restore_started: bool,
    pub(super) restore_claim: Option<RestoreClaim>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RestoreClaim {
    FreshFromSuspended {
        restore_lease_token: Option<Uuid>,
    },
    /// An evacuation claim that took a released `stopped` row (marker
    /// `'stopped'`, no `active_node_id`) to `restoring`. Evacuation-only, so
    /// it never carries a lease token.
    ///
    /// Its own variant because a clean failure must not roll it back:
    /// `restore_failure_should_revert_to_suspended` matches only
    /// `FreshFromSuspended`, so this one stays `restoring`. Reverting to
    /// `'suspended'` would invent a snapshot the sandbox never had, and
    /// reverting to `'stopped'` would leave the lifecycle set that
    /// `sandboxes_clear_evacuation_restore_target` exempts, clearing the
    /// marker and the restore backoff with it, and the sandbox would sit on no
    /// node outside the evacuation claim's window. Left `restoring` with the
    /// marker, it stays inside that window, and the claim's next call takes it
    /// as `RedroveRestoring`; the drain's restore sweep lists such a row
    /// (the stopped arm of `pplx_space_sandbox_store::evacuation_restores::pending` admits
    /// `restoring`). Its restore plan resolves the disk artifact for that
    /// `restoring` row through `selected_stopped_evacuation_restore_source`,
    /// since `selected_stopped_restore_storage_uri` serves only `lifecycle =
    /// 'stopped'`.
    FreshFromStopped,
    RedroveRestoring {
        restore_lease_token: Option<Uuid>,
    },
}

impl RestoreClaim {
    pub(super) fn restore_lease_token(self) -> Option<Uuid> {
        match self {
            Self::FreshFromSuspended {
                restore_lease_token,
            }
            | Self::RedroveRestoring {
                restore_lease_token,
            } => restore_lease_token,
            Self::FreshFromStopped => None,
        }
    }
}

/// What [`K8sStore::revert_restore_claim_to_suspended`] did with a failed
/// fresh restore claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum RestoreClaimRevert {
    /// The row reverted to `suspended` and the execution the claim created
    /// was retired as `replaced`, so its pod, `pod_name`, is unadoptable.
    ExecutionRetired { pod_name: String },
    /// The row reverted to `suspended` with no active execution left.
    LifecycleOnly,
    /// The row reverted to `suspended` with an execution still active,
    /// leaving a same-generation pod on a `suspended` row: either the claim's
    /// own execution, because restore selection isn't proven to choose a
    /// durable pre-restore source, or one the claim reused rather than
    /// created, whose pod may hold state of its own.
    ExecutionLeftActive,
    /// The row is no longer this claim's `restoring` row; nothing changed.
    NotReverted,
}

impl RestoreClaimRevert {
    pub(super) const fn metric_outcome(&self) -> crate::metrics::sandbox::restore::RevertOutcome {
        use crate::metrics::sandbox::restore::RevertOutcome;
        match self {
            Self::ExecutionRetired { .. } => RevertOutcome::ExecutionRetired,
            Self::LifecycleOnly => RevertOutcome::LifecycleOnly,
            Self::ExecutionLeftActive => RevertOutcome::ExecutionLeftActive,
            Self::NotReverted => RevertOutcome::NotReverted,
        }
    }
}

fn recovery_lease_ttl_secs() -> i64 {
    i64::try_from(pplx_space_substrate::NODE_RPC_TIMEOUT_SECS)
        .expect("node RPC timeout seconds fit i64")
}

fn emit_started_suspend_recovery_event(
    sandbox_id: SandboxId,
    operation: StartedSuspendRecoveryOperation,
) {
    SandboxEvent::new(
        sandbox_id,
        SandboxEventType::LifecycleRevertedToSuspended,
        SandboxEventSource::Substrate,
    )
    .emit_with(
        SandboxEventDetails::default()
            .operation(operation.as_str())
            .reason("recoverable_suspend_snapshot")
            .trigger(SandboxEventTrigger::System)
            .with_from_state("started")
            .with_to_state("suspended")
            .target_state("suspended"),
    );
}

impl K8sStore {
    pub(super) fn new(
        pool: impl Into<Db>,
        namespace: String,
        attribution: pplx_space_substrate::ActivationClientAttribution,
    ) -> Self {
        Self {
            pool: pool.into(),
            namespace,
            attribution,
            restore_dispatch_fence: super::RestoreDispatchFence::Disabled,
            revoked_pods: Default::default(),
            revoke_db_sem: std::sync::Arc::new(tokio::sync::Semaphore::new(4)),
            cancel_delete_sem: std::sync::Arc::new(tokio::sync::Semaphore::new(16)),
            cleanup_worker_sem: std::sync::Arc::new(tokio::sync::Semaphore::new(256)),
            #[cfg(test)]
            revoked_cleanup_notify: Default::default(),
            #[cfg(test)]
            revoked_cleanup_max_delay: None,
        }
    }

    pub(super) fn with_restore_dispatch_fence(
        mut self,
        restore_dispatch_fence: super::RestoreDispatchFence,
    ) -> Self {
        self.restore_dispatch_fence = restore_dispatch_fence;
        self
    }

    pub(super) fn restore_dispatch_fence(&self) -> super::RestoreDispatchFence {
        self.restore_dispatch_fence
    }

    pub(super) fn pool(&self) -> &Db {
        &self.pool
    }

    pub(super) fn namespace(&self) -> &str {
        &self.namespace
    }

    pub(super) async fn template_network_policy(
        &self,
        template: &str,
    ) -> Result<Option<NetworkPolicyV1>, SubstrateError> {
        pplx_space_template_store::templates::network_policy(&self.pool, template)
            .await
            .db_context("failed to load template network policy")
    }

    pub(super) fn sandbox_owner_for_user(&self, user_id: UserId) -> SandboxOwner {
        SandboxOwner::platform_user(user_id)
    }
}

#[cfg(test)]
mod k8s_store_postgres_tests;

impl K8sStore {
    fn pod_witness_ok(
        (cur, ip_none, ts, exp): (Option<&str>, bool, Ts, Option<Ts>),
        (exp_uid, exp_ts, exp_exp): PodWitness<'_>,
        own: bool,
    ) -> bool {
        let eok = own && exp == exp_exp;
        match cur {
            Some(u) => exp_uid.map_or(eok, |w| w == u),
            None => (ip_none && ts == exp_ts) || (eok && exp_uid.is_none() && !ip_none),
        }
    }

    async fn lower_tx_lock_timeout(tx: &mut Tx<'_>, dl: TInst) -> Result<(), SubstrateError> {
        let rem = dl.saturating_duration_since(TInst::now());
        let lt = rem
            .checked_sub(Duration::from_millis(25))
            .unwrap_or(rem / 2);
        if lt < Duration::from_millis(1) {
            return Err(SubstrateError::Timeout {
                message: "lock timeout".into(),
                phase: None,
            });
        }
        let _ = tx.lower_local_lock_timeout(lt).await.db_context("lt")?;
        tx.set_local_statement_timeout(lt).await.db_context("st")
    }
    async fn begin_bounded_tx(&self, dl: TInst) -> Result<Tx<'_>, SubstrateError> {
        let mut tx = self.pool.begin().await.db_context("begin")?;
        Self::lower_tx_lock_timeout(&mut tx, dl).await?;
        Ok(tx)
    }
    pub(crate) async fn disarm_created_pod_attempt(
        &self,
        k: CreateKey,
        witness: PodWitness<'_>,
        dl: TInst,
    ) -> Result<DisarmCreatedPodAttemptOutcome, SubstrateError> {
        use DisarmCreatedPodAttemptOutcome as Out;
        use pplx_space_sandbox_store::k8s_executions::{
            activation_fence as af, active_execution as aex, pod_tracking as pt,
        };
        let ((sid, g, att, tok), mut tok_cleared, mut deleting, mut started) =
            (k, false, false, false);
        let mut tx = self.begin_bounded_tx(dl).await?;
        use pplx_space_sandbox_store::{
            restore_lease::lock_restore_lease_token as ltok, row_locks::lock_lifecycle as llc,
        };
        if let Some(exp) = tok {
            match ltok(&mut tx, sid).await.db_context("lt")? {
                Some(Some(t)) if t == exp => {}
                Some(None) => {
                    tok_cleared = true;
                    Self::lower_tx_lock_timeout(&mut tx, dl).await?;
                    let lc = llc(&mut tx, sid).await.db_context("lc")?;
                    let eq = |s| {
                        lc.as_deref()
                            .is_some_and(|l| l.trim().eq_ignore_ascii_case(s))
                    };
                    (deleting, started) = (eq("deleting"), eq("started"));
                }
                _ => return Ok(Out::UnmatchedOrSuperseded),
            }
            Self::lower_tx_lock_timeout(&mut tx, dl).await?;
        } else {
            let lc = pplx_space_sandbox_store::get(&mut tx, sid)
                .await
                .map_err(|e| SubstrateError::Failed {
                    message: format!("lc: {e}"),
                })?
                .map(|s| s.lifecycle);
            let eq = |s| {
                lc.as_deref()
                    .is_some_and(|l| l.trim().eq_ignore_ascii_case(s))
            };
            if eq("started") {
                (tok_cleared, started) = (true, true);
            } else if !(eq("creating") || eq("restoring") || eq("deleting")) {
                return Ok(Out::UnmatchedOrSuperseded);
            }
            Self::lower_tx_lock_timeout(&mut tx, dl).await?;
        }
        let Some(t) = self.lock_tracked_pod_in(&mut tx, sid, g).await? else {
            return Ok(Out::UnmatchedOrSuperseded);
        };
        Self::lower_tx_lock_timeout(&mut tx, dl).await?;
        let own = af::lock_attempt_owner(&mut tx, sid, g)
            .await
            .db_context("own")?;
        let own_att = own.as_ref().and_then(|o| o.activation_attempt_id);
        tok_cleared &= !(deleting && own_att == Some(att.as_uuid()));
        let cur = t
            .pod_uid
            .as_deref()
            .map(str::trim)
            .filter(|u| !u.is_empty());
        let (unm, rel_out) = (
            Out::UnmatchedOrSuperseded,
            if own.is_some() && own_att.is_none() {
                Out::AlreadyReleasedSameExecution
            } else {
                Out::UnmatchedOrSuperseded
            },
        );
        Self::lower_tx_lock_timeout(&mut tx, dl).await?;
        let aexp = aex(&mut tx, sid, 0)
            .await
            .db_context("exec")?
            .and_then(|r| r.activation_attempt_expires_at);
        let cw = (cur, t.pod_ip.is_none(), t.updated_at, aexp);
        if tok_cleared || !Self::pod_witness_ok(cw, witness, own_att == Some(att.as_uuid())) {
            let hit = (!tok_cleared || started) && witness.0.is_none_or(|w| cur == Some(w));
            return Ok(if hit { rel_out } else { unm });
        }
        if let (None, Some(uid)) = (cur, witness.0) {
            Self::lower_tx_lock_timeout(&mut tx, dl).await?;
            let ra = own.and_then(|o| o.route_activation_id.map(Att::from_uuid));
            let _ = pt::backfill_missing_pod_uid_if_updated_at(
                &mut tx,
                sid,
                (Some(g), Some(att), uid, ra, Some(witness.1)),
            )
            .await
            .db_context("bf")?;
        }
        Self::lower_tx_lock_timeout(&mut tx, dl).await?;
        let ok = af::disarm_attempt_completion(&mut tx, sid, g, att)
            .await
            .db_context("dis")?
            == 1;
        Self::lower_tx_lock_timeout(&mut tx, dl).await?;
        tx.commit().await.db_context("commit")?;
        Ok(if ok { Out::Disarmed } else { rel_out })
    }
    pub(crate) async fn fence_late_started(
        &self,
        k: CreateKey,
        u: Option<&str>,
        dl: TInst,
    ) -> Option<bool> {
        use pplx_space_sandbox_store::create::fence_late_started_failed_create_for_cleanup as fc;
        let s = (TInst::now() + Duration::from_millis(350)).min(dl);
        let f = timeout_at(s, async {
            let mut tx = self.begin_bounded_tx(s).await?;
            let ok = fc(&mut tx, (k.0, k.1, k.2), u, k.3).await.db_context("f")?;
            tx.commit().await.db_context("c")?;
            Ok::<_, SubstrateError>(ok)
        });
        f.await.ok().and_then(Result::ok)
    }
    pub(crate) async fn revoke_once_state(
        &self,
        ck: CreateKey,
        w: PodWitness<'_>,
        dl: TInst,
    ) -> Option<bool> {
        use DisarmCreatedPodAttemptOutcome as Out;
        let s = (TInst::now() + Duration::from_millis(350)).min(dl);
        match timeout_at(s, self.disarm_created_pod_attempt(ck, w, s)).await {
            Ok(Ok(Out::Disarmed)) => Some(true),
            Ok(Ok(Out::UnmatchedOrSuperseded)) => Some(false),
            Ok(Ok(Out::AlreadyReleasedSameExecution)) => self.fence_late_started(ck, w.0, dl).await,
            _ => None,
        }
    }
    pub(crate) fn try_acquire_cleanup_worker(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        std::sync::Arc::clone(&self.cleanup_worker_sem)
            .try_acquire_owned()
            .ok()
    }
    pub(crate) fn mark_revoked_pod(&self, id: SandboxId, g: i64, u: &str, ts: RevTs) {
        let u = u.trim();
        if !u.is_empty() {
            let _ = self.insert_revoked_pod_bounded(
                (id, g, u.to_owned()),
                (ts, ts, std::time::Instant::now()),
            );
        }
    }
    fn cancel_window(&self, s: u64) -> Duration {
        #[cfg(test)]
        return self
            .revoked_cleanup_max_delay
            .unwrap_or(Duration::from_secs(s));
        #[cfg(not(test))]
        {
            let _ = s;
            Duration::from_secs(300)
        }
    }
    pub(crate) async fn retry_revoke_failed_create_until_shutdown(
        &self,
        ck: CreateKey,
        w: PodWitness<'_>,
        sh: &CancelTok,
    ) {
        let (end, mut bo) = (
            TInst::now() + self.cancel_window(5),
            Duration::from_millis(100),
        );
        while !sh.is_cancelled() && TInst::now() < end {
            let Some(_p) = acq(&self.revoke_db_sem, sh, end).await else {
                return;
            };
            let done = self.revoke_once_state(ck, w, end).await.is_some();
            drop(_p);
            if done || !wait_retry(sh, end, &mut bo).await {
                return;
            }
        }
    }
    pub(crate) async fn run_bounded_cancel_cleanup(
        &self,
        k8s: &crate::KubernetesState,
        (pod_name, pod_uid): (&str, Option<&PodUid>),
        ck: CreateKey,
        (ts, exp): (Ts, Option<Ts>),
        sh: &CancelTok,
    ) {
        use CreatedPodCleanupOwnership as Own;
        let ms = Duration::from_millis;
        let (del_to, lk_lck, ret_b) = if cfg!(test) {
            (ms(800), ms(350), ms(350))
        } else {
            (ms(30_000), ms(3_750), ms(2_000))
        };
        let overall_dl = TInst::now() + del_to;
        let Some(pod_uid) = pod_uid else {
            tracing::warn!(sandbox_id = %ck.0, %pod_name, "cancel cleanup: pod has no UID; fencing late receipts");
            self.retry_revoke_failed_create_until_shutdown(ck, (None, ts, exp), sh)
                .await;
            return;
        };
        let cw = (Some(pod_uid.as_str()), ts, exp);
        let lb = Duration::from_secs(5).min(del_to);
        let own_dl = (TInst::now() + lb).min(overall_dl);
        let own_f = timeout_at(
            own_dl,
            self.check_created_pod_cleanup_ownership(ck, (pod_uid, ts), (lk_lck.min(lb), del_to)),
        );
        let own_res = tokio::select! { () = sh.cancelled() => return, r = own_f => r };
        let plan = match own_res {
            Ok(Ok(Own::Owned(dl))) => Some((true, Some(dl))),
            Ok(Ok(Own::ExecutionChanged | Own::LeaseLost)) => return,
            Ok(Ok(Own::Unmatched)) => {
                let r_dl = (TInst::now() + ret_b).min(own_dl);
                let rf = timeout_at(
                    r_dl,
                    self.execution_generation_retired(ck.0, ck.1, pod_name),
                );
                match tokio::select! { () = sh.cancelled() => return, r = rf => r } {
                    Ok(Ok(true)) => Some((false, None)),
                    Ok(Ok(false)) => {
                        let v_dl = (TInst::now() + ret_b).min(overall_dl);
                        let vf = self.revoke_once_state(ck, cw, v_dl);
                        match tokio::select! { () = sh.cancelled() => return, r = vf => r } {
                            Some(true) => Some((true, Some(overall_dl))),
                            Some(false) => return,
                            None => None,
                        }
                    }
                    _ => None,
                }
            }
            _ => None,
        };
        let Some((should_retire, lease_dl)) = plan else {
            self.retry_cancel_cleanup(
                k8s,
                (pod_name, pod_uid, ret_b),
                (ck, cw),
                (false, false, false),
                sh,
            )
            .await;
            return;
        };
        self.mark_revoked_pod(ck.0, ck.1, pod_uid.as_str(), ts);
        let now = TInst::now();
        let del_dl = lease_dl.map_or(Some(overall_dl), |dl| {
            (now < dl).then(|| dl.min(overall_dl))
        });
        let del_done = match del_dl {
            Some(dl) => tokio::select! {
                () = sh.cancelled() => return,
                r = delete_pod_if_uid_confirmed(k8s, (pod_name, pod_uid), dl, false) => r.is_some(),
            },
            None => false,
        };
        if del_done {
            self.clear_revoked_pod(ck.0, ck.1, pod_uid.as_str());
        }
        let ret_ok = !should_retire
            || (del_done && {
                let f_dl = (TInst::now() + ret_b).min(overall_dl);
                let rem = f_dl.saturating_duration_since(TInst::now());
                let flt = rem
                    .checked_sub(ms(25))
                    .unwrap_or(rem / 2)
                    .max(ms(1))
                    .min(ms(1500));
                let ff = timeout_at(
                    f_dl,
                    self.forget_created_pod_tracking(ck, pod_uid, ts, Some(flt)),
                );
                matches!(
                    tokio::select! { () = sh.cancelled() => return, r = ff => r },
                    Ok(Ok(_))
                )
            });
        if !del_done || !ret_ok {
            self.retry_cancel_cleanup(
                k8s,
                (pod_name, pod_uid, ret_b),
                (ck, cw),
                (true, del_done, should_retire),
                sh,
            )
            .await;
        }
    }
    pub(crate) async fn retry_cancel_cleanup(
        &self,
        k8s: &crate::KubernetesState,
        pod: (&str, &PodUid, Duration),
        (ck, cw): (CreateKey, PodWitness<'_>),
        (mut can, mut del, mut ret): (bool, bool, bool),
        sh: &CancelTok,
    ) {
        let (ms, end, mut bo) = (
            Duration::from_millis,
            TInst::now() + self.cancel_window(2),
            Duration::from_millis(100),
        );
        if can && !del {
            self.mark_revoked_pod(ck.0, ck.1, pod.1.as_str(), cw.1);
        }
        while !sh.is_cancelled() && TInst::now() < end {
            let sem = if !can || del {
                &self.revoke_db_sem
            } else {
                &self.cancel_delete_sem
            };
            let Some(_p) = acq(sem, sh, end).await else {
                return;
            };
            let s = (TInst::now() + pod.2).min(end);
            let step = if !can {
                match self.revoke_once_state(ck, cw, end).await {
                    Some(true) => {
                        self.mark_revoked_pod(ck.0, ck.1, pod.1.as_str(), cw.1);
                        (can = true, ret = true, true).2
                    }
                    Some(false) => {
                        let f = timeout_at(s, self.execution_generation_retired(ck.0, ck.1, pod.0));
                        match tokio::select! { () = sh.cancelled() => return, r = f => r } {
                            Ok(Ok(true)) => {
                                self.mark_revoked_pod(ck.0, ck.1, pod.1.as_str(), cw.1);
                                (can = true, true).1
                            }
                            Ok(Ok(false)) => return,
                            _ => false,
                        }
                    }
                    None => false,
                }
            } else if !del {
                del = delete_pod_if_uid_confirmed(k8s, (pod.0, pod.1), s, false)
                    .await
                    .is_some();
                if del {
                    self.clear_revoked_pod(ck.0, ck.1, pod.1.as_str());
                }
                del
            } else {
                let rem = s.saturating_duration_since(TInst::now());
                let lt = rem
                    .checked_sub(ms(25))
                    .unwrap_or(rem / 2)
                    .max(ms(1))
                    .min(ms(1500));
                let f = self.forget_created_pod_tracking(ck, pod.1, cw.1, Some(lt));
                let r = tokio::select! { () = sh.cancelled() => return, r = timeout_at(s, f) => r };
                if matches!(r, Ok(Ok(_))) {
                    return;
                }
                false
            };
            drop(_p);
            if (can && del && !ret) || (!step && !wait_retry(sh, end, &mut bo).await) {
                return;
            }
        }
    }
}

use tokio::sync::{Semaphore as Sem, SemaphorePermit as SemP};
async fn acq<'a>(s: &'a Sem, sh: &CancelTok, end: TInst) -> Option<SemP<'a>> {
    tokio::select! { () = sh.cancelled() => None, () = sleep_until(end) => None, p = s.acquire() => p.ok() }
}

async fn wait_retry(sh: &CancelTok, end: TInst, bo: &mut Duration) -> bool {
    tokio::select! { () = sh.cancelled() => false, () = sleep_until(end) => false, () = sleep(*bo) => { *bo = (*bo * 2).min(Duration::from_secs(1)); true } }
}
pub(crate) async fn delete_pod_if_uid_confirmed(
    k8s: &crate::KubernetesState,
    (pn, pu): (&str, &PodUid),
    dl: TInst,
    retry_429: bool,
) -> Option<bool> {
    use crate::pod_ops::retry_kube_throttling as rkt;
    use crate::support::{DeleteConflictCheck as Dcc, confirm_delete_conflict_uid as cdu};
    use crate::{FencedPodDeleteOutcome as Fdo, classify_fenced_pod_delete_error as cfe};
    let d = || crate::delete_sandbox_pod_if_uid(k8s, pn, pu);
    let res = if retry_429 {
        timeout_at(dl, rkt("delete_pod_after_failed_create", d)).await
    } else {
        timeout_at(dl, d()).await
    };
    match res {
        Ok(Ok(())) => Some(true),
        Ok(Err(e)) if cfe(&e) == Some(Fdo::NotFound) => Some(true),
        Ok(Err(e)) if cfe(&e) == Some(Fdo::PreconditionFailed) => {
            match cdu(k8s, pn, pu, dl).await {
                Dcc::Absent => Some(true),
                Dcc::Replaced => Some(false),
                Dcc::StillPresentOrInconclusive => None,
            }
        }
        _ => None,
    }
}

type Att = SandboxActivationAttemptId;
type Ts = time::OffsetDateTime;
type CancelTok = tokio_util::sync::CancellationToken;
pub(crate) type CreateKey = (SandboxId, i64, SandboxActivationAttemptId, Option<Uuid>);
pub(crate) type PodWitness<'a> = (Option<&'a str>, Ts, Option<Ts>);
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DisarmCreatedPodAttemptOutcome {
    Disarmed,
    UnmatchedOrSuperseded,
    AlreadyReleasedSameExecution,
}
