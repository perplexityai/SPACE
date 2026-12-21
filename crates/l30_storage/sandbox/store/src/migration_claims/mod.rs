//! Fenced per-sandbox migration claims in `sandbox_migration_claims`.
//!
//! Exclusivity is enforced at the database layer by `UNIQUE (active_sandbox_id)`
//! (non-NULL only while `claimed` or `artifact_bound`), `UNIQUE (sandbox_id,
//! claim_generation)` (strictly monotonic per sandbox), and `FOREIGN KEY
//! (active_sandbox_id) REFERENCES sandboxes(id) ON DELETE RESTRICT`. Claims
//! never expire or auto-unlock; they settle only via [`complete`] or safe
//! [`cancel`] / [`release_uncommitted_source_suspend_and_cancel`].
//!
//! # Pre-drain source ownership handshake (local idle-suspend race)
//!
//! Node-local idle auto-suspend can race a migration claim, and drain v2
//! receipts do not identify suspend cause. Store-level serialization closes
//! this race across three verbs:
//! 1. [`enroll`] locks `sandboxes` (`FOR UPDATE`), serializing against
//!    `BeginArtifactBackup`'s FK `FOR KEY SHARE` snapshot insert,
//!    [`crate::ready_suspend_projection`], and [`crate::suspend::claim`]. It
//!    refuses non-running lifecycles, v1 `evacuation_restore_target`, unsettled
//!    runtime upgrade dispatches, stale execution/generation, or any already
//!    registered `creating`/`ready` full suspend snapshot.
//! 2. [`claim_source_suspend`] atomically transitions `sandboxes.lifecycle`
//!    from `source_lifecycle` to `suspending` under the fenced active claim
//!    before any worker `SuspendSandbox` RPC, locking out unowned
//!    [`crate::ready_suspend_projection::lock_candidates`] projection.
//! 3. [`bind_artifact`] requires `lifecycle = 'suspending'`, rejects
//!    `started`/`paused` (`SourceSuspendNotOwned`) and already-`suspended`
//!    (`AmbiguousOrUnownedSuspend`), verifies a `ready` `full` `suspend`
//!    snapshot for `(sandbox_id, source_node_id, source_execution_generation)`
//!    with a live non-orphaned location, no newer full/creating snapshot, and
//!    `timestamp >= lifecycle_changed_at` and `>= claimed_at`, and commits
//!    `sandbox_k8s_executions.state = 'suspended'` plus
//!    `sandboxes.current_local_artifact_*` together with `status = 'artifact_bound'`.
//!
//! Lock order across all mutating verbs: `sandboxes (FOR UPDATE OF s)` ->
//! `sandbox_migration_claims (FOR UPDATE)` -> `sandbox_k8s_executions (FOR UPDATE)`.

use std::fmt;
use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use thiserror::Error;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{DbError, Executor};

type ClaimErr = MigrationClaimError;
type ClaimResult<T> = Result<T, MigrationClaimError>;

const CLAIM_COLS: &str = "claim_nonce, sandbox_id, claim_generation, status, campaign_id, \
    wave_id, owner_id, source_node_id, source_execution_id, source_execution_generation, \
    source_lifecycle, bound_snapshot_id, bound_local_artifact_id, artifact_bound_at, \
    preferred_cohort_key, preferred_cohort_value, destination_node_id, \
    destination_execution_id, used_fallback, claimed_at, updated_at, settled_at";

macro_rules! claim_sql {
    ($name:ident, $fmt:literal) => {
        static $name: LazyLock<String> = LazyLock::new(|| sql!(format!($fmt, cols = CLAIM_COLS)));
    };
}

macro_rules! claim_outcome {
    ($(#[$meta:meta])* $name:ident { $fresh:ident, $replay:ident }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum $name {
            $fresh(MigrationClaim),
            $replay(MigrationClaim),
        }
        impl $name {
            pub fn into_claim(self) -> MigrationClaim {
                match self {
                    Self::$fresh(c) | Self::$replay(c) => c,
                }
            }
        }
    };
}

claim_sql!(
    SQL_GET_BY_NONCE,
    "SELECT {cols} FROM sandbox_migration_claims WHERE claim_nonce = $1"
);
claim_sql!(
    SQL_LOCK_BY_NONCE,
    "SELECT {cols} FROM sandbox_migration_claims WHERE claim_nonce = $1 FOR UPDATE"
);
claim_sql!(
    SQL_GET_ACTIVE,
    "SELECT {cols} FROM sandbox_migration_claims WHERE active_sandbox_id = $1"
);
claim_sql!(
    SQL_LOCK_ACTIVE,
    "SELECT {cols} FROM sandbox_migration_claims WHERE active_sandbox_id = $1 FOR UPDATE"
);
claim_sql!(
    SQL_LIST_CAMPAIGN_WAVE,
    "SELECT {cols} FROM sandbox_migration_claims WHERE campaign_id = $1 AND wave_id = $2 AND status IN ('claimed', 'artifact_bound') ORDER BY claimed_at ASC, claim_nonce ASC LIMIT $3"
);
claim_sql!(
    SQL_LIST_BY_STATUS,
    "SELECT {cols} FROM sandbox_migration_claims WHERE status = $1 ORDER BY claimed_at ASC, claim_nonce ASC LIMIT $2"
);
claim_sql!(
    SQL_LIST_SOURCE_NODE,
    "SELECT {cols} FROM sandbox_migration_claims WHERE source_node_id = $1 AND status IN ('claimed', 'artifact_bound') ORDER BY claimed_at ASC, claim_nonce ASC LIMIT $2"
);
claim_sql!(
    SQL_INSERT_CLAIM,
    "INSERT INTO sandbox_migration_claims (claim_nonce, sandbox_id, claim_generation, active_sandbox_id, status, campaign_id, wave_id, owner_id, source_node_id, source_execution_id, source_execution_generation, source_lifecycle, preferred_cohort_key, preferred_cohort_value) VALUES ($1, $2, $3, $2, 'claimed', $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING {cols}"
);
claim_sql!(
    SQL_BIND_ARTIFACT,
    "UPDATE sandbox_migration_claims SET status = 'artifact_bound', bound_snapshot_id = $2, bound_local_artifact_id = $3, artifact_bound_at = GREATEST(clock_timestamp(), claimed_at) WHERE claim_nonce = $1 AND status = 'claimed' RETURNING {cols}"
);
claim_sql!(
    SQL_COMPLETE_CLAIM,
    "UPDATE sandbox_migration_claims SET status = 'completed', active_sandbox_id = NULL, destination_node_id = $2, destination_execution_id = $3, used_fallback = $4, settled_at = GREATEST(clock_timestamp(), claimed_at, COALESCE(artifact_bound_at, claimed_at)) WHERE claim_nonce = $1 AND status = 'artifact_bound' RETURNING {cols}"
);
claim_sql!(
    SQL_CANCEL_CLAIM,
    "UPDATE sandbox_migration_claims SET status = 'cancelled', active_sandbox_id = NULL, settled_at = GREATEST(clock_timestamp(), claimed_at, COALESCE(artifact_bound_at, claimed_at)) WHERE claim_nonce = $1 AND status IN ('claimed', 'artifact_bound') RETURNING {cols}"
);

/// Lifecycle status of a row in `sandbox_migration_claims`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClaimStatus {
    Claimed,
    ArtifactBound,
    Completed,
    Cancelled,
}

impl ClaimStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Claimed => "claimed",
            Self::ArtifactBound => "artifact_bound",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
        }
    }

    pub const fn is_active(self) -> bool {
        matches!(self, Self::Claimed | Self::ArtifactBound)
    }

    pub const fn is_settled(self) -> bool {
        !self.is_active()
    }
}

impl TryFrom<&str> for ClaimStatus {
    type Error = ClaimErr;

    fn try_from(value: &str) -> ClaimResult<Self> {
        match value {
            "claimed" => Ok(Self::Claimed),
            "artifact_bound" => Ok(Self::ArtifactBound),
            "completed" => Ok(Self::Completed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(ClaimErr::CorruptRow(format!(
                "unknown claim status '{other}'"
            ))),
        }
    }
}

/// Prior running lifecycle captured on pre-suspension claim enrollment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourceLifecycle {
    Started,
    Paused,
}

impl SourceLifecycle {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Paused => "paused",
        }
    }
}

impl From<SourceLifecycle> for SandboxLifecycle {
    fn from(value: SourceLifecycle) -> Self {
        match value {
            SourceLifecycle::Started => Self::Started,
            SourceLifecycle::Paused => Self::Paused,
        }
    }
}

impl TryFrom<&str> for SourceLifecycle {
    type Error = ClaimErr;

    fn try_from(value: &str) -> ClaimResult<Self> {
        match value {
            "started" => Ok(Self::Started),
            "paused" => Ok(Self::Paused),
            other => Err(ClaimErr::CorruptRow(format!(
                "unknown source_lifecycle '{other}'"
            ))),
        }
    }
}

/// Strictly positive, monotonically increasing per-sandbox claim generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClaimGeneration(i64);

impl ClaimGeneration {
    pub fn new(value: i64) -> ClaimResult<Self> {
        if value <= 0 {
            return Err(ClaimErr::InvalidInput(
                "claim_generation",
                format!("must be positive, got {value}"),
            ));
        }
        Ok(Self(value))
    }

    pub const fn get(self) -> i64 {
        self.0
    }
}

impl fmt::Display for ClaimGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreferredCohort {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactBinding {
    pub snapshot_id: SnapshotId,
    pub local_artifact_id: LocalArtifactId,
    pub bound_at: OffsetDateTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionOutcome {
    pub destination_node_id: NodeId,
    pub destination_execution_id: Uuid,
    pub used_fallback: bool,
}

/// Persisted `sandbox_migration_claims` record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationClaim {
    pub claim_nonce: Uuid,
    pub sandbox_id: SandboxId,
    pub claim_generation: ClaimGeneration,
    pub status: ClaimStatus,
    pub campaign_id: String,
    pub wave_id: String,
    pub owner_id: String,
    pub source_node_id: NodeId,
    pub source_execution_id: Uuid,
    pub source_execution_generation: ExecutionGeneration,
    pub source_lifecycle: SourceLifecycle,
    pub artifact_binding: Option<ArtifactBinding>,
    pub preferred_cohort: Option<PreferredCohort>,
    pub completion: Option<CompletionOutcome>,
    pub claimed_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub settled_at: Option<OffsetDateTime>,
}

impl MigrationClaim {
    pub const fn is_active(&self) -> bool {
        self.status.is_active()
    }

    pub const fn is_settled(&self) -> bool {
        self.status.is_settled()
    }

    pub fn fence(&self) -> ClaimFence<'_> {
        ClaimFence {
            claim_nonce: self.claim_nonce,
            sandbox_id: self.sandbox_id,
            claim_generation: self.claim_generation,
            owner_id: &self.owner_id,
        }
    }
}

/// Fencing token required by every claim-progressing or settling mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimFence<'a> {
    pub claim_nonce: Uuid,
    pub sandbox_id: SandboxId,
    pub claim_generation: ClaimGeneration,
    pub owner_id: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrollClaimRequest<'a> {
    pub claim_nonce: Uuid,
    pub sandbox_id: SandboxId,
    pub campaign_id: &'a str,
    pub wave_id: &'a str,
    pub owner_id: &'a str,
    pub source_node_id: NodeId,
    pub source_execution_id: Uuid,
    pub source_execution_generation: ExecutionGeneration,
    pub preferred_cohort: Option<(&'a str, &'a str)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindArtifactRequest {
    pub snapshot_id: SnapshotId,
    pub local_artifact_id: LocalArtifactId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompleteClaimRequest {
    pub destination_node_id: NodeId,
    pub destination_execution_id: Uuid,
    pub used_fallback: bool,
}

claim_outcome!(
    /// Result of [`enroll`].
    EnrollOutcome {
        Enrolled,
        AlreadyEnrolled
    }
);
claim_outcome!(
    /// Result of [`bind_artifact`].
    BindArtifactOutcome {
        Bound,
        AlreadyBound
    }
);
claim_outcome!(
    /// Result of [`complete`].
    CompleteClaimOutcome {
        Completed,
        AlreadyCompleted
    }
);
claim_outcome!(
    /// Result of [`cancel`] or [`release_uncommitted_source_suspend_and_cancel`].
    CancelClaimOutcome {
        Cancelled,
        AlreadyCancelled
    }
);

/// Result of [`claim_source_suspend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceSuspendOwnership {
    Claimed {
        lifecycle_changed_at: OffsetDateTime,
    },
    AlreadyOwned {
        lifecycle_changed_at: OffsetDateTime,
    },
}

impl SourceSuspendOwnership {
    pub const fn lifecycle_changed_at(self) -> OffsetDateTime {
        match self {
            Self::Claimed {
                lifecycle_changed_at,
            }
            | Self::AlreadyOwned {
                lifecycle_changed_at,
            } => lifecycle_changed_at,
        }
    }
}

/// Read-only authorization check for a caller attempting an operation on a sandbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperationAdmission {
    NoActiveClaim,
    AuthorizedOwner(Box<MigrationClaim>),
    BlockedByActiveClaim {
        active_claim_nonce: Uuid,
        active_claim_generation: ClaimGeneration,
        active_owner_id: String,
    },
}

#[derive(Debug, Error)]
pub enum MigrationClaimError {
    #[error("invalid {0}: {1}")]
    InvalidInput(&'static str, String),
    #[error("sandbox {0} not found")]
    SandboxNotFound(SandboxId),
    #[error("migration claim {0} not found")]
    ClaimNotFound(Uuid),
    #[error(
        "sandbox {sandbox_id} already has active claim {existing_claim_nonce} (gen {existing_claim_generation}, owner '{existing_owner_id}')"
    )]
    AlreadyClaimed {
        sandbox_id: SandboxId,
        existing_claim_nonce: Uuid,
        existing_owner_id: String,
        existing_claim_generation: ClaimGeneration,
    },
    #[error("claim {0} idempotency conflict: {1}")]
    IdempotencyConflict(Uuid, &'static str),
    #[error("claim {claim_nonce} has status {actual:?}, expected {expected}")]
    InvalidClaimStatus {
        claim_nonce: Uuid,
        actual: ClaimStatus,
        expected: &'static str,
    },
    #[error("sandbox {0} has an active v1 evacuation_restore_target marker")]
    EvacuationMarkerActive(SandboxId),
    #[error("sandbox {0} has an unsettled runtime upgrade dispatch")]
    RuntimeUpgradeDispatchActive(SandboxId),
    #[error("sandbox {0} active_node_id is {2:?}, expected {1}")]
    SourceNodeMismatch(SandboxId, NodeId, Option<NodeId>),
    #[error("source execution {1} (gen {2}) is stale or not live for sandbox {0}")]
    StaleSourceExecution(SandboxId, Uuid, ExecutionGeneration),
    #[error("concurrent suspend backup already registered for sandbox {0} gen {1}")]
    ConcurrentSuspendInProgress(SandboxId, ExecutionGeneration),
    #[error("claim {0} belongs to sandbox {2}, not {1}")]
    SandboxMismatch(Uuid, SandboxId, SandboxId),
    #[error("stale generation for claim {0}: provided {1}, actual {2}")]
    StaleClaimGeneration(Uuid, ClaimGeneration, ClaimGeneration),
    #[error("claim {0} is owned by '{2}', not '{1}'")]
    WrongOwner(Uuid, String, String),
    #[error("sandbox {0} lifecycle '{1}' does not hold migration suspend ownership")]
    SourceSuspendNotOwned(SandboxId, String),
    #[error("sandbox {0} reached 'suspended' without migration artifact binding for claim {1}")]
    AmbiguousOrUnownedSuspend(SandboxId, Uuid),
    #[error("sandbox {0} lifecycle '{1}' is not eligible (expected {2})")]
    InvalidSandboxLifecycle(SandboxId, String, &'static str),
    #[error("sandbox {0} committed local artifact does not match requested binding")]
    CommittedArtifactMismatch(SandboxId),
    #[error("snapshot {0} is not eligible for migration claim binding: {1}")]
    ArtifactNotEligible(SnapshotId, &'static str),
    #[error("claim {0} completion rejected: {1}")]
    InvalidCompletion(Uuid, &'static str),
    #[error("corrupt sandbox_migration_claims row: {0}")]
    CorruptRow(String),
    #[error(transparent)]
    Db(#[from] DbError),
}

impl From<sqlx::Error> for MigrationClaimError {
    fn from(err: sqlx::Error) -> Self {
        Self::Db(DbError::from(err))
    }
}

#[derive(sqlx::FromRow)]
struct ClaimRow {
    claim_nonce: Uuid,
    sandbox_id: SandboxId,
    claim_generation: i64,
    status: String,
    campaign_id: String,
    wave_id: String,
    owner_id: String,
    source_node_id: NodeId,
    source_execution_id: Uuid,
    source_execution_generation: i64,
    source_lifecycle: String,
    bound_snapshot_id: Option<SnapshotId>,
    bound_local_artifact_id: Option<LocalArtifactId>,
    artifact_bound_at: Option<OffsetDateTime>,
    preferred_cohort_key: Option<String>,
    preferred_cohort_value: Option<String>,
    destination_node_id: Option<NodeId>,
    destination_execution_id: Option<Uuid>,
    used_fallback: Option<bool>,
    claimed_at: OffsetDateTime,
    updated_at: OffsetDateTime,
    settled_at: Option<OffsetDateTime>,
}

impl TryFrom<ClaimRow> for MigrationClaim {
    type Error = ClaimErr;

    fn try_from(r: ClaimRow) -> ClaimResult<Self> {
        let bad = |m: &str| ClaimErr::CorruptRow(m.into());
        let src_gen = ExecutionGeneration::new(r.source_execution_generation)
            .map_err(|_| bad("non-positive source_execution_generation"))?;
        let artifact_binding = match (
            r.bound_snapshot_id,
            r.bound_local_artifact_id,
            r.artifact_bound_at,
        ) {
            (Some(snapshot_id), Some(local_artifact_id), Some(bound_at)) => Some(ArtifactBinding {
                snapshot_id,
                local_artifact_id,
                bound_at,
            }),
            (None, None, None) => None,
            _ => return Err(bad("partial artifact binding columns")),
        };
        let preferred_cohort = match (r.preferred_cohort_key, r.preferred_cohort_value) {
            (Some(key), Some(value)) => Some(PreferredCohort { key, value }),
            (None, None) => None,
            _ => return Err(bad("partial preferred_cohort columns")),
        };
        let completion = match (
            r.destination_node_id,
            r.destination_execution_id,
            r.used_fallback,
        ) {
            (Some(destination_node_id), Some(destination_execution_id), Some(used_fallback)) => {
                Some(CompletionOutcome {
                    destination_node_id,
                    destination_execution_id,
                    used_fallback,
                })
            }
            (None, None, None) => None,
            _ => return Err(bad("partial completion outcome columns")),
        };
        Ok(Self {
            claim_nonce: r.claim_nonce,
            sandbox_id: r.sandbox_id,
            claim_generation: ClaimGeneration::new(r.claim_generation)?,
            status: ClaimStatus::try_from(r.status.as_str())?,
            campaign_id: r.campaign_id,
            wave_id: r.wave_id,
            owner_id: r.owner_id,
            source_node_id: r.source_node_id,
            source_execution_id: r.source_execution_id,
            source_execution_generation: src_gen,
            source_lifecycle: SourceLifecycle::try_from(r.source_lifecycle.as_str())?,
            artifact_binding,
            preferred_cohort,
            completion,
            claimed_at: r.claimed_at,
            updated_at: r.updated_at,
            settled_at: r.settled_at,
        })
    }
}

#[derive(sqlx::FromRow)]
struct LockedSandboxRow {
    lifecycle: String,
    active_node_id: Option<NodeId>,
    active_k8s_node_name: Option<String>,
    evacuation_restore_target: Option<String>,
    current_local_artifact_id: Option<LocalArtifactId>,
    current_local_artifact_kind: Option<String>,
    current_local_artifact_origin: Option<String>,
    lifecycle_changed_at: OffsetDateTime,
    created_at: OffsetDateTime,
}

#[derive(sqlx::FromRow)]
struct LockedExecutionRow {
    generation: i64,
    state: String,
    active: bool,
    k8s_node_name: Option<String>,
}

#[derive(sqlx::FromRow)]
struct SnapshotCandidateRow {
    sandbox_id: SandboxId,
    snapshot_type: String,
    state: String,
    source_node_id: Option<NodeId>,
    local_artifact_id: Option<LocalArtifactId>,
    artifact_kind: Option<String>,
    artifact_origin: Option<String>,
    generation: Option<i64>,
    timestamp: OffsetDateTime,
    has_live_location: bool,
    has_newer_full_or_creating: bool,
}

fn validate_non_blank(field: &'static str, value: &str) -> ClaimResult<()> {
    if value.trim().is_empty() {
        return Err(ClaimErr::InvalidInput(
            field,
            "must not be empty or whitespace".into(),
        ));
    }
    Ok(())
}

fn validate_limit(limit: i64) -> ClaimResult<()> {
    if limit <= 0 {
        return Err(ClaimErr::InvalidInput(
            "limit",
            format!("must be positive, got {limit}"),
        ));
    }
    Ok(())
}

fn claim_query(
    sql: &'static LazyLock<String>,
) -> sqlx::query::QueryAs<'static, sqlx::Postgres, ClaimRow, sqlx::postgres::PgArguments> {
    sqlx::query_as::<_, ClaimRow>(sqlx::AssertSqlSafe(sql.as_str()))
}

fn parse_rows(rows: Vec<ClaimRow>) -> ClaimResult<Vec<MigrationClaim>> {
    rows.into_iter().map(MigrationClaim::try_from).collect()
}

fn validate_fence(claim: &MigrationClaim, fence: &ClaimFence<'_>) -> ClaimResult<()> {
    validate_non_blank("owner_id", fence.owner_id)?;
    if claim.sandbox_id != fence.sandbox_id {
        return Err(ClaimErr::SandboxMismatch(
            claim.claim_nonce,
            fence.sandbox_id,
            claim.sandbox_id,
        ));
    }
    if claim.claim_generation != fence.claim_generation {
        return Err(ClaimErr::StaleClaimGeneration(
            claim.claim_nonce,
            fence.claim_generation,
            claim.claim_generation,
        ));
    }
    if claim.owner_id != fence.owner_id {
        return Err(ClaimErr::WrongOwner(
            claim.claim_nonce,
            fence.owner_id.into(),
            claim.owner_id.clone(),
        ));
    }
    Ok(())
}

fn require_status(claim: &MigrationClaim, expected: ClaimStatus) -> ClaimResult<()> {
    if claim.status != expected {
        return Err(ClaimErr::InvalidClaimStatus {
            claim_nonce: claim.claim_nonce,
            actual: claim.status,
            expected: expected.as_str(),
        });
    }
    Ok(())
}

fn require_source_node(
    sandbox: &LockedSandboxRow,
    sandbox_id: SandboxId,
    expected: NodeId,
) -> ClaimResult<()> {
    if sandbox.active_node_id != Some(expected) {
        return Err(ClaimErr::SourceNodeMismatch(
            sandbox_id,
            expected,
            sandbox.active_node_id,
        ));
    }
    Ok(())
}

fn node_name_conflicts(active: Option<&str>, exec: Option<&str>) -> bool {
    matches!((active, exec), (Some(a), Some(e)) if a != e)
}

async fn lock_sandbox<C>(tx: &mut C, sandbox_id: SandboxId) -> ClaimResult<Option<LockedSandboxRow>>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_as::<_, LockedSandboxRow>(sql!(
        "SELECT s.lifecycle, s.active_node_id, nk.k8s_node_name AS active_k8s_node_name,
                s.evacuation_restore_target, s.current_local_artifact_id,
                s.current_local_artifact_kind, s.current_local_artifact_origin,
                s.lifecycle_changed_at, s.created_at
           FROM sandboxes s LEFT JOIN node_k8s nk ON nk.node_id = s.active_node_id
          WHERE s.id = $1 FOR UPDATE OF s"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

async fn lock_execution<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    execution_id: Uuid,
) -> ClaimResult<Option<LockedExecutionRow>>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_as::<_, LockedExecutionRow>(sql!(
        "SELECT generation, state, active, k8s_node_name FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND id = $2 FOR UPDATE"
    ))
    .bind(sandbox_id)
    .bind(execution_id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

async fn verify_live_source_execution<C>(
    tx: &mut C,
    sandbox: &LockedSandboxRow,
    sandbox_id: SandboxId,
    exec_id: Uuid,
    exec_gen: ExecutionGeneration,
    allow_suspended: bool,
) -> ClaimResult<LockedExecutionRow>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let stale = || ClaimErr::StaleSourceExecution(sandbox_id, exec_id, exec_gen);
    let exec = lock_execution(tx, sandbox_id, exec_id)
        .await?
        .ok_or_else(stale)?;
    let has_successor: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation > $2)"
    ))
    .bind(sandbox_id)
    .bind(exec_gen.get())
    .fetch_one(tx.into_sqlx())
    .await?;
    let state_ok = exec.state == "running" || (allow_suspended && exec.state == "suspended");
    if !exec.active
        || !state_ok
        || exec.generation != exec_gen.get()
        || node_name_conflicts(
            sandbox.active_k8s_node_name.as_deref(),
            exec.k8s_node_name.as_deref(),
        )
        || has_successor
    {
        return Err(stale());
    }
    Ok(exec)
}

async fn ensure_no_suspend_snapshot<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    source_node_id: NodeId,
    exec_gen: ExecutionGeneration,
    since: OffsetDateTime,
) -> ClaimResult<()>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let registered: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1 FROM snapshots sn
              WHERE sn.sandbox_id = $1 AND sn.type = 'full' AND sn.state IN ('creating', 'ready')
                AND (sn.artifact_origin IS NULL OR sn.artifact_origin = 'suspend')
                AND (sn.generation = $2 OR (sn.generation IS NULL AND sn.source_node_id = $3 AND sn.timestamp >= $4))
         )"
    ))
    .bind(sandbox_id)
    .bind(exec_gen.get())
    .bind(source_node_id)
    .bind(since)
    .fetch_one(tx.into_sqlx())
    .await?;
    if registered {
        return Err(ClaimErr::ConcurrentSuspendInProgress(sandbox_id, exec_gen));
    }
    Ok(())
}

async fn lock_claim_by_nonce<C>(
    tx: &mut C,
    claim_nonce: Uuid,
) -> ClaimResult<Option<MigrationClaim>>
where
    for<'a> &'a mut C: Executor<'a>,
{
    claim_query(&SQL_LOCK_BY_NONCE)
        .bind(claim_nonce)
        .fetch_optional(tx.into_sqlx())
        .await?
        .map(MigrationClaim::try_from)
        .transpose()
}

async fn lock_sandbox_and_fenced_claim<C>(
    tx: &mut C,
    fence: &ClaimFence<'_>,
) -> ClaimResult<(Option<LockedSandboxRow>, MigrationClaim)>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let sandbox = lock_sandbox(tx, fence.sandbox_id).await?;
    let claim = lock_claim_by_nonce(tx, fence.claim_nonce)
        .await?
        .ok_or(ClaimErr::ClaimNotFound(fence.claim_nonce))?;
    validate_fence(&claim, fence)?;
    Ok((sandbox, claim))
}

async fn exec_cancel_claim<C>(tx: &mut C, claim_nonce: Uuid) -> ClaimResult<CancelClaimOutcome>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let row = claim_query(&SQL_CANCEL_CLAIM)
        .bind(claim_nonce)
        .fetch_one(tx.into_sqlx())
        .await?;
    Ok(CancelClaimOutcome::Cancelled(MigrationClaim::try_from(
        row,
    )?))
}

fn validate_snapshot_candidate(
    snapshot: Option<SnapshotCandidateRow>,
    claim: &MigrationClaim,
    sandbox: &LockedSandboxRow,
    req: &BindArtifactRequest,
) -> ClaimResult<()> {
    let err = |reason: &'static str| ClaimErr::ArtifactNotEligible(req.snapshot_id, reason);
    let s = snapshot.ok_or_else(|| err("snapshot row not found"))?;
    let bad = if s.sandbox_id != claim.sandbox_id {
        Some("snapshot belongs to a different sandbox")
    } else if s.local_artifact_id != Some(req.local_artifact_id) {
        Some("snapshot local_artifact_id does not match")
    } else if s.snapshot_type != "full" || s.artifact_kind.as_deref() != Some("full") {
        Some("snapshot is not a full artifact")
    } else if s.artifact_origin.as_deref() != Some(ArtifactOrigin::Suspend.as_str()) {
        Some("snapshot artifact_origin is not suspend")
    } else if s.state != "ready" {
        Some("snapshot is not ready")
    } else if s.source_node_id != Some(claim.source_node_id) {
        Some("snapshot source_node_id does not match claimed source node")
    } else if s.generation != Some(claim.source_execution_generation.get()) {
        Some("snapshot execution generation does not match claimed source execution")
    } else if s.timestamp < sandbox.lifecycle_changed_at || s.timestamp < claim.claimed_at {
        Some("snapshot predates migration suspend ownership")
    } else if !s.has_live_location {
        Some("snapshot has no live durable storage location")
    } else if s.has_newer_full_or_creating {
        Some("a newer full or creating snapshot supersedes this artifact")
    } else {
        None
    };
    bad.map_or(Ok(()), |reason| Err(err(reason)))
}

/// Read any claim (active or settled) by its unique `claim_nonce`.
pub async fn get_by_nonce(
    executor: impl Executor<'_>,
    claim_nonce: Uuid,
) -> ClaimResult<Option<MigrationClaim>> {
    claim_query(&SQL_GET_BY_NONCE)
        .bind(claim_nonce)
        .fetch_optional(executor.into_sqlx())
        .await?
        .map(MigrationClaim::try_from)
        .transpose()
}

/// Read the currently active (`claimed` or `artifact_bound`) claim for `sandbox_id`.
pub async fn get_active(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> ClaimResult<Option<MigrationClaim>> {
    claim_query(&SQL_GET_ACTIVE)
        .bind(sandbox_id)
        .fetch_optional(executor.into_sqlx())
        .await?
        .map(MigrationClaim::try_from)
        .transpose()
}

/// Evaluate whether `caller_fence` is admitted to operate on `sandbox_id`.
pub async fn authorize_operation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    caller_fence: Option<&ClaimFence<'_>>,
) -> ClaimResult<OperationAdmission> {
    let Some(active) = get_active(executor, sandbox_id).await? else {
        return Ok(OperationAdmission::NoActiveClaim);
    };
    if caller_fence.is_some_and(|f| *f == active.fence()) {
        return Ok(OperationAdmission::AuthorizedOwner(Box::new(active)));
    }
    Ok(OperationAdmission::BlockedByActiveClaim {
        active_claim_nonce: active.claim_nonce,
        active_claim_generation: active.claim_generation,
        active_owner_id: active.owner_id,
    })
}

/// Return the highest `claim_generation` ever allocated for `sandbox_id`, if any.
pub async fn latest_claim_generation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> ClaimResult<Option<ClaimGeneration>> {
    let max_gen: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT MAX(claim_generation) FROM sandbox_migration_claims WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?;
    max_gen.map(ClaimGeneration::new).transpose()
}

/// List active claims for a `(campaign_id, wave_id)` ordered by `claimed_at ASC`.
pub async fn list_active_for_campaign_wave(
    executor: impl Executor<'_>,
    campaign_id: &str,
    wave_id: &str,
    limit: i64,
) -> ClaimResult<Vec<MigrationClaim>> {
    validate_non_blank("campaign_id", campaign_id)?;
    validate_non_blank("wave_id", wave_id)?;
    validate_limit(limit)?;
    parse_rows(
        claim_query(&SQL_LIST_CAMPAIGN_WAVE)
            .bind(campaign_id)
            .bind(wave_id)
            .bind(limit)
            .fetch_all(executor.into_sqlx())
            .await?,
    )
}

/// List active claims in a specific active status (`Claimed` or `ArtifactBound`).
pub async fn list_active_by_status(
    executor: impl Executor<'_>,
    status: ClaimStatus,
    limit: i64,
) -> ClaimResult<Vec<MigrationClaim>> {
    if !status.is_active() {
        return Err(ClaimErr::InvalidInput(
            "status",
            format!("must be active, got '{}'", status.as_str()),
        ));
    }
    validate_limit(limit)?;
    parse_rows(
        claim_query(&SQL_LIST_BY_STATUS)
            .bind(status.as_str())
            .bind(limit)
            .fetch_all(executor.into_sqlx())
            .await?,
    )
}

/// List active claims whose `source_node_id` matches `source_node_id`.
pub async fn list_active_for_source_node(
    executor: impl Executor<'_>,
    source_node_id: NodeId,
    limit: i64,
) -> ClaimResult<Vec<MigrationClaim>> {
    validate_limit(limit)?;
    parse_rows(
        claim_query(&SQL_LIST_SOURCE_NODE)
            .bind(source_node_id)
            .bind(limit)
            .fetch_all(executor.into_sqlx())
            .await?,
    )
}

/// Enroll an exclusive pre-suspension migration claim for a live running sandbox.
pub async fn enroll<C>(tx: &mut C, req: &EnrollClaimRequest<'_>) -> ClaimResult<EnrollOutcome>
where
    for<'a> &'a mut C: Executor<'a>,
{
    validate_non_blank("campaign_id", req.campaign_id)?;
    validate_non_blank("wave_id", req.wave_id)?;
    validate_non_blank("owner_id", req.owner_id)?;
    if let Some((key, value)) = req.preferred_cohort {
        validate_non_blank("preferred_cohort_key", key)?;
        validate_non_blank("preferred_cohort_value", value)?;
    }

    let sandbox = lock_sandbox(tx, req.sandbox_id).await?;
    if let Some(existing) = lock_claim_by_nonce(tx, req.claim_nonce).await? {
        if existing.is_settled() {
            return Err(ClaimErr::InvalidClaimStatus {
                claim_nonce: req.claim_nonce,
                actual: existing.status,
                expected: "active (settled claims cannot be resurrected)",
            });
        }
        let expected_cohort = req.preferred_cohort.map(|(k, v)| PreferredCohort {
            key: k.into(),
            value: v.into(),
        });
        let matches = existing.sandbox_id == req.sandbox_id
            && existing.campaign_id == req.campaign_id
            && existing.wave_id == req.wave_id
            && existing.owner_id == req.owner_id
            && existing.source_node_id == req.source_node_id
            && existing.source_execution_id == req.source_execution_id
            && existing.source_execution_generation == req.source_execution_generation
            && existing.preferred_cohort == expected_cohort;
        return if matches {
            Ok(EnrollOutcome::AlreadyEnrolled(existing))
        } else {
            Err(ClaimErr::IdempotencyConflict(
                req.claim_nonce,
                "claim_nonce already exists with different parameters",
            ))
        };
    }

    let sandbox = sandbox.ok_or(ClaimErr::SandboxNotFound(req.sandbox_id))?;
    if let Some(active) = claim_query(&SQL_LOCK_ACTIVE)
        .bind(req.sandbox_id)
        .fetch_optional(tx.into_sqlx())
        .await?
        .map(MigrationClaim::try_from)
        .transpose()?
    {
        return Err(ClaimErr::AlreadyClaimed {
            sandbox_id: req.sandbox_id,
            existing_claim_nonce: active.claim_nonce,
            existing_owner_id: active.owner_id,
            existing_claim_generation: active.claim_generation,
        });
    }
    if sandbox.evacuation_restore_target.is_some() {
        return Err(ClaimErr::EvacuationMarkerActive(req.sandbox_id));
    }
    let has_upgrade: bool = sqlx::query_scalar(sql!(
        "SELECT EXISTS (SELECT 1 FROM sandbox_runtime_upgrade_dispatches WHERE sandbox_id = $1 AND settled_at IS NULL)"
    ))
    .bind(req.sandbox_id)
    .fetch_one(tx.into_sqlx())
    .await?;
    if has_upgrade {
        return Err(ClaimErr::RuntimeUpgradeDispatchActive(req.sandbox_id));
    }

    let source_lifecycle = match sandbox.lifecycle.as_str() {
        "started" => SourceLifecycle::Started,
        "paused" => SourceLifecycle::Paused,
        _ => {
            return Err(ClaimErr::InvalidSandboxLifecycle(
                req.sandbox_id,
                sandbox.lifecycle,
                "'started' or 'paused'",
            ));
        }
    };
    require_source_node(&sandbox, req.sandbox_id, req.source_node_id)?;
    verify_live_source_execution(
        tx,
        &sandbox,
        req.sandbox_id,
        req.source_execution_id,
        req.source_execution_generation,
        false,
    )
    .await?;
    ensure_no_suspend_snapshot(
        tx,
        req.sandbox_id,
        req.source_node_id,
        req.source_execution_generation,
        sandbox.lifecycle_changed_at.max(sandbox.created_at),
    )
    .await?;

    let next_gen: i64 = sqlx::query_scalar(sql!(
        "SELECT COALESCE(MAX(claim_generation), 0) + 1 FROM sandbox_migration_claims WHERE sandbox_id = $1"
    ))
    .bind(req.sandbox_id)
    .fetch_one(tx.into_sqlx())
    .await?;

    let (cohort_key, cohort_val) = req.preferred_cohort.unzip();
    let row = claim_query(&SQL_INSERT_CLAIM)
        .bind(req.claim_nonce)
        .bind(req.sandbox_id)
        .bind(next_gen)
        .bind(req.campaign_id)
        .bind(req.wave_id)
        .bind(req.owner_id)
        .bind(req.source_node_id)
        .bind(req.source_execution_id)
        .bind(req.source_execution_generation.get())
        .bind(source_lifecycle.as_str())
        .bind(cohort_key)
        .bind(cohort_val)
        .fetch_one(tx.into_sqlx())
        .await?;
    Ok(EnrollOutcome::Enrolled(MigrationClaim::try_from(row)?))
}

/// Pre-drain source ownership handshake: transition `sandboxes.lifecycle` from
/// `source_lifecycle` to `suspending` under the fenced active claim.
pub async fn claim_source_suspend<C>(
    tx: &mut C,
    fence: &ClaimFence<'_>,
) -> ClaimResult<SourceSuspendOwnership>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (sandbox, claim) = lock_sandbox_and_fenced_claim(tx, fence).await?;
    let sandbox = sandbox.ok_or(ClaimErr::SandboxNotFound(fence.sandbox_id))?;
    require_status(&claim, ClaimStatus::Claimed)?;
    verify_live_source_execution(
        tx,
        &sandbox,
        claim.sandbox_id,
        claim.source_execution_id,
        claim.source_execution_generation,
        false,
    )
    .await?;
    require_source_node(&sandbox, claim.sandbox_id, claim.source_node_id)?;

    if sandbox.lifecycle == SandboxLifecycle::Suspending.as_str() {
        return Ok(SourceSuspendOwnership::AlreadyOwned {
            lifecycle_changed_at: sandbox.lifecycle_changed_at,
        });
    }
    if sandbox.lifecycle != claim.source_lifecycle.as_str() {
        return Err(ClaimErr::InvalidSandboxLifecycle(
            claim.sandbox_id,
            sandbox.lifecycle,
            claim.source_lifecycle.as_str(),
        ));
    }
    ensure_no_suspend_snapshot(
        tx,
        claim.sandbox_id,
        claim.source_node_id,
        claim.source_execution_generation,
        sandbox.lifecycle_changed_at.max(sandbox.created_at),
    )
    .await?;

    let lifecycle_changed_at: OffsetDateTime = sqlx::query_scalar(sql!(
        "UPDATE sandboxes SET lifecycle = 'suspending'
          WHERE id = $1 AND lifecycle = $2 AND active_node_id = $3
      RETURNING lifecycle_changed_at"
    ))
    .bind(claim.sandbox_id)
    .bind(claim.source_lifecycle.as_str())
    .bind(claim.source_node_id)
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(SourceSuspendOwnership::Claimed {
        lifecycle_changed_at,
    })
}

/// Bind a verified durable migration suspend artifact to an active fenced claim
/// and commit the suspend marker on `sandboxes` and `sandbox_k8s_executions`.
pub async fn bind_artifact<C>(
    tx: &mut C,
    fence: &ClaimFence<'_>,
    req: &BindArtifactRequest,
) -> ClaimResult<BindArtifactOutcome>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (sandbox, claim) = lock_sandbox_and_fenced_claim(tx, fence).await?;
    let sandbox = sandbox.ok_or(ClaimErr::SandboxNotFound(fence.sandbox_id))?;

    if claim.status == ClaimStatus::ArtifactBound {
        return if claim.artifact_binding.as_ref().is_some_and(|b| {
            b.snapshot_id == req.snapshot_id && b.local_artifact_id == req.local_artifact_id
        }) {
            Ok(BindArtifactOutcome::AlreadyBound(claim))
        } else {
            Err(ClaimErr::IdempotencyConflict(
                fence.claim_nonce,
                "claim is already bound to a different artifact",
            ))
        };
    }
    require_status(&claim, ClaimStatus::Claimed)?;

    match sandbox.lifecycle.as_str() {
        "suspending" => {}
        "suspended" => {
            return Err(ClaimErr::AmbiguousOrUnownedSuspend(
                claim.sandbox_id,
                claim.claim_nonce,
            ));
        }
        "started" | "paused" => {
            return Err(ClaimErr::SourceSuspendNotOwned(
                claim.sandbox_id,
                sandbox.lifecycle,
            ));
        }
        _ => {
            return Err(ClaimErr::InvalidSandboxLifecycle(
                claim.sandbox_id,
                sandbox.lifecycle,
                "suspending",
            ));
        }
    }
    require_source_node(&sandbox, claim.sandbox_id, claim.source_node_id)?;
    let exec = verify_live_source_execution(
        tx,
        &sandbox,
        claim.sandbox_id,
        claim.source_execution_id,
        claim.source_execution_generation,
        true,
    )
    .await?;

    if exec.state == "suspended"
        && sandbox.current_local_artifact_id.is_some()
        && (sandbox.current_local_artifact_id != Some(req.local_artifact_id)
            || sandbox.current_local_artifact_kind.as_deref() != Some(ArtifactKind::Full.as_str())
            || sandbox.current_local_artifact_origin.as_deref()
                != Some(ArtifactOrigin::Suspend.as_str()))
    {
        return Err(ClaimErr::CommittedArtifactMismatch(claim.sandbox_id));
    }

    let snapshot = sqlx::query_as::<_, SnapshotCandidateRow>(sql!(
        "SELECT sn.sandbox_id, sn.type AS snapshot_type, sn.state, sn.source_node_id,
                sn.local_artifact_id, sn.artifact_kind, sn.artifact_origin, sn.generation, sn.timestamp,
                EXISTS (SELECT 1 FROM snapshot_storage_locations l WHERE l.snapshot_id = sn.id AND l.orphaned_at IS NULL) AS has_live_location,
                EXISTS (SELECT 1 FROM snapshots newer WHERE newer.sandbox_id = sn.sandbox_id AND newer.id <> sn.id AND newer.timestamp >= sn.timestamp AND (newer.state = 'creating' OR newer.type = 'full')) AS has_newer_full_or_creating
           FROM snapshots sn WHERE sn.id = $1"
    ))
    .bind(req.snapshot_id)
    .fetch_optional(tx.into_sqlx())
    .await?;
    validate_snapshot_candidate(snapshot, &claim, &sandbox, req)?;

    if exec.state == "running" {
        let updated = sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET state = 'suspended'
              WHERE sandbox_id = $1 AND id = $2 AND active AND state = 'running'"
        ))
        .bind(claim.sandbox_id)
        .bind(claim.source_execution_id)
        .execute(tx.into_sqlx())
        .await?;
        if updated.rows_affected() != 1 {
            return Err(ClaimErr::StaleSourceExecution(
                claim.sandbox_id,
                claim.source_execution_id,
                claim.source_execution_generation,
            ));
        }
    }

    let sandbox_updated = sqlx::query(sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend'
          WHERE id = $1 AND lifecycle = 'suspending'"
    ))
    .bind(claim.sandbox_id)
    .bind(req.local_artifact_id)
    .execute(tx.into_sqlx())
    .await?;
    if sandbox_updated.rows_affected() != 1 {
        return Err(ClaimErr::InvalidSandboxLifecycle(
            claim.sandbox_id,
            sandbox.lifecycle,
            "suspending",
        ));
    }

    let row = claim_query(&SQL_BIND_ARTIFACT)
        .bind(claim.claim_nonce)
        .bind(req.snapshot_id)
        .bind(req.local_artifact_id)
        .fetch_one(tx.into_sqlx())
        .await?;
    Ok(BindArtifactOutcome::Bound(MigrationClaim::try_from(row)?))
}

/// Explicitly complete an `artifact_bound` claim after the sandbox is live on a
/// non-source destination node and execution.
pub async fn complete<C>(
    tx: &mut C,
    fence: &ClaimFence<'_>,
    req: &CompleteClaimRequest,
) -> ClaimResult<CompleteClaimOutcome>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (sandbox, claim) = lock_sandbox_and_fenced_claim(tx, fence).await?;
    if claim.status == ClaimStatus::Completed {
        let expected = CompletionOutcome {
            destination_node_id: req.destination_node_id,
            destination_execution_id: req.destination_execution_id,
            used_fallback: req.used_fallback,
        };
        return if claim.completion.as_ref() == Some(&expected) {
            Ok(CompleteClaimOutcome::AlreadyCompleted(claim))
        } else {
            Err(ClaimErr::IdempotencyConflict(
                fence.claim_nonce,
                "claim is already completed with a different outcome",
            ))
        };
    }
    require_status(&claim, ClaimStatus::ArtifactBound)?;

    let invalid = |reason: &'static str| ClaimErr::InvalidCompletion(claim.claim_nonce, reason);
    if req.destination_node_id == claim.source_node_id {
        return Err(invalid(
            "destination_node_id must differ from source_node_id",
        ));
    }
    if req.destination_execution_id == claim.source_execution_id {
        return Err(invalid(
            "destination_execution_id must differ from source_execution_id",
        ));
    }
    if req.used_fallback && claim.preferred_cohort.is_none() {
        return Err(invalid(
            "used_fallback=true requires a preferred_cohort on the claim",
        ));
    }

    let sandbox = sandbox.ok_or(ClaimErr::SandboxNotFound(claim.sandbox_id))?;
    if sandbox.active_node_id != Some(req.destination_node_id) {
        return Err(invalid(
            "sandbox active_node_id does not match destination_node_id",
        ));
    }
    if sandbox.lifecycle != claim.source_lifecycle.as_str() {
        return Err(invalid(
            "sandbox has not restored to its prior running source_lifecycle",
        ));
    }
    let dest_exec = lock_execution(tx, claim.sandbox_id, req.destination_execution_id)
        .await?
        .ok_or_else(|| invalid("destination execution row not found"))?;
    if !dest_exec.active
        || dest_exec.state != "running"
        || dest_exec.generation <= claim.source_execution_generation.get()
        || node_name_conflicts(
            sandbox.active_k8s_node_name.as_deref(),
            dest_exec.k8s_node_name.as_deref(),
        )
    {
        return Err(invalid(
            "destination execution is not an active running successor on destination node",
        ));
    }

    let row = claim_query(&SQL_COMPLETE_CLAIM)
        .bind(claim.claim_nonce)
        .bind(req.destination_node_id)
        .bind(req.destination_execution_id)
        .bind(req.used_fallback)
        .fetch_one(tx.into_sqlx())
        .await?;
    Ok(CompleteClaimOutcome::Completed(MigrationClaim::try_from(
        row,
    )?))
}

/// Safely cancel an active claim when no transient transition (`suspending` or
/// `restoring`) is in flight on `sandboxes`.
pub async fn cancel<C>(tx: &mut C, fence: &ClaimFence<'_>) -> ClaimResult<CancelClaimOutcome>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (sandbox, claim) = lock_sandbox_and_fenced_claim(tx, fence).await?;
    if claim.status == ClaimStatus::Cancelled {
        return Ok(CancelClaimOutcome::AlreadyCancelled(claim));
    }
    if !claim.is_active() {
        return Err(ClaimErr::InvalidClaimStatus {
            claim_nonce: claim.claim_nonce,
            actual: claim.status,
            expected: "'claimed' or 'artifact_bound'",
        });
    }
    if let Some(sandbox) = sandbox
        && matches!(sandbox.lifecycle.as_str(), "suspending" | "restoring")
    {
        return Err(ClaimErr::InvalidSandboxLifecycle(
            claim.sandbox_id,
            sandbox.lifecycle,
            "non-transient lifecycle",
        ));
    }
    exec_cancel_claim(tx, claim.claim_nonce).await
}

/// Abort a pre-RPC [`claim_source_suspend`] transition and cancel the claim
/// atomically, provided no `creating` or `ready` full suspend snapshot has
/// registered for the source execution.
pub async fn release_uncommitted_source_suspend_and_cancel<C>(
    tx: &mut C,
    fence: &ClaimFence<'_>,
) -> ClaimResult<CancelClaimOutcome>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (sandbox, claim) = lock_sandbox_and_fenced_claim(tx, fence).await?;
    let sandbox = sandbox.ok_or(ClaimErr::SandboxNotFound(fence.sandbox_id))?;
    if claim.status == ClaimStatus::Cancelled {
        return Ok(CancelClaimOutcome::AlreadyCancelled(claim));
    }
    require_status(&claim, ClaimStatus::Claimed)?;
    if sandbox.lifecycle != SandboxLifecycle::Suspending.as_str() {
        return Err(ClaimErr::InvalidSandboxLifecycle(
            claim.sandbox_id,
            sandbox.lifecycle,
            "suspending",
        ));
    }
    require_source_node(&sandbox, claim.sandbox_id, claim.source_node_id)?;
    verify_live_source_execution(
        tx,
        &sandbox,
        claim.sandbox_id,
        claim.source_execution_id,
        claim.source_execution_generation,
        false,
    )
    .await?;
    ensure_no_suspend_snapshot(
        tx,
        claim.sandbox_id,
        claim.source_node_id,
        claim.source_execution_generation,
        sandbox.lifecycle_changed_at.min(claim.claimed_at),
    )
    .await?;

    let reverted = sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = $2
          WHERE id = $1 AND lifecycle = 'suspending' AND active_node_id = $3"
    ))
    .bind(claim.sandbox_id)
    .bind(claim.source_lifecycle.as_str())
    .bind(claim.source_node_id)
    .execute(tx.into_sqlx())
    .await?;
    if reverted.rows_affected() != 1 {
        return Err(ClaimErr::InvalidSandboxLifecycle(
            claim.sandbox_id,
            sandbox.lifecycle,
            "suspending",
        ));
    }
    exec_cancel_claim(tx, claim.claim_nonce).await
}

#[cfg(test)]
mod tests;
