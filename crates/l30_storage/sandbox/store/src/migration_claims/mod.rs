//! Fenced pre-suspension migration claims for controlled cross-node sandbox evacuation.
//!
//! A claim establishes exclusive control-plane ownership over a live sandbox
//! (`started` or `paused`) before source suspension, binds the durable suspend
//! artifact idempotently by `snapshots.migration_claim_nonce`, and records
//! explicit completion on a non-source destination or safe cancellation. Claims
//! never expire on a timeout, and settled claims are never resurrected.
//!
//! # Source ownership handshake (local idle auto-suspend race prevention)
//!
//! Every mutating verb and [`authorize_operation`] requires an open
//! `READ COMMITTED` transaction ([`Tx`]) and locks `sandboxes FOR UPDATE` first:
//! 1. [`enroll`] rejects if a `creating` or `ready` full suspend snapshot
//!    exists for the source execution (including legacy generationless rows;
//!    concurrent `BeginArtifactBackup` holds FK `FOR KEY SHARE` on `sandboxes`)
//!    and fences with `expected_claim_generation` against pruned-nonce replay.
//! 2. [`claim_source_suspend`] atomically transitions `sandboxes.lifecycle` and
//!    claim `status` to `suspending` (setting `source_suspend_claimed_at`),
//!    locking out `ready_suspend_projection::lock_candidates` for unowned idle
//!    suspends and preventing adoption of an unrelated `suspend::claim`.
//! 3. [`bind_artifact`] requires `claim.status = 'suspending'`,
//!    `sandboxes.lifecycle = 'suspending'`, matching `snapshots.migration_claim_nonce`,
//!    `capture_registered_at >= max(lifecycle_changed_at, claimed_at, source_suspend_claimed_at)`,
//!    and `suspend_snapshot_is_current_capture`.
//!
//! Existing v1 `evacuation_restore_target` markers remain untouched; [`enroll`]
//! refuses sandboxes carrying an active v1 marker.

use std::fmt;
use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use thiserror::Error;
use time::OffsetDateTime;
use uuid::Uuid;

const CLAIM_COLS: &str = "claim_nonce, sandbox_id, claim_generation, status, campaign_id, \
    wave_id, owner_id, source_lifecycle, source_node_id, source_execution_id, \
    source_execution_generation, preferred_cohort_key, preferred_cohort_value, \
    bound_snapshot_id, bound_local_artifact_id, destination_node_id, destination_execution_id, \
    used_fallback, claimed_at, source_suspend_claimed_at, artifact_bound_at, settled_at, updated_at";

macro_rules! claim_sql {
    ($($name:ident => $fmt:literal;)*) => {
        $(static $name: LazyLock<String> = LazyLock::new(|| sql!(format!($fmt, cols = CLAIM_COLS)));)*
    };
}

claim_sql! {
    SQL_GET_BY_NONCE => "SELECT {cols} FROM sandbox_migration_claims WHERE claim_nonce = $1";
    SQL_LOCK_BY_NONCE => "SELECT {cols} FROM sandbox_migration_claims WHERE claim_nonce = $1 FOR UPDATE";
    SQL_GET_ACTIVE => "SELECT {cols} FROM sandbox_migration_claims WHERE active_sandbox_id = $1";
    SQL_LIST_BY_STATUS => "SELECT {cols} FROM sandbox_migration_claims WHERE active_sandbox_id IS NOT NULL AND status = $1 ORDER BY claimed_at ASC, claim_nonce ASC LIMIT $2";
    SQL_LIST_BY_WAVE => "SELECT {cols} FROM sandbox_migration_claims WHERE active_sandbox_id IS NOT NULL AND campaign_id = $1 AND wave_id = $2 ORDER BY claimed_at ASC, claim_nonce ASC LIMIT $3";
    SQL_LIST_BY_NODE => "SELECT {cols} FROM sandbox_migration_claims WHERE active_sandbox_id IS NOT NULL AND source_node_id = $1 ORDER BY claimed_at ASC, claim_nonce ASC LIMIT $2";
    SQL_INSERT => "INSERT INTO sandbox_migration_claims (claim_nonce, sandbox_id, claim_generation, active_sandbox_id, status, campaign_id, wave_id, owner_id, source_lifecycle, source_node_id, source_execution_id, source_execution_generation, preferred_cohort_key, preferred_cohort_value) VALUES ($1, $2, $3, $2, 'claimed', $4, $5, $6, $7, $8, $9, $10, $11, $12) RETURNING {cols}";
    SQL_SUSPEND => "UPDATE sandbox_migration_claims SET status = 'suspending', source_suspend_claimed_at = GREATEST(NOW(), claimed_at), updated_at = NOW() WHERE claim_nonce = $1 AND status = 'claimed' RETURNING {cols}";
    SQL_BIND => "UPDATE sandbox_migration_claims SET status = 'artifact_bound', bound_snapshot_id = $2, bound_local_artifact_id = $3, artifact_bound_at = GREATEST(NOW(), claimed_at, source_suspend_claimed_at), updated_at = NOW() WHERE claim_nonce = $1 AND status = 'suspending' RETURNING {cols}";
    SQL_COMPLETE => "UPDATE sandbox_migration_claims SET status = 'completed', active_sandbox_id = NULL, destination_node_id = $2, destination_execution_id = $3, used_fallback = $4, settled_at = GREATEST(NOW(), artifact_bound_at), updated_at = NOW() WHERE claim_nonce = $1 AND status = 'artifact_bound' RETURNING {cols}";
    SQL_CANCEL => "UPDATE sandbox_migration_claims SET status = 'cancelled', active_sandbox_id = NULL, settled_at = GREATEST(NOW(), claimed_at, COALESCE(source_suspend_claimed_at, claimed_at), COALESCE(artifact_bound_at, claimed_at)), updated_at = NOW() WHERE claim_nonce = $1 AND status IN ('claimed', 'suspending', 'artifact_bound') RETURNING {cols}";
}

static SQL_HAS_SUSPEND_SNAPSHOT: LazyLock<String> = LazyLock::new(|| {
    let reg = pplx_space_sandbox_portability::capture_registered_at("sn");
    sql!(format!(
        "SELECT EXISTS (SELECT 1 FROM snapshots sn \
          WHERE sn.sandbox_id = $1 AND sn.type = 'full' \
            AND (sn.artifact_kind IS NULL OR sn.artifact_kind = 'full') \
            AND (sn.artifact_origin IS NULL OR sn.artifact_origin = 'suspend') \
            AND (sn.generation IS NULL OR sn.generation = $2) \
            AND (sn.source_node_id IS NULL OR sn.source_node_id = $3) \
            AND (sn.state = 'creating' OR (sn.state = 'ready' AND {reg} >= $4)))"
    ))
});

static SQL_SNAPSHOT_CANDIDATE: LazyLock<String> = LazyLock::new(|| {
    let reg = pplx_space_sandbox_portability::capture_registered_at("sn");
    let is_current = pplx_space_sandbox_portability::suspend_snapshot_is_current_capture("s", "sn");
    sql!(format!(
        "SELECT sn.sandbox_id, sn.type AS snapshot_type, sn.state, sn.source_node_id, \
                sn.local_artifact_id, sn.artifact_kind, sn.artifact_origin, sn.generation, \
                sn.migration_claim_nonce, {reg} AS capture_registered_at, \
                EXISTS (SELECT 1 FROM snapshot_storage_locations l \
                         WHERE l.snapshot_id = sn.id AND l.orphaned_at IS NULL) AS has_live_location, \
                {is_current} AS is_current_capture, \
                EXISTS (SELECT 1 FROM snapshots c \
                         WHERE c.sandbox_id = sn.sandbox_id AND c.id <> sn.id \
                           AND c.type = 'full' AND c.state = 'creating') AS has_inflight_creating \
           FROM snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id WHERE sn.id = $1"
    ))
});

macro_rules! claim_outcomes {
    ($( $(#[$meta:meta])* $name:ident { $fresh:ident, $existing:ident }; )*) => {$(
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum $name { $fresh(MigrationClaim), $existing(MigrationClaim) }
        impl $name {
            pub fn claim(&self) -> &MigrationClaim { match self { Self::$fresh(c) | Self::$existing(c) => c } }
            pub fn into_claim(self) -> MigrationClaim { match self { Self::$fresh(c) | Self::$existing(c) => c } }
        }
    )*};
}

claim_outcomes! {
    /// Result of [`enroll`].
    EnrollOutcome { Enrolled, AlreadyEnrolled };
    /// Result of [`bind_artifact`].
    BindArtifactOutcome { Bound, AlreadyBound };
    /// Result of [`complete`].
    CompleteClaimOutcome { Completed, AlreadyCompleted };
    /// Result of [`cancel`] or [`release_uncommitted_source_suspend_and_cancel`].
    CancelClaimOutcome { Cancelled, AlreadyCancelled };
}

/// Lifecycle status of a row in `sandbox_migration_claims`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClaimStatus {
    Claimed,
    Suspending,
    ArtifactBound,
    Completed,
    Cancelled,
}

impl ClaimStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Claimed => "claimed",
            Self::Suspending => "suspending",
            Self::ArtifactBound => "artifact_bound",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
        }
    }
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Claimed | Self::Suspending | Self::ArtifactBound)
    }
    pub const fn is_settled(self) -> bool {
        !self.is_active()
    }
}

impl TryFrom<&str> for ClaimStatus {
    type Error = E;
    fn try_from(v: &str) -> ClaimResult<Self> {
        match v {
            "claimed" => Ok(Self::Claimed),
            "suspending" => Ok(Self::Suspending),
            "artifact_bound" => Ok(Self::ArtifactBound),
            "completed" => Ok(Self::Completed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(E::CorruptRow(format!("unknown status '{other}'"))),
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
    fn from(v: SourceLifecycle) -> Self {
        match v {
            SourceLifecycle::Started => Self::Started,
            SourceLifecycle::Paused => Self::Paused,
        }
    }
}

impl TryFrom<&str> for SourceLifecycle {
    type Error = E;
    fn try_from(v: &str) -> ClaimResult<Self> {
        match v {
            "started" => Ok(Self::Started),
            "paused" => Ok(Self::Paused),
            other => Err(E::CorruptRow(format!("unknown lifecycle '{other}'"))),
        }
    }
}

/// Strictly positive, monotonically increasing per-sandbox claim generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClaimGeneration(i64);

impl ClaimGeneration {
    pub const FIRST: Self = Self(1);

    pub fn new(v: i64) -> ClaimResult<Self> {
        (v > 0).then_some(Self(v)).ok_or_else(|| {
            E::InvalidInput("claim_generation", format!("must be positive, got {v}"))
        })
    }
    pub const fn get(self) -> i64 {
        self.0
    }
    pub fn next(self) -> ClaimResult<Self> {
        self.0
            .checked_add(1)
            .map(Self)
            .ok_or_else(|| E::InvalidInput("claim_generation", "overflow".into()))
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
    pub source_lifecycle: SourceLifecycle,
    pub source_node_id: NodeId,
    pub source_execution_id: Uuid,
    pub source_execution_generation: ExecutionGeneration,
    pub preferred_cohort: Option<PreferredCohort>,
    pub artifact_binding: Option<ArtifactBinding>,
    pub completion: Option<CompletionOutcome>,
    pub claimed_at: OffsetDateTime,
    pub source_suspend_claimed_at: Option<OffsetDateTime>,
    pub settled_at: Option<OffsetDateTime>,
    pub updated_at: OffsetDateTime,
}

impl MigrationClaim {
    pub fn fence(&self) -> ClaimFence<'_> {
        ClaimFence {
            claim_nonce: self.claim_nonce,
            sandbox_id: self.sandbox_id,
            claim_generation: self.claim_generation,
            owner_id: self.owner_id.as_str(),
        }
    }
    pub const fn is_active(&self) -> bool {
        self.status.is_active()
    }
    pub const fn is_settled(&self) -> bool {
        self.status.is_settled()
    }
}

/// Fencing token required on every post-enrollment claim mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimFence<'a> {
    pub claim_nonce: Uuid,
    pub sandbox_id: SandboxId,
    pub claim_generation: ClaimGeneration,
    pub owner_id: &'a str,
}

/// Request to enroll an exclusive pre-suspension migration claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnrollClaimRequest<'a> {
    pub claim_nonce: Uuid,
    pub sandbox_id: SandboxId,
    /// Monotonic generation expected for this enrollment (`ClaimGeneration::FIRST`
    /// for a sandbox with no prior claims, or `latest + 1` after settlement).
    /// Prevents delayed retries of pruned claim nonces from enrolling a new claim.
    pub expected_claim_generation: ClaimGeneration,
    pub campaign_id: &'a str,
    pub wave_id: &'a str,
    pub owner_id: &'a str,
    pub source_node_id: NodeId,
    pub source_execution_id: Uuid,
    pub source_execution_generation: ExecutionGeneration,
    pub preferred_cohort: Option<(&'a str, &'a str)>,
}

/// Request to bind a verified durable suspend artifact to a `suspending` claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindArtifactRequest {
    pub snapshot_id: SnapshotId,
    pub local_artifact_id: LocalArtifactId,
}

/// Request to complete an `artifact_bound` claim on a non-source destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompleteClaimRequest {
    pub destination_node_id: NodeId,
    pub destination_execution_id: Uuid,
    pub used_fallback: bool,
}

/// Result of [`claim_source_suspend`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceSuspendOwnership {
    Claimed {
        claim: Box<MigrationClaim>,
        lifecycle_changed_at: OffsetDateTime,
    },
    AlreadyOwned {
        claim: Box<MigrationClaim>,
        lifecycle_changed_at: OffsetDateTime,
    },
}

impl SourceSuspendOwnership {
    pub fn claim(&self) -> &MigrationClaim {
        match self {
            Self::Claimed { claim, .. } | Self::AlreadyOwned { claim, .. } => claim,
        }
    }
    pub fn lifecycle_changed_at(&self) -> OffsetDateTime {
        match *self {
            Self::Claimed {
                lifecycle_changed_at,
                ..
            } => lifecycle_changed_at,
            Self::AlreadyOwned {
                lifecycle_changed_at,
                ..
            } => lifecycle_changed_at,
        }
    }
}

/// Store-level admission decision for sandbox operations checked against an
/// active migration claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OperationAdmission {
    NoActiveClaim,
    AuthorizedOwner(Box<MigrationClaim>),
    BlockedByActiveClaim {
        active_claim: Box<MigrationClaim>,
        reason: &'static str,
    },
}

/// Typed errors returned by the fenced migration claims store API.
#[derive(Debug, Error)]
pub enum MigrationClaimError {
    #[error("invalid {0}: {1}")]
    InvalidInput(&'static str, String),
    #[error("mutating migration claim operations require READ COMMITTED isolation (got '{0}')")]
    UnsupportedTransactionIsolation(String),
    #[error("sandbox {0} not found")]
    SandboxNotFound(SandboxId),
    #[error("migration claim {0} not found")]
    ClaimNotFound(Uuid),
    #[error(
        "sandbox {sandbox_id} already owned by active claim {existing_claim_nonce} (gen {existing_generation}, owner '{existing_owner_id}')"
    )]
    AlreadyClaimed {
        sandbox_id: SandboxId,
        existing_claim_nonce: Uuid,
        existing_generation: ClaimGeneration,
        existing_owner_id: String,
    },
    #[error("claim {0} idempotency conflict: {1}")]
    IdempotencyConflict(Uuid, &'static str),
    #[error("claim {0} belongs to sandbox {2}, not {1}")]
    SandboxMismatch(Uuid, SandboxId, SandboxId),
    #[error("claim {0} stale generation {1} (stored {2})")]
    StaleClaimGeneration(Uuid, ClaimGeneration, ClaimGeneration),
    #[error("claim {0} owned by '{2}', not '{1}'")]
    WrongOwner(Uuid, String, String),
    #[error("claim {claim_nonce} status is '{actual:?}', expected {expected}")]
    InvalidClaimStatus {
        claim_nonce: Uuid,
        actual: ClaimStatus,
        expected: &'static str,
    },
    #[error("sandbox {0} lifecycle is '{1}', expected {2}")]
    InvalidSandboxLifecycle(SandboxId, String, &'static str),
    #[error("sandbox {0} carries an active v1 evacuation_restore_target marker '{1}'")]
    EvacuationMarkerActive(SandboxId, String),
    #[error("sandbox {0} active_node_id is {2:?}, expected {1}")]
    SourceNodeMismatch(SandboxId, NodeId, Option<NodeId>),
    #[error("sandbox {0} source execution {1} (gen {2}) is stale or no longer active")]
    StaleSourceExecution(SandboxId, Uuid, ExecutionGeneration),
    #[error("sandbox {0} has an in-flight or competing suspend snapshot for execution gen {1}")]
    ConcurrentSuspendInProgress(SandboxId, ExecutionGeneration),
    #[error("sandbox {0} suspend ownership not held by migration claim (lifecycle '{1}')")]
    SourceSuspendNotOwned(SandboxId, String),
    #[error("sandbox {0} transitioned to 'suspended' outside claim {1} ownership handshake")]
    AmbiguousOrUnownedSuspend(SandboxId, Uuid),
    #[error("snapshot {0} is not eligible for migration claim binding: {1}")]
    ArtifactNotEligible(SnapshotId, &'static str),
    #[error("sandbox {0} already committed a different suspend artifact")]
    CommittedArtifactMismatch(SandboxId),
    #[error("claim {0} completion rejected: {1}")]
    InvalidCompletion(Uuid, &'static str),
    #[error("corrupt migration claim row: {0}")]
    CorruptRow(String),
    #[error(transparent)]
    Database(#[from] DbError),
}

type E = MigrationClaimError;
pub type ClaimResult<T> = Result<T, MigrationClaimError>;

#[derive(sqlx::FromRow)]
struct ClaimRow {
    claim_nonce: Uuid,
    sandbox_id: SandboxId,
    claim_generation: i64,
    status: String,
    campaign_id: String,
    wave_id: String,
    owner_id: String,
    source_lifecycle: String,
    source_node_id: NodeId,
    source_execution_id: Uuid,
    source_execution_generation: i64,
    preferred_cohort_key: Option<String>,
    preferred_cohort_value: Option<String>,
    bound_snapshot_id: Option<SnapshotId>,
    bound_local_artifact_id: Option<LocalArtifactId>,
    destination_node_id: Option<NodeId>,
    destination_execution_id: Option<Uuid>,
    used_fallback: Option<bool>,
    claimed_at: OffsetDateTime,
    source_suspend_claimed_at: Option<OffsetDateTime>,
    artifact_bound_at: Option<OffsetDateTime>,
    settled_at: Option<OffsetDateTime>,
    updated_at: OffsetDateTime,
}

impl TryFrom<ClaimRow> for MigrationClaim {
    type Error = E;
    fn try_from(r: ClaimRow) -> ClaimResult<Self> {
        let gen_src = ExecutionGeneration::new(r.source_execution_generation)
            .map_err(|_| E::CorruptRow(format!("bad gen {}", r.source_execution_generation)))?;
        let preferred_cohort = match (r.preferred_cohort_key, r.preferred_cohort_value) {
            (Some(key), Some(value)) => Some(PreferredCohort { key, value }),
            (None, None) => None,
            _ => return Err(E::CorruptRow("partial cohort columns".into())),
        };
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
            _ => return Err(E::CorruptRow("partial artifact columns".into())),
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
            _ => return Err(E::CorruptRow("partial completion columns".into())),
        };
        Ok(Self {
            claim_nonce: r.claim_nonce,
            sandbox_id: r.sandbox_id,
            claim_generation: ClaimGeneration::new(r.claim_generation)?,
            status: ClaimStatus::try_from(r.status.as_str())?,
            campaign_id: r.campaign_id,
            wave_id: r.wave_id,
            owner_id: r.owner_id,
            source_lifecycle: SourceLifecycle::try_from(r.source_lifecycle.as_str())?,
            source_node_id: r.source_node_id,
            source_execution_id: r.source_execution_id,
            source_execution_generation: gen_src,
            preferred_cohort,
            artifact_binding,
            completion,
            claimed_at: r.claimed_at,
            source_suspend_claimed_at: r.source_suspend_claimed_at,
            settled_at: r.settled_at,
            updated_at: r.updated_at,
        })
    }
}

#[derive(sqlx::FromRow)]
struct SbxRow {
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
struct ExecRow {
    generation: i64,
    state: String,
    active: bool,
    k8s_node_name: Option<String>,
}

#[derive(sqlx::FromRow)]
struct SnapRow {
    sandbox_id: SandboxId,
    snapshot_type: String,
    state: String,
    source_node_id: Option<NodeId>,
    local_artifact_id: Option<LocalArtifactId>,
    artifact_kind: Option<String>,
    artifact_origin: Option<String>,
    generation: Option<i64>,
    migration_claim_nonce: Option<Uuid>,
    capture_registered_at: OffsetDateTime,
    has_live_location: bool,
    is_current_capture: bool,
    has_inflight_creating: bool,
}

fn non_blank(field: &'static str, v: &str) -> ClaimResult<()> {
    (!v.trim().is_empty())
        .then_some(())
        .ok_or_else(|| E::InvalidInput(field, "blank".into()))
}

fn pos_limit(limit: i64) -> ClaimResult<()> {
    (limit > 0)
        .then_some(())
        .ok_or_else(|| E::InvalidInput("limit", format!("got {limit}")))
}

fn db<T>(r: Result<T, sqlx::Error>) -> ClaimResult<T> {
    r.map_err(|e| E::Database(DbError::from(e)))
}

fn claim_query(
    q: &'static LazyLock<String>,
) -> sqlx::query::QueryAs<'static, sqlx::Postgres, ClaimRow, sqlx::postgres::PgArguments> {
    sqlx::query_as::<_, ClaimRow>(sqlx::AssertSqlSafe(q.as_str()))
}

fn parse_opt(r: Result<Option<ClaimRow>, sqlx::Error>) -> ClaimResult<Option<MigrationClaim>> {
    db(r)?.map(MigrationClaim::try_from).transpose()
}

fn parse_all(rows: Result<Vec<ClaimRow>, sqlx::Error>) -> ClaimResult<Vec<MigrationClaim>> {
    db(rows)?
        .into_iter()
        .map(MigrationClaim::try_from)
        .collect()
}

fn parse_one(row: Result<ClaimRow, sqlx::Error>) -> ClaimResult<MigrationClaim> {
    MigrationClaim::try_from(db(row)?)
}

fn bad_status(c: &MigrationClaim, expected: &'static str) -> E {
    E::InvalidClaimStatus {
        claim_nonce: c.claim_nonce,
        actual: c.status,
        expected,
    }
}

fn req_status(c: &MigrationClaim, expected: ClaimStatus) -> ClaimResult<()> {
    (c.status == expected)
        .then_some(())
        .ok_or_else(|| bad_status(c, expected.as_str()))
}

fn bad_lc(id: SandboxId, sbx: &SbxRow, expected: &'static str) -> E {
    E::InvalidSandboxLifecycle(id, sbx.lifecycle.clone(), expected)
}

fn req_lc(sbx: &SbxRow, id: SandboxId, expected: &'static str) -> ClaimResult<()> {
    (sbx.lifecycle == expected)
        .then_some(())
        .ok_or_else(|| bad_lc(id, sbx, expected))
}

fn req_node(sbx: &SbxRow, id: SandboxId, expected: NodeId) -> ClaimResult<()> {
    (sbx.active_node_id == Some(expected))
        .then_some(())
        .ok_or(E::SourceNodeMismatch(id, expected, sbx.active_node_id))
}

fn node_conflicts(active: Option<&str>, exec: Option<&str>) -> bool {
    matches!((active, exec), (Some(a), Some(e)) if a != e)
}

async fn require_read_committed(tx: &mut Tx<'_>) -> ClaimResult<()> {
    let q = sql!("SELECT current_setting('transaction_isolation')");
    let iso: String = db(sqlx::query_scalar(q)
        .fetch_one((&mut *tx).into_sqlx())
        .await)?;
    (iso == "read committed")
        .then_some(())
        .ok_or(E::UnsupportedTransactionIsolation(iso))
}

fn validate_fence(c: &MigrationClaim, f: &ClaimFence<'_>) -> ClaimResult<()> {
    non_blank("owner_id", f.owner_id)?;
    let n = c.claim_nonce;
    if c.sandbox_id != f.sandbox_id {
        Err(E::SandboxMismatch(n, f.sandbox_id, c.sandbox_id))
    } else if c.claim_generation != f.claim_generation {
        Err(E::StaleClaimGeneration(
            n,
            f.claim_generation,
            c.claim_generation,
        ))
    } else if c.owner_id != f.owner_id {
        Err(E::WrongOwner(n, f.owner_id.into(), c.owner_id.clone()))
    } else {
        Ok(())
    }
}

async fn lock_sandbox(tx: &mut Tx<'_>, id: SandboxId) -> ClaimResult<Option<SbxRow>> {
    let q = sql!(
        "SELECT s.lifecycle, s.active_node_id, nk.k8s_node_name AS active_k8s_node_name, \
                s.evacuation_restore_target, s.current_local_artifact_id, \
                s.current_local_artifact_kind, s.current_local_artifact_origin, \
                s.lifecycle_changed_at, s.created_at \
           FROM sandboxes s LEFT JOIN node_k8s nk ON nk.node_id = s.active_node_id \
          WHERE s.id = $1 FOR UPDATE OF s"
    );
    db(sqlx::query_as(q)
        .bind(id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await)
}

async fn lock_exec(tx: &mut Tx<'_>, id: SandboxId, ex: Uuid) -> ClaimResult<Option<ExecRow>> {
    let q = sql!(
        "SELECT generation, state, active, k8s_node_name FROM sandbox_k8s_executions \
          WHERE sandbox_id = $1 AND id = $2 FOR UPDATE"
    );
    db(sqlx::query_as(q)
        .bind(id)
        .bind(ex)
        .fetch_optional((&mut *tx).into_sqlx())
        .await)
}

async fn verify_exec(
    tx: &mut Tx<'_>,
    sbx: &SbxRow,
    id: SandboxId,
    ex_id: Uuid,
    g: ExecutionGeneration,
    allow_susp: bool,
) -> ClaimResult<ExecRow> {
    let stale = || E::StaleSourceExecution(id, ex_id, g);
    let ex = lock_exec(tx, id, ex_id).await?.ok_or_else(stale)?;
    let q = sql!(
        "SELECT EXISTS (SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation > $2)"
    );
    let has_succ: bool = db(sqlx::query_scalar(q)
        .bind(id)
        .bind(g.get())
        .fetch_one((&mut *tx).into_sqlx())
        .await)?;
    let st_ok = ex.state == "running" || (allow_susp && ex.state == "suspended");
    let conflict = node_conflicts(
        sbx.active_k8s_node_name.as_deref(),
        ex.k8s_node_name.as_deref(),
    );
    if !ex.active || !st_ok || ex.generation != g.get() || conflict || has_succ {
        return Err(stale());
    }
    Ok(ex)
}

async fn verify_claim_exec(
    tx: &mut Tx<'_>,
    sbx: &SbxRow,
    c: &MigrationClaim,
    allow_susp: bool,
) -> ClaimResult<ExecRow> {
    let g = c.source_execution_generation;
    verify_exec(tx, sbx, c.sandbox_id, c.source_execution_id, g, allow_susp).await
}

async fn ensure_no_snapshot(
    tx: &mut Tx<'_>,
    id: SandboxId,
    node: NodeId,
    g: ExecutionGeneration,
    since: OffsetDateTime,
) -> ClaimResult<()> {
    let q = sqlx::AssertSqlSafe(SQL_HAS_SUSPEND_SNAPSHOT.as_str());
    let exists: bool = db(sqlx::query_scalar(q)
        .bind(id)
        .bind(g.get())
        .bind(node)
        .bind(since)
        .fetch_one((&mut *tx).into_sqlx())
        .await)?;
    (!exists)
        .then_some(())
        .ok_or(E::ConcurrentSuspendInProgress(id, g))
}

async fn lock_claim(tx: &mut Tx<'_>, nonce: Uuid) -> ClaimResult<Option<MigrationClaim>> {
    parse_opt(
        claim_query(&SQL_LOCK_BY_NONCE)
            .bind(nonce)
            .fetch_optional((&mut *tx).into_sqlx())
            .await,
    )
}

async fn lock_fenced(
    tx: &mut Tx<'_>,
    f: &ClaimFence<'_>,
) -> ClaimResult<(Option<SbxRow>, MigrationClaim)> {
    require_read_committed(tx).await?;
    let sbx = lock_sandbox(tx, f.sandbox_id).await?;
    let c = lock_claim(tx, f.claim_nonce)
        .await?
        .ok_or(E::ClaimNotFound(f.claim_nonce))?;
    validate_fence(&c, f)?;
    Ok((sbx, c))
}

async fn lock_fenced_existing(
    tx: &mut Tx<'_>,
    f: &ClaimFence<'_>,
) -> ClaimResult<(SbxRow, MigrationClaim)> {
    let (sbx, c) = lock_fenced(tx, f).await?;
    Ok((sbx.ok_or(E::SandboxNotFound(f.sandbox_id))?, c))
}

async fn exec_cancel(tx: &mut Tx<'_>, nonce: Uuid) -> ClaimResult<CancelClaimOutcome> {
    let row = claim_query(&SQL_CANCEL)
        .bind(nonce)
        .fetch_one((&mut *tx).into_sqlx())
        .await;
    Ok(CancelClaimOutcome::Cancelled(parse_one(row)?))
}

fn validate_snapshot(
    snap: Option<SnapRow>,
    c: &MigrationClaim,
    sbx: &SbxRow,
    req: &BindArtifactRequest,
) -> ClaimResult<()> {
    let err = |msg: &'static str| E::ArtifactNotEligible(req.snapshot_id, msg);
    let s = snap.ok_or_else(|| err("snapshot row not found"))?;
    let sus = c
        .source_suspend_claimed_at
        .ok_or_else(|| E::CorruptRow("missing source_suspend_claimed_at".into()))?;
    let cutoff = sbx.lifecycle_changed_at.max(c.claimed_at).max(sus);
    let reason = if s.sandbox_id != c.sandbox_id {
        "snapshot belongs to a different sandbox"
    } else if s.local_artifact_id != Some(req.local_artifact_id) {
        "snapshot local_artifact_id mismatch"
    } else if s.snapshot_type != "full" || s.artifact_kind.as_deref() != Some("full") {
        "snapshot is not a full artifact"
    } else if s.artifact_origin.as_deref() != Some(ArtifactOrigin::Suspend.as_str()) {
        "snapshot origin is not suspend"
    } else if s.state != "ready" {
        "snapshot is not ready"
    } else if s.source_node_id != Some(c.source_node_id) {
        "snapshot source_node_id mismatch"
    } else if s.generation != Some(c.source_execution_generation.get()) {
        "snapshot execution generation mismatch"
    } else if s.migration_claim_nonce.is_none() {
        "snapshot lacks migration_claim_nonce provenance"
    } else if s.migration_claim_nonce != Some(c.claim_nonce) {
        "snapshot migration_claim_nonce mismatch"
    } else if s.capture_registered_at < cutoff {
        "snapshot capture predates migration suspend ownership"
    } else if !s.has_live_location {
        "snapshot has no live durable storage location"
    } else if s.has_inflight_creating {
        "an in-flight creating full snapshot exists for this sandbox"
    } else if !s.is_current_capture {
        "snapshot is not the sandbox's current full suspend capture"
    } else {
        return Ok(());
    };
    Err(err(reason))
}

/// Read any claim (active or settled) by `claim_nonce`.
pub async fn get_by_nonce(
    ex: impl Executor<'_>,
    nonce: Uuid,
) -> ClaimResult<Option<MigrationClaim>> {
    parse_opt(
        claim_query(&SQL_GET_BY_NONCE)
            .bind(nonce)
            .fetch_optional(ex.into_sqlx())
            .await,
    )
}

/// Read the active migration claim for `sandbox_id`, if any.
pub async fn get_active(
    ex: impl Executor<'_>,
    id: SandboxId,
) -> ClaimResult<Option<MigrationClaim>> {
    parse_opt(
        claim_query(&SQL_GET_ACTIVE)
            .bind(id)
            .fetch_optional(ex.into_sqlx())
            .await,
    )
}

/// Read the highest persisted `claim_generation` for `sandbox_id`.
pub async fn latest_claim_generation(
    ex: impl Executor<'_>,
    id: SandboxId,
) -> ClaimResult<Option<ClaimGeneration>> {
    let q =
        sql!("SELECT MAX(claim_generation) FROM sandbox_migration_claims WHERE sandbox_id = $1");
    let g: Option<i64> = db(sqlx::query_scalar(q)
        .bind(id)
        .fetch_one(ex.into_sqlx())
        .await)?;
    g.map(ClaimGeneration::new).transpose()
}

/// Check operation admission against any active migration claim, locking
/// `sandboxes FOR UPDATE` inside an open `READ COMMITTED` transaction so
/// subsequent mutations serialize against concurrent claim transitions.
pub async fn authorize_operation(
    tx: &mut Tx<'_>,
    id: SandboxId,
    presented: Option<&ClaimFence<'_>>,
) -> ClaimResult<OperationAdmission> {
    require_read_committed(tx).await?;
    let _ = lock_sandbox(tx, id).await?;
    let Some(act) = get_active(&mut *tx, id).await? else {
        return Ok(OperationAdmission::NoActiveClaim);
    };
    let Some(f) = presented else {
        return Ok(OperationAdmission::BlockedByActiveClaim {
            active_claim: Box::new(act),
            reason: "sandbox is owned by an active migration claim",
        });
    };
    let reason = if f.claim_nonce != act.claim_nonce {
        Some("claim_nonce does not match active migration claim")
    } else if f.sandbox_id != act.sandbox_id {
        Some("sandbox_id does not match active migration claim")
    } else if f.claim_generation != act.claim_generation {
        Some("stale claim_generation for active migration claim")
    } else if f.owner_id != act.owner_id {
        Some("owner_id does not match active migration claim")
    } else {
        None
    };
    Ok(match reason {
        Some(reason) => OperationAdmission::BlockedByActiveClaim {
            active_claim: Box::new(act),
            reason,
        },
        None => OperationAdmission::AuthorizedOwner(Box::new(act)),
    })
}

/// List active claims in `status` (oldest-first).
pub async fn list_active_by_status(
    ex: impl Executor<'_>,
    status: ClaimStatus,
    limit: i64,
) -> ClaimResult<Vec<MigrationClaim>> {
    if !status.is_active() {
        return Err(E::InvalidInput(
            "status",
            format!("'{status:?}' is not active"),
        ));
    }
    pos_limit(limit)?;
    parse_all(
        claim_query(&SQL_LIST_BY_STATUS)
            .bind(status.as_str())
            .bind(limit)
            .fetch_all(ex.into_sqlx())
            .await,
    )
}

/// List active claims for `(campaign_id, wave_id)`.
pub async fn list_active_for_campaign_wave(
    ex: impl Executor<'_>,
    campaign_id: &str,
    wave_id: &str,
    limit: i64,
) -> ClaimResult<Vec<MigrationClaim>> {
    non_blank("campaign_id", campaign_id)?;
    non_blank("wave_id", wave_id)?;
    pos_limit(limit)?;
    parse_all(
        claim_query(&SQL_LIST_BY_WAVE)
            .bind(campaign_id)
            .bind(wave_id)
            .bind(limit)
            .fetch_all(ex.into_sqlx())
            .await,
    )
}

/// List active claims targeting `source_node_id`.
pub async fn list_active_for_source_node(
    ex: impl Executor<'_>,
    source_node_id: NodeId,
    limit: i64,
) -> ClaimResult<Vec<MigrationClaim>> {
    pos_limit(limit)?;
    parse_all(
        claim_query(&SQL_LIST_BY_NODE)
            .bind(source_node_id)
            .bind(limit)
            .fetch_all(ex.into_sqlx())
            .await,
    )
}

/// Prune settled claim history older than `settled_before`, retaining the
/// highest `claim_generation` row for every non-deleted sandbox to preserve
/// monotonic generation allocation; tombstoned/deleted sandboxes prune fully.
pub async fn prune_settled(
    ex: impl Executor<'_>,
    settled_before: OffsetDateTime,
    limit: i64,
) -> ClaimResult<u64> {
    pos_limit(limit)?;
    let q = sql!(
        "WITH candidates AS ( \
             SELECT c.claim_nonce FROM sandbox_migration_claims c \
              WHERE c.settled_at IS NOT NULL AND c.settled_at < $1 AND c.active_sandbox_id IS NULL \
                AND (NOT EXISTS (SELECT 1 FROM sandboxes s WHERE s.id = c.sandbox_id AND s.lifecycle <> 'deleted') \
                     OR EXISTS (SELECT 1 FROM sandbox_migration_claims newer WHERE newer.sandbox_id = c.sandbox_id AND newer.claim_generation > c.claim_generation)) \
              ORDER BY c.settled_at ASC, c.claim_nonce ASC LIMIT $2 FOR UPDATE OF c SKIP LOCKED \
         ) DELETE FROM sandbox_migration_claims target USING candidates WHERE target.claim_nonce = candidates.claim_nonce"
    );
    Ok(db(sqlx::query(q)
        .bind(settled_before)
        .bind(limit)
        .execute(ex.into_sqlx())
        .await)?
    .rows_affected())
}

/// Enroll an exclusive pre-suspension migration claim in an open `READ COMMITTED`
/// transaction, fenced by `req.expected_claim_generation`.
pub async fn enroll(tx: &mut Tx<'_>, req: &EnrollClaimRequest<'_>) -> ClaimResult<EnrollOutcome> {
    non_blank("campaign_id", req.campaign_id)?;
    non_blank("wave_id", req.wave_id)?;
    non_blank("owner_id", req.owner_id)?;
    if let Some((k, v)) = req.preferred_cohort {
        non_blank("preferred_cohort_key", k)?;
        non_blank("preferred_cohort_value", v)?;
    }
    require_read_committed(tx).await?;

    let sbx = lock_sandbox(tx, req.sandbox_id).await?;
    if let Some(ex) = lock_claim(tx, req.claim_nonce).await? {
        if ex.is_settled() {
            return Err(bad_status(&ex, "active (settled cannot resurrect)"));
        }
        let cohort = req.preferred_cohort.map(|(k, v)| PreferredCohort {
            key: k.into(),
            value: v.into(),
        });
        let same = ex.sandbox_id == req.sandbox_id
            && ex.claim_generation == req.expected_claim_generation
            && ex.campaign_id == req.campaign_id
            && ex.wave_id == req.wave_id
            && ex.owner_id == req.owner_id
            && ex.source_node_id == req.source_node_id
            && ex.source_execution_id == req.source_execution_id
            && ex.source_execution_generation == req.source_execution_generation
            && ex.preferred_cohort == cohort;
        return if same {
            Ok(EnrollOutcome::AlreadyEnrolled(ex))
        } else {
            Err(E::IdempotencyConflict(req.claim_nonce, "params mismatch"))
        };
    }

    let sbx = sbx.ok_or(E::SandboxNotFound(req.sandbox_id))?;
    if let Some(ex) = get_active(&mut *tx, req.sandbox_id).await? {
        return Err(E::AlreadyClaimed {
            sandbox_id: req.sandbox_id,
            existing_claim_nonce: ex.claim_nonce,
            existing_generation: ex.claim_generation,
            existing_owner_id: ex.owner_id,
        });
    }
    let q_gen = sql!(
        "SELECT COALESCE(MAX(claim_generation), 0) + 1 FROM sandbox_migration_claims WHERE sandbox_id = $1"
    );
    let g_raw: i64 = db(sqlx::query_scalar(q_gen)
        .bind(req.sandbox_id)
        .fetch_one((&mut *tx).into_sqlx())
        .await)?;
    let next_gen = ClaimGeneration::new(g_raw)?;
    if req.expected_claim_generation != next_gen {
        let (n, exp) = (req.claim_nonce, req.expected_claim_generation);
        return Err(E::StaleClaimGeneration(n, exp, next_gen));
    }
    if let Some(marker) = sbx.evacuation_restore_target.as_ref() {
        return Err(E::EvacuationMarkerActive(req.sandbox_id, marker.clone()));
    }
    let src_lc = match sbx.lifecycle.as_str() {
        "started" => SourceLifecycle::Started,
        "paused" => SourceLifecycle::Paused,
        _ => return Err(bad_lc(req.sandbox_id, &sbx, "'started' or 'paused'")),
    };
    req_node(&sbx, req.sandbox_id, req.source_node_id)?;
    let g = req.source_execution_generation;
    verify_exec(tx, &sbx, req.sandbox_id, req.source_execution_id, g, false).await?;

    let since = sbx.lifecycle_changed_at.max(sbx.created_at);
    ensure_no_snapshot(tx, req.sandbox_id, req.source_node_id, g, since).await?;

    let (ck, cv) = req
        .preferred_cohort
        .map_or((None, None), |(k, v)| (Some(k), Some(v)));
    let row = claim_query(&SQL_INSERT)
        .bind(req.claim_nonce)
        .bind(req.sandbox_id)
        .bind(next_gen.get())
        .bind(req.campaign_id)
        .bind(req.wave_id)
        .bind(req.owner_id)
        .bind(src_lc.as_str())
        .bind(req.source_node_id)
        .bind(req.source_execution_id)
        .bind(g.get())
        .bind(ck)
        .bind(cv)
        .fetch_one((&mut *tx).into_sqlx())
        .await;
    Ok(EnrollOutcome::Enrolled(parse_one(row)?))
}

/// Atomically acquire source-suspension ownership for an enrolled claim:
/// transitions `sandboxes.lifecycle` to `suspending` AND transitions the claim
/// row from `claimed` to `suspending` (setting `source_suspend_claimed_at`).
///
/// Retrying on a claim already in `suspending` returns
/// [`SourceSuspendOwnership::AlreadyOwned`] once source execution and node
/// invariants are re-verified. An unrelated `suspend::claim` leaves the claim
/// in `claimed` and is therefore rejected. The caller must pass an open
/// `READ COMMITTED` transaction.
pub async fn claim_source_suspend(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
) -> ClaimResult<SourceSuspendOwnership> {
    let (sbx, c) = lock_fenced_existing(tx, fence).await?;
    match c.status {
        ClaimStatus::Suspending => {
            req_lc(&sbx, c.sandbox_id, "suspending")?;
            req_node(&sbx, c.sandbox_id, c.source_node_id)?;
            verify_claim_exec(tx, &sbx, &c, true).await?;
            return Ok(SourceSuspendOwnership::AlreadyOwned {
                claim: Box::new(c),
                lifecycle_changed_at: sbx.lifecycle_changed_at,
            });
        }
        ClaimStatus::Claimed => {}
        _ => return Err(bad_status(&c, "'claimed' or 'suspending'")),
    }

    req_lc(&sbx, c.sandbox_id, c.source_lifecycle.as_str())?;
    req_node(&sbx, c.sandbox_id, c.source_node_id)?;
    verify_claim_exec(tx, &sbx, &c, false).await?;
    let (id, node, g) = (
        c.sandbox_id,
        c.source_node_id,
        c.source_execution_generation,
    );
    ensure_no_snapshot(
        tx,
        id,
        node,
        g,
        sbx.lifecycle_changed_at.max(sbx.created_at),
    )
    .await?;

    let q_upd = sql!(
        "UPDATE sandboxes SET lifecycle = 'suspending' \
          WHERE id = $1 AND lifecycle = $2 AND active_node_id = $3 RETURNING lifecycle_changed_at"
    );
    let ts: OffsetDateTime = db(sqlx::query_scalar(q_upd)
        .bind(id)
        .bind(c.source_lifecycle.as_str())
        .bind(node)
        .fetch_one((&mut *tx).into_sqlx())
        .await)?;
    let row = claim_query(&SQL_SUSPEND)
        .bind(c.claim_nonce)
        .fetch_one((&mut *tx).into_sqlx())
        .await;
    Ok(SourceSuspendOwnership::Claimed {
        claim: Box::new(parse_one(row)?),
        lifecycle_changed_at: ts,
    })
}

/// Bind a verified durable migration suspend artifact carrying
/// `snapshots.migration_claim_nonce = claim.claim_nonce` to a `suspending`
/// claim and commit the suspend marker on `sandboxes` and
/// `sandbox_k8s_executions`.
///
/// The caller must pass an open `READ COMMITTED` transaction.
pub async fn bind_artifact(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
    req: &BindArtifactRequest,
) -> ClaimResult<BindArtifactOutcome> {
    let (sbx, c) = lock_fenced_existing(tx, fence).await?;
    let (id, nonce) = (c.sandbox_id, c.claim_nonce);
    match c.status {
        ClaimStatus::ArtifactBound => {
            let same = c.artifact_binding.as_ref().is_some_and(|b| {
                b.snapshot_id == req.snapshot_id && b.local_artifact_id == req.local_artifact_id
            });
            return if same {
                Ok(BindArtifactOutcome::AlreadyBound(c))
            } else {
                Err(E::IdempotencyConflict(nonce, "bound to different artifact"))
            };
        }
        ClaimStatus::Claimed => {
            return if sbx.lifecycle == SandboxLifecycle::Suspended.as_str() {
                Err(E::AmbiguousOrUnownedSuspend(id, nonce))
            } else {
                Err(E::SourceSuspendNotOwned(id, sbx.lifecycle))
            };
        }
        ClaimStatus::Suspending => {}
        _ => req_status(&c, ClaimStatus::Suspending)?,
    }

    match sbx.lifecycle.as_str() {
        "suspending" => {}
        "suspended" => return Err(E::AmbiguousOrUnownedSuspend(id, nonce)),
        "started" | "paused" => return Err(E::SourceSuspendNotOwned(id, sbx.lifecycle)),
        _ => return Err(bad_lc(id, &sbx, "suspending")),
    }
    req_node(&sbx, id, c.source_node_id)?;
    let ex = verify_claim_exec(tx, &sbx, &c, true).await?;

    let art_mismatch = sbx.current_local_artifact_id != Some(req.local_artifact_id)
        || sbx.current_local_artifact_kind.as_deref() != Some(ArtifactKind::Full.as_str())
        || sbx.current_local_artifact_origin.as_deref() != Some(ArtifactOrigin::Suspend.as_str());
    if ex.state == "suspended" && sbx.current_local_artifact_id.is_some() && art_mismatch {
        return Err(E::CommittedArtifactMismatch(id));
    }

    let q_snap = sqlx::AssertSqlSafe(SQL_SNAPSHOT_CANDIDATE.as_str());
    let snap: Option<SnapRow> = db(sqlx::query_as(q_snap)
        .bind(req.snapshot_id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await)?;
    validate_snapshot(snap, &c, &sbx, req)?;

    if ex.state == "running" {
        let q_ex = sql!(
            "UPDATE sandbox_k8s_executions SET state = 'suspended', updated_at = NOW() \
              WHERE sandbox_id = $1 AND id = $2 AND active AND state = 'running'"
        );
        let res = db(sqlx::query(q_ex)
            .bind(id)
            .bind(c.source_execution_id)
            .execute((&mut *tx).into_sqlx())
            .await)?;
        if res.rows_affected() != 1 {
            let (ex_id, g) = (c.source_execution_id, c.source_execution_generation);
            return Err(E::StaleSourceExecution(id, ex_id, g));
        }
    }

    let q_sbx = sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'full', \
                current_local_artifact_origin = 'suspend' WHERE id = $1 AND lifecycle = 'suspending'"
    );
    let res = db(sqlx::query(q_sbx)
        .bind(id)
        .bind(req.local_artifact_id)
        .execute((&mut *tx).into_sqlx())
        .await)?;
    if res.rows_affected() != 1 {
        return Err(bad_lc(id, &sbx, "suspending"));
    }

    let row = claim_query(&SQL_BIND)
        .bind(nonce)
        .bind(req.snapshot_id)
        .bind(req.local_artifact_id)
        .fetch_one((&mut *tx).into_sqlx())
        .await;
    Ok(BindArtifactOutcome::Bound(parse_one(row)?))
}

/// Explicitly complete an `artifact_bound` claim after the sandbox is live on a
/// non-source destination node and execution.
///
/// The caller must pass an open `READ COMMITTED` transaction.
pub async fn complete(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
    req: &CompleteClaimRequest,
) -> ClaimResult<CompleteClaimOutcome> {
    let (sbx, c) = lock_fenced(tx, fence).await?;
    if c.status == ClaimStatus::Completed {
        let exp = CompletionOutcome {
            destination_node_id: req.destination_node_id,
            destination_execution_id: req.destination_execution_id,
            used_fallback: req.used_fallback,
        };
        return if c.completion.as_ref() == Some(&exp) {
            Ok(CompleteClaimOutcome::AlreadyCompleted(c))
        } else {
            Err(E::IdempotencyConflict(fence.claim_nonce, "outcome differs"))
        };
    }
    req_status(&c, ClaimStatus::ArtifactBound)?;

    let bad = |msg: &'static str| E::InvalidCompletion(c.claim_nonce, msg);
    if req.destination_node_id == c.source_node_id {
        return Err(bad("destination_node_id must differ from source"));
    } else if req.destination_execution_id == c.source_execution_id {
        return Err(bad("destination_execution_id must differ"));
    } else if req.used_fallback && c.preferred_cohort.is_none() {
        return Err(bad("used_fallback requires preferred_cohort"));
    }

    let sbx = sbx.ok_or(E::SandboxNotFound(c.sandbox_id))?;
    if sbx.active_node_id != Some(req.destination_node_id) {
        return Err(bad("active_node_id != destination_node_id"));
    } else if sbx.lifecycle != c.source_lifecycle.as_str() {
        return Err(bad("sandbox not restored to source_lifecycle"));
    }
    let dst = lock_exec(tx, c.sandbox_id, req.destination_execution_id)
        .await?
        .ok_or_else(|| bad("destination execution row not found"))?;
    let conflict = node_conflicts(
        sbx.active_k8s_node_name.as_deref(),
        dst.k8s_node_name.as_deref(),
    );
    if !dst.active
        || dst.state != "running"
        || dst.generation <= c.source_execution_generation.get()
        || conflict
    {
        return Err(bad(
            "destination execution is not an active running successor",
        ));
    }

    let row = claim_query(&SQL_COMPLETE)
        .bind(c.claim_nonce)
        .bind(req.destination_node_id)
        .bind(req.destination_execution_id)
        .bind(req.used_fallback)
        .fetch_one((&mut *tx).into_sqlx())
        .await;
    Ok(CompleteClaimOutcome::Completed(parse_one(row)?))
}

/// Safely cancel an active claim when no claim-owned transient transition is
/// in flight on `sandboxes`.
///
/// A `claimed` claim may cancel even if another writer concurrently moved
/// `sandboxes.lifecycle` to `suspending` (never interfering with that writer).
/// A `suspending` or `artifact_bound` claim refuses cancellation while
/// `sandboxes.lifecycle` is `suspending` or `restoring` so the sandbox is never
/// stranded mid-transition. The caller must pass an open `READ COMMITTED`
/// transaction.
pub async fn cancel(tx: &mut Tx<'_>, fence: &ClaimFence<'_>) -> ClaimResult<CancelClaimOutcome> {
    let (sbx, c) = lock_fenced(tx, fence).await?;
    if c.status == ClaimStatus::Cancelled {
        return Ok(CancelClaimOutcome::AlreadyCancelled(c));
    }
    if !c.is_active() {
        return Err(bad_status(
            &c,
            "'claimed', 'suspending', or 'artifact_bound'",
        ));
    }
    if let Some(sbx) = sbx {
        let own = matches!(
            c.status,
            ClaimStatus::Suspending | ClaimStatus::ArtifactBound
        );
        if own && matches!(sbx.lifecycle.as_str(), "suspending" | "restoring") {
            return Err(bad_lc(c.sandbox_id, &sbx, "non-transient lifecycle"));
        }
    }
    exec_cancel(tx, c.claim_nonce).await
}

/// Abort a pre-RPC [`claim_source_suspend`] transition and cancel the claim
/// atomically, provided this claim holds `status = 'suspending'` and no
/// `creating` or `ready` full suspend snapshot has registered for the source
/// execution.
///
/// Because `status = 'suspending'` is required, this verb can never revert an
/// unrelated `suspend::claim` transition. The caller must pass an open
/// `READ COMMITTED` transaction.
pub async fn release_uncommitted_source_suspend_and_cancel(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
) -> ClaimResult<CancelClaimOutcome> {
    let (sbx, c) = lock_fenced_existing(tx, fence).await?;
    if c.status == ClaimStatus::Cancelled {
        return Ok(CancelClaimOutcome::AlreadyCancelled(c));
    }
    req_status(&c, ClaimStatus::Suspending)?;
    req_lc(&sbx, c.sandbox_id, "suspending")?;
    req_node(&sbx, c.sandbox_id, c.source_node_id)?;
    verify_claim_exec(tx, &sbx, &c, false).await?;
    let cutoff = sbx
        .lifecycle_changed_at
        .min(c.source_suspend_claimed_at.unwrap_or(c.claimed_at));
    let (id, node, g) = (
        c.sandbox_id,
        c.source_node_id,
        c.source_execution_generation,
    );
    ensure_no_snapshot(tx, id, node, g, cutoff).await?;

    let q = sql!(
        "UPDATE sandboxes SET lifecycle = $2 WHERE id = $1 AND lifecycle = 'suspending' AND active_node_id = $3"
    );
    let rev = db(sqlx::query(q)
        .bind(id)
        .bind(c.source_lifecycle.as_str())
        .bind(node)
        .execute((&mut *tx).into_sqlx())
        .await)?;
    if rev.rows_affected() != 1 {
        return Err(bad_lc(id, &sbx, "suspending"));
    }
    exec_cancel(tx, c.claim_nonce).await
}

#[cfg(test)]
mod tests;
