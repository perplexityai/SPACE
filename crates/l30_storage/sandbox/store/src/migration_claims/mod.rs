//! Fenced pre-suspension migration claims for controlled cross-node sandbox evacuation.
//!
//! Establishes exclusive control-plane ownership over a live sandbox (`started` or `paused`)
//! before source suspension, binds the durable suspend artifact idempotently by
//! `snapshots.migration_claim_nonce`, and records non-source completion or safe cancellation.
//! Claims never expire on a timeout, settled claims never resurrect, and v1
//! `evacuation_restore_target` markers remain untouched.
//!
//! Every mutating verb and [`authorize_operation`] requires an open `READ COMMITTED` [`Tx`]
//! locking `sandboxes FOR UPDATE` first: [`enroll`] pins `(source_node_id, source_execution_id,
//! source_execution_generation, source_pod_uid)` and rejects competing `creating`/`ready` suspend
//! snapshots; [`claim_source_suspend`] atomically claims `suspending` while fencing ordinary
//! suspend/restore/drain/memory-drop/projection paths; [`bind_artifact`] requires committed
//! source-suspend evidence, matching `migration_claim_nonce`, post-claim capture timestamp, and
//! `suspend_snapshot_is_current_capture`.

use std::fmt;
use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_k8s_ids::PodUid;
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use thiserror::Error;
use time::OffsetDateTime;
use uuid::Uuid;

const CLAIM_COLS: &str = "claim_nonce, sandbox_id, claim_generation, status, campaign_id, \
    wave_id, owner_id, source_lifecycle, source_node_id, source_execution_id, \
    source_execution_generation, source_pod_uid, preferred_cohort_key, preferred_cohort_value, \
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
    SQL_INSERT => "INSERT INTO sandbox_migration_claims (claim_nonce, sandbox_id, claim_generation, active_sandbox_id, status, campaign_id, wave_id, owner_id, source_lifecycle, source_node_id, source_execution_id, source_execution_generation, source_pod_uid, preferred_cohort_key, preferred_cohort_value) VALUES ($1, $2, $3, $2, 'claimed', $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) RETURNING {cols}";
    SQL_SUSPEND => "UPDATE sandbox_migration_claims SET status = 'suspending', source_suspend_claimed_at = GREATEST(NOW(), claimed_at), updated_at = NOW() WHERE claim_nonce = $1 AND status = 'claimed' RETURNING {cols}";
    SQL_BIND => "UPDATE sandbox_migration_claims SET status = 'artifact_bound', bound_snapshot_id = $2, bound_local_artifact_id = $3, artifact_bound_at = GREATEST(NOW(), claimed_at, source_suspend_claimed_at), updated_at = NOW() WHERE claim_nonce = $1 AND status = 'suspending' RETURNING {cols}";
    SQL_COMPLETE => "UPDATE sandbox_migration_claims SET status = 'completed', active_sandbox_id = NULL, destination_node_id = $2, destination_execution_id = $3, used_fallback = $4, settled_at = GREATEST(NOW(), artifact_bound_at), updated_at = NOW() WHERE claim_nonce = $1 AND status = 'artifact_bound' RETURNING {cols}";
    SQL_CANCEL => "UPDATE sandbox_migration_claims SET status = 'cancelled', active_sandbox_id = NULL, settled_at = GREATEST(NOW(), claimed_at, COALESCE(source_suspend_claimed_at, claimed_at), COALESCE(artifact_bound_at, claimed_at)), updated_at = NOW() WHERE claim_nonce = $1 AND status IN ('claimed', 'suspending', 'artifact_bound') RETURNING {cols}";
}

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
    /// Result of [`cancel`] and cancel-on-relinquish helpers.
    CancelClaimOutcome { Cancelled, AlreadyCancelled };
}

macro_rules! str_enum {
    ($(#[$m:meta])* pub enum $name:ident { $($var:ident => $s:literal),+ $(,)? }) => {
        $(#[$m])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $name { $($var),+ }
        impl $name { pub const fn as_str(self) -> &'static str { match self { $(Self::$var => $s),+ } } }
        impl TryFrom<&str> for $name {
            type Error = E;
            fn try_from(v: &str) -> ClaimResult<Self> {
                match v { $($s => Ok(Self::$var),)+ o => Err(E::CorruptRow(format!("unknown {}: '{o}'", stringify!($name)))) }
            }
        }
    };
}

macro_rules! bind { ($q:expr; $($arg:expr),+ $(,)?) => { $q$(.bind($arg))+ }; }
macro_rules! check { ($err:expr; $($cond:expr => $msg:literal),+ $(,)?) => { $(if !($cond) { return Err($err($msg)); })+ }; }

str_enum! {
    /// Lifecycle status of a row in `sandbox_migration_claims`.
    pub enum ClaimStatus { Claimed => "claimed", Suspending => "suspending", ArtifactBound => "artifact_bound", Completed => "completed", Cancelled => "cancelled" }
}
impl ClaimStatus {
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Claimed | Self::Suspending | Self::ArtifactBound)
    }
    pub const fn is_settled(self) -> bool {
        !self.is_active()
    }
}
str_enum! {
    /// Prior running lifecycle captured on pre-suspension claim enrollment.
    pub enum SourceLifecycle { Started => "started", Paused => "paused" }
}
impl From<SourceLifecycle> for SandboxLifecycle {
    fn from(v: SourceLifecycle) -> Self {
        match v {
            SourceLifecycle::Started => Self::Started,
            SourceLifecycle::Paused => Self::Paused,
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
    pub source_pod_uid: PodUid,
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
    /// Monotonic generation (`ClaimGeneration::FIRST`, or `latest + 1` after settlement).
    pub expected_claim_generation: ClaimGeneration,
    pub campaign_id: &'a str,
    pub wave_id: &'a str,
    pub owner_id: &'a str,
    pub source_node_id: NodeId,
    pub source_execution_id: Uuid,
    pub source_execution_generation: ExecutionGeneration,
    /// Active source pod UID verified under the execution lock.
    pub source_pod_uid: &'a PodUid,
    pub preferred_cohort: Option<(&'a str, &'a str)>,
}

/// Request to bind a verified durable suspend artifact to a `suspending` claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindArtifactRequest<'a> {
    pub snapshot_id: SnapshotId,
    pub local_artifact_id: LocalArtifactId,
    /// Source pod UID re-verified under the execution lock.
    pub expected_source_pod_uid: &'a PodUid,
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
    Claimed(Box<MigrationClaim>, OffsetDateTime),
    AlreadyOwned(Box<MigrationClaim>, OffsetDateTime),
}

impl SourceSuspendOwnership {
    pub fn claim(&self) -> &MigrationClaim {
        match self {
            Self::Claimed(c, _) | Self::AlreadyOwned(c, _) => c,
        }
    }
    pub fn lifecycle_changed_at(&self) -> OffsetDateTime {
        match *self {
            Self::Claimed(_, ts) | Self::AlreadyOwned(_, ts) => ts,
        }
    }
}

/// Store-level admission decision for sandbox operations checked against an active migration claim.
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
    #[error("migration claim mutations require READ COMMITTED isolation (got '{0}')")]
    UnsupportedTransactionIsolation(String),
    #[error("sandbox {0} not found")]
    SandboxNotFound(SandboxId),
    #[error("migration claim {0} not found")]
    ClaimNotFound(Uuid),
    #[error(
        "sandbox {sandbox_id} owned by claim {existing_claim_nonce} (gen {existing_generation}, {existing_owner_id})"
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
    #[error("sandbox {0} has active v1 evacuation_restore_target '{1}'")]
    EvacuationMarkerActive(SandboxId, String),
    #[error("sandbox {0} active_node_id is {2:?}, expected {1}")]
    SourceNodeMismatch(SandboxId, NodeId, Option<NodeId>),
    #[error("sandbox {0} source execution {1} (gen {2}) is stale or inactive")]
    StaleSourceExecution(SandboxId, Uuid, ExecutionGeneration),
    #[error("sandbox {0} has competing suspend snapshot for execution gen {1}")]
    ConcurrentSuspendInProgress(SandboxId, ExecutionGeneration),
    #[error("sandbox {0} suspend ownership not held by claim (lifecycle '{1}')")]
    SourceSuspendNotOwned(SandboxId, String),
    #[error("sandbox {0} source execution has not committed suspend for claim {1}")]
    SourceSuspendNotCommitted(SandboxId, Uuid),
    #[error("sandbox {0} became 'suspended' outside claim {1} handshake")]
    AmbiguousOrUnownedSuspend(SandboxId, Uuid),
    #[error("snapshot {0} not eligible for migration claim binding: {1}")]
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
    source_pod_uid: String,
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

macro_rules! opt_group {
    ($m:literal; ($a:expr, $b:expr) => ($pa:ident, $pb:ident) => $out:expr) => {
        match ($a, $b) {
            (Some($pa), Some($pb)) => Some($out),
            (None, None) => None,
            _ => return Err(E::CorruptRow($m.into())),
        }
    };
    ($m:literal; ($a:expr, $b:expr, $c:expr) => ($pa:ident, $pb:ident, $pc:ident) => $out:expr) => {
        match ($a, $b, $c) {
            (Some($pa), Some($pb), Some($pc)) => Some($out),
            (None, None, None) => None,
            _ => return Err(E::CorruptRow($m.into())),
        }
    };
}

impl TryFrom<ClaimRow> for MigrationClaim {
    type Error = E;
    fn try_from(r: ClaimRow) -> ClaimResult<Self> {
        let g = r.source_execution_generation;
        let eg = ExecutionGeneration::new(g).map_err(|_| E::CorruptRow(format!("gen {g}")))?;
        let pod =
            PodUid::parse(r.source_pod_uid).map_err(|e| E::CorruptRow(format!("pod: {e}")))?;
        let preferred_cohort = opt_group!("partial cohort"; (r.preferred_cohort_key, r.preferred_cohort_value) => (key, value) => PreferredCohort { key, value });
        let artifact_binding = opt_group!("partial artifact"; (r.bound_snapshot_id, r.bound_local_artifact_id, r.artifact_bound_at) => (snapshot_id, local_artifact_id, bound_at) => ArtifactBinding { snapshot_id, local_artifact_id, bound_at });
        let completion = opt_group!("partial completion"; (r.destination_node_id, r.destination_execution_id, r.used_fallback) => (destination_node_id, destination_execution_id, used_fallback) => CompletionOutcome { destination_node_id, destination_execution_id, used_fallback });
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
            source_execution_generation: eg,
            source_pod_uid: pod,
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
}

#[derive(sqlx::FromRow)]
struct ExecRow {
    generation: i64,
    state: String,
    active: bool,
    k8s_node_name: Option<String>,
    pod_uid: Option<String>,
    has_pod_ip: bool,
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

macro_rules! ensure {
    ($c:expr => $e:expr) => {
        if !($c) {
            return Err($e);
        }
    };
}
fn db<T>(r: Result<T, sqlx::Error>) -> ClaimResult<T> {
    r.map_err(|e| E::Database(DbError::from(e)))
}
fn cq(
    q: &'static LazyLock<String>,
) -> sqlx::query::QueryAs<'static, sqlx::Postgres, ClaimRow, sqlx::postgres::PgArguments> {
    sqlx::query_as::<_, ClaimRow>(sqlx::AssertSqlSafe(q.as_str()))
}
fn parse_opt(r: Result<Option<ClaimRow>, sqlx::Error>) -> ClaimResult<Option<MigrationClaim>> {
    db(r)?.map(MigrationClaim::try_from).transpose()
}
fn parse_one(r: Result<ClaimRow, sqlx::Error>) -> ClaimResult<MigrationClaim> {
    MigrationClaim::try_from(db(r)?)
}
fn parse_vec(r: Result<Vec<ClaimRow>, sqlx::Error>) -> ClaimResult<Vec<MigrationClaim>> {
    db(r)?.into_iter().map(MigrationClaim::try_from).collect()
}
fn bad_status(c: &MigrationClaim, expected: &'static str) -> E {
    let (claim_nonce, actual) = (c.claim_nonce, c.status);
    E::InvalidClaimStatus {
        claim_nonce,
        actual,
        expected,
    }
}
fn non_blank(f: &'static str, v: &str) -> ClaimResult<()> {
    ensure!(!v.trim().is_empty() => E::InvalidInput(f, "blank".into()));
    Ok(())
}
fn pos_limit(limit: i64) -> ClaimResult<()> {
    ensure!(limit > 0 => E::InvalidInput("limit", format!("got {limit}")));
    Ok(())
}
async fn cancel_row(tx: &mut Tx<'_>, nonce: Uuid) -> ClaimResult<CancelClaimOutcome> {
    let r = cq(&SQL_CANCEL).bind(nonce).fetch_one(tx.into_sqlx()).await;
    Ok(CancelClaimOutcome::Cancelled(parse_one(r)?))
}
async fn read_iso<'e>(ex: impl sqlx::PgExecutor<'e>) -> Result<String, sqlx::Error> {
    sqlx::query_scalar(sql!("SELECT current_setting('transaction_isolation')"))
        .fetch_one(ex)
        .await
}
/// Verify the active transaction uses `READ COMMITTED` isolation so post-lock
/// queries observe freshly committed migration claims.
pub(crate) async fn ensure_read_committed<'e>(
    ex: impl sqlx::PgExecutor<'e>,
    caller: &str,
) -> Result<(), DbError> {
    if read_iso(ex).await? == "read committed" {
        Ok(())
    } else {
        Err(sqlx::Error::InvalidArgument(format!("{caller} requires READ COMMITTED")).into())
    }
}
async fn require_read_committed(tx: &mut Tx<'_>) -> ClaimResult<()> {
    let iso = db(read_iso(tx.into_sqlx()).await)?;
    ensure!(iso == "read committed" => E::UnsupportedTransactionIsolation(iso));
    Ok(())
}
async fn lock_sandbox(tx: &mut Tx<'_>, id: SandboxId) -> ClaimResult<Option<SbxRow>> {
    let q = sql!(
        "SELECT s.lifecycle, s.active_node_id, nk.k8s_node_name AS active_k8s_node_name, \
                s.evacuation_restore_target, s.current_local_artifact_id, \
                s.current_local_artifact_kind, s.current_local_artifact_origin, s.lifecycle_changed_at \
           FROM sandboxes s LEFT JOIN node_k8s nk ON nk.node_id = s.active_node_id WHERE s.id = $1 FOR UPDATE OF s"
    );
    let q = sqlx::query_as(q).bind(id);
    db(q.fetch_optional(tx.into_sqlx()).await)
}
async fn lock_exec(tx: &mut Tx<'_>, id: SandboxId, ex: Uuid) -> ClaimResult<Option<ExecRow>> {
    let q = sql!(
        "SELECT generation, state, active, k8s_node_name, pod_uid, (pod_ip IS NOT NULL) AS has_pod_ip \
           FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND id = $2 FOR UPDATE"
    );
    let q = bind!(sqlx::query_as(q); id, ex);
    db(q.fetch_optional(tx.into_sqlx()).await)
}
type Src<'a> = (SandboxId, NodeId, Uuid, ExecutionGeneration, &'a PodUid);
async fn verify_exec(
    tx: &mut Tx<'_>,
    sbx: &SbxRow,
    s: Src<'_>,
    susp: bool,
) -> ClaimResult<ExecRow> {
    let (id, node, ex_id, g, pod) = s;
    ensure!(sbx.active_node_id == Some(node) => E::SourceNodeMismatch(id, node, sbx.active_node_id));
    let stale = || E::StaleSourceExecution(id, ex_id, g);
    let ex = lock_exec(tx, id, ex_id).await?.ok_or_else(stale)?;
    let q = sql!(
        "SELECT EXISTS (SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation > $2)"
    );
    let q = bind!(sqlx::query_scalar(q); id, g.get());
    let succ: bool = db(q.fetch_one(tx.into_sqlx()).await)?;
    let st_ok = ex.state == "running" || (susp && ex.state == "suspended");
    let n_ok = matches!((sbx.active_k8s_node_name.as_deref(), ex.k8s_node_name.as_deref()), (Some(a), Some(b)) if a == b);
    let ok = ex.active
        && st_ok
        && ex.pod_uid.as_deref() == Some(pod.as_str())
        && ex.generation == g.get()
        && n_ok
        && !succ;
    ensure!(ok => stale());
    Ok(ex)
}
async fn verify_src(
    tx: &mut Tx<'_>,
    sbx: &SbxRow,
    c: &MigrationClaim,
    pod: &PodUid,
    susp: bool,
) -> ClaimResult<ExecRow> {
    let (id, ex, g) = (
        c.sandbox_id,
        c.source_execution_id,
        c.source_execution_generation,
    );
    ensure!(pod == &c.source_pod_uid => E::StaleSourceExecution(id, ex, g));
    verify_exec(
        tx,
        sbx,
        (id, c.source_node_id, ex, g, &c.source_pod_uid),
        susp,
    )
    .await
}

const SNAP_SUSPEND_WHERE: &str = "sn.sandbox_id = $1 AND sn.type = 'full' \
    AND (sn.artifact_kind IS NULL OR sn.artifact_kind = 'full') \
    AND (sn.artifact_origin IS NULL OR sn.artifact_origin = 'suspend') \
    AND sn.state IN ('creating', 'ready')";

/// Reject if any `creating` or `ready` full suspend snapshot exists for `(node, g)`
/// (or a legacy generationless row). Omits a `snapshots.timestamp` cutoff because
/// `snapshot_store::insert` stamps transaction-start `NOW()`.
async fn no_snap(
    tx: &mut Tx<'_>,
    id: SandboxId,
    node: NodeId,
    g: ExecutionGeneration,
) -> ClaimResult<()> {
    static Q: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT EXISTS (SELECT 1 FROM snapshots sn WHERE {SNAP_SUSPEND_WHERE} \
             AND (sn.generation IS NULL OR sn.generation = $2) \
             AND (sn.source_node_id IS NULL OR sn.source_node_id = $3))"
        ))
    });
    let q = bind!(sqlx::query_scalar(sqlx::AssertSqlSafe(Q.as_str())); id, g.get(), node);
    ensure!(!db::<bool>(q.fetch_one(tx.into_sqlx()).await)? => E::ConcurrentSuspendInProgress(id, g));
    Ok(())
}
async fn no_snap_for(tx: &mut Tx<'_>, c: &MigrationClaim) -> ClaimResult<()> {
    no_snap(
        tx,
        c.sandbox_id,
        c.source_node_id,
        c.source_execution_generation,
    )
    .await
}
async fn lock_fenced(
    tx: &mut Tx<'_>,
    f: &ClaimFence<'_>,
) -> ClaimResult<(Option<SbxRow>, MigrationClaim)> {
    require_read_committed(tx).await?;
    non_blank("owner_id", f.owner_id)?;
    let sbx = lock_sandbox(tx, f.sandbox_id).await?;
    let q = cq(&SQL_LOCK_BY_NONCE).bind(f.claim_nonce);
    let c = parse_opt(q.fetch_optional(tx.into_sqlx()).await)?
        .ok_or(E::ClaimNotFound(f.claim_nonce))?;
    let n = c.claim_nonce;
    ensure!(c.sandbox_id == f.sandbox_id => E::SandboxMismatch(n, f.sandbox_id, c.sandbox_id));
    ensure!(c.claim_generation == f.claim_generation => E::StaleClaimGeneration(n, f.claim_generation, c.claim_generation));
    ensure!(c.owner_id == f.owner_id => E::WrongOwner(n, f.owner_id.into(), c.owner_id.clone()));
    Ok((sbx, c))
}
async fn lock_fenced_sbx(
    tx: &mut Tx<'_>,
    f: &ClaimFence<'_>,
) -> ClaimResult<(SbxRow, MigrationClaim)> {
    let (sbx, c) = lock_fenced(tx, f).await?;
    Ok((sbx.ok_or(E::SandboxNotFound(f.sandbox_id))?, c))
}
async fn verify_suspending(
    tx: &mut Tx<'_>,
    sbx: &SbxRow,
    c: &MigrationClaim,
    pod: &PodUid,
    susp: bool,
) -> ClaimResult<ExecRow> {
    ensure!(c.status == ClaimStatus::Suspending => bad_status(c, "suspending"));
    ensure!(sbx.lifecycle == "suspending" => E::InvalidSandboxLifecycle(c.sandbox_id, sbx.lifecycle.clone(), "suspending"));
    verify_src(tx, sbx, c, pod, susp).await
}

fn suspend_cutoff(sbx: &SbxRow, c: &MigrationClaim) -> ClaimResult<OffsetDateTime> {
    let sus = c
        .source_suspend_claimed_at
        .ok_or_else(|| E::CorruptRow("missing suspend ts".into()))?;
    Ok(sbx.lifecycle_changed_at.max(c.claimed_at).max(sus))
}

fn validate_snapshot(
    snap: Option<SnapRow>,
    c: &MigrationClaim,
    sbx: &SbxRow,
    req: &BindArtifactRequest<'_>,
) -> ClaimResult<()> {
    let err = |msg: &'static str| E::ArtifactNotEligible(req.snapshot_id, msg);
    let s = snap.ok_or_else(|| err("snapshot row not found"))?;
    let cutoff = suspend_cutoff(sbx, c)?;
    let full = s.snapshot_type == "full" && s.artifact_kind.as_deref() == Some("full");
    let orig = s.artifact_origin.as_deref() == Some(ArtifactOrigin::Suspend.as_str());
    check!(err;
        s.sandbox_id == c.sandbox_id => "different sandbox",
        s.local_artifact_id == Some(req.local_artifact_id) => "local_artifact_id mismatch",
        full => "not a full artifact",
        orig => "origin is not suspend",
        s.state == "ready" => "not ready",
        s.source_node_id == Some(c.source_node_id) => "source_node_id mismatch",
        s.generation == Some(c.source_execution_generation.get()) => "execution generation mismatch",
        s.migration_claim_nonce.is_some() => "lacks migration_claim_nonce provenance",
        s.migration_claim_nonce == Some(c.claim_nonce) => "migration_claim_nonce mismatch",
        s.capture_registered_at >= cutoff => "capture predates migration suspend ownership",
        s.has_live_location => "no live durable storage location",
        !s.has_inflight_creating => "in-flight creating full snapshot exists",
        s.is_current_capture => "not the sandbox's current full suspend capture",
    );
    Ok(())
}

/// Read any claim (active or settled) by `claim_nonce`.
pub async fn get_by_nonce(ex: impl Executor<'_>, n: Uuid) -> ClaimResult<Option<MigrationClaim>> {
    parse_opt(
        cq(&SQL_GET_BY_NONCE)
            .bind(n)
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
        cq(&SQL_GET_ACTIVE)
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

/// Check operation admission against any active migration claim inside a `READ COMMITTED` tx.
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
    let reason = match presented {
        None => Some("sandbox is owned by an active migration claim"),
        Some(f) if f.claim_nonce != act.claim_nonce => Some("claim_nonce mismatch"),
        Some(f) if f.sandbox_id != act.sandbox_id => Some("sandbox_id mismatch"),
        Some(f) if f.claim_generation != act.claim_generation => Some("stale claim_generation"),
        Some(f) if f.owner_id != act.owner_id => Some("owner_id mismatch"),
        Some(_) => None,
    };
    let active_claim = Box::new(act);
    Ok(match reason {
        Some(reason) => OperationAdmission::BlockedByActiveClaim {
            active_claim,
            reason,
        },
        None => OperationAdmission::AuthorizedOwner(active_claim),
    })
}

/// List active claims in `status` (oldest-first).
pub async fn list_active_by_status(
    ex: impl Executor<'_>,
    status: ClaimStatus,
    limit: i64,
) -> ClaimResult<Vec<MigrationClaim>> {
    ensure!(status.is_active() => E::InvalidInput("status", format!("'{status:?}' is not active")));
    pos_limit(limit)?;
    let q = bind!(cq(&SQL_LIST_BY_STATUS); status.as_str(), limit);
    parse_vec(q.fetch_all(ex.into_sqlx()).await)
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
    let q = bind!(cq(&SQL_LIST_BY_WAVE); campaign_id, wave_id, limit);
    parse_vec(q.fetch_all(ex.into_sqlx()).await)
}

/// List active claims targeting `source_node_id`.
pub async fn list_active_for_source_node(
    ex: impl Executor<'_>,
    source_node_id: NodeId,
    limit: i64,
) -> ClaimResult<Vec<MigrationClaim>> {
    pos_limit(limit)?;
    let q = bind!(cq(&SQL_LIST_BY_NODE); source_node_id, limit);
    parse_vec(q.fetch_all(ex.into_sqlx()).await)
}

/// Prune settled claim history older than `settled_before`, retaining the highest
/// `claim_generation` row per non-deleted sandbox to preserve generation monotonicity.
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
    Ok(db(bind!(sqlx::query(q); settled_before, limit)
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

    let (id, node, ex_id, g) = (
        req.sandbox_id,
        req.source_node_id,
        req.source_execution_id,
        req.source_execution_generation,
    );
    let sbx = lock_sandbox(tx, id).await?;
    let q = cq(&SQL_LOCK_BY_NONCE).bind(req.claim_nonce);
    if let Some(ex) = parse_opt(q.fetch_optional(tx.into_sqlx()).await)? {
        ensure!(ex.status.is_active() => bad_status(&ex, "active (settled cannot resurrect)"));
        let cohort = req.preferred_cohort.map(|(k, v)| PreferredCohort {
            key: k.into(),
            value: v.into(),
        });
        let same = ex.sandbox_id == id
            && ex.claim_generation == req.expected_claim_generation
            && ex.campaign_id == req.campaign_id
            && ex.wave_id == req.wave_id
            && ex.owner_id == req.owner_id
            && ex.source_node_id == node
            && ex.source_execution_id == ex_id
            && ex.source_execution_generation == g
            && ex.source_pod_uid == *req.source_pod_uid
            && ex.preferred_cohort == cohort;
        ensure!(same => E::IdempotencyConflict(req.claim_nonce, "params mismatch"));
        return Ok(EnrollOutcome::AlreadyEnrolled(ex));
    }

    let sbx = sbx.ok_or(E::SandboxNotFound(id))?;
    if let Some(ex) = get_active(&mut *tx, id).await? {
        return Err(E::AlreadyClaimed {
            sandbox_id: id,
            existing_claim_nonce: ex.claim_nonce,
            existing_generation: ex.claim_generation,
            existing_owner_id: ex.owner_id,
        });
    }
    let latest = latest_claim_generation(&mut *tx, id).await?;
    let next = ClaimGeneration::new(latest.map_or(1, |x| x.get() + 1))?;
    ensure!(req.expected_claim_generation == next => E::StaleClaimGeneration(req.claim_nonce, req.expected_claim_generation, next));
    if let Some(m) = sbx.evacuation_restore_target {
        return Err(E::EvacuationMarkerActive(id, m));
    }
    let src_lc = SourceLifecycle::try_from(sbx.lifecycle.as_str()).map_err(|_| {
        E::InvalidSandboxLifecycle(id, sbx.lifecycle.clone(), "'started' or 'paused'")
    })?;
    verify_exec(tx, &sbx, (id, node, ex_id, g, req.source_pod_uid), false).await?;
    no_snap(tx, id, node, g).await?;

    let (ck, cv) = req
        .preferred_cohort
        .map_or((None, None), |(k, v)| (Some(k), Some(v)));
    let q = bind!(cq(&SQL_INSERT);
        req.claim_nonce, id, next.get(), req.campaign_id, req.wave_id, req.owner_id,
        src_lc.as_str(), node, ex_id, g.get(), req.source_pod_uid.as_str(), ck, cv,
    );
    Ok(EnrollOutcome::Enrolled(parse_one(
        q.fetch_one(tx.into_sqlx()).await,
    )?))
}

/// Atomically acquire source-suspension ownership for an enrolled claim.
pub async fn claim_source_suspend(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
    expected_source_pod_uid: &PodUid,
) -> ClaimResult<SourceSuspendOwnership> {
    let (sbx, c) = lock_fenced_sbx(tx, fence).await?;
    match c.status {
        ClaimStatus::Suspending => {
            ensure!(sbx.lifecycle == "suspending" => E::InvalidSandboxLifecycle(c.sandbox_id, sbx.lifecycle, "suspending"));
            verify_src(tx, &sbx, &c, expected_source_pod_uid, true).await?;
            return Ok(SourceSuspendOwnership::AlreadyOwned(
                Box::new(c),
                sbx.lifecycle_changed_at,
            ));
        }
        ClaimStatus::Claimed => {}
        _ => return Err(bad_status(&c, "'claimed' or 'suspending'")),
    }
    let exp_lc = c.source_lifecycle.as_str();
    ensure!(sbx.lifecycle == exp_lc => E::InvalidSandboxLifecycle(c.sandbox_id, sbx.lifecycle, exp_lc));
    verify_src(tx, &sbx, &c, expected_source_pod_uid, false).await?;
    no_snap_for(tx, &c).await?;

    let q_upd = sql!(
        "UPDATE sandboxes SET lifecycle = 'suspending' WHERE id = $1 AND lifecycle = $2 AND active_node_id = $3 RETURNING lifecycle_changed_at"
    );
    let q = bind!(sqlx::query_scalar(q_upd); c.sandbox_id, exp_lc, c.source_node_id);
    let ts: OffsetDateTime = db(q.fetch_one(tx.into_sqlx()).await)?;
    let row = cq(&SQL_SUSPEND)
        .bind(c.claim_nonce)
        .fetch_one(tx.into_sqlx())
        .await;
    Ok(SourceSuspendOwnership::Claimed(
        Box::new(parse_one(row)?),
        ts,
    ))
}

fn committed_artifact_matches(sbx: &SbxRow, local_artifact_id: LocalArtifactId) -> bool {
    sbx.current_local_artifact_id == Some(local_artifact_id)
        && sbx.current_local_artifact_kind.as_deref() == Some(ArtifactKind::Full.as_str())
        && sbx.current_local_artifact_origin.as_deref() == Some(ArtifactOrigin::Suspend.as_str())
}

/// Record committed source-suspend evidence for a `suspending` claim after the
/// source node confirms VM suspend commit for `local_artifact_id`.
pub async fn record_committed_source_suspend(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
    expected_source_pod_uid: &PodUid,
    local_artifact_id: LocalArtifactId,
) -> ClaimResult<MigrationClaim> {
    let (sbx, c) = lock_fenced_sbx(tx, fence).await?;
    let id = c.sandbox_id;
    let ex = verify_suspending(tx, &sbx, &c, expected_source_pod_uid, true).await?;

    if ex.state == "suspended" {
        if sbx.current_local_artifact_id.is_some() {
            ensure!(committed_artifact_matches(&sbx, local_artifact_id) => E::CommittedArtifactMismatch(id));
            return Ok(c);
        }
    } else {
        let q_ex = sql!(
            "UPDATE sandbox_k8s_executions SET state = 'suspended', updated_at = NOW() \
              WHERE sandbox_id = $1 AND id = $2 AND active AND pod_uid = $3 AND state = 'running'"
        );
        let q = bind!(sqlx::query(q_ex); id, c.source_execution_id, c.source_pod_uid.as_str());
        let n = db(q.execute(tx.into_sqlx()).await)?.rows_affected();
        ensure!(n == 1 => E::StaleSourceExecution(id, c.source_execution_id, c.source_execution_generation));
    }
    let q_sbx = sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2, current_local_artifact_kind = 'full', \
                current_local_artifact_origin = 'suspend' WHERE id = $1 AND lifecycle = 'suspending'"
    );
    let q = bind!(sqlx::query(q_sbx); id, local_artifact_id);
    let n = db(q.execute(tx.into_sqlx()).await)?.rows_affected();
    ensure!(n == 1 => E::InvalidSandboxLifecycle(id, sbx.lifecycle, "suspending"));
    Ok(c)
}

/// Bind a verified durable migration suspend artifact (`migration_claim_nonce = claim_nonce`)
/// after committed source-suspend evidence is recorded on `(exec, sandboxes)`.
pub async fn bind_artifact(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
    req: &BindArtifactRequest<'_>,
) -> ClaimResult<BindArtifactOutcome> {
    let (sbx, c) = lock_fenced_sbx(tx, fence).await?;
    let (id, nonce) = (c.sandbox_id, c.claim_nonce);
    match c.status {
        ClaimStatus::ArtifactBound => {
            ensure!(c.source_pod_uid == *req.expected_source_pod_uid => E::StaleSourceExecution(id, c.source_execution_id, c.source_execution_generation));
            let same = c.artifact_binding.as_ref().is_some_and(|b| {
                b.snapshot_id == req.snapshot_id && b.local_artifact_id == req.local_artifact_id
            });
            ensure!(same => E::IdempotencyConflict(nonce, "bound to different artifact"));
            return Ok(BindArtifactOutcome::AlreadyBound(c));
        }
        ClaimStatus::Claimed => {
            return if sbx.lifecycle == SandboxLifecycle::Suspended.as_str() {
                Err(E::AmbiguousOrUnownedSuspend(id, nonce))
            } else {
                Err(E::SourceSuspendNotOwned(id, sbx.lifecycle))
            };
        }
        ClaimStatus::Suspending => {}
        _ => return Err(bad_status(&c, "suspending")),
    }

    match sbx.lifecycle.as_str() {
        "suspending" => {}
        "suspended" => return Err(E::AmbiguousOrUnownedSuspend(id, nonce)),
        "started" | "paused" => return Err(E::SourceSuspendNotOwned(id, sbx.lifecycle)),
        _ => return Err(E::InvalidSandboxLifecycle(id, sbx.lifecycle, "suspending")),
    }
    let ex = verify_src(tx, &sbx, &c, req.expected_source_pod_uid, true).await?;
    ensure!(ex.state == "suspended" && sbx.current_local_artifact_id.is_some() => E::SourceSuspendNotCommitted(id, nonce));
    ensure!(committed_artifact_matches(&sbx, req.local_artifact_id) => E::CommittedArtifactMismatch(id));

    let q_snap =
        sqlx::query_as(sqlx::AssertSqlSafe(SQL_SNAPSHOT_CANDIDATE.as_str())).bind(req.snapshot_id);
    let snap: Option<SnapRow> = db(q_snap.fetch_optional(tx.into_sqlx()).await)?;
    validate_snapshot(snap, &c, &sbx, req)?;

    let q = bind!(cq(&SQL_BIND); nonce, req.snapshot_id, req.local_artifact_id);
    Ok(BindArtifactOutcome::Bound(parse_one(
        q.fetch_one(tx.into_sqlx()).await,
    )?))
}

/// Explicitly complete an `artifact_bound` claim on a non-source routable destination.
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
        ensure!(c.completion.as_ref() == Some(&exp) => E::IdempotencyConflict(fence.claim_nonce, "outcome differs"));
        return Ok(CompleteClaimOutcome::AlreadyCompleted(c));
    }
    ensure!(c.status == ClaimStatus::ArtifactBound => bad_status(&c, "artifact_bound"));

    let bad = |msg: &'static str| E::InvalidCompletion(c.claim_nonce, msg);
    let sbx = sbx.ok_or(E::SandboxNotFound(c.sandbox_id))?;
    let dst = lock_exec(tx, c.sandbox_id, req.destination_execution_id).await?;
    let dst = dst.ok_or_else(|| bad("destination execution row not found"))?;
    let n_ok = matches!((sbx.active_k8s_node_name.as_deref(), dst.k8s_node_name.as_deref()), (Some(a), Some(b)) if a == b);
    let live = dst.active
        && dst.state == "running"
        && dst.has_pod_ip
        && dst.pod_uid.is_some()
        && dst.generation > c.source_execution_generation.get()
        && n_ok;
    check!(bad;
        req.destination_node_id != c.source_node_id => "destination_node_id == source",
        req.destination_execution_id != c.source_execution_id => "destination_execution_id == source",
        !req.used_fallback || c.preferred_cohort.is_some() => "used_fallback needs preferred_cohort",
        sbx.active_node_id == Some(req.destination_node_id) => "active_node_id != destination",
        sbx.lifecycle == c.source_lifecycle.as_str() => "sandbox not restored to source_lifecycle",
        live => "destination execution is not an active routable running successor",
    );

    let q = bind!(cq(&SQL_COMPLETE); c.claim_nonce, req.destination_node_id, req.destination_execution_id, req.used_fallback);
    Ok(CompleteClaimOutcome::Completed(parse_one(
        q.fetch_one(tx.into_sqlx()).await,
    )?))
}

macro_rules! ret_if_cancelled {
    ($c:expr) => {
        if $c.status == ClaimStatus::Cancelled {
            return Ok(CancelClaimOutcome::AlreadyCancelled($c));
        }
    };
}

/// Safely cancel an active claim when no claim-owned transient transition is in flight.
pub async fn cancel(tx: &mut Tx<'_>, fence: &ClaimFence<'_>) -> ClaimResult<CancelClaimOutcome> {
    let (sbx, c) = lock_fenced(tx, fence).await?;
    ret_if_cancelled!(c);
    ensure!(c.status.is_active() => bad_status(&c, "'claimed', 'suspending', or 'artifact_bound'"));
    if let Some(sbx) = sbx {
        let own = matches!(
            c.status,
            ClaimStatus::Suspending | ClaimStatus::ArtifactBound
        );
        let tr = own && matches!(sbx.lifecycle.as_str(), "suspending" | "restoring");
        ensure!(!tr => E::InvalidSandboxLifecycle(c.sandbox_id, sbx.lifecycle, "non-transient lifecycle"));
    }
    cancel_row(tx, c.claim_nonce).await
}

/// Abort a pre-RPC [`claim_source_suspend`] transition and cancel the claim
/// atomically while no `creating` or `ready` full suspend snapshot exists.
pub async fn release_uncommitted_source_suspend_and_cancel(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
    expected_source_pod_uid: &PodUid,
) -> ClaimResult<CancelClaimOutcome> {
    let (sbx, c) = lock_fenced_sbx(tx, fence).await?;
    ret_if_cancelled!(c);
    verify_suspending(tx, &sbx, &c, expected_source_pod_uid, false).await?;
    no_snap_for(tx, &c).await?;

    let q = sql!(
        "UPDATE sandboxes SET lifecycle = $2 WHERE id = $1 AND lifecycle = 'suspending' AND active_node_id = $3"
    );
    let q = bind!(sqlx::query(q); c.sandbox_id, c.source_lifecycle.as_str(), c.source_node_id);
    let n = db(q.execute(tx.into_sqlx()).await)?.rows_affected();
    ensure!(n == 1 => E::InvalidSandboxLifecycle(c.sandbox_id, sbx.lifecycle, "suspending"));
    cancel_row(tx, c.claim_nonce).await
}

/// Yield a `suspending` claim to an unowned (non-migration) source suspend that won
/// locally after [`claim_source_suspend`], cancelling the claim without reverting
/// `sandboxes.lifecycle = 'suspending'` so ordinary suspend finalization can finish.
pub async fn yield_to_unowned_source_suspend_and_cancel(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
    expected_source_pod_uid: &PodUid,
) -> ClaimResult<CancelClaimOutcome> {
    static Q: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT \
               EXISTS (SELECT 1 FROM snapshots sn WHERE {SNAP_SUSPEND_WHERE} \
                        AND (sn.generation IS NULL OR sn.generation = $2) \
                        AND (sn.source_node_id IS NULL OR sn.source_node_id = $3) \
                        AND sn.migration_claim_nonce IS DISTINCT FROM $4), \
               EXISTS (SELECT 1 FROM snapshots sn WHERE {SNAP_SUSPEND_WHERE} \
                        AND sn.migration_claim_nonce = $4)"
        ))
    });
    let (sbx, c) = lock_fenced_sbx(tx, fence).await?;
    ret_if_cancelled!(c);
    verify_suspending(tx, &sbx, &c, expected_source_pod_uid, true).await?;

    let q = bind!(sqlx::query_as(sqlx::AssertSqlSafe(Q.as_str()));
        c.sandbox_id, c.source_execution_generation.get(), c.source_node_id, c.claim_nonce
    );
    let (has_unowned, has_owned): (bool, bool) = db(q.fetch_one(tx.into_sqlx()).await)?;
    ensure!(has_unowned => E::InvalidSandboxLifecycle(c.sandbox_id, sbx.lifecycle, "unowned suspend snapshot in progress"));
    ensure!(!has_owned => E::InvalidSandboxLifecycle(c.sandbox_id, sbx.lifecycle, "no migration-owned suspend snapshot"));
    cancel_row(tx, c.claim_nonce).await
}

/// Relinquish a `suspending` claim after source suspend has already committed
/// (`e.state = 'suspended'` and `current_local_artifact_id` pinned) when no
/// in-flight `creating` full snapshot and no bind-eligible `ready` migration
/// capture remain, letting ordinary suspend recovery converge the sandbox.
pub async fn relinquish_committed_source_suspend_and_cancel(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
    expected_source_pod_uid: &PodUid,
) -> ClaimResult<CancelClaimOutcome> {
    static Q: LazyLock<String> = LazyLock::new(|| {
        let reg = pplx_space_sandbox_portability::capture_registered_at("sn");
        let cur = pplx_space_sandbox_portability::suspend_snapshot_is_current_capture("s", "sn");
        sql!(format!(
            "SELECT EXISTS (SELECT 1 FROM snapshots sn WHERE sn.sandbox_id = $1 \
              AND sn.type = 'full' AND sn.state = 'creating') \
             OR EXISTS (SELECT 1 FROM snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id \
              WHERE sn.sandbox_id = $1 AND sn.type = 'full' AND sn.state = 'ready' \
                AND sn.artifact_kind = 'full' AND sn.artifact_origin = 'suspend' \
                AND sn.generation = $2 AND sn.source_node_id = $3 \
                AND sn.migration_claim_nonce = $4 AND sn.local_artifact_id = $5 \
                AND {reg} >= $6 AND ({cur}) \
                AND EXISTS (SELECT 1 FROM snapshot_storage_locations l \
                  WHERE l.snapshot_id = sn.id AND l.orphaned_at IS NULL))"
        ))
    });
    let (sbx, c) = lock_fenced_sbx(tx, fence).await?;
    ret_if_cancelled!(c);
    let ex = verify_suspending(tx, &sbx, &c, expected_source_pod_uid, true).await?;
    let committed_art = sbx
        .current_local_artifact_id
        .filter(|&a| ex.state == "suspended" && committed_artifact_matches(&sbx, a))
        .ok_or_else(|| E::SourceSuspendNotCommitted(c.sandbox_id, c.claim_nonce))?;
    let cutoff = suspend_cutoff(&sbx, &c)?;
    let q = bind!(sqlx::query_scalar(sqlx::AssertSqlSafe(Q.as_str()));
        c.sandbox_id, c.source_execution_generation.get(), c.source_node_id, c.claim_nonce, committed_art, cutoff
    );
    ensure!(!db::<bool>(q.fetch_one(tx.into_sqlx()).await)? => E::ConcurrentSuspendInProgress(c.sandbox_id, c.source_execution_generation));
    cancel_row(tx, c.claim_nonce).await
}

/// Cancel a `suspending` claim whose pinned source execution or pod has been
/// superseded, leaving `sandboxes.lifecycle` untouched so ordinary suspend
/// recovery can converge it without letting a replacement pod inherit the claim.
pub async fn cancel_superseded_source_suspend(
    tx: &mut Tx<'_>,
    fence: &ClaimFence<'_>,
) -> ClaimResult<CancelClaimOutcome> {
    let (sbx, c) = lock_fenced_sbx(tx, fence).await?;
    ret_if_cancelled!(c);
    ensure!(c.status == ClaimStatus::Suspending => bad_status(&c, "suspending"));
    ensure!(sbx.lifecycle == "suspending" => E::InvalidSandboxLifecycle(c.sandbox_id, sbx.lifecycle, "suspending"));
    match verify_src(tx, &sbx, &c, &c.source_pod_uid, true).await {
        Err(E::StaleSourceExecution(..) | E::SourceNodeMismatch(..)) => {
            cancel_row(tx, c.claim_nonce).await
        }
        Ok(_) => Err(E::InvalidSandboxLifecycle(
            c.sandbox_id,
            sbx.lifecycle,
            "superseded source",
        )),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests;
