//! `sandbox_runtime_upgrade_dispatches`: durable control-plane record of a
//! sandbox's latest dispatched runtime upgrade across started/stopped targets.
//!
//! Lock order when combining tables in one transaction: lock `sandboxes` before
//! `sandbox_runtime_upgrade_dispatches` (matching `ON DELETE CASCADE` and
//! [`SettlementFence::KeepEpochIfSandboxUnchanged`]).

use std::{fmt, str::FromStr};

use pplx_space_accounts::NodeId;
use pplx_space_execution_spec::EnvironmentReference as EnvRef;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{
    ExecutionGeneration as ExecGen, SandboxId, SandboxLifecycle as Life,
};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use thiserror::Error;
use time::OffsetDateTime as Dt;
use uuid::Uuid;

#[cfg(test)]
mod bg_guard_tests;
#[cfg(test)]
mod guard_tests;
#[cfg(test)]
mod tests;

const PRE_CREATE_PREFIX: &str = "pre-create:";
const MAX_ATTEMPT_ID_BYTES: usize = 256;

/// Target post-upgrade sandbox execution state recorded at dispatch time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeUpgradeDispatchTargetState {
    Started,
    Stopped,
}

impl RuntimeUpgradeDispatchTargetState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Stopped => "stopped",
        }
    }
}

impl fmt::Display for RuntimeUpgradeDispatchTargetState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error returned when a stored `target_state` string isn't `"started"` or `"stopped"`.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error("invalid runtime upgrade dispatch target state {0:?}")]
pub struct ParseRuntimeUpgradeDispatchTargetStateError(pub String);

impl FromStr for RuntimeUpgradeDispatchTargetState {
    type Err = ParseRuntimeUpgradeDispatchTargetStateError;
    fn from_str(v: &str) -> Result<Self, Self::Err> {
        match v {
            "started" => Ok(Self::Started),
            "stopped" => Ok(Self::Stopped),
            o => Err(ParseRuntimeUpgradeDispatchTargetStateError(o.into())),
        }
    }
}

impl TryFrom<String> for RuntimeUpgradeDispatchTargetState {
    type Error = ParseRuntimeUpgradeDispatchTargetStateError;
    fn try_from(v: String) -> Result<Self, Self::Error> {
        v.parse()
    }
}

/// Validated `attempt_id` token (`<= 256` printable ASCII bytes, trimmed).
///
/// Pre-create pod dispatches start as `pre-create:<uuid>` until pod creation
/// promotes the row to the concrete pod UID via [`record_attempt_id`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RuntimeUpgradeAttemptId(String);

/// Validation failure when constructing a [`RuntimeUpgradeAttemptId`].
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum InvalidRuntimeUpgradeAttemptId {
    #[error("runtime upgrade attempt_id must not be empty")]
    Empty,
    #[error("runtime upgrade attempt_id length {0} exceeds {MAX_ATTEMPT_ID_BYTES} bytes")]
    TooLong(usize),
    #[error("runtime upgrade attempt_id must be printable ASCII without edge spaces")]
    InvalidCharacters,
}

impl RuntimeUpgradeAttemptId {
    pub fn new(v: impl Into<String>) -> Result<Self, InvalidRuntimeUpgradeAttemptId> {
        let s = v.into();
        let b = s.as_bytes();
        let edge = |x: Option<&u8>| matches!(x, Some(0x21..=0x7E));
        let ok = edge(b.first()) && edge(b.last()) && b.iter().all(|c| (0x20..=0x7E).contains(c));
        match b.len() {
            0 => Err(InvalidRuntimeUpgradeAttemptId::Empty),
            n if n > MAX_ATTEMPT_ID_BYTES => Err(InvalidRuntimeUpgradeAttemptId::TooLong(n)),
            _ if ok => Ok(Self(s)),
            _ => Err(InvalidRuntimeUpgradeAttemptId::InvalidCharacters),
        }
    }

    /// Construct a `pre-create:<token>` placeholder before a concrete pod UID exists.
    pub fn pre_create(token: Uuid) -> Self {
        Self(format!("{PRE_CREATE_PREFIX}{token}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Concrete attempt UID when this isn't a `pre-create:` placeholder.
    pub fn known_attempt_uid(&self) -> Option<&str> {
        (!self.0.starts_with(PRE_CREATE_PREFIX)).then_some(self.0.as_str())
    }
}

impl TryFrom<String> for RuntimeUpgradeAttemptId {
    type Error = InvalidRuntimeUpgradeAttemptId;
    fn try_from(v: String) -> Result<Self, Self::Error> {
        Self::new(v)
    }
}

impl fmt::Display for RuntimeUpgradeAttemptId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

type TargetState = RuntimeUpgradeDispatchTargetState;
type AttemptId = RuntimeUpgradeAttemptId;
type PodIds = (SandboxId, Uuid, AttemptId);
type PodLoc = (NodeId, Option<ExecGen>);
type PodTgt = (TargetState, EnvRef, Option<SnapshotId>);

/// Persisted `sandbox_runtime_upgrade_dispatches` row.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct RuntimeUpgradeDispatchRow {
    pub sandbox_id: SandboxId,
    pub operation_id: Uuid,
    #[sqlx(try_from = "String")]
    pub attempt_id: AttemptId,
    pub node_id: NodeId,
    pub execution_generation: Option<ExecGen>,
    #[sqlx(try_from = "String")]
    pub target_state: TargetState,
    #[sqlx(try_from = "String")]
    pub target_environment_ref: EnvRef,
    pub checkpoint_id: Option<SnapshotId>,
    pub disk_backup_owed: bool,
    #[sqlx(try_from = "i64")]
    pub fence_epoch: u64,
    pub dispatched_at: Dt,
    pub settled_at: Option<Dt>,
}

impl RuntimeUpgradeDispatchRow {
    pub const fn is_settled(&self) -> bool {
        self.settled_at.is_some()
    }
}

/// Parameters for inserting or replaying an unsettled runtime-upgrade dispatch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewRuntimeUpgradeDispatch {
    pub sandbox_id: SandboxId,
    pub operation_id: Uuid,
    pub attempt_id: AttemptId,
    pub node_id: NodeId,
    pub execution_generation: Option<ExecGen>,
    pub target_state: TargetState,
    pub target_environment_ref: EnvRef,
    pub checkpoint_id: Option<SnapshotId>,
    pub disk_backup_owed: bool,
    pub expected_fence_epoch: u64,
}

impl NewRuntimeUpgradeDispatch {
    /// Build a pod-backed dispatch (`disk_backup_owed = false`) at `expected_fence_epoch`.
    pub fn pod(ids: PodIds, loc: PodLoc, tgt: PodTgt, expected_fence_epoch: u64) -> Self {
        Self {
            sandbox_id: ids.0,
            operation_id: ids.1,
            attempt_id: ids.2,
            node_id: loc.0,
            execution_generation: loc.1,
            target_state: tgt.0,
            target_environment_ref: tgt.1,
            checkpoint_id: tgt.2,
            disk_backup_owed: false,
            expected_fence_epoch,
        }
    }
}

/// Precondition and `fence_epoch` update policy for [`settle`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettlementFence<'a> {
    /// Settle a specific unsettled attempt without incrementing `fence_epoch`.
    KeepEpoch(&'a AttemptId),
    /// Settle an inactive attempt without incrementing `fence_epoch`, holding
    /// `FOR NO KEY UPDATE` on `sandboxes` at `(lifecycle, sandbox_updated_at)`.
    KeepEpochIfSandboxUnchanged {
        attempt_id: &'a AttemptId,
        lifecycle: Life,
        sandbox_updated_at: Dt,
    },
    /// Settle the observed dispatch `(node_id, dispatched_at)` across placeholder
    /// promotion after worker fencing (`AbandonRuntimeUpgrade`), incrementing
    /// `fence_epoch` from `expected_fence_epoch`.
    BumpEpoch {
        node_id: NodeId,
        dispatched_at: Dt,
        expected_fence_epoch: u64,
    },
}

impl SettlementFence<'_> {
    /// Construct [`Self::BumpEpoch`] bound to the dispatch snapshot in `row`.
    pub const fn bump_for(row: &Row) -> Self {
        Self::BumpEpoch {
            node_id: row.node_id,
            dispatched_at: row.dispatched_at,
            expected_fence_epoch: row.fence_epoch,
        }
    }
}

/// Store error returned by `runtime_upgrade_dispatches` queries.
#[derive(Debug, Error)]
pub enum RuntimeUpgradeDispatchStoreError {
    #[error(transparent)]
    Db(#[from] DbError),
    #[error("sandbox {0} runtime upgrade dispatch row is corrupt: {1}")]
    CorruptRow(SandboxId, String),
    #[error("sandbox {0} fence_epoch {1} exceeds i64 range")]
    FenceEpochOverflow(SandboxId, u64),
}

type Row = RuntimeUpgradeDispatchRow;
type NewRow = NewRuntimeUpgradeDispatch;
type StoreRes<T> = Result<T, RuntimeUpgradeDispatchStoreError>;

fn corrupt(id: SandboxId, d: impl fmt::Display) -> RuntimeUpgradeDispatchStoreError {
    RuntimeUpgradeDispatchStoreError::CorruptRow(id, d.to_string())
}

fn map_row<T>(id: SandboxId, r: Result<T, sqlx::Error>) -> StoreRes<T> {
    match r {
        Ok(v) => Ok(v),
        Err(sqlx::Error::ColumnDecode { source, .. }) => Err(corrupt(id, source)),
        Err(e) => Err(DbError::from(e).into()),
    }
}

fn decode_epoch(id: SandboxId, v: i64) -> StoreRes<u64> {
    u64::try_from(v).map_err(|_| corrupt(id, format!("negative fence_epoch {v}")))
}

/// Read `sandbox_id`'s runtime-upgrade dispatch row, if one has been recorded.
pub async fn get(ex: impl Executor<'_>, id: SandboxId) -> StoreRes<Option<Row>> {
    let q = sql!(
        "SELECT sandbox_id, operation_id, attempt_id, node_id, execution_generation, target_state, target_environment_ref, checkpoint_id, disk_backup_owed, fence_epoch, dispatched_at, settled_at FROM sandbox_runtime_upgrade_dispatches WHERE sandbox_id = $1"
    );
    let q = sqlx::query_as::<_, Row>(q).bind(id);
    map_row(id, q.fetch_optional(ex.into_sqlx()).await)
}

/// Read `sandbox_id`'s monotonic `fence_epoch`, or `0` when no row exists.
pub async fn fence_epoch(ex: impl Executor<'_>, id: SandboxId) -> StoreRes<u64> {
    let q =
        sql!("SELECT fence_epoch FROM sandbox_runtime_upgrade_dispatches WHERE sandbox_id = $1");
    let q = sqlx::query_scalar::<_, i64>(q).bind(id);
    let v = q.fetch_optional(ex.into_sqlx()).await;
    v.map_err(DbError::from)?
        .map_or(Ok(0), |v| decode_epoch(id, v))
}

/// Insert a new dispatch at epoch `0`, replace a settled row at `d.expected_fence_epoch`
/// that doesn't owe a disk backup, or replay an identical unsettled dispatch at
/// `d.expected_fence_epoch` (preserving `attempt_id`, `dispatched_at`, and `fence_epoch`).
///
/// # Producer contract (required before enabling a live producer)
///
/// Single-statement (0-RTT) store readers rely on PostgreSQL `READ COMMITTED`
/// `EvalPlanQual` (EPQ) re-evaluating their row-local predicates on `sandboxes`
/// when a producer commits concurrently. Every production caller that records a
/// new unsettled dispatch must therefore, in the same transaction:
/// - **W1**: move `sandboxes.lifecycle` to `'restoring'`, set a live
///   `restore_lease_expires_at > NOW()`, and rotate `restore_lease_token` to a
///   fresh UUID;
/// - **W1 persistence**: keep that disqualifying row state intact until
///   [`settle`] commits (no intervening writer may clear the lease while leaving
///   `lifecycle = 'restoring'` with an unsettled dispatch); and
/// - **W2_unplace** (for background drains/sweeps): clear `active_node_id` and
///   commit before placing onto a target node.
pub async fn record_dispatch(ex: impl Executor<'_>, d: &NewRow) -> StoreRes<Option<Row>> {
    let exp = i64::try_from(d.expected_fence_epoch).map_err(|_| {
        RuntimeUpgradeDispatchStoreError::FenceEpochOverflow(d.sandbox_id, d.expected_fence_epoch)
    })?;
    let env_s = d.target_environment_ref.to_string();
    let r = if exp == 0 {
        let q = sql!(
            "INSERT INTO sandbox_runtime_upgrade_dispatches AS cur (sandbox_id, operation_id, attempt_id, node_id, execution_generation, target_state, target_environment_ref, checkpoint_id, disk_backup_owed, fence_epoch, dispatched_at, settled_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 0, clock_timestamp(), NULL)
             ON CONFLICT (sandbox_id) DO UPDATE SET operation_id = EXCLUDED.operation_id, node_id = EXCLUDED.node_id, attempt_id = CASE WHEN cur.settled_at IS NULL THEN cur.attempt_id ELSE EXCLUDED.attempt_id END, execution_generation = EXCLUDED.execution_generation, target_state = EXCLUDED.target_state, target_environment_ref = EXCLUDED.target_environment_ref, checkpoint_id = EXCLUDED.checkpoint_id, disk_backup_owed = EXCLUDED.disk_backup_owed, settled_at = NULL, dispatched_at = CASE WHEN cur.settled_at IS NULL THEN cur.dispatched_at ELSE GREATEST(clock_timestamp(), cur.settled_at + INTERVAL '1 microsecond') END
              WHERE cur.fence_epoch = 0
                AND ((cur.settled_at IS NOT NULL AND NOT cur.disk_backup_owed)
                  OR (cur.settled_at IS NULL AND cur.operation_id = EXCLUDED.operation_id AND cur.node_id = EXCLUDED.node_id AND cur.execution_generation IS NOT DISTINCT FROM EXCLUDED.execution_generation AND cur.target_state = EXCLUDED.target_state AND cur.disk_backup_owed = EXCLUDED.disk_backup_owed AND cur.target_environment_ref = EXCLUDED.target_environment_ref AND cur.checkpoint_id IS NOT DISTINCT FROM EXCLUDED.checkpoint_id))
             RETURNING sandbox_id, operation_id, attempt_id, node_id, execution_generation, target_state, target_environment_ref, checkpoint_id, disk_backup_owed, fence_epoch, dispatched_at, settled_at"
        );
        sqlx::query_as::<_, Row>(q)
            .bind(d.sandbox_id)
            .bind(d.operation_id)
            .bind(d.attempt_id.as_str())
            .bind(d.node_id)
            .bind(d.execution_generation)
            .bind(d.target_state.as_str())
            .bind(env_s)
            .bind(d.checkpoint_id)
            .bind(d.disk_backup_owed)
            .fetch_optional(ex.into_sqlx())
            .await
    } else {
        let q = sql!(
            "UPDATE sandbox_runtime_upgrade_dispatches AS cur
                SET operation_id = $2,
                    node_id = $4,
                    attempt_id = CASE WHEN cur.settled_at IS NULL THEN cur.attempt_id ELSE $3 END,
                    execution_generation = $5,
                    target_state = $6,
                    target_environment_ref = $7,
                    checkpoint_id = $8,
                    disk_backup_owed = $9,
                    settled_at = NULL,
                    dispatched_at = CASE WHEN cur.settled_at IS NULL THEN cur.dispatched_at ELSE GREATEST(clock_timestamp(), cur.settled_at + INTERVAL '1 microsecond') END
              WHERE cur.sandbox_id = $1
                AND cur.fence_epoch = $10
                AND ((cur.settled_at IS NOT NULL AND NOT cur.disk_backup_owed)
                  OR (cur.settled_at IS NULL AND cur.operation_id = $2 AND cur.node_id = $4 AND cur.execution_generation IS NOT DISTINCT FROM $5 AND cur.target_state = $6 AND cur.disk_backup_owed = $9 AND cur.target_environment_ref = $7 AND cur.checkpoint_id IS NOT DISTINCT FROM $8))
             RETURNING sandbox_id, operation_id, attempt_id, node_id, execution_generation, target_state, target_environment_ref, checkpoint_id, disk_backup_owed, fence_epoch, dispatched_at, settled_at"
        );
        sqlx::query_as::<_, Row>(q)
            .bind(d.sandbox_id)
            .bind(d.operation_id)
            .bind(d.attempt_id.as_str())
            .bind(d.node_id)
            .bind(d.execution_generation)
            .bind(d.target_state.as_str())
            .bind(env_s)
            .bind(d.checkpoint_id)
            .bind(d.disk_backup_owed)
            .bind(exp)
            .fetch_optional(ex.into_sqlx())
            .await
    };
    map_row(d.sandbox_id, r)
}

/// Promote an unsettled dispatch's `attempt_id` from `expected` to `next`.
pub async fn record_attempt_id(
    ex: impl Executor<'_>,
    id: SandboxId,
    op: Uuid,
    expected: &AttemptId,
    next: &AttemptId,
) -> Result<bool, DbError> {
    let q = sql!(
        "UPDATE sandbox_runtime_upgrade_dispatches SET attempt_id = $4 WHERE sandbox_id = $1 AND operation_id = $2 AND attempt_id = $3 AND settled_at IS NULL"
    );
    let q = sqlx::query(q).bind(id).bind(op);
    let q = q.bind(expected.as_str()).bind(next.as_str());
    Ok(q.execute(ex.into_sqlx()).await?.rows_affected() == 1)
}

/// Settle `(id, op)` under `f`, returning the resulting `fence_epoch` on match.
pub async fn settle(
    ex: impl Executor<'_>,
    id: SandboxId,
    op: Uuid,
    f: SettlementFence<'_>,
) -> StoreRes<Option<u64>> {
    let v = match f {
        SettlementFence::KeepEpochIfSandboxUnchanged {
            attempt_id,
            lifecycle,
            sandbox_updated_at,
        } => {
            let q = sql!(
                "WITH live_sandbox AS (
                     SELECT id
                       FROM sandboxes
                      WHERE id = $1
                        AND lifecycle = $4
                        AND updated_at = $5
                      FOR NO KEY UPDATE
                 )
                 UPDATE sandbox_runtime_upgrade_dispatches AS d
                    SET settled_at = GREATEST(clock_timestamp(), d.dispatched_at)
                   FROM live_sandbox
                  WHERE d.sandbox_id = live_sandbox.id
                    AND d.operation_id = $2
                    AND d.attempt_id = $3
                    AND d.settled_at IS NULL
                 RETURNING d.fence_epoch"
            );
            sqlx::query_scalar::<_, i64>(q)
                .bind(id)
                .bind(op)
                .bind(attempt_id.as_str())
                .bind(lifecycle.as_str())
                .bind(sandbox_updated_at)
                .fetch_optional(ex.into_sqlx())
                .await
        }
        SettlementFence::KeepEpoch(a) => {
            let q = sql!(
                "UPDATE sandbox_runtime_upgrade_dispatches SET settled_at = GREATEST(clock_timestamp(), dispatched_at) WHERE sandbox_id = $1 AND operation_id = $2 AND attempt_id = $3 AND settled_at IS NULL RETURNING fence_epoch"
            );
            sqlx::query_scalar::<_, i64>(q)
                .bind(id)
                .bind(op)
                .bind(a.as_str())
                .fetch_optional(ex.into_sqlx())
                .await
        }
        SettlementFence::BumpEpoch {
            node_id,
            dispatched_at,
            expected_fence_epoch,
        } => {
            let exp = i64::try_from(expected_fence_epoch)
                .ok()
                .filter(|&v| v < i64::MAX)
                .ok_or(RuntimeUpgradeDispatchStoreError::FenceEpochOverflow(
                    id,
                    expected_fence_epoch,
                ))?;
            let q = sql!(
                "UPDATE sandbox_runtime_upgrade_dispatches SET settled_at = COALESCE(settled_at, GREATEST(clock_timestamp(), dispatched_at)), fence_epoch = fence_epoch + 1 WHERE sandbox_id = $1 AND operation_id = $2 AND node_id = $3 AND dispatched_at = $4 AND fence_epoch = $5 RETURNING fence_epoch"
            );
            sqlx::query_scalar::<_, i64>(q)
                .bind(id)
                .bind(op)
                .bind(node_id)
                .bind(dispatched_at)
                .bind(exp)
                .fetch_optional(ex.into_sqlx())
                .await
        }
    };
    v.map_err(DbError::from)?
        .map(|v| decode_epoch(id, v))
        .transpose()
}

/// Handle (`&Db`, `&mut Tx`, or test pool/conn/tx) for guarded writes that
/// lock `sandboxes` in a separate statement before checking unsettled
/// dispatches under a fresh `READ COMMITTED` snapshot.
pub trait GuardedWriteHandle: guard_tx::Sealed {}
impl<T: guard_tx::Sealed> GuardedWriteHandle for T {}

pub(crate) mod guard_tx {
    use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
    use sqlx::{Acquire, Postgres};

    pub trait GuardTxOps: Send + Sized {
        fn as_sqlx(&mut self) -> impl sqlx::PgExecutor<'_>;
        fn finish(self) -> impl Future<Output = Result<(), DbError>> + Send;
    }

    pub struct OwnedPoolTx<'a>(Tx<'a>);
    pub struct BorrowedPoolTx<'a, 'c>(&'a mut Tx<'c>);
    pub struct OwnedSqlxTx<'a>(sqlx::Transaction<'a, Postgres>);
    pub struct BorrowedSqlxTx<'a, 'c>(&'a mut sqlx::Transaction<'c, Postgres>);

    impl GuardTxOps for OwnedPoolTx<'_> {
        fn as_sqlx(&mut self) -> impl sqlx::PgExecutor<'_> {
            Executor::into_sqlx(&mut self.0)
        }
        async fn finish(self) -> Result<(), DbError> {
            self.0.commit().await
        }
    }

    impl GuardTxOps for BorrowedPoolTx<'_, '_> {
        fn as_sqlx(&mut self) -> impl sqlx::PgExecutor<'_> {
            Executor::into_sqlx(&mut *self.0)
        }
        async fn finish(self) -> Result<(), DbError> {
            Ok(())
        }
    }

    impl GuardTxOps for OwnedSqlxTx<'_> {
        fn as_sqlx(&mut self) -> impl sqlx::PgExecutor<'_> {
            Executor::into_sqlx(&mut *self.0)
        }
        async fn finish(self) -> Result<(), DbError> {
            Ok(self.0.commit().await?)
        }
    }

    impl GuardTxOps for BorrowedSqlxTx<'_, '_> {
        fn as_sqlx(&mut self) -> impl sqlx::PgExecutor<'_> {
            Executor::into_sqlx(&mut **self.0)
        }
        async fn finish(self) -> Result<(), DbError> {
            Ok(())
        }
    }

    pub trait Sealed: Send + Sized {
        type Guard: GuardTxOps;
        fn is_in_tx(&self) -> bool;
        fn fetch_exists_auto(
            &mut self,
            query: sqlx::query::QueryScalar<'_, Postgres, bool, sqlx::postgres::PgArguments>,
        ) -> impl Future<Output = Result<bool, DbError>> + Send;
        fn begin_guard_tx(self) -> impl Future<Output = Result<Self::Guard, DbError>> + Send;
        fn execute_single(
            self,
            query: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
        ) -> impl Future<Output = Result<sqlx::postgres::PgQueryResult, DbError>> + Send;
    }

    impl<'a> Sealed for &'a Db {
        type Guard = OwnedPoolTx<'a>;
        fn is_in_tx(&self) -> bool {
            false
        }
        async fn fetch_exists_auto(
            &mut self,
            query: sqlx::query::QueryScalar<'_, Postgres, bool, sqlx::postgres::PgArguments>,
        ) -> Result<bool, DbError> {
            Ok(query.fetch_one(Executor::into_sqlx(*self)).await?)
        }
        async fn begin_guard_tx(self) -> Result<Self::Guard, DbError> {
            Ok(OwnedPoolTx(self.begin().await?))
        }
        async fn execute_single(
            self,
            query: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
        ) -> Result<sqlx::postgres::PgQueryResult, DbError> {
            Ok(query.execute(Executor::into_sqlx(self)).await?)
        }
    }

    impl<'a, 'c> Sealed for &'a mut Tx<'c> {
        type Guard = BorrowedPoolTx<'a, 'c>;
        fn is_in_tx(&self) -> bool {
            true
        }
        async fn fetch_exists_auto(
            &mut self,
            query: sqlx::query::QueryScalar<'_, Postgres, bool, sqlx::postgres::PgArguments>,
        ) -> Result<bool, DbError> {
            Ok(query.fetch_one(Executor::into_sqlx(&mut **self)).await?)
        }
        async fn begin_guard_tx(self) -> Result<Self::Guard, DbError> {
            Ok(BorrowedPoolTx(self))
        }
        async fn execute_single(
            self,
            query: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
        ) -> Result<sqlx::postgres::PgQueryResult, DbError> {
            Ok(query.execute(Executor::into_sqlx(self)).await?)
        }
    }

    impl<'a> Sealed for &'a sqlx::PgPool {
        type Guard = OwnedSqlxTx<'a>;
        fn is_in_tx(&self) -> bool {
            false
        }
        async fn fetch_exists_auto(
            &mut self,
            query: sqlx::query::QueryScalar<'_, Postgres, bool, sqlx::postgres::PgArguments>,
        ) -> Result<bool, DbError> {
            Ok(query.fetch_one(Executor::into_sqlx(*self)).await?)
        }
        async fn begin_guard_tx(self) -> Result<Self::Guard, DbError> {
            Ok(OwnedSqlxTx(self.begin().await?))
        }
        async fn execute_single(
            self,
            query: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
        ) -> Result<sqlx::postgres::PgQueryResult, DbError> {
            Ok(query.execute(Executor::into_sqlx(self)).await?)
        }
    }

    impl<'a, 'c> Sealed for &'a mut sqlx::Transaction<'c, Postgres> {
        type Guard = BorrowedSqlxTx<'a, 'c>;
        fn is_in_tx(&self) -> bool {
            true
        }
        async fn fetch_exists_auto(
            &mut self,
            query: sqlx::query::QueryScalar<'_, Postgres, bool, sqlx::postgres::PgArguments>,
        ) -> Result<bool, DbError> {
            Ok(query.fetch_one(&mut ***self).await?)
        }
        async fn begin_guard_tx(self) -> Result<Self::Guard, DbError> {
            Ok(BorrowedSqlxTx(self))
        }
        async fn execute_single(
            self,
            query: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
        ) -> Result<sqlx::postgres::PgQueryResult, DbError> {
            Ok(query.execute(&mut **self).await?)
        }
    }

    impl<'a> Sealed for &'a mut sqlx::PgConnection {
        type Guard = OwnedSqlxTx<'a>;
        fn is_in_tx(&self) -> bool {
            false
        }
        async fn fetch_exists_auto(
            &mut self,
            query: sqlx::query::QueryScalar<'_, Postgres, bool, sqlx::postgres::PgArguments>,
        ) -> Result<bool, DbError> {
            Ok(query.fetch_one(&mut **self).await?)
        }
        async fn begin_guard_tx(self) -> Result<Self::Guard, DbError> {
            Ok(OwnedSqlxTx(self.begin().await?))
        }
        async fn execute_single(
            self,
            query: sqlx::query::Query<'_, Postgres, sqlx::postgres::PgArguments>,
        ) -> Result<sqlx::postgres::PgQueryResult, DbError> {
            Ok(query.execute(Executor::into_sqlx(self)).await?)
        }
    }
}
