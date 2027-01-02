//! Guarded writes of the Kubernetes substrate's restore lease on `sandboxes`:
//! the user and evacuation restore claims, the markerless re-drive's lease
//! claim, the owned completion and the lease release, and the reverts of an
//! abandoned claim. Also the row locks of those paths: the revert's lock on a
//! row still `restoring` under its claim ([`lock_restore_claim`]), and the
//! lock a create-claim cleanup takes to read the lease token it compares
//! ([`lock_restore_lease_token`]). And the reads behind them: the evidence
//! the revert decides on under its lock ([`restore_revert_evidence`]), and,
//! of the restore gate, the ownership snapshot a caller reads when a claim
//! matches nothing and the batched observation of user restores in flight.
//!
//! The restore lease is the pair `restore_lease_expires_at` /
//! `restore_lease_token`. A user claim writes both; the evacuation claim is
//! tokenless and is fenced by the `evacuation_restore_target` marker
//! instead. Leaving `restoring` clears the pair through the
//! `sandboxes_clear_restore_lease` trigger. The one lease on a row outside
//! `restoring` is a memory drop's seal on a `suspended` row
//! (`crate::memory_drop`), which the trigger keeps while the row stays
//! `suspended` and both claims refuse while it's live.
//!
//! The Kubernetes store keeps everything around these statements: the
//! transactions the locks last for, the execution retirement beside the
//! revert, and what it decides from the locks, the evidence and the gate
//! reads. A claim, completion or guarded lock that matches no
//! row is an outcome, not an error.

use std::sync::LazyLock;

use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId, SandboxLifecycle};

use pplx_space_sandbox_portability::{
    fresh_restore_claim_blocked_by_clock, restore_retry_source_agreed,
    restore_retry_suspended_revert_agreed, restore_revert_forfeits_window_agreed,
};
use pplx_space_sandbox_routability::routable_execution_or_non_k8s;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

pub(crate) mod claim_handle {
    use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
    use sqlx::{Acquire, Postgres};
    use std::pin::Pin;
    pub type ClaimFut<'a> = Pin<Box<dyn Future<Output = Result<ClaimTx<'a>, DbError>> + Send + 'a>>;
    pub enum ClaimTx<'a> {
        Pool(Tx<'a>),
        Sqlx(sqlx::Transaction<'a, Postgres>),
    }
    impl ClaimTx<'_> {
        pub fn as_sqlx(&mut self) -> impl sqlx::PgExecutor<'_> {
            match self {
                Self::Pool(tx) => Executor::into_sqlx(&mut *tx),
                Self::Sqlx(tx) => Executor::into_sqlx(&mut **tx),
            }
        }
        pub async fn end(self, ok: bool) -> Result<(), DbError> {
            match (self, ok) {
                (Self::Pool(tx), true) => tx.commit().await,
                (Self::Pool(tx), false) => tx.rollback().await,
                (Self::Sqlx(tx), true) => Ok(tx.commit().await?),
                (Self::Sqlx(tx), false) => Ok(tx.rollback().await?),
            }
        }
    }
    pub trait Sealed<'a>: Send {
        fn begin_claim(self) -> ClaimFut<'a>;
    }
    macro_rules! impl_claim {
        ($v:ident, $m:ident : $($ty:ty),+) => { $(impl<'a> Sealed<'a> for $ty {
            fn begin_claim(self) -> ClaimFut<'a> { Box::pin(async move { Ok(ClaimTx::$v(self.$m().await?)) }) }
        })+ };
    }
    impl_claim!(Sqlx, begin: &'a sqlx::PgPool, &'a mut sqlx::PgConnection, &'a mut sqlx::Transaction<'_, Postgres>);
    impl_claim!(Pool, begin: &'a Db);
    impl_claim!(Pool, savepoint: &'a mut Tx<'_>);
}
/// Handle (`&Db`, `&mut Tx`, or test pool/conn/tx) for atomic restore claims.
pub trait RestoreClaimHandle<'a>: claim_handle::Sealed<'a> {}
impl<'a, T: claim_handle::Sealed<'a>> RestoreClaimHandle<'a> for T {}
/// Activity kind whose implicit-wake policy must be checked atomically under
/// the sandbox row lock before taking over restore ownership.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImplicitWakePolicyCheck {
    Access,
    Command,
}

impl ImplicitWakePolicyCheck {
    pub fn allows(self, policy: &pplx_space_auto_lifecycle::AutoLifecyclePolicy) -> bool {
        match self {
            Self::Access => policy.wake_on_access(),
            Self::Command => policy.wake_on_access() || policy.wake_on_command(),
        }
    }
}

/// Check the sandbox's committed `auto_lifecycle_json` under a `FOR UPDATE` row
/// lock before any restore-claim `UPDATE` runs, so a policy denial never clears
/// `evacuation_restore_target` or resets drain retry state.
pub async fn check_implicit_wake_policy_in(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    policy_check: ImplicitWakePolicyCheck,
) -> Result<(), RestoreClaimError> {
    check_implicit_wake_policy_sqlx(executor.into_sqlx(), sandbox_id, policy_check).await
}

async fn check_implicit_wake_policy_sqlx(
    executor: impl sqlx::PgExecutor<'_>,
    sandbox_id: SandboxId,
    policy_check: ImplicitWakePolicyCheck,
) -> Result<(), RestoreClaimError> {
    let row: Option<(
        String,
        sqlx::types::Json<pplx_space_auto_lifecycle::AutoLifecyclePolicy>,
    )> = sqlx::query_as(sql!(
        "SELECT lifecycle, auto_lifecycle_json
           FROM sandboxes
          WHERE id = $1
            FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor)
    .await
    .map_err(DbError::from)?;
    if let Some((lifecycle, policy)) = row {
        let lc = lifecycle.trim();
        if (lc.eq_ignore_ascii_case("suspended") || lc.eq_ignore_ascii_case("restoring"))
            && !policy_check.allows(&policy.0)
        {
            return Err(RestoreClaimError::ImplicitWakePolicyDenied { sandbox_id });
        }
    }
    Ok(())
}

/// Why a restore claim returned no outcome.
#[derive(Debug, thiserror::Error)]
pub enum RestoreClaimError {
    #[error("restore claim refused for sandbox {sandbox_id}: capture ahead of database clock")]
    CaptureAheadOfClock { sandbox_id: SandboxId },
    #[error("restore claim refused for sandbox {sandbox_id}: automatic wake is disabled")]
    ImplicitWakePolicyDenied { sandbox_id: SandboxId },
    #[error(transparent)]
    Database(#[from] DbError),
}
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct CaptureAheadDbErr(String);
type DynErr = dyn std::error::Error + Send + Sync + 'static;
impl sqlx::error::DatabaseError for CaptureAheadDbErr {
    fn message(&self) -> &str {
        &self.0
    }
    fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
        Some(std::borrow::Cow::Borrowed("55P03"))
    }
    fn as_error(&self) -> &DynErr {
        self
    }
    fn as_error_mut(&mut self) -> &mut DynErr {
        self
    }
    fn into_error(self: Box<Self>) -> Box<DynErr> {
        self
    }
    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}
impl From<RestoreClaimError> for DbError {
    fn from(err: RestoreClaimError) -> Self {
        match err {
            RestoreClaimError::Database(e) => e,
            e => sqlx::Error::Database(Box::new(CaptureAheadDbErr(e.to_string()))).into(),
        }
    }
}
pub(crate) async fn advance_fresh_restore_claim_cutoff(
    executor: impl sqlx::PgExecutor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), RestoreClaimError> {
    // An admitted sample is already strictly later than every applicable
    // attempt. Write that same sample so the retry window cannot move.
    static ADVANCE: LazyLock<String> = LazyLock::new(|| {
        let blocked = fresh_restore_claim_blocked_by_clock("s", "clock.at");
        sql!(format!(
            "WITH clock AS MATERIALIZED (SELECT clock_timestamp() AS at),
                  checked AS MATERIALIZED (
                      SELECT s.id, clock.at, {blocked} AS blocked
                        FROM sandboxes s CROSS JOIN clock WHERE s.id = $1
                  ), advanced AS (
                      UPDATE sandboxes s SET lifecycle_changed_at = checked.at
                        FROM checked WHERE s.id = checked.id AND NOT checked.blocked
                  )
             SELECT blocked FROM checked"
        ))
    });
    if sqlx::query_scalar(sqlx::AssertSqlSafe(ADVANCE.as_str()))
        .bind(sandbox_id)
        .fetch_optional(executor)
        .await
        .map_err(DbError::from)?
        == Some(true)
    {
        return Err(RestoreClaimError::CaptureAheadOfClock { sandbox_id });
    }
    Ok(())
}
pub(crate) async fn commit_fresh_restore_claim(
    mut tx: claim_handle::ClaimTx<'_>,
    sandbox_id: SandboxId,
) -> Result<(), RestoreClaimError> {
    let res = advance_fresh_restore_claim_cutoff(tx.as_sqlx(), sandbox_id).await;
    tx.end(res.is_ok()).await?;
    res
}

/// What a restore claim returns: the lifecycle the row had before the claim,
/// and the lease token the claim wrote (`None` for the tokenless evacuation
/// claim).
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct RestoreClaimRow {
    pub lifecycle: String,
    pub restore_lease_token: Option<Uuid>,
}

/// The evacuation restore claim: flip a row that carries the node-drain
/// `evacuation_restore_target` marker to `restoring`, atomically on that
/// marker. Writes an **operation step** (the claim). Returns the row's
/// lifecycle before the claim, or `None` when the claim lost.
///
/// Takes a `suspended` or `restoring` row with the marker still set (a
/// `restoring` one is crash recovery after the controller died between this
/// claim and finalize), or a released stopped evacuation: lifecycle
/// `stopped`, marker `'stopped'`, no `active_node_id`, and only when
/// `evacuation_target` is [`SandboxLifecycle::Stopped`]. It writes no lease:
/// the marker fences it, and the claim's `restore_lease_token` is always
/// `NULL`. `lease_ttl_secs` is bound as `$2` but not written: it only
/// filters the returned row. The `UPDATE` in the statement's `WITH` runs
/// whatever its value, so a negative value still moves the row to
/// `restoring` and returns `None`. Pass a non-negative value.
///
/// A claim from `suspended` advances `lifecycle_changed_at` past any lock wait
/// and is refused, writing nothing, while a capture is stamped ahead of the
/// database clock ([`advance_fresh_restore_claim_cutoff`]). A claim from
/// `stopped` does neither: its restore loads the ready disk artifact the row
/// pins ([`crate::restore_source::stopped_evacuation_restore_source`]) and
/// reads no cutoff, so another snapshot's timestamp can't hold it back.
///
/// Refuses a `suspended` row pinned to a disk, or one a memory drop holds
/// sealed with a live restore lease, as [`claim_user_restore`] does.
///
/// `execution_ownership_ttl_secs` is bound as `$4`, which this statement
/// doesn't read; it keeps the parameter list the statement has always been
/// prepared with.
pub async fn claim_evacuation_restore_checked(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
    execution_ownership_ttl_secs: i64,
    evacuation_target: Option<SandboxLifecycle>,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    let mut tx = executor.begin_claim().await?;
    let updated = sqlx::query_as::<_, RestoreClaimRow>(sql!(
        "WITH candidate AS (
                     SELECT id, lifecycle
                       FROM sandboxes
                      WHERE id = $1
                        AND (
                          LOWER(TRIM(lifecycle)) IN ('suspended', 'restoring')
                          OR (
                            LOWER(TRIM(lifecycle)) = 'stopped'
                            AND evacuation_restore_target = 'stopped'
                            AND active_node_id IS NULL
                            AND $5::text = 'stopped'
                          )
                        )
                        AND evacuation_restore_target IS NOT NULL
                        AND NOT (
                          LOWER(TRIM(lifecycle)) = 'suspended'
                          AND current_local_artifact_kind IS NOT DISTINCT FROM 'disk'
                        )
                        AND (
                          restore_lease_expires_at IS NULL
                          OR restore_lease_expires_at <= NOW()
                        )
                        AND (
                          SELECT 1
                            FROM sandbox_runtime_upgrade_dispatches d
                           WHERE d.sandbox_id = sandboxes.id
                             AND d.settled_at IS NULL
                        ) IS NULL
                      FOR UPDATE
                 ),
                 updated AS (
                     UPDATE sandboxes s
                        SET lifecycle = 'restoring'
                       FROM candidate c
                     WHERE s.id = c.id
                      RETURNING c.lifecycle
                 )
                 SELECT u.lifecycle, args.restore_lease_token
                   FROM updated u
                   CROSS JOIN (
                     SELECT $2::bigint AS ttl_secs, $3::uuid AS restore_lease_token
                   ) args"
    ))
    .bind(sandbox_id)
    .bind(lease_ttl_secs)
    .bind(None::<Uuid>)
    .bind(execution_ownership_ttl_secs)
    .bind(evacuation_target.map(SandboxLifecycle::as_str))
    .fetch_optional(tx.as_sqlx())
    .await
    .map_err(DbError::from)?;
    // Only a claim from `suspended` opens a retry window, so only it advances
    // the cutoff and can be refused. A `restoring` re-drive keeps the cutoff
    // it has, and a stopped evacuation never reads one.
    if let Some(row) = &updated
        && row.lifecycle.trim().eq_ignore_ascii_case("suspended")
    {
        commit_fresh_restore_claim(tx, sandbox_id).await?;
    } else {
        tx.end(true).await?;
    }
    Ok(updated.filter(|_| lease_ttl_secs >= 0))
}

/// Delegates to [`claim_evacuation_restore_checked`].
pub async fn claim_evacuation_restore(
    exec: impl RestoreClaimHandle<'_>,
    id: SandboxId,
    ttl: i64,
    own_ttl: i64,
    target: Option<SandboxLifecycle>,
) -> Result<Option<RestoreClaimRow>, DbError> {
    Ok(claim_evacuation_restore_checked(exec, id, ttl, own_ttl, target).await?)
}

/// The user restore claim: flip a `suspended` row, or a markerless
/// `restoring` row, to `restoring` under a new restore lease. Writes an
/// **operation step** (the claim). Returns the row's lifecycle before the
/// claim and the lease token it wrote, or `None` when the claim lost.
///
/// In both cases the row must hold no live restore lease, and no active
/// execution in `creating`/`created`/`recovering`/`running` may have been
/// updated within `execution_ownership_ttl_secs`. A `restoring` row that
/// still carries the `evacuation_restore_target` marker is a drain restore in
/// flight and matches nothing. The claim clears that marker, so on a marked
/// `suspended` row it is a user takeover: the drain's marker-required claim
/// then loses.
///
/// The claim preserves `lifecycle_changed_at` across
/// `restoring -> restoring` re-drives: restore selection uses it as the
/// immutable boundary between the original source window and artifacts
/// published by a failed restore branch. For a fresh `suspended -> restoring`
/// claim, the lifecycle trigger sets it and [`advance_fresh_restore_claim_cutoff`]
/// advances it past any lock wait on `sandboxes`. The restore lease protects an
/// active re-drive from the transient-lifecycle sweeper, with one exception:
/// when the sweeper's restoring-episode deadline is configured, an overdue
/// episode (`sweeper::restoring_episode_overdue`) passes the lease and owner
/// guards, so the sweeper may revert the row under a live lease.
///
/// Refuses a `suspended` row pinned to a disk: a memory drop
/// (`crate::memory_drop`) left it there, and no restore path turns a disk
/// artifact into a running sandbox from `suspended` yet. Readers key the
/// artifact kind on the lifecycle and the node refuses a non-full artifact
/// after downloading it, so claiming would strand the row in `restoring`.
/// The check reads only row columns, so a claim blocked on a concurrent
/// drop's row lock re-evaluates it against the committed pin and loses.
///
/// While a memory drop copies the row's disk it holds the row sealed with a
/// live restore lease on the `suspended` row (`crate::memory_drop::seal`),
/// which the live-lease guard above refuses like any other.
///
/// `evacuation_target` is bound as `$5`, which this statement doesn't read;
/// it keeps the parameter list the statement has always been prepared with.
pub async fn claim_user_restore_checked(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
    restore_lease_token: Uuid,
    execution_ownership_ttl_secs: i64,
    evacuation_target: Option<SandboxLifecycle>,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    claim_user_restore_checked_with_policy(
        executor,
        sandbox_id,
        lease_ttl_secs,
        restore_lease_token,
        execution_ownership_ttl_secs,
        evacuation_target,
        None,
    )
    .await
}

/// Like [`claim_user_restore_checked`], optionally enforcing an implicit-wake
/// policy check atomically under the same `FOR UPDATE` row lock before mutating
/// the sandbox row.
pub async fn claim_user_restore_checked_with_policy(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
    restore_lease_token: Uuid,
    execution_ownership_ttl_secs: i64,
    evacuation_target: Option<SandboxLifecycle>,
    policy_check: Option<ImplicitWakePolicyCheck>,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    let mut tx = executor.begin_claim().await?;
    if let Some(policy_check) = policy_check
        && let Err(err) =
            check_implicit_wake_policy_sqlx(tx.as_sqlx(), sandbox_id, policy_check).await
    {
        tx.end(false).await?;
        return Err(err);
    }
    let claimed = sqlx::query_as::<_, RestoreClaimRow>(sql!(
        "WITH candidate AS (
                     SELECT id, lifecycle
                       FROM sandboxes
                      WHERE id = $1
                        AND (
                          LOWER(TRIM(lifecycle)) = 'suspended'
                          OR (
                            LOWER(TRIM(lifecycle)) = 'restoring'
                            AND evacuation_restore_target IS NULL
                            AND (
                              restore_lease_expires_at IS NULL
                              OR restore_lease_expires_at <= NOW()
                            )
                          )
                        )
                        AND (
                          restore_lease_expires_at IS NULL
                          OR restore_lease_expires_at <= NOW()
                        )
                        AND NOT EXISTS (
                          SELECT 1
                            FROM sandbox_k8s_executions e
                           WHERE e.sandbox_id = sandboxes.id
                             AND e.active
                             AND e.state IN ('creating', 'created', 'recovering', 'running')
                             AND e.updated_at >
                                 NOW() - make_interval(secs => $4)
                        )
                        AND NOT (
                          LOWER(TRIM(lifecycle)) = 'suspended'
                          AND current_local_artifact_kind IS NOT DISTINCT FROM 'disk'
                        )
                        AND (
                          SELECT 1
                            FROM sandbox_runtime_upgrade_dispatches d
                           WHERE d.sandbox_id = sandboxes.id
                             AND d.settled_at IS NULL
                        ) IS NULL
                      FOR UPDATE
                 ),
                 updated AS (
                     UPDATE sandboxes s
                        SET lifecycle = 'restoring',
                            evacuation_restore_target = NULL,
                            restore_lease_expires_at = NOW() + ($2::bigint * INTERVAL '1 second'),
                            restore_lease_token = $3
                       FROM candidate c
                      WHERE s.id = c.id
                      RETURNING c.lifecycle
                 )
                 SELECT lifecycle, $3::uuid AS restore_lease_token FROM updated"
    ))
    .bind(sandbox_id)
    .bind(lease_ttl_secs)
    .bind(Some(restore_lease_token))
    .bind(execution_ownership_ttl_secs)
    .bind(evacuation_target.map(SandboxLifecycle::as_str))
    .fetch_optional(tx.as_sqlx())
    .await
    .map_err(DbError::from)?;
    if let Some(row) = &claimed
        && !row.lifecycle.trim().eq_ignore_ascii_case("restoring")
    {
        commit_fresh_restore_claim(tx, sandbox_id).await?;
    } else {
        tx.end(true).await?;
    }
    Ok(claimed)
}

/// Delegates to [`claim_user_restore_checked`].
pub async fn claim_user_restore(
    exec: impl RestoreClaimHandle<'_>,
    id: SandboxId,
    ttl: i64,
    tok: Uuid,
    own_ttl: i64,
    target: Option<SandboxLifecycle>,
) -> Result<Option<RestoreClaimRow>, DbError> {
    Ok(claim_user_restore_checked(exec, id, ttl, tok, own_ttl, target).await?)
}

/// Whether [`claim_user_restore_checked_with_policy`] would claim the row
/// fresh from `suspended` right now, the claim a refused charge would only
/// revert. Reads the guards of that claim's `suspended` arm (no live restore
/// lease, no active execution in `creating`/`created`/`recovering`/`running`
/// updated within `execution_ownership_ttl_secs`, not pinned to a disk, no
/// unsettled runtime-upgrade dispatch) and, given `policy_check`, the
/// implicit-wake policy the claim checks first. Locks nothing, so a
/// concurrent writer can change the answer before the caller acts on it.
/// `false` for a missing row.
///
/// The one guard it leaves out is the commit-time capture-clock cutoff
/// ([`RestoreClaimError::CaptureAheadOfClock`]): a row whose placement
/// change or latest full-snapshot attempt is not yet behind the database
/// clock reads as claimable, so a shed request for it gets the limiter's
/// `429` where the claim would have failed with a retryable `503` lock
/// contention. Both are retried, and the window is the clock skew between
/// writers.
///
/// A caller can refuse a request it would shed before writing a claim; a
/// `false` leaves the request to the claim, whose own guards decide.
pub async fn user_restore_claimable_from_suspended(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    execution_ownership_ttl_secs: i64,
    policy_check: Option<ImplicitWakePolicyCheck>,
) -> Result<bool, DbError> {
    let policy: Option<sqlx::types::Json<pplx_space_auto_lifecycle::AutoLifecyclePolicy>> =
        sqlx::query_scalar(sql!(
            "SELECT auto_lifecycle_json
               FROM sandboxes
              WHERE id = $1
                AND LOWER(TRIM(lifecycle)) = 'suspended'
                AND (
                  restore_lease_expires_at IS NULL
                  OR restore_lease_expires_at <= NOW()
                )
                AND NOT EXISTS (
                  SELECT 1
                    FROM sandbox_k8s_executions e
                   WHERE e.sandbox_id = sandboxes.id
                     AND e.active
                     AND e.state IN ('creating', 'created', 'recovering', 'running')
                     AND e.updated_at > NOW() - make_interval(secs => $2)
                )
                AND current_local_artifact_kind IS DISTINCT FROM 'disk'
                AND NOT EXISTS (
                  SELECT 1
                    FROM sandbox_runtime_upgrade_dispatches d
                   WHERE d.sandbox_id = sandboxes.id
                     AND d.settled_at IS NULL
                )"
        ))
        .bind(sandbox_id)
        .bind(execution_ownership_ttl_secs)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(policy.is_some_and(|policy| policy_check.is_none_or(|check| check.allows(&policy.0))))
}

/// Take the restore lease of a markerless `restoring` row without moving its
/// lifecycle, so a retry may re-drive it. Writes an **operation step** (the
/// lease claim). Returns the claimed row, or `None` when the row isn't a
/// markerless `restoring` row, its lease is still live, or an active
/// execution did work within `execution_ownership_ttl_secs`.
pub async fn claim_markerless_restoring_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
    restore_lease_token: Uuid,
    execution_ownership_ttl_secs: i64,
) -> Result<Option<RestoreClaimRow>, DbError> {
    claim_markerless_restoring_lease_sqlx(
        executor.into_sqlx(),
        sandbox_id,
        lease_ttl_secs,
        restore_lease_token,
        execution_ownership_ttl_secs,
    )
    .await
}

async fn claim_markerless_restoring_lease_sqlx(
    executor: impl sqlx::PgExecutor<'_>,
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
    restore_lease_token: Uuid,
    execution_ownership_ttl_secs: i64,
) -> Result<Option<RestoreClaimRow>, DbError> {
    Ok(sqlx::query_as::<_, RestoreClaimRow>(sql!(
        "WITH candidate AS (
                 SELECT id, lifecycle
                   FROM sandboxes
                  WHERE id = $1
                    AND LOWER(TRIM(lifecycle)) = 'restoring'
                    AND evacuation_restore_target IS NULL
                    AND (
                      restore_lease_expires_at IS NULL
                      OR restore_lease_expires_at <= NOW()
                    )
                    AND NOT EXISTS (
                      SELECT 1
                        FROM sandbox_k8s_executions e
                       WHERE e.sandbox_id = sandboxes.id
                         AND e.active
                         AND e.state IN ('creating', 'created', 'recovering', 'running')
                         AND e.updated_at > NOW() - make_interval(secs => $4)
                    )
                    AND (
                      SELECT 1
                        FROM sandbox_runtime_upgrade_dispatches d
                       WHERE d.sandbox_id = sandboxes.id
                         AND d.settled_at IS NULL
                    ) IS NULL
                  FOR UPDATE
             ),
             updated AS (
                 UPDATE sandboxes s
                    SET restore_lease_expires_at = NOW() + ($2::bigint * INTERVAL '1 second'),
                        restore_lease_token = $3
                   FROM candidate c
                  WHERE s.id = c.id
                  RETURNING c.lifecycle
             )
             SELECT lifecycle, $3::uuid AS restore_lease_token FROM updated"
    ))
    .bind(sandbox_id)
    .bind(lease_ttl_secs)
    .bind(restore_lease_token)
    .bind(execution_ownership_ttl_secs)
    .fetch_optional(executor)
    .await?)
}

/// Like [`claim_markerless_restoring_lease`], optionally enforcing an
/// implicit-wake policy check atomically under the same `FOR UPDATE` row lock
/// before taking over the restore lease.
pub async fn claim_markerless_restoring_lease_with_policy(
    executor: impl RestoreClaimHandle<'_>,
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
    restore_lease_token: Uuid,
    execution_ownership_ttl_secs: i64,
    policy_check: Option<ImplicitWakePolicyCheck>,
) -> Result<Option<RestoreClaimRow>, RestoreClaimError> {
    let mut tx = executor.begin_claim().await?;
    if let Some(policy_check) = policy_check
        && let Err(err) =
            check_implicit_wake_policy_sqlx(tx.as_sqlx(), sandbox_id, policy_check).await
    {
        tx.end(false).await?;
        return Err(err);
    }
    let claimed = claim_markerless_restoring_lease_sqlx(
        tx.as_sqlx(),
        sandbox_id,
        lease_ttl_secs,
        restore_lease_token,
        execution_ownership_ttl_secs,
    )
    .await?;
    tx.end(true).await?;
    Ok(claimed)
}

/// Commit `restoring -> started` (and `on_node`) for the restore whose lease
/// `restore_lease_token` holds. Writes an **operation step** (the claim's
/// completion). Returns whether the row moved.
///
/// The row must still be `restoring` under that token, with a routable
/// active execution behind it, or a `managed_by` other than Kubernetes
/// ([`routable_execution_or_non_k8s`]).
/// A row a rollback, the sweeper, a suspend or a delete has moved on matches
/// nothing.
pub async fn complete_owned_user_restore(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_lease_token: Uuid,
) -> Result<bool, DbError> {
    let routable = routable_execution_or_non_k8s("sandboxes", "$3");
    let query = format!(
        "UPDATE sandboxes
                SET lifecycle = 'started', placement = 'on_node'
              WHERE id = $1
                AND lifecycle = 'restoring'
                AND restore_lease_token = $2
                AND {routable}"
    );
    let completed = sqlx::query(sqlx::AssertSqlSafe(sql!(query.as_str())))
        .bind(sandbox_id)
        .bind(restore_lease_token)
        .bind(SubstrateKind::Kubernetes)
        .execute(executor.into_sqlx())
        .await?
        .rows_affected();
    Ok(completed == 1)
}

/// Expire the restore lease `restore_lease_token` holds, keeping the token
/// and setting the expiry to the database's `NOW()`. Writes an **operation
/// step** (the lease's release).
///
/// Guarded by the token alone, with no lifecycle predicate: a lease a newer
/// claim replaced, or one the lease-clear trigger dropped, matches nothing.
pub async fn release_user_restore_lease(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_lease_token: Uuid,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE sandboxes
                SET restore_lease_expires_at = NOW()
              WHERE id = $1
                AND restore_lease_token = $2"
    ))
    .bind(sandbox_id)
    .bind(restore_lease_token)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Revert an abandoned restore claim to `suspended` whose execution the
/// caller retired in this transaction: unplace the row and clear
/// `placement_changed_at`. Writes an **operation step** (the claim's
/// compensation).
///
/// No lifecycle or lease predicate of its own; it relies on the caller's row
/// lock, taken on `restoring` (and, when the claim wrote a lease token, on
/// that token), and on the caller's proof that the pre-restore source is still restorable.
/// The caller must pass its open transaction.
pub async fn revert_restore_claim_retiring_placement<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    revert_restore_claim_retiring_placement_preserving_window(tx, sandbox_id, false).await
}

/// Revert an abandoned restore claim with no execution at all to
/// `suspended`, clearing `placement_changed_at`. Writes an **operation step**
/// (the claim's compensation).
///
/// No lifecycle or lease predicate of its own; it relies on the caller's row
/// lock and on the caller's proof that the pre-restore source is still
/// restorable. The caller must pass its open transaction.
pub async fn revert_restore_claim_clearing_placement_clock<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    revert_restore_claim_clearing_placement_clock_preserving_window(tx, sandbox_id, false).await
}

/// Revert an abandoned restore claim's lifecycle to `suspended`, leaving
/// its execution, placement and placement clock as the restore left them.
/// Writes an **operation step** (the claim's compensation).
///
/// No lifecycle or lease predicate of its own; it relies on the caller's row
/// lock. The caller must pass its open transaction.
pub async fn revert_restore_claim_lifecycle<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    revert_restore_claim_lifecycle_preserving_window(tx, sandbox_id, false)
        .await
        .map(|_| ())
}

/// Window-preserving variant of [`revert_restore_claim_retiring_placement`].
pub async fn revert_restore_claim_retiring_placement_preserving_window<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    keep_restoring: bool,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let q = sql!(
        "UPDATE sandboxes SET lifecycle = CASE WHEN $2 THEN lifecycle ELSE 'suspended' END, placement = 'unplaced', active_node_id = NULL, placement_changed_at = CASE WHEN $2 AND lifecycle_changed_at IS NOT NULL AND placement_changed_at < lifecycle_changed_at THEN placement_changed_at ELSE NULL END, restore_lease_expires_at = NULL, restore_lease_token = NULL WHERE id = $1"
    );
    let q = sqlx::query(q).bind(sandbox_id).bind(keep_restoring);
    Ok(q.execute((&mut *tx).into_sqlx()).await.map(|_| ())?)
}

/// Window-preserving variant of [`revert_restore_claim_clearing_placement_clock`].
pub async fn revert_restore_claim_clearing_placement_clock_preserving_window<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    keep_restoring: bool,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let q = sql!(
        "UPDATE sandboxes SET lifecycle = CASE WHEN $2 THEN lifecycle ELSE 'suspended' END, placement_changed_at = CASE WHEN $2 AND lifecycle_changed_at IS NOT NULL AND placement_changed_at < lifecycle_changed_at THEN placement_changed_at ELSE NULL END, restore_lease_expires_at = NULL, restore_lease_token = NULL WHERE id = $1"
    );
    let q = sqlx::query(q).bind(sandbox_id).bind(keep_restoring);
    Ok(q.execute((&mut *tx).into_sqlx()).await.map(|_| ())?)
}

/// Window-preserving variant of [`revert_restore_claim_lifecycle`] (rotating
/// `restore_lease_token` when `keep_restoring` is true).
pub async fn revert_restore_claim_lifecycle_preserving_window<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    keep_restoring: bool,
) -> Result<Option<Uuid>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let q = sql!(
        "UPDATE sandboxes SET lifecycle = CASE WHEN $2 THEN lifecycle ELSE 'suspended' END, restore_lease_expires_at = CASE WHEN $2 AND restore_lease_token IS NOT NULL THEN NOW() ELSE NULL END, restore_lease_token = CASE WHEN $2 AND restore_lease_token IS NOT NULL THEN $3::uuid ELSE NULL END WHERE id = $1 RETURNING restore_lease_token"
    );
    let q = sqlx::query_scalar::<_, Option<Uuid>>(q).bind(sandbox_id);
    let q = q.bind(keep_restoring).bind(Uuid::now_v7());
    Ok(q.fetch_optional((&mut *tx).into_sqlx()).await?.flatten())
}

/// Lock the sandbox row `FOR UPDATE` while it is still `restoring` under the
/// claim being reverted, until the caller's transaction ends. With
/// `restore_lease_token` the row must still carry that token; `None` skips
/// the token check. Returns whether the row matched and has no unsettled
/// runtime-upgrade dispatch. A row that already fails the guard when the
/// statement reads it is not locked; under READ COMMITTED, one that a
/// concurrent writer moves off the guard while the statement waits for its
/// lock — or, for `None`, a `restoring` row that already carries an unsettled
/// runtime-upgrade dispatch — can stay locked until the transaction ends even
/// though this function returns `false`.
///
/// The revert takes it in its own statement first, so its later statements
/// read the snapshots and executions as of after the lock. The caller must
/// pass its open transaction.
pub async fn lock_restore_claim<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    restore_lease_token: Option<Uuid>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // A token-scoped lock is rejected via EPQ once a concurrent runtime-upgrade
    // producer rotates `restore_lease_token`, so it needs only one round trip.
    // A tokenless lock (`None`) admits any `restoring` row, so it locks first
    // and re-checks unsettled dispatches under a fresh `READ COMMITTED` snapshot.
    if let Some(token) = restore_lease_token {
        let locked: Option<bool> = sqlx::query_scalar(sql!(
            "SELECT TRUE
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'restoring'
                AND restore_lease_token = $2
                AND (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = sandboxes.id
                       AND d.settled_at IS NULL
                ) IS NULL
                FOR UPDATE"
        ))
        .bind(sandbox_id)
        .bind(token)
        .fetch_optional(tx.into_sqlx())
        .await?;
        return Ok(locked.is_some());
    }
    let locked: Option<bool> = sqlx::query_scalar(sql!(
        "SELECT TRUE
               FROM sandboxes
              WHERE id = $1
                AND lifecycle = 'restoring'
                FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    if locked.is_none() {
        return Ok(false);
    }
    // Re-check unsettled dispatches in a separate statement after the row lock
    // so READ COMMITTED takes a fresh snapshot and cannot bypass via EPQ.
    let no_dispatch: bool = sqlx::query_scalar(sql!(
        "SELECT (
             SELECT 1
               FROM sandbox_runtime_upgrade_dispatches d
              WHERE d.sandbox_id = $1
                AND d.settled_at IS NULL
         ) IS NULL"
    ))
    .bind(sandbox_id)
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(no_dispatch)
}

/// Lock the sandbox row `FOR UPDATE` until the caller's transaction ends and
/// read its `restore_lease_token`: `None` when no row exists, `Some(None)`
/// when the row carries no token.
///
/// The caller compares the token under the lock, so a cleanup by a lapsed
/// lease owner serializes against the lease takeover, which locks the row
/// before it writes a new token. The caller must pass its open transaction.
pub async fn lock_restore_lease_token<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
) -> Result<Option<Option<Uuid>>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, Option<Uuid>>(sql!(
        "SELECT restore_lease_token FROM sandboxes WHERE id = $1 FOR UPDATE"
    ))
    .bind(sandbox_id)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// What [`restore_revert_evidence`] reads of one row: the active execution
/// the reverted claim created, if one is identifiable (its generation and
/// pod name), whether any active execution exists, whether the pre-restore
/// source is proven restorable once the row is `suspended`, whether reverting
/// to `suspended` would forfeit the pre-claim source window to a post-claim
/// snapshot, and whether the `restoring` retry has a proven source when the row
/// stays `restoring` instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreRevertEvidence {
    pub claimed_generation: Option<i64>,
    pub claimed_pod_name: Option<String>,
    pub any_active_execution: bool,
    pub source_proven: bool,
    pub forfeits_window: bool,
    pub forfeits_window_retaining_placement: bool,
    pub retry_source_proven: bool,
}

/// Read the evidence a restore revert decides on, after
/// [`lock_restore_claim`] in the caller's transaction. A plain read: it takes
/// no lock, and a missing row is an error
/// ([`DbErrorKind::NotFound`](pplx_space_postgres_pool::DbErrorKind::NotFound)).
///
/// The claimed execution is an active one created at or after the row's
/// `lifecycle_changed_at` that carries `activation_attempt` (its attempt id
/// and generation) or, with no attempt, any such execution when the claim
/// wrote `restore_lease_token`. Under the caller's row lock no other claim
/// can replace the execution, and `lifecycle_changed_at` still reads this
/// claim's `restoring` transition, so that execution is the one this claim
/// created. Both `source_proven` and `retry_source_proven` require agreement
/// between the timestamp-ordered `K8sStore` selector
/// (`suspend_restore_storage_uri`) and automatic capture-ordered selection
/// before retiring an active execution.
/// The caller must pass its open transaction.
pub async fn restore_revert_evidence<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    restore_lease_token: Option<Uuid>,
    activation_attempt: Option<(SandboxActivationAttemptId, i64)>,
) -> Result<RestoreRevertEvidence, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    /// Built once: every input is a literal or a bind placeholder.
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let susp_proven = restore_retry_suspended_revert_agreed("s", false);
        let susp_retaining = restore_retry_suspended_revert_agreed("s", true);
        let forfeits_window = restore_revert_forfeits_window_agreed("s", false);
        let forfeits_retaining = restore_revert_forfeits_window_agreed("s", true);
        let retry_proven = restore_retry_source_agreed("s");
        sql!(format!(
            "SELECT claimed.generation,
                    claimed.pod_name,
                    EXISTS (
                        SELECT 1
                          FROM sandbox_k8s_executions e
                         WHERE e.sandbox_id = s.id
                           AND e.active
                    ),
                    proofs.susp_proven,
                    CASE WHEN proofs.susp_proven THEN FALSE ELSE {forfeits_window} END,
                    CASE WHEN proofs.susp_retaining THEN FALSE ELSE {forfeits_retaining} END,
                    proofs.retry_proven
               FROM sandboxes s
               CROSS JOIN LATERAL (SELECT {susp_proven} AS susp_proven, {susp_retaining} AS susp_retaining, {retry_proven} AS retry_proven) proofs
               LEFT JOIN LATERAL (
                   SELECT e.generation, e.pod_name
                     FROM sandbox_k8s_executions e
                    WHERE e.sandbox_id = s.id
                      AND e.active
                      AND e.created_at >= s.lifecycle_changed_at
                      AND CASE
                              WHEN $3::uuid IS NOT NULL
                                  THEN e.activation_attempt_id = $3
                                       AND e.generation = $4
                              ELSE $2::uuid IS NOT NULL
                          END
               ) claimed ON TRUE
              WHERE s.id = $1"
        ))
    });
    let (
        claimed_generation,
        claimed_pod_name,
        any_active_execution,
        source_proven,
        forfeits_window,
        forfeits_window_retaining_placement,
        retry_source_proven,
    ): (Option<i64>, Option<String>, bool, bool, bool, bool, bool) =
        sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
            .bind(sandbox_id)
            .bind(restore_lease_token)
            .bind(activation_attempt.map(|(attempt, _)| attempt))
            .bind(activation_attempt.map(|(_, generation)| generation))
            .fetch_one(tx.into_sqlx())
            .await?;
    Ok(RestoreRevertEvidence {
        claimed_generation,
        claimed_pod_name,
        any_active_execution,
        source_proven,
        forfeits_window,
        forfeits_window_retaining_placement,
        retry_source_proven,
    })
}

/// What [`restore_ownership_snapshot`] reads of one row: its lifecycle and
/// evacuation marker, and the seconds left on its restore lease and on its
/// active execution's ownership window, each floored at zero.
#[derive(Debug, Clone, PartialEq)]
pub struct RestoreOwnershipSnapshot {
    pub lifecycle: String,
    pub evacuation_restore_target: Option<String>,
    /// True when `suspended` with a `disk`-only pin.
    pub memory_dropped: bool,
    /// True while `suspended` with `restore_lease_expires_at > clock_timestamp()`.
    pub memory_drop_sealed: bool,
    pub lease_remaining_secs: f64,
    pub execution_remaining_secs: f64,
}

/// Read the restore gate of one row, as a caller does after a restore claim
/// matched nothing. `None` when no row exists.
///
/// The execution's window counts only an active execution in `creating`,
/// `created`, `recovering` or `running`, and runs
/// `execution_ownership_ttl_secs` past its `updated_at`. A plain read: it
/// takes no lock, and both remainders are against the database's `NOW()`.
pub async fn restore_ownership_snapshot(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    execution_ownership_ttl_secs: i64,
) -> Result<Option<RestoreOwnershipSnapshot>, DbError> {
    let row: Option<(String, Option<String>, bool, bool, f64, f64)> = sqlx::query_as(sql!(
        "SELECT s.lifecycle,
                    s.evacuation_restore_target,
                    COALESCE(LOWER(TRIM(s.lifecycle)) = 'suspended' AND s.current_local_artifact_kind IS NOT DISTINCT FROM 'disk', FALSE),
                    COALESCE(LOWER(TRIM(s.lifecycle)) = 'suspended' AND s.restore_lease_expires_at > clock_timestamp(), FALSE),
                    GREATEST(
                        EXTRACT(EPOCH FROM (s.restore_lease_expires_at - NOW())),
                        0.0
                    )::float8,
                    GREATEST(
                        CASE
                          WHEN e.state IN ('creating', 'created', 'recovering', 'running')
                          THEN EXTRACT(EPOCH FROM (
                              e.updated_at + make_interval(secs => $2) - NOW()
                          ))
                          ELSE 0.0
                        END,
                        0.0
                    )::float8
               FROM sandboxes s
               LEFT JOIN sandbox_k8s_executions e
                 ON e.sandbox_id = s.id AND e.active
              WHERE s.id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(execution_ownership_ttl_secs)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(
        |(
            lifecycle,
            evacuation_restore_target,
            memory_dropped,
            memory_drop_sealed,
            lease_remaining_secs,
            execution_remaining_secs,
        )| RestoreOwnershipSnapshot {
            lifecycle,
            evacuation_restore_target,
            memory_dropped,
            memory_drop_sealed,
            lease_remaining_secs,
            execution_remaining_secs,
        },
    ))
}

/// What [`observe_user_restores`] reads of one row: the
/// [`RestoreOwnershipSnapshot`] fields, and the active execution's
/// generation, state, pod name and pod IP (`host(pod_ip)`), all `None`
/// without one.
#[derive(Debug, Clone, PartialEq)]
pub struct UserRestoreObservationRow {
    pub sandbox_id: SandboxId,
    pub lifecycle: String,
    pub evacuation_restore_target: Option<String>,
    pub memory_dropped: bool,
    pub lease_remaining_secs: f64,
    pub execution_remaining_secs: f64,
    pub generation: Option<i64>,
    pub execution_state: Option<String>,
    pub pod_name: Option<String>,
    pub pod_ip: Option<String>,
}

/// Read the restore gate and active execution of every row in `sandbox_ids`,
/// in one statement, so each row's lifecycle, lease, marker and execution
/// are read together. Rows that don't exist are missing from the result.
///
/// The remainders are as [`restore_ownership_snapshot`] computes them. A
/// plain read: it takes no lock.
pub async fn observe_user_restores(
    executor: impl Executor<'_>,
    sandbox_ids: &[SandboxId],
    execution_ownership_ttl_secs: i64,
) -> Result<Vec<UserRestoreObservationRow>, DbError> {
    type Row = (
        Uuid,
        String,
        Option<String>,
        bool,
        f64,
        f64,
        Option<i64>,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let rows = sqlx::query_as::<_, Row>(sql!(
        "SELECT s.id,
                    s.lifecycle,
                    s.evacuation_restore_target,
                    COALESCE(LOWER(TRIM(s.lifecycle)) = 'suspended' AND s.current_local_artifact_kind IS NOT DISTINCT FROM 'disk', FALSE),
                    GREATEST(EXTRACT(EPOCH FROM (s.restore_lease_expires_at - NOW())), 0.0)::float8,
                    GREATEST(
                        CASE
                          WHEN e.state IN ('creating', 'created', 'recovering', 'running')
                          THEN EXTRACT(EPOCH FROM (
                              e.updated_at + make_interval(secs => $2) - NOW()
                          ))
                          ELSE 0.0
                        END,
                        0.0
                    )::float8,
                    e.generation,
                    e.state,
                    e.pod_name,
                    host(e.pod_ip)
               FROM sandboxes s
               LEFT JOIN sandbox_k8s_executions e
                 ON e.sandbox_id = s.id AND e.active
              WHERE s.id = ANY($1)"
    ))
    .bind(
        sandbox_ids
            .iter()
            .map(|sandbox_id| sandbox_id.as_uuid())
            .collect::<Vec<_>>(),
    )
    .bind(execution_ownership_ttl_secs)
    .fetch_all(executor.into_sqlx())
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(
                sandbox_id,
                lifecycle,
                evacuation_restore_target,
                memory_dropped,
                lease_remaining_secs,
                execution_remaining_secs,
                generation,
                execution_state,
                pod_name,
                pod_ip,
            )| UserRestoreObservationRow {
                sandbox_id: SandboxId::from_uuid(sandbox_id),
                lifecycle,
                evacuation_restore_target,
                memory_dropped,
                lease_remaining_secs,
                execution_remaining_secs,
                generation,
                execution_state,
                pod_name,
                pod_ip,
            },
        )
        .collect())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod claimable_tests;
