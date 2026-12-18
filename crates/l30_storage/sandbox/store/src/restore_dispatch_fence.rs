//! The restore dispatch fence on `sandbox_k8s_executions`: a Kubernetes user
//! restore's durable proof that it has not sent its Wake, and the takeover of
//! a restore whose owner stopped renewing that proof.
//!
//! A user restore's owner writes the fence on the active execution it claims,
//! bound to its `sandboxes.restore_lease_token`, and renews its expiry while
//! its process is alive. Immediately before it sends the Wake it clears the
//! fence, holding the sandbox row lock and having checked that the row still
//! carries its token. A re-drive may take over a markerless `restoring` row
//! whose active execution still carries a fence bound to the row's current
//! token after the fence has expired: that owner never sent a Wake and has
//! stopped renewing, so no node work can be in flight for it. The takeover
//! clears the fence and rotates the token under the same row lock, so of the
//! owner's Wake and the takeover at most one goes ahead.
//!
//! A row with no fence, or a fence bound to a token the row no longer
//! carries, keeps the restore lease and execution-age guards of
//! [`crate::restore_lease`]: an owner that predates the fence, or a takeover
//! by one, writes none.
//!
//! An owner that fails before its Wake may roll its claim back to
//! `suspended` and leave the execution active, pod and all. Leaving
//! `restoring` clears the row's token, so the fence no longer names it, and
//! the user claim's execution-age guard would hold the row for the whole
//! window. The rollback expires its own fence in the transaction that moves
//! the lifecycle ([`release_reverted_user_restore_fence`]), and a re-drive
//! may take such a `suspended` row over ([`take_over_reverted_user_restore`])
//! while that fence is the latest word on the row: it was in force when the
//! row last changed lifecycle, so no claim has moved the row since, and no
//! owner can send a Wake for a row that is not `restoring` under its token.
//!
//! The restore pod's own start activates the runtime, often before the owner
//! sends its Wake, and the node's report of it may move the row out of
//! `restoring` first, which clears the token. The owner still sends its Wake
//! when its unexpired fence is on the routable execution it restored
//! ([`activated_in_place`]): no takeover has happened, since each one clears,
//! rebinds or first outlives that fence.
//!
//! The owner's sandbox row lock before it sends the Wake, which reads whether
//! the row is still `restoring` under its token, is
//! [`lock_dispatch_ownership`]; the takeovers lock the row with
//! [`crate::row_locks::lock_id`]. The Kubernetes store keeps the
//! transactions those locks last for and the decision of when to fence;
//! these functions are the statements.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::restore_lease::RestoreClaimRow;

/// Fence the active execution for the user restore `restore_lease_token`
/// owns, until `fence_ttl_secs` from now. Writes an **operation step** (the
/// restore's ownership). Returns whether an active execution was fenced.
///
/// No guard of its own: the caller holds the sandbox row lock and has just
/// renewed its restore lease in the same transaction. A fence another owner
/// wrote is replaced; it is bound to a token the row no longer carries. The
/// caller must pass its open transaction.
pub async fn fence_unsent_user_restore<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    restore_lease_token: Uuid,
    fence_ttl_secs: i64,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let fenced = sqlx::query_scalar::<_, bool>(sql!(
        "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_token = $2,
                restore_dispatch_fence_expires_at = NOW() + make_interval(secs => $3)
          WHERE sandbox_id = $1
            AND active
         RETURNING TRUE"
    ))
    .bind(sandbox_id)
    .bind(restore_lease_token)
    .bind(fence_ttl_secs as f64)
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(fenced.is_some())
}

/// Extend the fence `restore_lease_token` holds on the sandbox's active
/// execution to `fence_ttl_secs` from now. Writes an **operation step** (the
/// owner's liveness). Returns `false` when the execution carries no unexpired
/// fence under that token: the owner cleared it to send its Wake, a fenced
/// takeover cleared it or bound it to its own token, or it expired.
///
/// An expired fence is never extended. Once it expired, a re-drive may have
/// taken the restore over, and a re-drive that writes no fence leaves the
/// expired fence on the execution under the old owner's token. Extending it
/// would let that owner, resumed after a stall, pass
/// [`activated_in_place`] on the re-drive's runtime and send a second Wake.
pub async fn renew_unsent_user_restore_fence(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    restore_lease_token: Uuid,
    fence_ttl_secs: i64,
) -> Result<bool, DbError> {
    let renewed = sqlx::query_scalar::<_, bool>(sql!(
        "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_expires_at = NOW() + make_interval(secs => $3)
          WHERE sandbox_id = $1
            AND active
            AND restore_dispatch_fence_token = $2
            AND restore_dispatch_fence_expires_at > NOW()
         RETURNING TRUE"
    ))
    .bind(sandbox_id)
    .bind(restore_lease_token)
    .bind(fence_ttl_secs as f64)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(renewed.is_some())
}

/// Whether the sandbox's active execution of `generation` carries the fence
/// `restore_lease_token` holds. That restore owns the execution's pod
/// create: either it created the execution, or it took the execution over
/// from an owner that died before sending its Wake, maybe before creating the
/// pod.
pub async fn holds_fence(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    restore_lease_token: Uuid,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandbox_k8s_executions
              WHERE sandbox_id = $1
                AND active
                AND generation = $2
                AND restore_dispatch_fence_token = $3
         )"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(restore_lease_token)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Lock the sandbox row `FOR UPDATE` until the caller's transaction ends and
/// read whether it is still `restoring` under `restore_lease_token`. `None`
/// when no row exists. The row is locked whenever it exists, whatever the
/// answer.
///
/// The owner takes it before [`clear_for_dispatch`]; the takeover holds the
/// same row lock, so the two serialize. The caller must pass its open
/// transaction.
pub async fn lock_dispatch_ownership<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    restore_lease_token: Uuid,
) -> Result<Option<bool>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar(sql!(
        "SELECT LOWER(TRIM(lifecycle)) = 'restoring'
                    AND restore_lease_token IS NOT DISTINCT FROM $2
               FROM sandboxes
              WHERE id = $1
              FOR UPDATE"
    ))
    .bind(sandbox_id)
    .bind(restore_lease_token)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// Whether the user restore `restore_lease_token` owns already activated in
/// place on the sandbox's active execution of `generation`: the row left
/// `restoring` for `started`, and that execution is routable and still carries
/// the owner's unexpired fence. Reads only; the caller holds the sandbox row
/// lock from [`lock_dispatch_ownership`], which answered `false`.
///
/// The restore pod's runtime activates as the pod starts, before the owner's
/// Wake, and the node's report of it (an activation-completed receipt, or a
/// published `started`) moves the row out of `restoring` once the owner has
/// recorded the pod's IP. Leaving `restoring` clears the row's restore lease
/// token, so the owner's token no longer matches although nothing took its
/// restore over. A `paused` row is not accepted: every fenced user restore
/// targets `started`, so a `paused` row here means a user pause landed after
/// `started` and sending the Wake would resume the paused VM while leaving the
/// row `paused`. Every takeover leaves a mark on the execution this does not
/// accept: the fenced takeover clears the fence, the takeover of a rolled-back
/// restore binds it to its own token, a takeover by a re-drive that writes no
/// fence needs the owner's fence to have lapsed first, and a later suspend
/// retires the execution. The owner's Wake then reaches the runtime its own
/// pod activated, under the route identity it was going to send.
pub async fn activated_in_place<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
    restore_lease_token: Uuid,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM sandboxes s
               JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id
              WHERE s.id = $1
                AND LOWER(TRIM(s.lifecycle)) = 'started'
                AND s.evacuation_restore_target IS NULL
                AND e.active
                AND e.generation = $2
                AND e.state = 'running'
                AND e.pod_ip IS NOT NULL
                AND e.restore_dispatch_fence_token = $3
                AND e.restore_dispatch_fence_expires_at > clock_timestamp()
         )"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(restore_lease_token)
    .fetch_one(tx.into_sqlx())
    .await?)
}

/// Clear the fence on the sandbox's active execution as its owner sends the
/// Wake, and stamp the execution's `updated_at`, which starts the
/// execution-age guard's window over the Wake. Writes an **operation step**
/// (the Wake's dispatch).
///
/// No guard of its own: the caller holds the sandbox row lock and has checked,
/// under it, that the row is still `restoring` with its restore lease token,
/// or that its restore [`activated_in_place`].
/// The caller must pass its open transaction.
pub async fn clear_for_dispatch<C>(tx: &mut C, sandbox_id: SandboxId) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_token = NULL,
                restore_dispatch_fence_expires_at = NULL,
                updated_at = GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond')
          WHERE sandbox_id = $1
            AND active"
    ))
    .bind(sandbox_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// [`take_over_unsent_user_restore`]'s execution-fence `UPDATE`.
pub(crate) const TAKE_OVER_UNSENT_USER_RESTORE_FENCE_QUERY: &str = sql!(
    "UPDATE sandbox_k8s_executions e
            SET restore_dispatch_fence_token = NULL,
                restore_dispatch_fence_expires_at = NULL,
                activation_attempt_expires_at = CASE
                    WHEN e.activation_attempt_expires_at IS NULL THEN NULL
                    ELSE LEAST(e.activation_attempt_expires_at, GREATEST(NOW(), clock_timestamp()))
                END,
                updated_at = GREATEST(NOW(), clock_timestamp(), e.updated_at + INTERVAL '1 microsecond')
           FROM sandboxes s
          WHERE e.sandbox_id = $1
            AND e.active
            AND s.id = e.sandbox_id
            AND LOWER(TRIM(s.lifecycle)) = 'restoring'
            AND s.evacuation_restore_target IS NULL
            AND e.restore_dispatch_fence_token = s.restore_lease_token
            AND e.restore_dispatch_fence_expires_at <= NOW()
            AND NOT EXISTS (
              SELECT 1
                FROM sandbox_runtime_upgrade_dispatches d
               WHERE d.sandbox_id = s.id
                 AND d.settled_at IS NULL
            )
         RETURNING e.generation"
);

/// Take over the user restore of a markerless `restoring` row whose active
/// execution carries an expired fence bound to the row's current restore
/// lease token: clear that fence, expire the dead owner's activation attempt
/// so the new owner takes its own, and write a new restore lease under
/// `restore_lease_token` for `lease_ttl_secs`. Writes an **operation step**
/// (the claim). Returns the claimed row, or `None` when there is no such
/// fence or an unsettled `sandbox_runtime_upgrade_dispatches` row exists.
///
/// The caller holds the sandbox row lock in `tx`, which the owner's
/// [`clear_for_dispatch`] path also takes, so an owner that clears its fence
/// first leaves nothing to take over, and one that comes second finds the
/// token changed. The caller must pass its open transaction.
pub async fn take_over_unsent_user_restore<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
    restore_lease_token: Uuid,
) -> Result<Option<RestoreClaimRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let fenced = sqlx::query_scalar::<_, i64>(TAKE_OVER_UNSENT_USER_RESTORE_FENCE_QUERY)
        .bind(sandbox_id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
    if fenced.is_none() {
        return Ok(None);
    }
    Ok(sqlx::query_as::<_, RestoreClaimRow>(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() + ($2::bigint * INTERVAL '1 second'),
                restore_lease_token = $3
          WHERE id = $1
            AND LOWER(TRIM(lifecycle)) = 'restoring'
         RETURNING lifecycle, $3::uuid AS restore_lease_token"
    ))
    .bind(sandbox_id)
    .bind(lease_ttl_secs)
    .bind(restore_lease_token)
    .fetch_optional(tx.into_sqlx())
    .await?)
}

/// Expire the fence `restore_lease_token` holds on the sandbox's active
/// execution, rotating it to `rotated_token` when the revert keeps the row
/// `restoring`, so [`take_over_unsent_user_restore`] or
/// [`take_over_reverted_user_restore`] may take over while the reverted
/// owner's old token is fenced out. Writes an **operation step** (the claim's
/// compensation). Returns whether the execution carried that fence.
///
/// No guard of its own: the caller holds the row lock it took on `restoring`
/// under `restore_lease_token` and moves the lifecycle in the same
/// transaction. The caller must pass its open transaction.
pub async fn release_reverted_user_restore_fence<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    restore_lease_token: Uuid,
    rotated_token: Option<Uuid>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let released = sqlx::query_scalar::<_, bool>(sql!(
        "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_token = COALESCE($3::uuid, restore_dispatch_fence_token),
                restore_dispatch_fence_expires_at = NOW(),
                updated_at = GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond')
          WHERE sandbox_id = $1
            AND active
            AND restore_dispatch_fence_token = $2
         RETURNING TRUE"
    ))
    .bind(sandbox_id)
    .bind(restore_lease_token)
    .bind(rotated_token)
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(released.is_some())
}

/// [`take_over_reverted_user_restore`]'s execution-fence `UPDATE`.
pub(crate) const TAKE_OVER_REVERTED_USER_RESTORE_FENCE_QUERY: &str = sql!(
    "UPDATE sandbox_k8s_executions e
            SET restore_dispatch_fence_token = $2,
                restore_dispatch_fence_expires_at = NOW() + make_interval(secs => $3),
                activation_attempt_expires_at = CASE
                    WHEN e.activation_attempt_expires_at IS NULL THEN NULL
                    ELSE LEAST(e.activation_attempt_expires_at, GREATEST(NOW(), clock_timestamp()))
                END,
                updated_at = GREATEST(NOW(), clock_timestamp(), e.updated_at + INTERVAL '1 microsecond')
           FROM sandboxes s
          WHERE e.sandbox_id = $1
            AND e.active
            AND s.id = e.sandbox_id
            AND s.lifecycle = 'suspended'
            AND s.evacuation_restore_target IS NULL
            AND s.current_local_artifact_kind IS DISTINCT FROM 'disk'
            AND (
              s.restore_lease_expires_at IS NULL
              OR s.restore_lease_expires_at <= NOW()
            )
            AND e.restore_dispatch_fence_expires_at <= NOW()
            AND e.restore_dispatch_fence_expires_at >= s.lifecycle_changed_at
            AND NOT EXISTS (
              SELECT 1
                FROM sandbox_runtime_upgrade_dispatches d
               WHERE d.sandbox_id = s.id
                 AND d.settled_at IS NULL
            )
         RETURNING e.generation"
);

/// Take over the user restore of a markerless `suspended` row that holds no
/// live restore lease and whose active execution still carries an expired
/// fence that was in force when the row last changed lifecycle: bind that
/// fence to `restore_lease_token` until `fence_ttl_secs` from now, expire the
/// reverted owner's activation attempt, and claim the row back to `restoring`
/// under `restore_lease_token` for `lease_ttl_secs`. Writes an **operation
/// step** (the claim). Returns the claimed row, whose `lifecycle` is the
/// `suspended` it was claimed from, or `None` when there is no such fence or
/// an unsettled `sandbox_runtime_upgrade_dispatches` row exists.
///
/// Such a fence belongs to a restore rolled back before its Wake: a
/// fence-writing owner clears its fence before any Wake, and only while the
/// row is `restoring` under its token, which a `suspended` row is not. Every
/// claim of a `suspended` row moves `lifecycle_changed_at` past a fence
/// written before it, so a fence still in force at that instant was not
/// overtaken by a claim that writes none. A row with a live lease is held by
/// another writer and is left alone. The execution and its pod stay, and the
/// re-drive adopts them under the same generation. The fence passes to the
/// re-drive rather than clearing, so a re-drive that is refused or dies before
/// its own execution claim leaves the row to the next one, as its owner did.
///
/// The caller holds the sandbox row lock in `tx`, which the owner's
/// [`clear_for_dispatch`] path also takes. Converts
/// [`crate::restore_lease::RestoreClaimError::CaptureAheadOfClock`] into a
/// lock-contention [`DbError`] (`SQLSTATE 55P03`) when a pre-claim snapshot
/// or `placement_changed_at` sits at or ahead of `clock_timestamp()`, in
/// which case the caller must roll back `tx`. The caller must pass its open
/// transaction.
pub async fn take_over_reverted_user_restore<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    lease_ttl_secs: i64,
    restore_lease_token: Uuid,
    fence_ttl_secs: i64,
) -> Result<Option<RestoreClaimRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let fenced = sqlx::query_scalar::<_, i64>(TAKE_OVER_REVERTED_USER_RESTORE_FENCE_QUERY)
        .bind(sandbox_id)
        .bind(restore_lease_token)
        .bind(fence_ttl_secs as f64)
        .fetch_optional((&mut *tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
    if fenced.is_none() {
        return Ok(None);
    }
    let claimed = sqlx::query_as::<_, RestoreClaimRow>(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'restoring',
                restore_lease_expires_at = NOW() + ($2::bigint * INTERVAL '1 second'),
                restore_lease_token = $3
          WHERE id = $1
            AND lifecycle = 'suspended'
            AND current_local_artifact_kind IS DISTINCT FROM 'disk'
         RETURNING 'suspended' AS lifecycle, $3::uuid AS restore_lease_token"
    ))
    .bind(sandbox_id)
    .bind(lease_ttl_secs)
    .bind(restore_lease_token)
    .fetch_optional((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    if claimed.is_some() {
        crate::restore_lease::advance_fresh_restore_claim_cutoff(tx.into_sqlx(), sandbox_id)
            .await?;
    }
    Ok(claimed)
}
