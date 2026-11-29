//! Retirements of a sandbox's active execution, each behind its own guard:
//! writes that set `active = FALSE`. Other modules also retire an execution
//! as part of their own transitions.
//!
//! With the `(sandbox_id) WHERE active` unique index these writes keep a
//! sandbox to one live execution: a caller that replaces an execution
//! retires it before it claims the next, in the same transaction, or the
//! claim's insert finds the old one still active and claims nothing. Each
//! verb reports whether it retired a row; the caller decides what follows,
//! such as invalidating the sandbox's open port-exposure observations.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;

/// The identity of the execution a [`finish_fenced`] retire may end, as the
/// caller observed it. `None` is a value the caller observed, not an absence
/// of one: each field matches with `IS NOT DISTINCT FROM`. An execution's
/// `generation` is never `NULL`, so a fence with `generation: None` matches
/// none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionFence<'a> {
    pub generation: Option<i64>,
    pub activation_attempt_id: Option<SandboxActivationAttemptId>,
    /// Compared against the row's pod UID with blanks read as `NULL`.
    pub pod_uid: Option<&'a str>,
    pub route_activation_id: Option<SandboxActivationAttemptId>,
}

/// Retire `sandbox_id`'s active execution, whichever it is, as `state`,
/// clearing its pod IP and keeping any `terminated_at` it already has.
/// `false` when the sandbox has no active execution.
pub async fn finish_active(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    state: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET active = FALSE,
                 state = $1,
                 pod_ip = NULL,
                 terminated_at = COALESCE(terminated_at, NOW()),
                 updated_at = NOW()
             WHERE sandbox_id = $2 AND active"
    ))
    .bind(state)
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// [`finish_active`], only while the active execution still matches every
/// field of `fence`. `false` when it doesn't, or there is none: a successor
/// that took the generation over is left as it is.
pub async fn finish_fenced(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    fence: ExecutionFence<'_>,
    state: &str,
) -> Result<bool, DbError> {
    let ExecutionFence {
        generation,
        activation_attempt_id,
        pod_uid,
        route_activation_id,
    } = fence;
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET active = FALSE,
                 state = $1,
                 pod_ip = NULL,
                 terminated_at = COALESCE(terminated_at, NOW()),
                 updated_at = NOW()
             WHERE sandbox_id = $2
               AND active
               AND generation IS NOT DISTINCT FROM $3
               AND activation_attempt_id IS NOT DISTINCT FROM $4
               AND NULLIF(BTRIM(pod_uid), '') IS NOT DISTINCT FROM $5::TEXT
               AND route_activation_id IS NOT DISTINCT FROM $6"
    ))
    .bind(state)
    .bind(sandbox_id)
    .bind(generation)
    .bind(activation_attempt_id)
    .bind(pod_uid)
    .bind(route_activation_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// [`finish_active`], only while the active execution is the one at
/// `generation`. `false` when it isn't, or there is none.
pub async fn finish_generation(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET active = FALSE,
                 state = $1,
                 pod_ip = NULL,
                 terminated_at = COALESCE(terminated_at, NOW()),
                 updated_at = NOW()
             WHERE sandbox_id = $2 AND active AND generation = $3"
    ))
    .bind(state)
    .bind(sandbox_id)
    .bind(generation)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// [`finish_generation`], only while that execution is still held by
/// `activation_attempt_id`. `false` when it isn't.
pub async fn finish_generation_attempt(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    activation_attempt_id: SandboxActivationAttemptId,
    state: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET active = FALSE,
                 state = $1,
                 pod_ip = NULL,
                 terminated_at = COALESCE(terminated_at, NOW()),
                 updated_at = NOW()
             WHERE sandbox_id = $2
               AND active
               AND generation = $3
               AND activation_attempt_id = $4"
    ))
    .bind(state)
    .bind(sandbox_id)
    .bind(generation)
    .bind(activation_attempt_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// [`finish_generation_attempt`], additionally requiring a non-blank
/// `expected_pod_uid` and refusing when the row either records a different
/// `pod_uid` or has already cleared a previously materialized pod back to
/// `NULL` (`pod_materialized_at IS NOT NULL`). Retires both a failed create
/// whose `pod_uid` was never persisted (`pod_uid IS NULL` and
/// `pod_materialized_at IS NULL`) and one that persisted `expected_pod_uid`,
/// while sparing any same-generation successor pod (whether its UID has been
/// recorded or the row was reset/re-claimed after a materialized pod).
pub async fn finish_generation_attempt_and_pod_uid(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    activation_attempt_id: SandboxActivationAttemptId,
    expected_pod_uid: &str,
    state: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET active = FALSE,
                 state = $1,
                 pod_ip = NULL,
                 terminated_at = COALESCE(terminated_at, NOW()),
                 updated_at = NOW()
             WHERE sandbox_id = $2
               AND active
               AND generation = $3
               AND activation_attempt_id = $4
               AND NULLIF(BTRIM($5::TEXT), '') IS NOT NULL
               AND (
                   NULLIF(BTRIM(pod_uid), '') = BTRIM($5::TEXT)
                   OR (
                       NULLIF(BTRIM(pod_uid), '') IS NULL
                       AND pod_materialized_at IS NULL
                   )
               )"
    ))
    .bind(state)
    .bind(sandbox_id)
    .bind(generation)
    .bind(activation_attempt_id)
    .bind(expected_pod_uid)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// [`finish_generation`] for explicit teardown (`Delete` / `Retire`), only
/// while that execution's pod UID still matches `expected_pod_uid` (with blanks
/// read as `NULL`, matching [`finish_fenced`]) and — when `expected_updated_at`
/// is supplied — `updated_at` has not moved since the caller verified the
/// unmaterialized execution's pod was absent on Kubernetes. Does not gate on
/// `'recovering'` or `'creating'` age so explicit teardown can retire a
/// verified-absent claim immediately while sparing a newly materialized or
/// refreshed replacement.
pub async fn finish_generation_pod_uid(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    expected_pod_uid: Option<&str>,
    expected_updated_at: Option<time::OffsetDateTime>,
    state: &str,
) -> Result<bool, DbError> {
    let expected_pod_uid = expected_pod_uid
        .map(str::trim)
        .filter(|uid| !uid.is_empty());
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET active = FALSE,
                 state = $1,
                 pod_ip = NULL,
                 terminated_at = COALESCE(terminated_at, NOW()),
                 updated_at = NOW()
             WHERE sandbox_id = $2
               AND active
               AND generation = $3
               AND NULLIF(BTRIM(pod_uid), '') IS NOT DISTINCT FROM $4::TEXT
               AND ($5::TIMESTAMPTZ IS NULL OR updated_at = $5)"
    ))
    .bind(state)
    .bind(sandbox_id)
    .bind(generation)
    .bind(expected_pod_uid)
    .bind(expected_updated_at)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// [`finish_generation`] for passive missing-pod observations during
/// resolution, only while that execution's pod UID still matches
/// `expected_pod_uid` (with blanks read as `NULL`, matching [`finish_fenced`]).
/// When `expected_pod_uid` is `None` (or blank), an unmaterialized `'recovering'`
/// execution is never retired (an in-flight start/wake claim has not created its
/// pod yet), and an unmaterialized `'creating'` execution is retired only after
/// its `updated_at` has aged past `creating_claim_ttl`, sparing an active
/// restore or create claim whose lease was refreshed concurrently while its pod
/// UID is still `NULL`.
/// `false` when a same-generation successor recorded a different pod UID, an
/// unmaterialized `'recovering'` or fresh `'creating'` claim is active, or no
/// active execution matches.
pub async fn finish_missing_pod_generation_pod_uid(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    expected_pod_uid: Option<&str>,
    creating_claim_ttl: std::time::Duration,
    state: &str,
) -> Result<bool, DbError> {
    let expected_pod_uid = expected_pod_uid
        .map(str::trim)
        .filter(|uid| !uid.is_empty());
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET active = FALSE,
                 state = $1,
                 pod_ip = NULL,
                 terminated_at = COALESCE(terminated_at, NOW()),
                 updated_at = NOW()
             WHERE sandbox_id = $2
               AND active
               AND generation = $3
               AND NULLIF(BTRIM(pod_uid), '') IS NOT DISTINCT FROM $4::TEXT
               AND ($4::TEXT IS NOT NULL
                    OR (state <> 'recovering'
                        AND (state <> 'creating'
                             OR updated_at <= NOW() - make_interval(secs => $5))))"
    ))
    .bind(state)
    .bind(sandbox_id)
    .bind(generation)
    .bind(expected_pod_uid)
    .bind(creating_claim_ttl.as_secs_f64())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// Retire `sandbox_id`'s active execution at `generation` as `replaced`
/// while it is still an unmaterialized `creating` claim (no pod UID or IP)
/// held by `activation_attempt_id` (`None` matches an execution holding
/// none). Its pod IP is already `NULL`, so it is left as it is. `false` when
/// no execution matches, such as one a concurrent attempt materialized.
pub async fn abandon_unmaterialized_create_claim(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    activation_attempt_id: Option<SandboxActivationAttemptId>,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET active = FALSE,
                 state = 'replaced',
                 terminated_at = COALESCE(terminated_at, NOW()),
                 updated_at = NOW()
             WHERE sandbox_id = $1
               AND active
               AND generation = $2
               AND activation_attempt_id IS NOT DISTINCT FROM $3
               AND state = 'creating'
               AND pod_uid IS NULL
               AND pod_ip IS NULL"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(activation_attempt_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

#[cfg(test)]
mod tests;
