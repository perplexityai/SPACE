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
               AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT DISTINCT FROM $5::TEXT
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

type DbB = Result<bool, DbError>;
type AttKey = (SandboxId, i64, SandboxActivationAttemptId);
type AttVal<'a> = (Option<&'a str>, Option<time::OffsetDateTime>, &'a str);
fn trim(s: Option<&str>) -> Option<&str> {
    s.map(str::trim).filter(|u| !u.is_empty())
}
/// [`finish_generation_attempt`] when `pod_uid` is blank/`NULL`, `pod_ip IS NULL`, and `updated_at == expected_updated_at`.
pub async fn finish_unrecorded_generation_attempt(
    ex: impl Executor<'_>,
    id: SandboxId,
    g: i64,
    att: SandboxActivationAttemptId,
    ts: time::OffsetDateTime,
    state: &str,
) -> Result<bool, DbError> {
    finish_att(ex, (id, g, att), (None, Some(ts), state)).await
}
/// [`finish_generation_attempt`] fenced on `expected_pod_uid` (or unrecorded at `expected_unrecorded_updated_at`).
pub async fn finish_generation_attempt_and_pod_uid(
    ex: impl Executor<'_>,
    id: SandboxId,
    g: i64,
    att: SandboxActivationAttemptId,
    uid: &str,
    ts: Option<time::OffsetDateTime>,
    state: &str,
) -> Result<bool, DbError> {
    let Some(u) = trim(Some(uid)) else {
        return Ok(false);
    };
    finish_att(ex, (id, g, att), (Some(u), ts, state)).await
}
async fn finish_att(e: impl Executor<'_>, (id, g, a): AttKey, (u, t, s): AttVal<'_>) -> DbB {
    let q = sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = $1, pod_ip = NULL, terminated_at = COALESCE(terminated_at, NOW()), updated_at = GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') WHERE sandbox_id = $2 AND active AND generation = $3 AND activation_attempt_id = $4 AND (($5::TEXT IS NOT NULL AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') = $5::TEXT) OR (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL AND pod_ip IS NULL AND $6::TIMESTAMPTZ IS NOT NULL AND updated_at = $6))"
    );
    let q = sqlx::query(q).bind(s).bind(id).bind(g);
    let q = q.bind(a).bind(u).bind(t);
    Ok(q.execute(e.into_sqlx()).await?.rows_affected() > 0)
}
/// [`finish_generation`] for explicit teardown (`Delete`/`Retire`) fenced by `(expected_pod_uid, expected_pod_ip, expected_updated_at)`.
pub async fn finish_generation_pod_uid(
    ex: impl Executor<'_>,
    id: SandboxId,
    g: i64,
    exp_uid: Option<&str>,
    exp_ip: Option<&str>,
    exp_ts: Option<time::OffsetDateTime>,
    state: &str,
) -> Result<bool, DbError> {
    let u = sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = $1, pod_ip = NULL, terminated_at = COALESCE(terminated_at, NOW()), updated_at = GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') WHERE sandbox_id = $2 AND active AND generation = $3 AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT DISTINCT FROM $4::TEXT AND pod_ip IS NOT DISTINCT FROM $5::INET AND (($6::TIMESTAMPTZ IS NULL AND ($4::TEXT IS NOT NULL OR (pod_ip IS NULL AND state IN ('suspended', 'recovery_failed')))) OR ($6::TIMESTAMPTZ IS NOT NULL AND updated_at = $6)) AND ($4::TEXT IS NOT NULL OR pod_ip IS NULL OR state NOT IN ('creating', 'recovering'))"
    );
    let q = sqlx::query(u).bind(state).bind(id).bind(g);
    let q = q.bind(trim(exp_uid)).bind(trim(exp_ip)).bind(exp_ts);
    Ok(q.execute(ex.into_sqlx()).await?.rows_affected() > 0)
}
/// [`finish_generation`] for passive missing-pod observations fenced by
/// `(expected_pod_uid, expected_pod_ip, expected_updated_at)` and
/// `creating_claim_ttl` under the caller's teardown locks.
#[allow(
    clippy::too_many_arguments,
    reason = "the execution's id and generation, the pod UID, IP and timestamp expected, the ttl and the final state"
)]
pub async fn finish_missing_pod_generation_pod_uid(
    ex: impl Executor<'_>,
    id: SandboxId,
    g: i64,
    exp_uid: Option<&str>,
    exp_ip: Option<&str>,
    exp_ts: Option<time::OffsetDateTime>,
    ttl: std::time::Duration,
    state: &str,
) -> Result<bool, DbError> {
    let ttl = ttl.as_secs_f64().min(f64::from(i32::MAX));
    let u = sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = $1, pod_ip = NULL, terminated_at = COALESCE(terminated_at, NOW()), updated_at = GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') WHERE sandbox_id = $2 AND active AND generation = $3 AND state NOT IN ('suspended', 'recovery_failed', 'recovering') AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT DISTINCT FROM $4::TEXT AND ($4::TEXT IS NOT NULL OR pod_ip IS NOT DISTINCT FROM $7::INET) AND ($4::TEXT IS NOT NULL OR $7::INET IS NULL OR $5::TIMESTAMPTZ IS NOT NULL) AND ($5::TIMESTAMPTZ IS NULL OR updated_at = $5) AND ($4::TEXT IS NOT NULL OR state <> 'creating' OR updated_at <= GREATEST(NOW(), clock_timestamp()) - make_interval(secs => $6))"
    );
    let q = sqlx::query(u).bind(state).bind(id).bind(g);
    let q = q.bind(trim(exp_uid)).bind(exp_ts).bind(ttl);
    let q = q.bind(trim(exp_ip));
    Ok(q.execute(ex.into_sqlx()).await?.rows_affected() > 0)
}

/// Retire `sandbox_id`'s active execution at `generation` as `replaced`
/// while it is still an unmaterialized `creating` claim (no pod UID or IP)
/// held by `activation_attempt_id` (`None` matches an execution holding
/// none) that records no stay-stopped runtime upgrade. Its pod IP is already
/// `NULL`, so it is left as it is. `false` when no execution matches, such as
/// one a concurrent attempt materialized, or one that records an upgrade:
/// that record is the only trace of the disk backup the upgrade may owe, so
/// such a claim keeps its execution and only its lease ends
/// ([`super::stopped_runtime_upgrade::end_recorded_create_claim_lease`]).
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
               AND pod_ip IS NULL
               AND runtime_upgrade_operation_id IS NULL"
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
