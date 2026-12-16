//! Guarded writes the Kubernetes substrate's pod placement makes to the
//! active execution row: refreshing the dial address a selected route reads,
//! recording the address a pod's node confirmed, and claiming the row for a
//! new pod's materialization.
//!
//! The caller keeps the executor each write runs on, the `sandboxes` row
//! lock it takes before a write that needs one, and what to do with each
//! outcome.
//!
//! [`k8s_executions::materialize::record_pod_metadata`](super::materialize::record_pod_metadata)
//! and [`k8s_executions::claim::reset_to_creating`](super::claim::reset_to_creating)
//! write the same pod columns.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;

/// Record `pod_ip` on the active execution of `sandbox_id` at `generation`,
/// only while the complete selected route still owns it: the row names
/// `pod_name`, its route activation (or, before one is published, its
/// activation attempt) is `route_activation_id`, and it tracks `pod_uid`. A
/// `created` row becomes `running`; every other state is kept, and
/// `updated_at` moves only when the address or the state changes.
///
/// `false` when the route no longer owns the row, and nothing changes.
pub async fn refresh_selected_route_pod_ip(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_name: &str,
    route_activation_id: SandboxActivationAttemptId,
    pod_uid: &str,
    pod_ip: &str,
) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET pod_ip = $1::INET,
                 state = CASE WHEN state = 'created' THEN 'running' ELSE state END,
                 updated_at = CASE
                     WHEN pod_ip IS DISTINCT FROM $1::INET OR state = 'created' THEN
                         GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond')
                     ELSE updated_at
                 END
             WHERE sandbox_id = $2
               AND generation = $3
               AND active
               AND pod_name = $4
               AND COALESCE(route_activation_id, activation_attempt_id) = $5
               AND NOT (activation_attempt_id IS NOT NULL AND activation_attempt_expires_at IS NOT NULL AND activation_attempt_target_state IS NULL)
               AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') = $6
             RETURNING 1"
    ))
    .bind(pod_ip)
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_name)
    .bind(route_activation_id.as_uuid())
    .bind(pod_uid)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(result.is_some())
}

/// Record `pod_ip`, the address the pod's node reported for `pod_uid` once
/// it confirmed it serves the execution there, on the active execution of
/// `sandbox_id` at `generation`. Only a `created` row that tracks `pod_uid`
/// and records no address takes it, becoming `running` with `updated_at`
/// moved; a `running` row that already records `pod_ip` for `pod_uid`
/// matches and keeps `updated_at`.
///
/// `false` when no row matches, such as one a suspend or retire has moved
/// on, and nothing changes.
pub async fn record_confirmed_pod_ip(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: &str,
    pod_ip: &str,
) -> Result<bool, DbError> {
    let recorded = sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET pod_ip = $1::INET,
                 state = 'running',
                 updated_at = CASE WHEN state = 'created' THEN GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') ELSE updated_at END
             WHERE sandbox_id = $2
               AND generation = $3
               AND active
               AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') = $4
               AND NOT (activation_attempt_id IS NOT NULL AND activation_attempt_expires_at IS NOT NULL AND activation_attempt_target_state IS NULL)
               AND (
                   (state = 'created' AND pod_ip IS NULL)
                   OR (state = 'running' AND pod_ip = $1::INET)
               )
             RETURNING 1"
    ))
    .bind(pod_ip)
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_uid)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(recorded.is_some())
}

/// Claim the active execution of `sandbox_id` at `generation` for a new
/// pod's materialization: forget its pod UID and IP, and move it to
/// `creating` unless it is `recovering`, which keeps its state. Clearing the
/// UID stamps `pod_materialized_at` first if the row held one, so the record
/// that a pod ran outlives the UID, and `updated_at` advances monotonically.
/// `Some(retain_activation_attempt_id)` requires matching `activation_attempt_id`;
/// `None` clears expired attempts while preserving unexpired ones.
///
/// Runs in the caller's transaction, under the `sandboxes` row lock it took
/// for the lifecycle it expects. It refuses a pool because the write is
/// correct only inside that transaction, and the caller must pass its open
/// transaction. `false` when that generation is no longer the active
/// execution (or not owned by `retain_activation_attempt_id`), and nothing changes.
pub async fn claim_pod_materialization<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
    retain_activation_attempt_id: Option<SandboxActivationAttemptId>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let lq = sql!(
        "SELECT CASE WHEN activation_attempt_expires_at = clock_timestamp() THEN (SELECT 1 FROM pg_sleep(0.000002)) ELSE 1 END FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = $2 AND active FOR UPDATE"
    );
    let (id, g) = (sandbox_id, generation);
    let lk = sqlx::query_scalar::<_, i32>(lq).bind(id).bind(g);
    if lk.fetch_optional((&mut *conn).into_sqlx()).await?.is_none() {
        return Ok(false);
    }
    // Sample `clock_timestamp()` after `FOR UPDATE` so lock wait can't preserve an expired lease.
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET state = CASE WHEN state = 'recovering' THEN state ELSE 'creating' END, pod_uid = NULL, pod_ip = NULL, pod_materialized_at = COALESCE(pod_materialized_at, CASE WHEN NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL THEN clock.sample_now END), activation_attempt_id = CASE WHEN ($3 IS NOT NULL AND activation_attempt_id = $3) OR ($3 IS NULL AND activation_attempt_id IS NOT NULL AND (COALESCE(activation_attempt_expires_at > clock.sample_now, TRUE) OR route_activation_id IS NULL OR activation_attempt_id > route_activation_id)) THEN activation_attempt_id END, activation_attempt_expires_at = CASE WHEN ($3 IS NOT NULL AND activation_attempt_id = $3) OR ($3 IS NULL AND activation_attempt_id IS NOT NULL AND (COALESCE(activation_attempt_expires_at > clock.sample_now, TRUE) OR route_activation_id IS NULL OR activation_attempt_id > route_activation_id)) THEN activation_attempt_expires_at + INTERVAL '1 microsecond' WHEN state IN ('creating', 'created') AND activation_attempt_expires_at IS NOT NULL THEN LEAST(activation_attempt_expires_at, clock.sample_now) END, activation_attempt_target_state = CASE WHEN ($3 IS NOT NULL AND activation_attempt_id = $3) OR ($3 IS NULL AND activation_attempt_id IS NOT NULL AND (COALESCE(activation_attempt_expires_at > clock.sample_now, TRUE) OR route_activation_id IS NULL OR activation_attempt_id > route_activation_id)) THEN activation_attempt_target_state END, updated_at = GREATEST(NOW(), clock.sample_now, updated_at + INTERVAL '1 microsecond') FROM (SELECT clock_timestamp() AS sample_now) AS clock WHERE sandbox_id = $1 AND generation = $2 AND active AND NOT (activation_attempt_id IS NOT NULL AND activation_attempt_expires_at IS NOT NULL AND activation_attempt_target_state IS NULL) AND ($3::UUID IS NULL OR activation_attempt_id = $3) RETURNING 1"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(retain_activation_attempt_id)
    .fetch_optional((&mut *conn).into_sqlx())
    .await?
    .is_some())
}

#[cfg(test)]
mod tests;
