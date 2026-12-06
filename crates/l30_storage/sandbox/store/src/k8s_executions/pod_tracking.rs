//! Guarded writes the Kubernetes substrate's pod tracking makes to the
//! active execution row: filling in a pod UID that was never persisted, and
//! clearing the pod a failed recovery no longer has.
//!
//! The `sandboxes` row's own pod-tracking writes are in
//! [`crate::pod_tracking`]. The caller keeps its transaction, the
//! `sandboxes` row lock it takes first when it takes one, and what to do
//! with each outcome.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId, SandboxId};
use pplx_space_sql_locator::sql;

/// Set `pod_uid` on the active execution of `sandbox_id`, and nothing else
/// but the stamps that go with it, only while that row still has no UID and
/// carries exactly the `generation`, `activation_attempt_id` and
/// `route_activation_id` the caller observed (a `NULL` attempt or route
/// matching `None`; every row has a generation, so a `None` generation
/// matches no row). The first UID stamps `pod_materialized_at` if it was
/// unset.
///
/// Runs in the caller's transaction. It refuses a pool because the write is
/// correct only inside that transaction, and the caller must pass its open
/// transaction. `false` when the row has moved on (another UID, attempt,
/// route or generation, or none active), and nothing changes.
pub async fn backfill_missing_pod_uid<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    generation: Option<i64>,
    activation_attempt_id: Option<SandboxActivationAttemptId>,
    pod_uid: &str,
    route_activation_id: Option<SandboxActivationAttemptId>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let f = (
        generation,
        activation_attempt_id,
        pod_uid,
        route_activation_id,
        None,
    );
    backfill_missing_pod_uid_if_updated_at(conn, sandbox_id, f).await
}

type OptAtt = Option<SandboxActivationAttemptId>;
pub type BackfillFence<'a> = (
    Option<i64>,
    OptAtt,
    &'a str,
    OptAtt,
    Option<time::OffsetDateTime>,
);
/// [`backfill_missing_pod_uid`], optionally fencing on `expected_updated_at`.
pub async fn backfill_missing_pod_uid_if_updated_at<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    (generation, activation_attempt_id, pod_uid, route_activation_id, exp_ts): BackfillFence<'_>,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
                SET pod_uid = $4,
                    pod_materialized_at = COALESCE(
                        pod_materialized_at,
                        CASE WHEN NULLIF(BTRIM($4::TEXT, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL THEN NOW() END
                    ),
                    updated_at = GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond')
              WHERE sandbox_id = $1
                AND generation IS NOT DISTINCT FROM $2
                AND active
                AND activation_attempt_id IS NOT DISTINCT FROM $3
                AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL
                AND route_activation_id IS NOT DISTINCT FROM $5
                AND ($6::TIMESTAMPTZ IS NULL OR updated_at = $6)"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .bind(activation_attempt_id)
    .bind(pod_uid)
    .bind(route_activation_id)
    .bind(exp_ts)
    .execute(conn.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// Clear the pod UID, IP and Kubernetes node of the active execution of
/// `sandbox_id` at `generation`, only while it is in `state` and still
/// records exactly the pod the caller found absent (`expected_pod_uid`,
/// `expected_pod_ip`, `expected_k8s_node_name`; `NULL`, or a blank UID,
/// matching `None`). Clearing the UID stamps `pod_materialized_at` first if
/// the row held one, so the record that a pod ran outlives the UID.
///
/// Runs in the caller's transaction, under its `sandboxes` row lock. It
/// refuses a pool because the write is correct only inside that transaction,
/// and the caller must pass its open transaction. Returns the row's new
/// `updated_at` when updated, or `None` when the row no longer matches and
/// nothing changes.
pub async fn clear_absent_recovery_pod<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    generation: ExecutionGeneration,
    state: &str,
    expected_pod_uid: Option<&str>,
    expected_pod_ip: Option<&str>,
    expected_k8s_node_name: Option<&str>,
) -> Result<Option<time::OffsetDateTime>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(sqlx::query_scalar::<_, time::OffsetDateTime>(sql!(
        "UPDATE sandbox_k8s_executions
             SET pod_uid = NULL,
                 pod_ip = NULL,
                 k8s_node_name = NULL,
                 pod_materialized_at = COALESCE(
                     pod_materialized_at,
                     CASE WHEN NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL THEN NOW() END
                 ),
                 updated_at = CASE WHEN NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL OR pod_ip IS NOT NULL OR k8s_node_name IS NOT NULL THEN GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') ELSE updated_at END
             WHERE sandbox_id = $1
               AND generation = $2
               AND active
               AND state = $3
               AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT DISTINCT FROM $4
               AND pod_ip IS NOT DISTINCT FROM $5::INET
               AND k8s_node_name IS NOT DISTINCT FROM $6
             RETURNING updated_at"
    ))
    .bind(sandbox_id)
    .bind(generation.get())
    .bind(state)
    .bind(expected_pod_uid)
    .bind(expected_pod_ip)
    .bind(expected_k8s_node_name)
    .fetch_optional(conn.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
