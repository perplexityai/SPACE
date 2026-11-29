//! What a sandbox's active execution records about its pod once the pod
//! exists: its UID and IP, and the Kubernetes node it runs on.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

/// Record `pod_uid` and `pod_ip` on `sandbox_id`'s active execution at
/// `generation`, moving it to `running` once it has an IP or to `created`
/// once it has a UID. A `recovering` execution keeps its state and
/// `updated_at`, and a `suspended` one is not written.
///
/// Stamps `pod_materialized_at` when the row records a pod UID, or held one
/// before this write replaces or clears it, and never clears a stamp. An
/// otherwise unchanged row is still written when it carries a UID and no
/// stamp; that write leaves `state` and `updated_at` as they were.
///
/// `false` when nothing was written: no active execution at `generation`, a
/// suspended one, or one already current. The two read alike, so a caller that must tell them
/// apart holds the execution's row lock before this write, in the same
/// transaction.
pub async fn record_pod_metadata(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: Option<&str>,
    pod_ip: Option<&str>,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET pod_uid = $1::TEXT,
                 pod_ip = $2::INET,
                 pod_materialized_at = COALESCE(
                     pod_materialized_at,
                     CASE
                         WHEN NULLIF(BTRIM(pod_uid), '') IS NOT NULL
                           OR NULLIF(BTRIM($1::TEXT), '') IS NOT NULL
                         THEN NOW()
                     END
                 ),
                 state = CASE
                     WHEN state = 'recovering' THEN state
                     WHEN NOT (
                         pod_uid IS DISTINCT FROM $1::TEXT
                         OR pod_ip IS DISTINCT FROM $2::INET
                         OR (
                             state NOT IN ('running', 'recovering')
                             AND (
                                 $2::TEXT IS NOT NULL
                                 OR ($1::TEXT IS NOT NULL AND state <> 'created')
                             )
                         )
                     ) THEN state
                     WHEN $2::TEXT IS NOT NULL THEN 'running'
                     WHEN $1::TEXT IS NOT NULL THEN 'created'
                     ELSE state
                 END,
                 updated_at = CASE
                     WHEN state = 'recovering' THEN updated_at
                     WHEN NOT (
                         pod_uid IS DISTINCT FROM $1::TEXT
                         OR pod_ip IS DISTINCT FROM $2::INET
                         OR (
                             state NOT IN ('running', 'recovering')
                             AND (
                                 $2::TEXT IS NOT NULL
                                 OR ($1::TEXT IS NOT NULL AND state <> 'created')
                             )
                         )
                     ) THEN updated_at
                     ELSE NOW()
                 END
             WHERE sandbox_id = $3 AND generation = $4 AND active
               AND state <> 'suspended'
               AND (
                 pod_uid IS DISTINCT FROM $1::TEXT
                 OR pod_ip IS DISTINCT FROM $2::INET
                 OR (
                     state NOT IN ('running', 'recovering')
                     AND (
                         $2::TEXT IS NOT NULL
                         OR ($1::TEXT IS NOT NULL AND state <> 'created')
                     )
                 )
                 OR (
                     pod_materialized_at IS NULL
                     AND (
                         NULLIF(BTRIM(pod_uid), '') IS NOT NULL
                         OR NULLIF(BTRIM($1::TEXT), '') IS NOT NULL
                     )
                 )
               )"
    ))
    .bind(pod_uid)
    .bind(pod_ip)
    .bind(sandbox_id)
    .bind(generation)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// Conditional variant of [`record_pod_metadata`] that updates only when the
/// row's trimmed `pod_uid` still equals `expected_pod_uid` (`None` matching
/// `NULL` or blank, preserving first adoption from `NULL`), `pod_ip` still
/// equals `expected_pod_ip` (`None` matching `NULL`, preventing a lagging
/// `(uid, None)` observation from touching a row that a concurrent writer
/// already promoted to `(uid, Some(ip))`), and — when `expected_updated_at` is
/// supplied — `updated_at` has not moved (preventing a pre-reset `NULL`
/// observation from adopting a deleted predecessor's UID onto a row whose
/// `pod_uid` was cleared back to `NULL` by a concurrent reset or
/// re-materialization).
#[allow(
    clippy::too_many_arguments,
    reason = "executor, row identity, expected pod UID/IP/timestamp fences, and observed pod metadata are distinct"
)]
pub async fn record_pod_metadata_if_pod_uid(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    expected_pod_uid: Option<&str>,
    expected_pod_ip: Option<&str>,
    expected_updated_at: Option<time::OffsetDateTime>,
    pod_uid: Option<&str>,
    pod_ip: Option<&str>,
) -> Result<bool, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET pod_uid = $1::TEXT,
                 pod_ip = $2::INET,
                 pod_materialized_at = COALESCE(
                     pod_materialized_at,
                     CASE
                         WHEN NULLIF(BTRIM(pod_uid), '') IS NOT NULL
                           OR NULLIF(BTRIM($1::TEXT), '') IS NOT NULL
                         THEN NOW()
                     END
                 ),
                 state = CASE
                     WHEN state = 'recovering' THEN state
                     WHEN NOT (
                         pod_uid IS DISTINCT FROM $1::TEXT
                         OR pod_ip IS DISTINCT FROM $2::INET
                         OR (
                             state NOT IN ('running', 'recovering')
                             AND (
                                 $2::TEXT IS NOT NULL
                                 OR ($1::TEXT IS NOT NULL AND state <> 'created')
                             )
                         )
                     ) THEN state
                     WHEN $2::TEXT IS NOT NULL THEN 'running'
                     WHEN $1::TEXT IS NOT NULL THEN 'created'
                     ELSE state
                 END,
                 updated_at = CASE
                     WHEN state = 'recovering' THEN updated_at
                     WHEN NOT (
                         pod_uid IS DISTINCT FROM $1::TEXT
                         OR pod_ip IS DISTINCT FROM $2::INET
                         OR (
                             state NOT IN ('running', 'recovering')
                             AND (
                                 $2::TEXT IS NOT NULL
                                 OR ($1::TEXT IS NOT NULL AND state <> 'created')
                             )
                         )
                     ) THEN updated_at
                     ELSE NOW()
                 END
             WHERE sandbox_id = $3 AND generation = $4 AND active
               AND state <> 'suspended'
               AND NULLIF(BTRIM(pod_uid), '') IS NOT DISTINCT FROM NULLIF(BTRIM($5::TEXT), '')
               AND pod_ip IS NOT DISTINCT FROM $6::INET
               AND ($7::TIMESTAMPTZ IS NULL OR updated_at = $7)
               AND (
                 pod_uid IS DISTINCT FROM $1::TEXT
                 OR pod_ip IS DISTINCT FROM $2::INET
                 OR (
                     state NOT IN ('running', 'recovering')
                     AND (
                         $2::TEXT IS NOT NULL
                         OR ($1::TEXT IS NOT NULL AND state <> 'created')
                     )
                 )
                 OR (
                     pod_materialized_at IS NULL
                     AND (
                         NULLIF(BTRIM(pod_uid), '') IS NOT NULL
                         OR NULLIF(BTRIM($1::TEXT), '') IS NOT NULL
                     )
                 )
               )"
    ))
    .bind(pod_uid)
    .bind(pod_ip)
    .bind(sandbox_id)
    .bind(generation)
    .bind(expected_pod_uid)
    .bind(expected_pod_ip)
    .bind(expected_updated_at)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}

/// Record `node_name` as the Kubernetes node of `sandbox_id`'s active
/// execution when it records another, touching `updated_at` unless the
/// execution is `recovering`. Returns whether the sandbox had an active
/// execution when the statement started, whether or not this wrote it;
/// `false` means there was none to record the node on.
pub async fn record_node_name(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    node_name: &str,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "WITH updated AS (
                UPDATE sandbox_k8s_executions
                SET k8s_node_name = $1::TEXT,
                    updated_at = CASE WHEN state = 'recovering' THEN updated_at ELSE NOW() END
                WHERE sandbox_id = $2 AND active
                  AND k8s_node_name IS DISTINCT FROM $1::TEXT
                RETURNING 1
             )
             SELECT EXISTS (
                SELECT 1
                FROM sandbox_k8s_executions
                WHERE sandbox_id = $2 AND active
             )"
    ))
    .bind(node_name)
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Conditional variant of [`record_node_name`] that updates only when the
/// active non-`suspended`, non-`recovery_failed` execution at `generation`
/// still tracks `expected_pod_uid` (`None` matching `NULL` or blank).
///
/// Pass an open transaction. Callers that also mutate `sandboxes` in the same
/// transaction must lock the `sandboxes` row (`FOR NO KEY UPDATE`) before
/// calling this verb so multi-table writers preserve the `sandboxes` ->
/// `sandbox_k8s_executions` lock order.
///
/// Locks the active execution row (`FOR UPDATE`) in the caller's open
/// transaction before checking `state` and `pod_uid`. Under `READ COMMITTED`,
/// locking first ensures a concurrent `record_pod_metadata` writer that does
/// not lock `sandboxes` finishes and re-evaluates via `EvalPlanQual` before
/// the caller decides whether to update `sandboxes.node_id`, while avoiding a
/// tuple rewrite when `k8s_node_name` already matches `node_name`.
pub async fn record_node_name_if_generation_pod_uid<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
    expected_pod_uid: Option<&str>,
    node_name: &str,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let expected_pod_uid = expected_pod_uid.map(str::trim).filter(|s| !s.is_empty());
    let Some((state, current_pod_uid, current_node_name)) =
        sqlx::query_as::<_, (String, Option<String>, Option<String>)>(sql!(
            "SELECT state, NULLIF(BTRIM(pod_uid), ''), k8s_node_name
               FROM sandbox_k8s_executions
              WHERE sandbox_id = $1
                AND generation = $2
                AND active
              FOR UPDATE"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .fetch_optional((&mut *conn).into_sqlx())
        .await?
    else {
        return Ok(false);
    };

    if matches!(state.as_str(), "suspended" | "recovery_failed")
        || current_pod_uid.as_deref() != expected_pod_uid
    {
        return Ok(false);
    }
    if current_node_name.as_deref() == Some(node_name) {
        return Ok(true);
    }

    let result = sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET k8s_node_name = $1::TEXT,
                updated_at = CASE WHEN state = 'recovering' THEN updated_at ELSE NOW() END
          WHERE sandbox_id = $2
            AND generation = $3
            AND active
            AND state NOT IN ('suspended', 'recovery_failed')
            AND NULLIF(BTRIM(pod_uid), '') IS NOT DISTINCT FROM NULLIF(BTRIM($4::TEXT), '')"
    ))
    .bind(node_name)
    .bind(sandbox_id)
    .bind(generation)
    .bind(expected_pod_uid)
    .execute((&mut *conn).into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Conditional variant of [`record_node_name_if_generation_pod_uid`] for
/// readiness and join callers that may observe a scheduled pod either before or
/// after `record_pod_metadata` writes its `pod_uid`.
///
/// Pass an open transaction, locking `sandboxes` (`FOR NO KEY UPDATE`) first
/// whenever `sandboxes` is also updated in that transaction (`sandboxes` ->
/// `sandbox_k8s_executions` lock order).
///
/// - When the active row already records a non-blank `pod_uid`, matches only
///   when `expected_pod_uid` equals that `pod_uid`, rejecting both a
///   same-generation replacement pod (`Some(other) != Some(uid)`) and a
///   UID-less observation (`None`).
/// - When the active row's `pod_uid` is unrecorded (`NULL`/blank), matches
///   only when `expected_unrecorded_updated_at` equals the row's current
///   `updated_at`, so a pre-reset observation cannot stamp node placement onto
///   a row whose `pod_uid` was cleared back to `NULL` by a concurrent
///   `reset_to_creating`, `claim_pod_materialization`, or recovery clear.
///
/// Returns the row's current or newly written `updated_at` when matched, or
/// `None` when no compatible active execution matched.
pub async fn record_node_name_if_generation_compatible_pod_uid<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
    expected_pod_uid: Option<&str>,
    expected_unrecorded_updated_at: Option<time::OffsetDateTime>,
    node_name: &str,
) -> Result<Option<time::OffsetDateTime>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let expected_pod_uid = expected_pod_uid.map(str::trim).filter(|s| !s.is_empty());
    let Some((state, current_pod_uid, current_node_name, current_updated_at)) =
        sqlx::query_as::<_, (String, Option<String>, Option<String>, time::OffsetDateTime)>(sql!(
            "SELECT state, NULLIF(BTRIM(pod_uid), ''), k8s_node_name, updated_at
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1
            AND generation = $2
            AND active
          FOR UPDATE"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .fetch_optional((&mut *conn).into_sqlx())
        .await?
    else {
        return Ok(None);
    };

    let pod_uid_compatible = match current_pod_uid.as_deref() {
        Some(current) => expected_pod_uid == Some(current),
        None => expected_unrecorded_updated_at == Some(current_updated_at),
    };
    if matches!(state.as_str(), "suspended" | "recovery_failed") || !pod_uid_compatible {
        return Ok(None);
    }
    if current_node_name.as_deref() == Some(node_name) {
        return Ok(Some(current_updated_at));
    }

    sqlx::query_scalar::<_, time::OffsetDateTime>(sql!(
        "UPDATE sandbox_k8s_executions
            SET k8s_node_name = $1::TEXT,
                updated_at = CASE
                    WHEN state = 'recovering' THEN updated_at
                    ELSE GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond')
                END
          WHERE sandbox_id = $2
            AND generation = $3
            AND active
            AND state NOT IN ('suspended', 'recovery_failed')
            AND (
                ($4::TEXT IS NOT NULL AND NULLIF(BTRIM(pod_uid), '') = $4::TEXT)
                OR (NULLIF(BTRIM(pod_uid), '') IS NULL
                    AND $5::TIMESTAMPTZ IS NOT NULL
                    AND updated_at = $5)
            )
          RETURNING updated_at"
    ))
    .bind(node_name)
    .bind(sandbox_id)
    .bind(generation)
    .bind(expected_pod_uid)
    .bind(expected_unrecorded_updated_at)
    .fetch_optional((&mut *conn).into_sqlx())
    .await
    .map_err(DbError::from)
}

#[cfg(test)]
mod tests;
