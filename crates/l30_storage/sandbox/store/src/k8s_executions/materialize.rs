//! What a sandbox's active execution records about its pod once the pod
//! exists: its UID and IP, and the Kubernetes node it runs on.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime as Ts;

/// Record `pod_uid` and `pod_ip` on `sandbox_id`'s active execution at
/// `generation`, moving it to `running` once it has an IP or to `created`
/// once it has a UID. Replacing or clearing a non-blank `pod_uid` clears
/// `k8s_node_name` while same-UID updates and initial UID writes keep it. A
/// `recovering` row keeps its state and advances `updated_at` by `1us` without
/// resetting its lease; `suspended` and `recovery_failed` rows are not written.
///
/// Stamps `pod_materialized_at` when the row records a pod UID, or held one
/// before this write replaces or clears it, and never clears a stamp. An
/// otherwise unchanged row is still written when it carries a UID and no
/// stamp; that write leaves `state` and `updated_at` as they were.
///
/// `false` when nothing was written: no active execution at `generation`, a
/// `suspended` or `recovery_failed` one, or one already current. The two read
/// alike, so a caller that must tell them apart holds the execution's row lock
/// before this write, in the same transaction.
pub async fn record_pod_metadata(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    pod_uid: Option<&str>,
    pod_ip: Option<&str>,
) -> Result<bool, DbError> {
    let loc = (pod_uid, pod_ip, None);
    record_meta_in(executor, (sandbox_id, generation, None, loc)).await
}
type OptS<'a> = Option<&'a str>;
type Loc3<'a> = (OptS<'a>, OptS<'a>, OptS<'a>);
type MetaIn<'a> = (SandboxId, i64, Option<(OptS<'a>, Option<Ts>)>, Loc3<'a>);
fn trim(v: Option<&str>) -> Option<&str> {
    v.map(str::trim).filter(|s| !s.is_empty())
}
/// [`record_pod_metadata`] when `pod_node_name` was observed alongside `pod_uid`, fenced on `(expected_pod_uid, expected_updated_at)` (or an idempotent match on `pod_uid`).
#[allow(clippy::too_many_arguments, reason = "distinct fences and metadata")]
pub async fn record_pod_metadata_on_node(
    ex: impl Executor<'_>,
    id: SandboxId,
    g: i64,
    exp_uid: Option<&str>,
    exp_ts: Option<Ts>,
    uid: Option<&str>,
    ip: Option<&str>,
    node: Option<&str>,
) -> Result<bool, DbError> {
    record_meta_in(ex, (id, g, Some((exp_uid, exp_ts)), (uid, ip, node))).await
}
async fn record_meta_in(executor: impl Executor<'_>, a: MetaIn<'_>) -> Result<bool, DbError> {
    let (sandbox_id, generation, expected, (pod_uid, pod_ip, pod_node_name)) = a;
    let (expected_uid, expected_ts) =
        (trim(expected.and_then(|x| x.0)), expected.and_then(|x| x.1));
    let (fenced, pod_uid, pod_node_name) = (expected.is_some(), trim(pod_uid), trim(pod_node_name));
    Ok(sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
             SET pod_uid = $1::TEXT,
                 pod_ip = $2::INET,
                 activation_attempt_expires_at = CASE WHEN activation_attempt_id IS NULL AND NULLIF(BTRIM(pod_uid), '') IS NOT NULL AND NULLIF(BTRIM(pod_uid), '') IS DISTINCT FROM $1::TEXT THEN NULL ELSE activation_attempt_expires_at END,
                 k8s_node_name = CASE WHEN (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL OR ($6::BOOLEAN AND pod_materialized_at IS NOT NULL)) AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS DISTINCT FROM $1::TEXT THEN CASE WHEN $1::TEXT IS NOT NULL THEN $5::TEXT ELSE NULL END ELSE COALESCE($5::TEXT, k8s_node_name) END,
                 pod_materialized_at = COALESCE(
                     pod_materialized_at,
                     CASE
                         WHEN NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL
                           OR $1::TEXT IS NOT NULL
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
                     ) THEN CASE WHEN $5::TEXT IS NOT NULL AND ($1::TEXT IS NOT NULL OR (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL AND pod_materialized_at IS NULL)) AND k8s_node_name IS DISTINCT FROM $5::TEXT AND state <> 'recovering' THEN GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') ELSE updated_at END
                     WHEN state = 'recovering' THEN updated_at + INTERVAL '1 microsecond'
                     ELSE GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond')
                 END
             WHERE sandbox_id = $3 AND generation = $4 AND active
               AND state NOT IN ('suspended', 'recovery_failed')
               AND NOT (activation_attempt_id IS NOT NULL AND activation_attempt_expires_at IS NOT NULL AND activation_attempt_target_state IS NULL)
               AND (NOT $6::BOOLEAN OR CASE WHEN NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL THEN (($8::TIMESTAMPTZ IS NULL AND $1::TEXT IS NOT NULL AND (pod_ip IS NULL OR pod_ip IS NOT DISTINCT FROM $2::INET)) OR updated_at = $8 OR ($1::TEXT IS NOT NULL AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') = $1::TEXT AND pod_ip IS NOT DISTINCT FROM $2::INET)) AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') = COALESCE($7::TEXT, $1::TEXT) ELSE $7::TEXT IS NULL AND $8::TIMESTAMPTZ IS NOT NULL AND updated_at = $8 END)
               AND (state <> 'recovering' OR ((NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL OR $1::TEXT IS NOT NULL) AND (pod_ip IS NULL OR $1::TEXT IS NOT NULL OR $2::INET IS NOT NULL)))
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
                 OR ($5::TEXT IS NOT NULL AND ($1::TEXT IS NOT NULL OR (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL AND pod_materialized_at IS NULL)) AND k8s_node_name IS DISTINCT FROM $5::TEXT)
                 OR (
                     pod_materialized_at IS NULL
                     AND (
                         NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL
                         OR $1::TEXT IS NOT NULL
                     )
                 )
               )"
    ))
    .bind(pod_uid)
    .bind(pod_ip)
    .bind(sandbox_id)
    .bind(generation)
    .bind(pod_node_name)
    .bind(fenced)
    .bind(expected_uid)
    .bind(expected_ts)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected()
        > 0)
}
/// Conditional [`record_pod_metadata`] fenced by `(expected_pod_uid, expected_pod_ip, expected_updated_at)`.
#[allow(clippy::too_many_arguments, reason = "distinct fences and metadata")]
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
    let (expected_pod_uid, pod_uid) = (trim(expected_pod_uid), trim(pod_uid));
    let q = sql!(
        "UPDATE sandbox_k8s_executions SET pod_uid = $1::TEXT, pod_ip = $2::INET, activation_attempt_expires_at = CASE WHEN activation_attempt_id IS NULL AND NULLIF(BTRIM(pod_uid), '') IS NOT NULL AND NULLIF(BTRIM(pod_uid), '') IS DISTINCT FROM $1::TEXT THEN NULL ELSE activation_attempt_expires_at END, k8s_node_name = CASE WHEN (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL OR pod_materialized_at IS NOT NULL) AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS DISTINCT FROM $1::TEXT THEN NULL ELSE k8s_node_name END, pod_materialized_at = COALESCE(pod_materialized_at, CASE WHEN NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL OR $1::TEXT IS NOT NULL THEN NOW() END), state = CASE WHEN state = 'recovering' THEN state WHEN NOT (pod_uid IS DISTINCT FROM $1::TEXT OR pod_ip IS DISTINCT FROM $2::INET OR (state NOT IN ('running', 'recovering') AND ($2::TEXT IS NOT NULL OR ($1::TEXT IS NOT NULL AND state <> 'created')))) THEN state WHEN $2::TEXT IS NOT NULL THEN 'running' WHEN $1::TEXT IS NOT NULL THEN 'created' ELSE state END, updated_at = CASE WHEN NOT (pod_uid IS DISTINCT FROM $1::TEXT OR pod_ip IS DISTINCT FROM $2::INET OR (state NOT IN ('running', 'recovering') AND ($2::TEXT IS NOT NULL OR ($1::TEXT IS NOT NULL AND state <> 'created')))) THEN updated_at WHEN state = 'recovering' THEN updated_at + INTERVAL '1 microsecond' ELSE GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') END WHERE sandbox_id = $3 AND generation = $4 AND active AND state NOT IN ('suspended', 'recovery_failed') AND NOT (activation_attempt_id IS NOT NULL AND activation_attempt_expires_at IS NOT NULL AND activation_attempt_target_state IS NULL) AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT DISTINCT FROM $5::TEXT AND (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL OR $1::TEXT IS NOT NULL) AND (pod_ip IS NULL OR $1::TEXT IS NOT NULL OR $2::INET IS NOT NULL) AND pod_ip IS NOT DISTINCT FROM $6::INET AND ($7::TIMESTAMPTZ IS NOT NULL OR ($5::TEXT IS NOT NULL AND NOT ($1::TEXT IS NOT DISTINCT FROM $5::TEXT AND $6::INET IS NOT NULL AND $2::INET IS NULL))) AND ($7::TIMESTAMPTZ IS NULL OR updated_at = $7) AND (pod_uid IS DISTINCT FROM $1::TEXT OR pod_ip IS DISTINCT FROM $2::INET OR (state NOT IN ('running', 'recovering') AND ($2::TEXT IS NOT NULL OR ($1::TEXT IS NOT NULL AND state <> 'created'))) OR (pod_materialized_at IS NULL AND (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NOT NULL OR $1::TEXT IS NOT NULL)))"
    );
    let q = sqlx::query(q).bind(pod_uid).bind(pod_ip);
    let q = q.bind(sandbox_id).bind(generation).bind(expected_pod_uid);
    let r = q.bind(expected_pod_ip).bind(expected_updated_at);
    Ok(r.execute(executor.into_sqlx()).await?.rows_affected() > 0)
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
                    updated_at = CASE WHEN state = 'recovering' THEN updated_at ELSE GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') END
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

/// Conditional [`record_node_name`] requiring an open transaction and matching `expected_pod_uid` (`FOR UPDATE`).
pub async fn record_node_name_if_generation_pod_uid<C>(
    conn: &mut C,
    id: SandboxId,
    g: i64,
    uid: Option<&str>,
    node: &str,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let f = record_node_name_if_generation_compatible_pod_uid;
    Ok(f(conn, id, g, uid, None, node).await?.is_some())
}
/// [`record_node_name_if_generation_pod_uid`] that also adopts `expected_pod_uid` from `NULL` at `expected_unrecorded_updated_at`.
pub async fn record_node_name_if_generation_compatible_pod_uid<C>(
    conn: &mut C,
    id: SandboxId,
    g: i64,
    expected_pod_uid: Option<&str>,
    expected_unrecorded_updated_at: Option<Ts>,
    node_name: &str,
) -> Result<Option<Ts>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let Some(uid) = trim(expected_pod_uid) else {
        return Ok(None);
    };
    type Locked = (String, Option<String>, bool, Option<String>, Ts);
    let q = sql!(
        "SELECT state, NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), ''), pod_ip IS NOT NULL, k8s_node_name, updated_at FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = $2 AND active FOR UPDATE"
    );
    let f = sqlx::query_as::<_, Locked>(q).bind(id).bind(g);
    let Some((s, cu, ip, cn, ct)) = f.fetch_optional((&mut *conn).into_sqlx()).await? else {
        return Ok(None);
    };
    let ur = !ip && expected_unrecorded_updated_at == Some(ct);
    if matches!(&*s, "suspended" | "recovery_failed") || !cu.as_deref().map_or(ur, |u| u == uid) {
        return Ok(None);
    }
    if cu.is_some() && cn.as_deref() == Some(node_name) {
        return Ok(Some(ct));
    }
    let u = sql!(
        "UPDATE sandbox_k8s_executions SET k8s_node_name = $1::TEXT, pod_uid = COALESCE(NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), ''), $4::TEXT), pod_materialized_at = CASE WHEN NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL THEN COALESCE(pod_materialized_at, NOW()) ELSE pod_materialized_at END, state = CASE WHEN state = 'creating' AND NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL THEN 'created' ELSE state END, updated_at = CASE WHEN state = 'recovering' THEN updated_at ELSE GREATEST(NOW(), clock_timestamp(), updated_at + INTERVAL '1 microsecond') END WHERE sandbox_id = $2 AND generation = $3 AND active AND state NOT IN ('suspended', 'recovery_failed') AND (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') = $4::TEXT OR (NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), '') IS NULL AND pod_ip IS NULL AND $5::TIMESTAMPTZ IS NOT NULL AND updated_at = $5)) RETURNING updated_at"
    );
    let q = sqlx::query_scalar(u).bind(node_name).bind(id).bind(g);
    let q = q.bind(uid).bind(expected_unrecorded_updated_at);
    Ok(q.fetch_optional((&mut *conn).into_sqlx()).await?)
}

#[cfg(test)]
mod tests;
