//! The execution-row lock the Kubernetes substrate takes on the active
//! execution before it writes the row's pod metadata, or decides whether
//! the sandbox's record of whose activation created its runtime has to
//! change.
//!
//! The caller keeps its transaction, whether it took the `sandboxes` row
//! lock first, any read of the sandbox it runs after this lock, and the
//! decision.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

/// The pod an active execution row tracks, blanks read as `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrackedPodRow {
    pub pod_uid: Option<String>,
    pub pod_ip: Option<String>,
    pub updated_at: time::OffsetDateTime,
}

/// Lock the active execution row of `sandbox_id` at `generation`
/// (`FOR UPDATE`) and read the pod it tracks. The lock lasts until the
/// caller's transaction ends. The caller must pass its open transaction.
/// `None` when no such active row exists, and nothing is locked.
pub async fn lock_tracked_pod<C>(
    conn: &mut C,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<Option<TrackedPodRow>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let row = sqlx::query_as::<_, (Option<String>, Option<String>, time::OffsetDateTime)>(sql!(
        "SELECT NULLIF(BTRIM(pod_uid, E' \\t\\n\\r\\x0b\\x0c\\u0085\\u00a0\\u1680\\u2000\\u2001\\u2002\\u2003\\u2004\\u2005\\u2006\\u2007\\u2008\\u2009\\u200a\\u2028\\u2029\\u202f\\u205f\\u3000'), ''), HOST(pod_ip)::TEXT, updated_at
               FROM sandbox_k8s_executions
              WHERE sandbox_id = $1 AND generation = $2 AND active
              FOR UPDATE"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_optional(conn.into_sqlx())
    .await?;
    Ok(row.map(|(pod_uid, pod_ip, updated_at)| TrackedPodRow {
        pod_uid,
        pod_ip,
        updated_at,
    }))
}

#[cfg(test)]
mod tests;
