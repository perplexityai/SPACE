//! Snapshot reads that also consult the Direct route identity.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;

/// Poll the carrier and attempt in one read. The local commit retires
/// the carrier and pins the capture even if replication is still pending.
/// A false result only asks the caller to revalidate scoped state.
pub async fn suspend_still_pending(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    attempt: SnapshotId,
    generation: Option<i64>,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
            SELECT 1 FROM snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id
             WHERE sn.id = $1 AND s.id = $2
               AND (sn.state = 'creating' OR (sn.state = 'ready' AND s.lifecycle = 'started'))
               AND s.lifecycle IN ('started', 'suspending', 'paused')
               AND NOT EXISTS (
                   SELECT 1 FROM sandbox_k8s_executions e
                    WHERE e.sandbox_id = s.id AND e.active
                      AND ($3::bigint IS NULL OR e.generation > $3)
               )
               AND NOT EXISTS (
                   SELECT 1 FROM sandbox_direct_route_identities r
                    WHERE r.sandbox_id = s.id AND r.execution_generation IS NOT NULL
                      AND ($3::bigint IS NULL OR r.execution_generation > $3)
               )
        )"
    ))
    .bind(attempt)
    .bind(sandbox_id)
    .bind(generation)
    .fetch_one(executor.into_sqlx())
    .await?)
}
