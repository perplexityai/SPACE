//! Snapshot uploads still in flight, and their guarded transitions.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId, SnapshotState};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;

/// Identity for a scheduling hint, never authority to restore an execution.
#[derive(Clone, Copy, Debug, FromRow)]
pub struct SuspendUpload {
    pub id: SnapshotId,
    pub local_artifact_id: Option<LocalArtifactId>,
    pub source_node_id: Option<NodeId>,
}

/// All identifiable full suspend uploads blocking user deletion.
pub async fn pending_suspends(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Vec<SuspendUpload>, DbError> {
    Ok(sqlx::query_as(sql!(
        "SELECT id, local_artifact_id, source_node_id FROM snapshots
         WHERE sandbox_id = $1 AND state = 'creating' AND type = 'full'
           AND artifact_origin = 'suspend'
           AND local_artifact_id IS NOT NULL AND source_node_id IS NOT NULL"
    ))
    .bind(sandbox_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Order by first registration, not the timestamp of a later re-upload.
/// A suspending row can still pin the previous cycle's artifact. Once
/// suspended, only hint for the committed pin, never wait for its backup.
pub async fn reconnect_upload(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: Option<i64>,
) -> Result<Option<SuspendUpload>, DbError> {
    static QUERY: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        let captured = pplx_space_sandbox_portability::capture_registered_at("sn");
        sql!(format!(
            "SELECT sn.id, sn.local_artifact_id, sn.source_node_id
               FROM snapshots sn JOIN sandboxes s ON s.id = sn.sandbox_id
              WHERE sn.sandbox_id = $1 AND sn.type = 'full'
                AND (sn.state = 'creating' OR (sn.state = 'ready' AND s.lifecycle = 'started'
                     AND NOT EXISTS (SELECT 1 FROM sandbox_k8s_executions carrier
                                  WHERE carrier.sandbox_id = s.id AND carrier.active
                                    AND carrier.state IN ('recovering', 'recovery_failed'))))
                AND (sn.artifact_origin = 'suspend' OR sn.artifact_origin IS NULL)
                AND CASE WHEN s.lifecycle IN ('suspended', 'restoring') THEN
                    s.current_local_artifact_id = sn.local_artifact_id
                ELSE
                    s.lifecycle IN ('started', 'suspending', 'paused')
                    AND ($2::bigint IS NULL OR sn.generation IS NULL OR sn.generation = $2)
                    AND (sn.generation IS NOT NULL OR s.lifecycle <> 'started' OR NOT EXISTS (
                        SELECT 1 FROM sandbox_k8s_executions e
                         WHERE e.sandbox_id = s.id AND e.active AND e.created_at > {captured}
                    ))
                    AND (s.active_node_id IS NULL OR sn.source_node_id IS NULL
                         OR sn.source_node_id = s.active_node_id)
                    AND {captured} >= s.lifecycle_changed_at
                END
              ORDER BY {captured} DESC, sn.timestamp DESC, sn.id DESC LIMIT 1"
        ))
    });
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(sandbox_id)
        .bind(generation)
        .fetch_optional(executor.into_sqlx())
        .await?)
}

/// A suspend can roll back to a live paused VM before registering its pin.
/// Check the selected backup and the absence of a competing upload together.
/// This is not a recovery claim: only the worker can resume that resident VM.
pub async fn ready_backup_with_unregistered_pin(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    selected: SnapshotId,
    generation: i64,
    pin: LocalArtifactId,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
            SELECT 1 FROM snapshots sn
             WHERE sn.id = $1 AND sn.sandbox_id = $2 AND sn.generation = $3
               AND sn.state = 'ready' AND sn.type = 'full' AND sn.artifact_origin = 'suspend'
               AND NOT EXISTS (
                   SELECT 1 FROM snapshots other
                    WHERE other.sandbox_id = $2
                      AND (other.local_artifact_id = $4 OR
                           (other.state = 'creating' AND other.type = 'full'
                            AND (other.artifact_origin = 'suspend' OR other.artifact_origin IS NULL)
                            AND (other.generation IS NULL OR other.generation = $3)))
               )
        )"
    ))
    .bind(selected)
    .bind(sandbox_id)
    .bind(generation)
    .bind(pin.as_uuid())
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// How long the stalest `creating` snapshot of `sandbox_id` has gone without
/// upload activity, by the database clock, or `None` when none is in flight.
/// Fork snapshots don't count; suspend, stop, and named-snapshot backups all
/// do.
///
/// Activity is `COALESCE(last_attempt_at, "timestamp")`, the anchor the
/// stuck-snapshot reaper ages on. The upload worker reuses one row across
/// its retries and heartbeats `last_attempt_at` at the start of each attempt,
/// so a slow but live upload reads as recent. Nothing refreshes it during an
/// attempt, so one long attempt reads as idle for as long as it runs.
///
/// A plain read: a snapshot inserted after it isn't counted. To make it a
/// race-safe delete gate, take `FOR UPDATE` on the sandbox row first, in the
/// same transaction. That conflicts with the `FOR KEY SHARE` lock a snapshot
/// insert's foreign-key check takes on the row, so no snapshot can be
/// registered between the read and the delete.
pub async fn in_flight_idle_for(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<Duration>, DbError> {
    let idle_secs: Option<f64> = sqlx::query_scalar(sql!(
        "SELECT EXTRACT(EPOCH FROM NOW() - MIN(COALESCE(last_attempt_at, \"timestamp\")))
                    ::DOUBLE PRECISION
         FROM snapshots
         WHERE sandbox_id = $1
           AND state = 'creating'
           AND artifact_origin IS DISTINCT FROM 'fork'"
    ))
    .bind(sandbox_id)
    .fetch_one(executor.into_sqlx())
    .await?;
    Ok(idle_secs.map(|secs| Duration::from_secs_f64(secs.max(0.0))))
}

/// The identity of an upload [`finalize_attempt`] just closed, as its
/// `RETURNING` produces it. `artifact_kind` is unparsed, so the caller decides
/// how an unknown value fails.
#[derive(Clone, Debug, Eq, PartialEq, FromRow)]
pub struct FinalizedAttempt {
    pub sandbox_id: SandboxId,
    pub source_node_id: Option<NodeId>,
    pub local_artifact_id: Option<LocalArtifactId>,
    pub artifact_kind: Option<String>,
}

/// Close upload attempt `snapshot_id` in `target_state`, from `creating` or
/// from `target_state` itself, so re-finalizing into the same state succeeds
/// again. `size_bytes` replaces the stored size when set. The failure reason
/// becomes `failure_reason`, or keeps its stored value when that is `None`, in
/// `failed`, and is cleared in any other state. Leaves `timestamp` alone.
///
/// `None` when no row matches: there's no such snapshot, or it's in another
/// state.
pub async fn finalize_attempt(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    target_state: SnapshotState,
    size_bytes: Option<i64>,
    failure_reason: Option<&str>,
) -> Result<Option<FinalizedAttempt>, DbError> {
    Ok(sqlx::query_as(sql!(
        "UPDATE snapshots
                SET state = $2,
                    size_bytes = COALESCE($3, size_bytes),
                    failure_reason = CASE
                        WHEN $2 = 'failed' THEN COALESCE($4, failure_reason)
                        ELSE NULL
                    END
              WHERE id = $1
                AND state IN ('creating', $2)
            RETURNING sandbox_id, source_node_id, local_artifact_id, artifact_kind"
    ))
    .bind(snapshot_id)
    .bind(target_state.as_str())
    .bind(size_bytes)
    .bind(failure_reason)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Stamp upload attempt `snapshot_id`'s `last_attempt_at` with the database
/// clock, while it is still `creating`. `false` when there's no such row or
/// it is no longer `creating`.
pub async fn touch_attempt(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
) -> Result<bool, DbError> {
    let updated = sqlx::query(sql!(
        "UPDATE snapshots
                SET last_attempt_at = NOW()
              WHERE id = $1
                AND state = 'creating'"
    ))
    .bind(snapshot_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(updated == 1)
}

/// A full upload [`fail_stuck_full_uploads`] gave up on.
#[derive(Clone, Debug, Eq, PartialEq, FromRow)]
pub struct StuckFullUpload {
    #[sqlx(rename = "id")]
    pub snapshot_id: SnapshotId,
    pub sandbox_id: SandboxId,
    pub source_node_id: Option<NodeId>,
}

/// Fail every `creating` full upload with no activity for longer than
/// `min_age` by the database clock, and return them. Activity is
/// `COALESCE(last_attempt_at, timestamp)`, as for [`in_flight_idle_for`]. The
/// failure reason becomes `failure_reason` only where none is stored yet.
///
/// A `min_age` past `i64::MAX` seconds is bound as `i64::MAX`. A row that left
/// `creating` before the statement ran is not matched.
pub async fn fail_stuck_full_uploads(
    executor: impl Executor<'_>,
    min_age: Duration,
    failure_reason: &str,
) -> Result<Vec<StuckFullUpload>, DbError> {
    let min_age_secs = i64::try_from(min_age.as_secs()).unwrap_or(i64::MAX);
    Ok(sqlx::query_as(sql!(
        "UPDATE snapshots
                SET state = 'failed',
                    failure_reason = COALESCE(failure_reason, $2)
              WHERE state = 'creating'
                AND type = 'full'
                AND COALESCE(last_attempt_at, timestamp) < NOW() - make_interval(secs => $1::BIGINT)
              RETURNING id, sandbox_id, source_node_id"
    ))
    .bind(min_age_secs)
    .bind(failure_reason)
    .fetch_all(executor.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
