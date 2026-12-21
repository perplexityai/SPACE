//! The locking read that picks the sandbox a ready suspend backup
//! (`FinalizeArtifactBackup`) projects to `suspended`. The projection itself
//! is [`crate::ingest::finalize_suspended_with_captures`], run by the caller
//! in the same transaction under this lock.

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};

use std::sync::LazyLock;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_portability::{
    capture_registered_at, newest_suspend_capture_agreed, started_suspend_finalize_eligibility,
    suspend_snapshot_is_current_capture, suspended_projection_lifecycle_eligible,
};
use pplx_space_sql_locator::sql;

/// The sandbox a ready suspend snapshot may project, from
/// [`lock_candidates`].
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ReadySuspendProjectionCandidate {
    #[sqlx(rename = "id")]
    pub sandbox_id: SandboxId,
    /// Whether the projection clears the current local artifact marker.
    pub clear_marker: bool,
    /// The snapshot's source node, which the sandbox is still active on.
    pub source_node_id: NodeId,
    /// The row's stored lifecycle, the one the projection would leave.
    pub lifecycle: String,
    /// The snapshot's artifact when it's this suspend's capture: nothing is
    /// newer ([`suspend_snapshot_is_current_capture`]), so the projection
    /// pins the row to it and the restore loads exactly it.
    pub captured_artifact: Option<LocalArtifactId>,
}

/// Lock the sandbox that the ready full suspend snapshot `snapshot_id`
/// may project to `suspended`, and return it: the snapshot has a storage
/// location, its sandbox is still active on its source node, the sandbox's
/// lifecycle admits the projection ([`suspended_projection_lifecycle_eligible`],
/// with the row's suspend-origin marker on this snapshot's artifact as
/// committed evidence), and [`started_suspend_finalize_eligibility`] holds:
/// finalizing records the node's suspend and chooses no restore source.
/// The snapshot's capture must also have first registered at or after the
/// row's last lifecycle change ([`capture_registered_at`]): a later backup of
/// an earlier capture (a re-upload of an earlier cycle's capture, or of a
/// restore's source) isn't evidence that the row suspended since. Empty when
/// nothing qualifies.
///
/// `FOR UPDATE OF s`: the sandbox row lock lasts until the caller's
/// transaction ends, so the caller's projection in the same transaction
/// writes the row this read decided on. The caller must pass its open
/// transaction.
pub async fn lock_candidates<C>(
    tx: &mut C,
    snapshot_id: SnapshotId,
) -> Result<Vec<ReadySuspendProjectionCandidate>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    /// Built once: every input is a literal or a bind placeholder.
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let eligibility = started_suspend_finalize_eligibility("s");
        let k8s_current = newest_suspend_capture_agreed("s", true);
        let current_capture = suspend_snapshot_is_current_capture("s", "sn");
        let captured = capture_registered_at("sn");
        let lifecycle_eligible = suspended_projection_lifecycle_eligible(
            "s",
            "s.current_local_artifact_id = sn.local_artifact_id
             AND s.current_local_artifact_kind = sn.artifact_kind
             AND s.current_local_artifact_origin = 'suspend'",
        );
        sql!(format!(
            "SELECT s.id,
                    {clear_marker} AS clear_marker,
                    sn.source_node_id,
                    s.lifecycle,
                    CASE WHEN cap_pin.pins THEN sn.local_artifact_id END
                        AS captured_artifact
               FROM snapshots sn
               JOIN sandboxes s ON s.id = sn.sandbox_id
               CROSS JOIN LATERAL (SELECT ({current_capture}) AS pins) cap_pin
              WHERE sn.id = $1
                AND sn.state = 'ready'
                AND sn.type = 'full'
                AND (sn.artifact_origin IS NULL OR sn.artifact_origin = 'suspend')
                AND sn.source_node_id IS NOT NULL
                AND s.active_node_id = sn.source_node_id
                AND (s.lifecycle_changed_at IS NULL OR {captured} >= s.lifecycle_changed_at)
                AND {lifecycle_eligible}
                AND EXISTS (
                    SELECT 1
                      FROM snapshot_storage_locations ssl
                     WHERE ssl.snapshot_id = sn.id
                )
                AND {eligible}
                AND (
                    SELECT 1
                      FROM sandbox_runtime_upgrade_dispatches d
                     WHERE d.sandbox_id = s.id
                       AND d.settled_at IS NULL
                ) IS NULL
                AND NOT EXISTS (
                    SELECT 1
                      FROM sandbox_migration_claims mc
                     WHERE mc.active_sandbox_id = s.id
                       AND mc.status = 'suspending'
                )
                AND (cap_pin.pins OR NOT ({clear_marker} OR s.current_local_artifact_id IS NULL) OR {k8s_current})
              FOR UPDATE OF s",
            clear_marker = eligibility.clear_marker,
            eligible = eligibility.eligible,
        ))
    });
    let lock_query = sql!(
        "SELECT s.id
           FROM snapshots sn
           JOIN sandboxes s ON s.id = sn.sandbox_id
          WHERE sn.id = $1
            AND sn.state = 'ready'
            AND sn.type = 'full'
            AND (sn.artifact_origin IS NULL OR sn.artifact_origin = 'suspend')
            AND sn.source_node_id IS NOT NULL
          FOR UPDATE OF s"
    );
    // Acquire `FOR UPDATE OF s` in a separate statement before evaluating
    // capture eligibility so READ COMMITTED takes a fresh snapshot that
    // observes any newer capture whose `KEY SHARE` registration committed
    // while lock acquisition waited.
    let locked: Option<(SandboxId,)> = sqlx::query_as(lock_query)
        .bind(snapshot_id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
    if locked.is_none() {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(snapshot_id)
        .fetch_all(tx.into_sqlx())
        .await?)
}
