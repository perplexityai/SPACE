//! Moving a `ready` suspend snapshot to a new storage location.

use std::sync::LazyLock;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_portability::no_newer_full_snapshot;
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

/// Whether `snapshot_id` is a `ready` full suspend snapshot with no newer or
/// equally old full snapshot of its sandbox in any state, that both suspend
/// restore selectors would pick.
pub async fn is_newest_ready_suspend(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let newest = no_newer_full_snapshot("s", "sn");
        sql!(format!(
            "SELECT EXISTS (
                 SELECT 1
                   FROM snapshots sn
                   JOIN sandboxes s ON s.id = sn.sandbox_id
                  WHERE sn.id = $1
                    AND sn.state = 'ready'
                    AND sn.type = 'full'
                    AND sn.artifact_kind = 'full'
                    AND sn.artifact_origin = 'suspend'
                    AND {newest}
                    -- Conservatively inside a later restore retry's source
                    -- window, and not tied with a full sibling.
                    AND (s.placement_changed_at IS NULL OR sn.timestamp >= s.placement_changed_at)
                    AND (s.current_local_artifact_id IS NULL OR sn.local_artifact_id IS NOT NULL)
                    AND NOT EXISTS (
                        SELECT 1 FROM snapshots tie
                         WHERE tie.sandbox_id = s.id AND tie.type = 'full'
                           AND tie.timestamp = sn.timestamp AND tie.id <> sn.id
                    )
             )"
        ))
    });
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(snapshot_id)
        .fetch_one(executor.into_sqlx())
        .await?)
}

/// Orphan live location `old` (id, route) of `snapshot_id` and attach `new`
/// with the snapshot's org; `false`, writing nothing, when `old`
/// is not live. The caller holds the snapshot and location locks.
pub async fn replace_location<C>(
    tx: &mut C,
    snapshot_id: SnapshotId,
    old: (Uuid, &str),
    new: (Uuid, &str),
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // Two statements: `UNIQUE (snapshot_id)` admits the new row only after
    // the old one lets go of the snapshot.
    let orphaned = sqlx::query(sql!(
        "UPDATE snapshot_storage_locations
            SET snapshot_id = NULL,
                orphaned_at = NOW()
          WHERE id = $1
            AND snapshot_id = $2
            AND storage_connection_string = $3
            AND orphaned_at IS NULL"
    ))
    .bind(old.0)
    .bind(snapshot_id)
    .bind(old.1)
    .execute((&mut *tx).into_sqlx())
    .await?
    .rows_affected();
    if orphaned != 1 {
        return Ok(false);
    }
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
             (id, snapshot_id, storage_connection_string, org_id)
         SELECT $1, sn.id, $3, sn.org_id
           FROM snapshots sn
          WHERE sn.id = $2"
    ))
    .bind(new.0)
    .bind(snapshot_id)
    .bind(new.1)
    .execute(tx.into_sqlx())
    .await?;
    Ok(true)
}
