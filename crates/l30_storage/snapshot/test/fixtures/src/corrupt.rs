//! Values no release writes, kept because a reader has a refusal arm that a
//! test covers.

use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;

use crate::{DbError, Executor};

/// Stamp `snapshot_id`'s storage location orphaned at `NOW()` while leaving
/// it attached, and return how many rows it updated.
///
/// No release writes this: every writer that orphans a location detaches it
/// in the same statement (for example
/// `disk_artifact::orphan_fork_copy_location`, the sandbox delete's detach,
/// the admin prune script). A detached location leaves the snapshot with
/// none at all, which is another branch. It is kept
/// because the artifact-backup readiness reads refuse an attached location
/// that carries `orphaned_at` (their `orphaned_at IS NULL` arm), and only a
/// row like this one shows that they do.
pub async fn orphan_attached_location(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshot_storage_locations SET orphaned_at = NOW() WHERE snapshot_id = $1"
    ))
    .bind(snapshot_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}
