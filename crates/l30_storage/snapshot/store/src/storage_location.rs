//! Reads of attached snapshot storage locations.

use std::sync::LazyLock;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

/// SQL predicate for another attached location sharing the given S3 path or
/// nested under it. Compare bucket and key conservatively, regardless of the
/// query string: alternate S3 client settings can address the same objects.
pub(crate) fn attached_prefix_conflict(id: &str, uri: &str) -> String {
    let path = format!("rtrim(split_part({uri}, '?', 1), '/')");
    format!(
        "EXISTS (
             SELECT 1 FROM snapshot_storage_locations other
              WHERE other.id <> {id}
                AND other.snapshot_id IS NOT NULL AND other.orphaned_at IS NULL
                AND (rtrim(split_part(other.storage_connection_string, '?', 1), '/') = {path}
                     OR starts_with(split_part(other.storage_connection_string, '?', 1), {path} || '/'))
         )"
    )
}

/// Whether deleting the location's S3 prefix could remove another attached
/// location. This reads current references; it does not fence new attachments.
pub async fn has_attached_prefix_conflict(
    executor: impl Executor<'_>,
    location_id: Uuid,
    uri: &str,
) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> =
        LazyLock::new(|| sql!(format!("SELECT {}", attached_prefix_conflict("$1", "$2"))));
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(location_id)
        .bind(uri)
        .fetch_one(executor.into_sqlx())
        .await?)
}

/// The storage connection string of location `storage_location_id`, when it
/// still belongs to `snapshot_id` and is not orphaned.
pub async fn live_connection_string(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    storage_location_id: Uuid,
) -> Result<Option<String>, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT storage_connection_string
             FROM snapshot_storage_locations
             WHERE id = $1 AND snapshot_id = $2 AND orphaned_at IS NULL"
    ))
    .bind(storage_location_id)
    .bind(snapshot_id)
    .fetch_optional(executor.into_sqlx())
    .await?)
}
