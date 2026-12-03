//! Orphan storage locations: rows with no owning snapshot, whose bytes the
//! storage sweeper reaps.
//!
//! An orphan has both `orphaned_at` set and `snapshot_id` NULL. Every writer
//! that orphans a location sets both in one statement, so either column alone
//! identifies one today; every verb here checks both, so a row that has only
//! one half is never treated as an orphan.

use std::time::Duration;

use pplx_space_accounts::OrgId;
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use uuid::Uuid;

/// One orphan storage location.
#[derive(Clone, Debug, Eq, PartialEq, FromRow)]
pub struct OrphanLocation {
    pub id: Uuid,
    /// The base row's route. Only a non-secret stand-in when
    /// `has_encrypted_fields` is set.
    pub storage_connection_string: String,
    /// Whether a `snapshot_storage_location_encrypted_fields` row exists for
    /// the location.
    pub has_encrypted_fields: bool,
}

/// Up to `limit` orphan locations with ids above `after`, in id order. With
/// `min_age`, only those orphaned longer ago than that by the database clock.
pub async fn page(
    executor: impl Executor<'_>,
    after: Option<Uuid>,
    limit: i64,
    min_age: Option<Duration>,
) -> Result<Vec<OrphanLocation>, DbError> {
    let min_age_secs = min_age.map(|d| d.as_secs().cast_signed());
    Ok(sqlx::query_as(sql!(
        "SELECT
                 ssl.id,
                 ssl.storage_connection_string,
                 EXISTS (
                     SELECT 1
                       FROM snapshot_storage_location_encrypted_fields ef
                      WHERE ef.snapshot_storage_location_id = ssl.id
                 ) AS has_encrypted_fields
             FROM snapshot_storage_locations ssl
             WHERE ssl.orphaned_at IS NOT NULL
               AND ssl.snapshot_id IS NULL
               AND ($1::UUID IS NULL OR ssl.id > $1)
               AND ($3::BIGINT IS NULL
                    OR ssl.orphaned_at < NOW() - make_interval(secs => $3::BIGINT))
             ORDER BY ssl.id ASC
             LIMIT $2"
    ))
    .bind(after)
    .bind(limit)
    .bind(min_age_secs)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// Delete location `id` if it is still an orphan; its encrypted-fields row,
/// if any, cascades. `false` when the row is gone or no longer an orphan.
pub async fn delete_if_orphan(executor: impl Executor<'_>, id: Uuid) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "DELETE FROM snapshot_storage_locations
             WHERE id = $1
               AND orphaned_at IS NOT NULL
               AND snapshot_id IS NULL"
    ))
    .bind(id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Register `storage_uri` as an orphan, for bytes a caller wrote under the
/// prefix of a snapshot it then didn't register: the sweeper deletes them.
/// Returns whether it registered one.
///
/// Registers nothing when a `snapshots` row with `snapshot_id` exists, in the
/// same statement: a concurrent writer that derived the same prefix and won
/// owns those bytes.
pub async fn orphan_unowned_location(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    storage_uri: &ExactStorageUri,
    org_id: OrgId,
) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
             (snapshot_id, storage_connection_string, org_id, orphaned_at)
         SELECT NULL, $2, $3, NOW()
          WHERE NOT EXISTS (SELECT 1 FROM snapshots WHERE id = $1)"
    ))
    .bind(snapshot_id)
    .bind(storage_uri.as_wire())
    .bind(org_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Whether the sweeper still has `storage_uri` to delete: an orphan row
/// names it and the sweeper hasn't removed that row yet.
///
/// A writer that derives a prefix from a stable identity asks this before
/// writing into it again. The sweeper deletes the bytes before the row, so
/// while the row exists it may delete whatever the writer copies there.
pub async fn orphan_pending(
    executor: impl Executor<'_>,
    storage_uri: &ExactStorageUri,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT EXISTS (
             SELECT 1
               FROM snapshot_storage_locations
              WHERE snapshot_id IS NULL
                AND orphaned_at IS NOT NULL
                AND storage_connection_string = $1
         )"
    ))
    .bind(storage_uri.as_wire())
    .fetch_one(executor.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod unowned_tests;
