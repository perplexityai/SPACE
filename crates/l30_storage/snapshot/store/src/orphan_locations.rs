//! Orphan storage locations: rows with no owning snapshot, whose bytes the
//! storage sweeper reaps.
//!
//! An orphan has both `orphaned_at` set and `snapshot_id` NULL. Every writer
//! that orphans a location sets both in one statement, so either column alone
//! identifies one today; both verbs check both, so a row that has only one
//! half is never treated as an orphan.

use std::time::Duration;

use pplx_space_postgres_pool::{DbError, Executor};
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

/// Hand off a destination or confirm its existing orphan without resetting its age.
/// Call in the transaction consuming the cleanup intent.
pub async fn adopt<C>(tx: &mut C, id: Uuid, uri: &str, org_id: Uuid) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let inserted = sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations
             (id, storage_connection_string, org_id, orphaned_at)
         VALUES ($1, $2, $3, NOW()) ON CONFLICT (id) DO NOTHING"
    ))
    .bind(id)
    .bind(uri)
    .bind(org_id)
    .execute((&mut *tx).into_sqlx())
    .await?
    .rows_affected();
    if inserted == 1 {
        return Ok(true);
    }
    Ok(sqlx::query_scalar::<_, Uuid>(sql!(
        "SELECT id FROM snapshot_storage_locations
          WHERE id = $1 AND storage_connection_string = $2 AND org_id = $3
            AND snapshot_id IS NULL AND orphaned_at IS NOT NULL
          FOR UPDATE"
    ))
    .bind(id)
    .bind(uri)
    .bind(org_id)
    .fetch_optional(tx.into_sqlx())
    .await?
    .is_some())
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

#[cfg(test)]
mod tests;
