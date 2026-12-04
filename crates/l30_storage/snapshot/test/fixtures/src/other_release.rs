//! Rows a release other than this build writes, which this build reads.

use pplx_space_accounts::OrgId;
use pplx_space_sql_locator::sql;
use sqlx::types::Uuid;

use crate::{DbError, Executor};

/// Insert the base row of an orphaned encrypted storage location in
/// `org_id`: no snapshot, `orphaned_at` at `NOW()`, and an empty
/// connection string standing in for the encrypted one. Returns its id.
/// [`insert_location_encrypted_fields`] writes the encrypted half.
///
/// Stands in for a location the encrypted-storage writer registers, whose
/// connection string lives only in its
/// `snapshot_storage_location_encrypted_fields` row, once a sandbox delete
/// or a detach (`disk_artifact::orphan_fork_copy_location`) has orphaned it.
/// No verb reaches it: no writer this build ships writes the encrypted
/// sidecar, but this build already reads it. The organization delete
/// classifies the sidecar's master-key restriction
/// (`OrgDeleteBlocker::OrphanedSnapshotStorage` in the admin identity
/// routes) and the storage sweepers skip an encrypted orphan.
pub async fn insert_orphaned_encrypted_location(
    executor: impl Executor<'_>,
    org_id: OrgId,
) -> Result<Uuid, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "INSERT INTO snapshot_storage_locations (storage_connection_string, org_id, orphaned_at)
         VALUES ('', $1, NOW())
         RETURNING id"
    ))
    .bind(org_id)
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Encrypt storage location `storage_location_id`'s connection string, in
/// `org_id`, under master key `master_key_id`, with placeholder ciphertext
/// (`\x00`) for its wrapped data key and connection string.
///
/// Stands in for the `snapshot_storage_location_encrypted_fields` row the
/// encrypted-storage writer registers beside a location's base row
/// ([`insert_orphaned_encrypted_location`]). No verb reaches it: no writer
/// this build ships writes the sidecar, while its readers (the organization
/// delete's blocker classification, the storage sweepers' skip) ship
/// already. The tests read only that the row exists and restricts its
/// master key, never its ciphertext.
pub async fn insert_location_encrypted_fields(
    executor: impl Executor<'_>,
    storage_location_id: Uuid,
    org_id: OrgId,
    master_key_id: Uuid,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_location_encrypted_fields (
             snapshot_storage_location_id, org_id, master_key_id, wrapped_dek,
             storage_connection_string
         ) VALUES ($1, $2, $3, '\\x00', '\\x00')"
    ))
    .bind(storage_location_id)
    .bind(org_id)
    .bind(master_key_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}
