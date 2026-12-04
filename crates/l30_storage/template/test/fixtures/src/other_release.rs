//! Rows a release other than this build writes, which this build reads: an
//! older release's rows, which an upgrade keeps and a rollback reads again,
//! and the encryption sidecars, whose writer is still to come.
//!
//! Each function names the other release's writer it stands in for. No
//! verb of this build writes these rows: the writer changed, or isn't
//! shipped yet.

use pplx_space_accounts::OrgId;
use pplx_space_sql_locator::sql;
use sqlx::types::Uuid;

use crate::{DbError, Executor, wrote_a_row};

/// Store `template`'s release at `hash` under the hash's bare spelling,
/// without its `sha256:` prefix. Fails with `DbErrorKind::NotFound` when
/// the template has no release at `hash`.
///
/// Stands in for a release an older registration recorded as its request
/// spelled the hash. This build's registration canonicalizes the hash
/// (`validated_release_hash` in internal-api) before
/// `registration::insert_release`, so a new original is stored under the
/// prefixed spelling (a twin takes its original's), while lookups still
/// match either.
///
/// # Panics
///
/// If `hash` has no `sha256:` prefix to drop.
pub async fn release_hash_spelled_bare(
    executor: impl Executor<'_>,
    template: &str,
    hash: &str,
) -> Result<(), DbError> {
    let bare = hash
        .strip_prefix("sha256:")
        .expect("a sha256: hash, which has a bare spelling");
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE template_releases SET hash = $1 WHERE template_name = $3 AND hash = $2"
        ))
        .bind(bare)
        .bind(hash)
        .bind(template)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Record `blob_sha256` as the build blob for `files_hash` of `template`,
/// with no owner.
///
/// Stands in for a mapping recorded before uploads carried an owner. This
/// build's writer (`build_blobs::record`) always records the uploader's
/// organization; it and the blob read (`build_blobs::blob_sha256`) still
/// treat an unowned mapping as anyone's, and the first owned upload claims
/// it.
pub async fn unowned_build_blob(
    executor: impl Executor<'_>,
    template: &str,
    files_hash: &str,
    blob_sha256: &str,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_build_blobs (template_id, files_hash, blob_sha256, org_id)
         VALUES ($1, $2, $3, NULL)"
        ))
        .bind(template)
        .bind(files_hash)
        .bind(blob_sha256)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Encrypt template `template`'s fields, in `org_id`, under master key
/// `master_key_id`, with placeholder ciphertext (`\x00`) for its wrapped
/// data key and network policy.
///
/// Stands in for the `template_encrypted_fields` row written when an owned
/// template is encrypted under its owner's key. No verb reaches it: no
/// writer this build ships writes the sidecar, while its readers ship
/// already: `template_has_owner_encryption`, which the admin visibility
/// route checks before it widens a template, and the organization delete's
/// blocker classification (`OrgDeleteBlocker::Templates` in the admin
/// identity routes) of the master-key restriction it holds. The tests read
/// only that the row exists and restricts its master key, never its
/// ciphertext.
pub async fn template_encrypted_fields(
    executor: impl Executor<'_>,
    template: &str,
    org_id: OrgId,
    master_key_id: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_encrypted_fields (
             template_name, org_id, master_key_id, wrapped_dek, network_policy_json
         ) VALUES ($1, $2, $3, '\\x00', '\\x00')"
        ))
        .bind(template)
        .bind(org_id)
        .bind(master_key_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Encrypt release storage location `storage_location_id`'s connection
/// string, in `org_id`, under master key `master_key_id`, with placeholder
/// ciphertext (`\x00`) for its wrapped data key and connection string.
///
/// Stands in for the `template_release_storage_location_encrypted_fields`
/// row written beside an owned release's location when it is encrypted
/// under its owner's key. No verb reaches it: no writer this build ships writes the
/// sidecar, while its readers ship already: `has_encrypted_storage_locations`,
/// which the runtime upgrade's template driver checks before it moves a
/// release, `template_has_owner_encryption`, and the organization delete's
/// blocker classification. The tests read only that the row exists and
/// restricts its master key, never its ciphertext.
pub async fn storage_location_encrypted_fields(
    executor: impl Executor<'_>,
    storage_location_id: Uuid,
    org_id: OrgId,
    master_key_id: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO template_release_storage_location_encrypted_fields (
             template_release_storage_location_id, org_id, master_key_id, wrapped_dek,
             storage_connection_string
         ) VALUES ($1, $2, $3, '\\x00', '\\x00')"
        ))
        .bind(storage_location_id)
        .bind(org_id)
        .bind(master_key_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}
