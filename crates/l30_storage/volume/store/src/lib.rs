//! The store for the control plane's `volumes` table: the volumes that the
//! public volumes API creates.
//!
//! Verbs are free functions that run in the executor their caller passes. The
//! caller owns the transaction, so it can record the idempotent reply of a
//! create in the transaction that inserts the volume.

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

/// A volume to insert. The caller mints the id.
///
/// `user_id` is the owner: the effective user of the request, a `users` row
/// that is a member of `org_id`. It says whose the volume is, as
/// `sandboxes.user_id` and `sandboxes.org_id` do for a sandbox
/// (`pplx-space-sandbox-store`). The API never returns it.
///
/// `created_by` is the actor as the caller's identity provider names it, a
/// label that the API returns. It is not a `users` id and no query joins it.
///
/// - Local call: `user_id` is the user the API key acts as (its creator, or
///   the organization's oldest user for a key without one), `org_id` is the
///   key's organization, and `created_by` is `None`.
/// - Federated call: `user_id` is the `users` row that the asserted upstream
///   subject was materialized into, and `org_id` is that subject's
///   materialized organization, not the integration key's. `created_by` is
///   the same subject's upstream id, as text. A sandbox records the same
///   `user_id` and `org_id`; `sandboxes` has no `created_by` column.
///
/// Neither `tenant_id` nor `created_by` grants access.
#[derive(Debug, Clone, Copy)]
pub struct NewVolume<'a> {
    pub id: Uuid,
    pub org_id: OrgId,
    pub user_id: UserId,
    pub tenant_id: Option<Uuid>,
    pub created_by: Option<&'a str>,
    pub limit_mib: i64,
}

/// Insert a volume and return its creation time, by the database clock.
pub async fn insert_volume(
    executor: impl Executor<'_>,
    volume: &NewVolume<'_>,
) -> Result<OffsetDateTime, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "INSERT INTO volumes (id, org_id, user_id, tenant_id, created_by, limit_mib)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING created_at"
    ))
    .bind(volume.id)
    .bind(volume.org_id)
    .bind(volume.user_id)
    .bind(volume.tenant_id)
    .bind(volume.created_by)
    .bind(volume.limit_mib)
    .fetch_one(executor.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
