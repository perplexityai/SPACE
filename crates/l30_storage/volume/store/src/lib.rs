//! The store for the control plane's `volumes` table: the volumes that the
//! public volumes API creates.
//!
//! Verbs are free functions that run in the executor their caller passes. The
//! caller owns the transaction, so it can record the idempotent reply of a
//! create in the transaction that inserts the volume.
//!
//! A volume lives [`VOLUME_LIFETIME`] from its `created_at`, and then it is
//! expired. The table has no state column, so the age of a row, by the
//! database clock, is all that says so. One SQL predicate in this crate
//! defines the rule, and every verb that asks whether a row is expired
//! ([`volume_by_id`], [`delete_volume`], [`prune_expired_volumes`],
//! [`count_expired_volumes`], [`user_volume_rows`], [`org_volume_rows`]) is
//! built from it.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::{OrgId, SandboxOwnerSource, UserId};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_public_api::limits::MAX_VOLUME_MIB;
use pplx_space_sql_locator::sql;
use sqlx::Row;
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

/// Why [`insert_volume`] stored no volume.
#[derive(Debug, thiserror::Error)]
pub enum InsertVolumeError {
    /// The limit is outside `1..=MAX_VOLUME_MIB`. No statement ran.
    #[error("volume limit {limit_mib} MiB is outside 1 to {max} MiB", max = MAX_VOLUME_MIB)]
    LimitOutOfRange { limit_mib: i64 },
    #[error(transparent)]
    Database(#[from] DbError),
}

/// Insert a volume and return its creation time, by the database clock.
///
/// A limit outside `1..=MAX_VOLUME_MIB` is refused here, before any
/// statement runs: the `volumes` table has no CHECK on `limit_mib`, so this
/// verb is what keeps the range.
pub async fn insert_volume(
    executor: impl Executor<'_>,
    volume: &NewVolume<'_>,
) -> Result<OffsetDateTime, InsertVolumeError> {
    let in_range = u64::try_from(volume.limit_mib)
        .is_ok_and(|limit_mib| (1..=MAX_VOLUME_MIB).contains(&limit_mib));
    if !in_range {
        return Err(InsertVolumeError::LimitOutOfRange {
            limit_mib: volume.limit_mib,
        });
    }
    let created_at = sqlx::query_scalar(sql!(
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
    .await
    .map_err(DbError::from)?;
    Ok(created_at)
}

/// How long a volume lives, from its `created_at`: 720 hours. It is a fixed
/// rule of the volume, not a tombstone retention, and no configuration
/// changes it.
pub const VOLUME_LIFETIME: Duration = Duration::from_hours(720);

/// The rule that a volume is expired, as a SQL predicate on a `volumes` row
/// aliased `v`: its `created_at` is [`VOLUME_LIFETIME`] or more before the
/// database's `now()`. A row that is exactly that old is expired.
///
/// This is the only place that states the rule. `now()` is the start time of
/// the caller's transaction, so all verbs called in one transaction judge by
/// the same instant.
fn expired_sql() -> String {
    let lifetime_secs = VOLUME_LIFETIME.as_secs();
    format!("v.created_at <= now() - INTERVAL '{lifetime_secs} seconds'")
}

/// A volume that is not expired, as [`volume_by_id`] reads it: the `volumes`
/// row and the identity of its owner.
///
/// `owner_source`, `upstream_issuer` and `upstream_subject_id` are those of
/// the `users` row of `user_id`, which is a user of `org_id`: the read
/// returns `None` when the row's user is not a user of the row's
/// organization. `upstream_org_id` is that of the `organizations` row of
/// `org_id`. A [`SandboxOwnerSource::Local`] user has no issuer and no
/// subject, also in an organization that has an upstream id. A
/// [`SandboxOwnerSource::FederatedIdentity`] user has both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveVolume {
    pub id: Uuid,
    pub org_id: OrgId,
    pub user_id: UserId,
    pub tenant_id: Option<Uuid>,
    pub created_by: Option<String>,
    pub limit_mib: i64,
    pub created_at: OffsetDateTime,
    pub owner_source: SandboxOwnerSource,
    pub upstream_issuer: Option<String>,
    pub upstream_subject_id: Option<String>,
    pub upstream_org_id: Option<String>,
}

/// Read the volume `id` of the organization `org_id`, with the identity of
/// its owner.
///
/// `None` when no row has that id, when the row is of another organization,
/// when the row's user is not a user of the row's organization, and when the
/// row is expired. An expired volume is absent from this read from the
/// instant it expires, before [`prune_expired_volumes`] deletes it.
///
/// An error of kind `Decode` when the `owner_source` of the row's user is not
/// one that [`SandboxOwnerSource`] has. The schema refuses such a row.
pub async fn volume_by_id(
    executor: impl Executor<'_>,
    org_id: OrgId,
    id: Uuid,
) -> Result<Option<LiveVolume>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = expired_sql();
        sql!(format!(
            "SELECT v.id, v.org_id, v.user_id, v.tenant_id, v.created_by, v.limit_mib,
                    v.created_at, u.owner_source, u.upstream_issuer,
                    u.upstream_subject_id, o.upstream_org_id
               FROM volumes v
               JOIN users u ON u.id = v.user_id AND u.org_id = v.org_id
               JOIN organizations o ON o.id = v.org_id
              WHERE v.id = $1
                AND v.org_id = $2
                AND NOT ({expired})"
        ))
    });
    let row = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(id)
        .bind(org_id)
        .fetch_optional(executor.into_sqlx())
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(LiveVolume {
        id: row.try_get("id")?,
        org_id: row.try_get("org_id")?,
        user_id: row.try_get("user_id")?,
        tenant_id: row.try_get("tenant_id")?,
        created_by: row.try_get("created_by")?,
        limit_mib: row.try_get("limit_mib")?,
        created_at: row.try_get("created_at")?,
        owner_source: row.try_get("owner_source")?,
        upstream_issuer: row.try_get("upstream_issuer")?,
        upstream_subject_id: row.try_get("upstream_subject_id")?,
        upstream_org_id: row.try_get("upstream_org_id")?,
    }))
}

/// Delete the volume `id` of the organization `org_id`, and return whether
/// it deleted a row.
///
/// `false` when no row has that id, when the row is of another organization,
/// and when the row is expired. [`volume_by_id`] reads `None` in each of
/// these cases. An expired row stays until [`prune_expired_volumes`]
/// deletes it.
///
/// One statement applies the three conditions to the row it deletes. It
/// takes no row lock first and reads no other table.
///
/// The statement does not look at `user_id`. A caller that lets only the
/// owner delete reads the row with [`volume_by_id`] first and checks the
/// owner there. That check still holds at the delete because of two facts.
///
/// The first: no statement changes the `user_id` or the `org_id` of a row
/// after its insert. This crate, which owns the table, has no `UPDATE` of
/// it. A verb that changes either must lock the row first, and this delete
/// must then check the owner under that lock.
///
/// The second: an id is not used a second time, so a row that this delete
/// finds is the row that the caller read. The primary key of the table is
/// `id`, and [`insert_volume`] takes the id from its caller. The one
/// production caller, the control plane's route that creates a volume,
/// makes a new id for each row, a version 7 UUID. The table does not keep
/// the id of a deleted row, so nothing in the database stops a second use.
/// With an id that is used again after a delete, this delete could remove a
/// row of another owner in the same organization. This fact ends when a
/// caller of [`insert_volume`] takes the id from outside the service, as
/// from a request. A caller of this delete must then not rely on its
/// earlier read, and this delete must check the owner in its own statement.
pub async fn delete_volume(
    executor: impl Executor<'_>,
    org_id: OrgId,
    id: Uuid,
) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = expired_sql();
        sql!(format!(
            "DELETE FROM volumes v
              WHERE v.id = $1
                AND v.org_id = $2
                AND NOT ({expired})"
        ))
    });
    let result = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(id)
        .bind(org_id)
        .execute(executor.into_sqlx())
        .await?;
    Ok(result.rows_affected() > 0)
}

/// Delete up to `max_records` expired volumes, oldest first by `created_at`
/// and then by `id`, and return how many it deleted: 0 when none is expired.
///
/// The `DELETE` applies the expiry rule again to the row it deletes, not only
/// to the rows it selected. A row that is no longer expired when the
/// statement gets its lock stays. The statement takes no row lock first.
/// The rule is [`VOLUME_LIFETIME`] alone: the call takes no retention.
pub async fn prune_expired_volumes(
    executor: impl Executor<'_>,
    max_records: i64,
) -> Result<u64, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = expired_sql();
        sql!(format!(
            "WITH candidates AS (
                 SELECT v.id
                   FROM volumes v
                  WHERE {expired}
                  ORDER BY v.created_at ASC, v.id ASC
                  LIMIT $1
             )
             DELETE FROM volumes v
              USING candidates c
              WHERE v.id = c.id
                AND {expired}"
        ))
    });
    let result = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(max_records)
        .execute(executor.into_sqlx())
        .await?;
    Ok(result.rows_affected())
}

/// The number of expired volume rows that [`prune_expired_volumes`] has not
/// deleted yet.
pub async fn count_expired_volumes(executor: impl Executor<'_>) -> Result<i64, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = expired_sql();
        sql!(format!(
            "SELECT COUNT(*)
               FROM volumes v
              WHERE {expired}"
        ))
    });
    let count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(QUERY.as_str()))
        .fetch_one(executor.into_sqlx())
        .await?;
    Ok(count)
}

/// What the `volumes` rows that reference one user, or one organization, are,
/// as far as deleting that owner goes. Every such row holds the owner's
/// foreign key, expired or not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumeRows {
    /// No row references the owner.
    None,
    /// At least one of the rows is not expired.
    Live,
    /// Every one of the rows is expired; [`prune_expired_volumes`] deletes
    /// them.
    ExpiredOnly,
}

impl VolumeRows {
    /// `live` is `bool_or` of "not expired" over the owner's rows: NULL when
    /// there is no row.
    const fn from_any_live(live: Option<bool>) -> Self {
        match live {
            Some(true) => Self::Live,
            Some(false) => Self::ExpiredOnly,
            None => Self::None,
        }
    }
}

/// Classify the volume rows whose `user_id` is `user_id`; see
/// [`VolumeRows`]. One statement, so the answer is of one snapshot.
pub async fn user_volume_rows(
    executor: impl Executor<'_>,
    user_id: UserId,
) -> Result<VolumeRows, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = expired_sql();
        sql!(format!(
            "SELECT bool_or(NOT ({expired}))
               FROM volumes v
              WHERE v.user_id = $1"
        ))
    });
    let live = sqlx::query_scalar::<_, Option<bool>>(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(user_id)
        .fetch_one(executor.into_sqlx())
        .await?;
    Ok(VolumeRows::from_any_live(live))
}

/// Classify the volume rows whose `org_id` is `org_id`, whichever users own
/// them; see [`VolumeRows`]. One statement, so the answer is of one snapshot.
pub async fn org_volume_rows(
    executor: impl Executor<'_>,
    org_id: OrgId,
) -> Result<VolumeRows, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = expired_sql();
        sql!(format!(
            "SELECT bool_or(NOT ({expired}))
               FROM volumes v
              WHERE v.org_id = $1"
        ))
    });
    let live = sqlx::query_scalar::<_, Option<bool>>(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(org_id)
        .fetch_one(executor.into_sqlx())
        .await?;
    Ok(VolumeRows::from_any_live(live))
}

#[cfg(test)]
mod tests;
