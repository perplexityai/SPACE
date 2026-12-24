//! The store for the control plane's `volumes` table: the volumes that the
//! public volumes API creates.
//!
//! Verbs are free functions that run in the executor their caller passes. The
//! caller owns the transaction, so it can record the idempotent reply of a
//! create in the transaction that inserts the volume.
//!
//! A volume lives [`VOLUME_LIFETIME`] from its `created_at`, and then it is
//! expired, unless it is in use. A volume is in use while its `bind_state`
//! is not `available`: it is reserved for a sandbox, mounted in one, or left
//! bound by a failed attach. A volume in use does not expire and is not
//! deleted, however old it is. The time in use does not move the expiry
//! time: a volume that is available again is judged by its `created_at`
//! alone, and one that is past its lifetime is expired at once.
//!
//! One SQL predicate in this crate defines the expiry rule, and every verb
//! that asks whether a row is expired ([`volume_by_id`],
//! [`lock_volume_owner`], [`delete_volume`], [`prune_expired_volumes`],
//! [`count_expired_volumes`], [`user_volume_rows`], [`org_volume_rows`]) is
//! built from it.
//!
//! The verbs that put a volume in use, and take it through a mount, are in
//! one module of their own: [`reserve_volume`], [`mark_node_asked`],
//! [`confirm_volume_formatted`], [`confirm_volume_attached`],
//! [`fail_volume_attach`] and [`cancel_volume_attach`]. With them are the
//! verbs that free a volume that stayed bound: [`begin_volume_operation`],
//! [`release_volume`] and [`release_volume_of_removed_sandbox`], and
//! [`end_abandoned_attach`] for a mount whose operation ended without an
//! end of the mount. Each takes the caller's open transaction and locks the
//! row first.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::{OrgId, SandboxOwnerSource, UserId};
use pplx_space_postgres_pool::{DbError, Executor, Tx};
use pplx_space_public_api::limits::MAX_VOLUME_MIB;
use pplx_space_sql_locator::sql;
use sqlx::Row;
use time::OffsetDateTime;
use uuid::Uuid;

mod bind;

pub use bind::{
    AbandonedAttach, AskNode, Begin, BindFailureReason, BindState, BoundMount, BoundMounts,
    BoundState, BoundVolume, FilesystemOwner, MountPath, MountReservation, NodeFacts, NodeFile,
    OperationKind, Refusal, Reserve, Transition, VolumeBinding, VolumeFile, VolumeOperation,
    begin_volume_operation, cancel_volume_attach, confirm_volume_attached,
    confirm_volume_formatted, end_abandoned_attach, fail_volume_attach, mark_node_asked,
    release_volume, release_volume_of_removed_sandbox, reserve_volume, volume_binding,
};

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

/// The two conditions of a volume that is not in use that its own `volumes`
/// row, aliased `v`, answers: its state word is `available`, and it names no
/// sandbox. This is the only place that states them.
macro_rules! unbound_sql {
    () => {
        "v.bind_state = 'available' AND v.bound_sandbox_id IS NULL"
    };
}

/// The third condition, which the mount rows answer: whether a mount row
/// names the volume whose id is the SQL expression `$volume_id`. This is the
/// only place that states it.
macro_rules! mounted_sql {
    ($volume_id:literal) => {
        concat!(
            "EXISTS (SELECT 1 FROM volume_mounts m WHERE m.volume_id = ",
            $volume_id,
            ")"
        )
    };
}

/// The rule that a volume is not in use, as a SQL predicate on a `volumes`
/// row aliased `v`: its state word is `available`, it names no sandbox, and
/// no mount row names it. It is built from the two texts above, and so is
/// the answer of [`lock_volume_owner`]. Each reader reads the three in one
/// statement. A verb that locks the row reads them in a statement after
/// the one that takes the lock: [`judge_locked_volume`].
///
/// The schema keeps the three in step for a row that is written under its
/// constraints, and then the word alone decides. A row that names a sandbox
/// or has a mount row while its word says `available` was written without
/// them; it is taken as in use, so it does not expire and is not deleted.
/// A mount row is looked for in the snapshot of the statement.
const AVAILABLE_SQL: &str = concat!("(", unbound_sql!(), " AND NOT ", mounted_sql!("v.id"), ")");

/// The age of the expiry rule, as a SQL predicate on a `volumes` row aliased
/// `v`: its `created_at` is [`VOLUME_LIFETIME`] or more before the database's
/// `now()`. A row that is exactly that old is old enough. This is the only
/// place that states the age.
///
/// `now()` is the start time of the caller's transaction, so all verbs called
/// in one transaction judge by the same instant.
fn old_enough_sql() -> String {
    let lifetime_secs = VOLUME_LIFETIME.as_secs();
    format!("v.created_at <= now() - INTERVAL '{lifetime_secs} seconds'")
}

/// The rule that a volume is expired, as a SQL predicate on a `volumes` row
/// aliased `v`: it is not in use, and it is old enough ([`old_enough_sql`]).
/// A volume in use is not expired at any age.
///
/// This is the only place that states the rule.
fn expired_sql() -> String {
    let old_enough = old_enough_sql();
    format!("{AVAILABLE_SQL} AND {old_enough}")
}

/// What [`judge_locked_volume`] reads of a `volumes` row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct JudgedVolume {
    /// Whether the volume is not in use.
    pub(crate) free: bool,
    /// Whether the volume is expired.
    pub(crate) expired: bool,
}

/// Judge the `volumes` row `id`, which the caller's transaction has locked:
/// whether the volume is free, and whether it is expired.
///
/// The statement that takes a row lock can wait for another transaction.
/// Under Read Committed it then reads the row as that transaction left it,
/// and the mount rows as they were before it waited. This is a statement of
/// its own, after the lock: it reads the row and the mount rows as they are
/// while the lock is held, and no other transaction changes either before
/// the caller's transaction ends. So every verb that locks a volume judges
/// here whether it is in use and whether it is expired, and not in the
/// statement that takes the lock.
pub(crate) async fn judge_locked_volume(
    tx: &mut Tx<'_>,
    id: Uuid,
) -> Result<JudgedVolume, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = expired_sql();
        sql!(format!(
            "SELECT {AVAILABLE_SQL} AS free, ({expired}) AS expired
               FROM volumes v
              WHERE v.id = $1"
        ))
    });
    let (free, expired) = sqlx::query_as::<_, (bool, bool)>(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(id)
        .fetch_one(tx.into_sqlx())
        .await?;
    Ok(JudgedVolume { free, expired })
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
/// instant it expires, before [`prune_expired_volumes`] deletes it. A volume
/// in use is not expired, so the read returns it at any age.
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

/// What [`lock_volume_owner`] reads from the row it locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockedVolume {
    /// The owner: the `user_id` of the row.
    pub user_id: UserId,
    /// Whether no sandbox has the volume reserved or mounted. `true` only
    /// when all three hold: the `bind_state` of the row is `available`, its
    /// `bound_sandbox_id` is null, and no `volume_mounts` row names the
    /// volume. The constraints of the two tables make the three agree. The
    /// lock reads each of them and does not rest on that. These are the
    /// three conditions under which [`delete_volume`] deletes the row and
    /// the volume can expire, read from the same text.
    pub free: bool,
}

/// Lock the volume `id` of the organization `org_id` and read its owner, the
/// `user_id` of the row, and whether it is free.
///
/// `None` when no row has that id, when the row is of another organization,
/// and when the row is expired. A volume in use is not expired at any age:
/// the lock returns it, as not free.
///
/// A row that has that id in that organization is locked, also when it is
/// expired and the answer is `None`: the expiry is judged after the lock.
/// The row lock (`FOR UPDATE`) lasts until the caller's transaction ends.
/// Until then no other transaction changes or deletes the row, so the owner
/// and the state that this verb returns are those of the row that a
/// [`delete_volume`] in the same transaction deletes. The statement waits
/// for a transaction that holds the row. Under Read Committed, it then reads
/// the row as that transaction left it: the new owner of a row that got one,
/// the new state of a row that was bound or released, and `None` for a row
/// that was deleted or is expired now.
///
/// Whether the volume is free and whether it is expired are read in a
/// second statement, after the row lock is held: [`judge_locked_volume`].
/// One statement would read the mount rows as they were before it waited:
/// it would miss a mount row that the transaction it waited for inserted,
/// and count one that it removed. An insert of a mount row takes a
/// key-share lock on its volume row for the foreign key. So it waits for
/// this lock, and this lock waits for it: the second statement sees every
/// mount row that can be there before the caller's transaction ends.
///
/// It takes the caller's open transaction and nothing else, so the lock has
/// a transaction to last in. A call with a pool, or with a connection that
/// may have no transaction open, does not compile. The example ends with
/// such a call:
///
/// ```compile_fail,E0308
/// use pplx_space_accounts::OrgId;
/// use pplx_space_postgres_pool::{Db, DbError};
/// use pplx_space_volume_store::lock_volume_owner;
/// use sqlx::PgConnection;
/// use uuid::Uuid;
///
/// async fn caller(
///     db: &Db,
///     connection: &mut PgConnection,
///     org_id: OrgId,
///     id: Uuid,
/// ) -> Result<(), DbError> {
///     let mut tx = db.begin().await?;
///     lock_volume_owner(&mut tx, org_id, id).await?;
///     tx.commit().await?;
///     lock_volume_owner(connection, org_id, id).await?;
///     Ok(())
/// }
/// ```
///
/// The same text without that call compiles:
///
/// ```no_run
/// use pplx_space_accounts::OrgId;
/// use pplx_space_postgres_pool::{Db, DbError};
/// use pplx_space_volume_store::lock_volume_owner;
/// use sqlx::PgConnection;
/// use uuid::Uuid;
///
/// async fn caller(
///     db: &Db,
///     _connection: &mut PgConnection,
///     org_id: OrgId,
///     id: Uuid,
/// ) -> Result<(), DbError> {
///     let mut tx = db.begin().await?;
///     lock_volume_owner(&mut tx, org_id, id).await?;
///     tx.commit().await?;
///     Ok(())
/// }
/// ```
pub async fn lock_volume_owner(
    tx: &mut Tx<'_>,
    org_id: OrgId,
    id: Uuid,
) -> Result<Option<LockedVolume>, DbError> {
    let lock = sqlx::query_scalar::<_, UserId>(sql!(
        "SELECT v.user_id
           FROM volumes v
          WHERE v.id = $1
            AND v.org_id = $2
            FOR UPDATE"
    ));
    let owner = lock
        .bind(id)
        .bind(org_id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
    let Some(user_id) = owner else {
        return Ok(None);
    };
    let judged = judge_locked_volume(tx, id).await?;
    if judged.expired {
        return Ok(None);
    }
    Ok(Some(LockedVolume {
        user_id,
        free: judged.free,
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
/// Also `false` when the volume is in use, and the row stays;
/// [`volume_by_id`] reads that volume.
///
/// One statement applies the four conditions to the row it deletes. A volume
/// that is reserved while the statement waits for the row is in use when the
/// statement looks at it again, and stays. The statement reads the mount
/// rows as they were when it began. So a statement that waited can leave a
/// volume that it found in use and that is free now, and answer `false`
/// for it. After [`lock_volume_owner`] in the same transaction the
/// statement does not wait, and reads what the lock read.
///
/// The statement does not test `user_id`: called alone, it does not leave a
/// row because of its owner. A caller that lets only the owner delete, and
/// only a volume that no sandbox has, calls [`lock_volume_owner`] first, in
/// the transaction of this delete, and deletes only when the owner it
/// returns is the one the caller authorized and the volume is free. The row
/// is locked from that read to the end of the transaction, so this delete
/// removes the row that the caller checked. That holds also when another
/// transaction changes the `user_id` or the `bind_state` of the row, or
/// deletes the row and inserts one with the same id, after the caller's
/// first read.
pub async fn delete_volume(
    executor: impl Executor<'_>,
    org_id: OrgId,
    id: Uuid,
) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let old_enough = old_enough_sql();
        sql!(format!(
            "DELETE FROM volumes v
              WHERE v.id = $1
                AND v.org_id = $2
                AND {AVAILABLE_SQL}
                AND NOT ({old_enough})"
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
/// The statement locks each volume as it selects it, and it passes over a
/// volume whose row another transaction holds (`FOR UPDATE SKIP LOCKED`); the
/// next call judges that volume again. So the statement does not wait for
/// the row of one volume while it holds the row of another, which a
/// deadlock with a transaction that locks two volumes needs.
///
/// Under Read Committed the statement judges a row as it is when it locks
/// it, and the `DELETE` applies the expiry rule again to the row it deletes.
/// A volume that was reserved after the statement began is in use, not
/// expired, and stays. The rule is the expiry rule alone: the call takes no
/// retention.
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
                    FOR UPDATE OF v SKIP LOCKED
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
mod bind_state_schema_tests;
#[cfg(test)]
mod in_use_tests;
#[cfg(test)]
mod mount_facts_schema_tests;
#[cfg(test)]
mod owner_schema_tests;
#[cfg(test)]
mod sandbox_key_schema_tests;
#[cfg(test)]
mod tests;
