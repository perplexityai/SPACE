//! The store for the control plane's `volumes` table: the volumes that the
//! public volumes API creates.
//!
//! Verbs are free functions that run in the executor their caller passes. The
//! caller owns the transaction, so it can record the idempotent reply of a
//! create in the transaction that inserts the volume.
//!
//! A volume lives [`VOLUME_LIFETIME`] from its `created_at`, and then it is
//! expired, unless it is in use or tied to a sandbox. The reads
//! ([`volume_by_id`], [`lock_volume_owner`], [`user_volume_rows`] and
//! [`org_volume_rows`]) judge that by the attachment and mount tables:
//!
//! - In use: an attachment of it is not detached, or a mount of it is not
//!   unmounted.
//! - Tied: one of its mounts succeeded (`mounted_at` is set) in a sandbox
//!   that still has its row. The tie stays after that mount ends. A mount
//!   that never succeeded ties nothing.
//!
//! The time in use or tied does not move the expiry time: a volume that is
//! neither is judged by its `created_at` alone, and one that is past its
//! lifetime is expired at once. A volume with `delete_requested_at` or
//! `deleted_at` set is absent from [`volume_by_id`] and
//! [`lock_volume_owner`].
//!
//! [`delete_volume`], [`prune_expired_volumes`], [`count_expired_volumes`]
//! and the verbs that write `bind_state` still judge by the `bind_state`
//! columns and the `volume_mounts` table, and also leave a volume that is in
//! use by the attachment and mount tables. The reads ignore those columns.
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
//!
//! [`contract`] holds the attach, mount and save steps of the next volume
//! tables, [`layer`] the layer rows, and `memory` (tests and the `test-support`
//! feature) an in-memory stand-in for
//! the steps. On Postgres the layer steps are built; each other step answers
//! that it is not built.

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
pub mod contract;
pub mod layer;
#[cfg(any(test, feature = "test-support"))]
pub mod memory;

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

/// Whether the volume of the row `v` is in use by the attachment and mount
/// tables.
macro_rules! in_use_sql {
    () => {
        "(EXISTS (SELECT 1 FROM volume_attachments a
                  WHERE a.volume_id = v.id AND a.detached_at IS NULL)
      OR EXISTS (SELECT 1 FROM sandbox_mounts m
                  WHERE m.volume_id = v.id AND m.unmounted_at IS NULL))"
    };
}

/// [`in_use_sql`], for the reservation to ask on its own.
const IN_USE_SQL: &str = in_use_sql!();

/// The rule that a volume is not in use, as [`delete_volume`], the expiry
/// pass and the verbs that write `bind_state` judge it, on a `volumes` row
/// aliased `v`: its state word is `available`, it names no sandbox, and no
/// mount row names it, and [`in_use_sql`] does not hold either.
///
/// The schema keeps the three in step for a row that is written under its
/// constraints, and then the word alone decides. A row that names a sandbox
/// or has a mount row while its word says `available` was written without
/// them; it is taken as in use, so it does not expire and is not deleted.
/// A mount row is looked for in the snapshot of the statement.
const AVAILABLE_SQL: &str = concat!(
    "(",
    unbound_sql!(),
    " AND NOT ",
    mounted_sql!("v.id"),
    " AND NOT ",
    in_use_sql!(),
    ")"
);

/// The rule that a volume is expired, as a SQL predicate on a `volumes` row
/// aliased `v`: it is not in use, and its `created_at` is [`VOLUME_LIFETIME`]
/// or more before the database's `now()`. A row that is exactly that old is
/// expired. A volume in use is not expired at any age.
///
/// `now()` is the start time of the caller's transaction, so all verbs called
/// in one transaction judge by the same instant.
fn expired_sql() -> String {
    format!("{AVAILABLE_SQL} AND {}", old_sql())
}

/// The age half of expiry, on a `volumes` row aliased `v`: its `created_at`
/// is [`VOLUME_LIFETIME`] or more before the database's `now()`.
fn old_sql() -> String {
    let lifetime_secs = VOLUME_LIFETIME.as_secs();
    format!("v.created_at <= now() - INTERVAL '{lifetime_secs} seconds'")
}

/// Holds for a `volumes` row, aliased `v`, that no delete has started on.
const KEPT_SQL: &str = "v.delete_requested_at IS NULL AND v.deleted_at IS NULL";

/// Whether the volume of the row `v` is tied to a sandbox: a mount of it
/// succeeded in a sandbox that still has its row.
const TIED_SQL: &str = "EXISTS (SELECT 1 FROM sandbox_mounts t
                  JOIN sandboxes s ON s.id = t.sandbox_id
                 WHERE t.volume_id = v.id AND t.mounted_at IS NOT NULL)";

/// Whether any row refers to the volume of the row `v`. None of these foreign
/// keys has an `ON DELETE` action, so no delete can remove such a row.
const HISTORY_SQL: &str = "(EXISTS (SELECT 1 FROM sandbox_mounts h WHERE h.volume_id = v.id)
      OR EXISTS (SELECT 1 FROM volume_attachments h WHERE h.volume_id = v.id)
      OR EXISTS (SELECT 1 FROM volume_layers h WHERE h.volume_id = v.id)
      OR EXISTS (SELECT 1 FROM volume_snapshots h WHERE h.volume_id = v.id)
      OR EXISTS (SELECT 1 FROM volume_mounts h WHERE h.volume_id = v.id)
      OR EXISTS (SELECT 1 FROM volume_device_slots h WHERE h.volume_id = v.id))";

/// The rule that a volume is expired, as the reads judge it, on a `volumes`
/// row aliased `v`: it is neither in use nor tied, and it is past its age.
fn read_expired_sql() -> String {
    format!("NOT {} AND NOT {TIED_SQL} AND {}", in_use_sql!(), old_sql())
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
/// when the row's user is not a user of the row's organization, when a delete
/// has started on the volume, and when the row is expired. An expired volume
/// is absent from this read from the instant it expires, whether or not a
/// pass deletes its row. A volume in use or tied is not expired, so the read
/// returns it at any age.
///
/// An error of kind `Decode` when the `owner_source` of the row's user is not
/// one that [`SandboxOwnerSource`] has. The schema refuses such a row.
pub async fn volume_by_id(
    executor: impl Executor<'_>,
    org_id: OrgId,
    id: Uuid,
) -> Result<Option<LiveVolume>, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = read_expired_sql();
        sql!(format!(
            "SELECT v.id, v.org_id, v.user_id, v.tenant_id, v.created_by, v.limit_mib,
                    v.created_at, u.owner_source, u.upstream_issuer,
                    u.upstream_subject_id, o.upstream_org_id
               FROM volumes v
               JOIN users u ON u.id = v.user_id AND u.org_id = v.org_id
               JOIN organizations o ON o.id = v.org_id
              WHERE v.id = $1
                AND v.org_id = $2
                AND {KEPT_SQL}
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
    /// Whether the volume is not in use: no attachment of it is open and no
    /// mount of it is live. A free volume may still be tied to a sandbox or
    /// have history.
    pub free: bool,
}

/// Lock the volume `id` of the organization `org_id` and read its owner, the
/// `user_id` of the row, and whether it is free.
///
/// `None` when no row has that id, when the row is of another organization,
/// when a delete has started on the volume, and when the row is expired. A
/// volume in use is not expired at any age: the lock returns it, as not free.
///
/// The row lock (`FOR UPDATE`) lasts until the caller's transaction ends.
/// Until then no other transaction changes or deletes the row, so the owner
/// that this verb returns is that of the row that a [`delete_volume`] in the
/// same transaction deletes. The statement waits for a transaction that holds
/// the row. Under Read Committed, it then reads the row as that transaction
/// left it.
///
/// Expiry and use are judged in a second statement, after the row lock is
/// held. One statement would read the other tables as they were before it
/// waited, and miss a row that the transaction it waited for inserted. An
/// insert of a row that refers to a volume takes a key-share lock on the
/// volume row for the foreign key. So it waits for this lock, and this lock
/// waits for it: the second statement sees every such insert that can be
/// there before the caller's transaction ends. An update of such a row takes
/// no lock on the volume row, so a writer that updates an attachment or a
/// mount locks the volume row first. An expired row stays locked too.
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
    static LOCK: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT v.user_id
               FROM volumes v
              WHERE v.id = $1
                AND v.org_id = $2
                AND {KEPT_SQL}
                FOR UPDATE"
        ))
    });
    let user_id = sqlx::query_scalar::<_, UserId>(sqlx::AssertSqlSafe(LOCK.as_str()))
        .bind(id)
        .bind(org_id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
    let Some(user_id) = user_id else {
        return Ok(None);
    };
    static JUDGE: LazyLock<String> = LazyLock::new(|| {
        let expired = read_expired_sql();
        let in_use = in_use_sql!();
        sql!(format!(
            "SELECT ({expired}), {in_use}
               FROM volumes v
              WHERE v.id = $1"
        ))
    });
    let (expired, in_use) = sqlx::query_as::<_, (bool, bool)>(sqlx::AssertSqlSafe(JUDGE.as_str()))
        .bind(id)
        .fetch_one(tx.into_sqlx())
        .await?;
    Ok((!expired).then_some(LockedVolume {
        user_id,
        free: !in_use,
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
/// One statement applies the conditions to the row it deletes. A volume
/// that is reserved while the statement waits for the row is in use when the
/// statement looks at it again, and stays. The statement reads the mount
/// rows as they were when it began.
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
        let expired = expired_sql();
        sql!(format!(
            "DELETE FROM volumes v
              WHERE v.id = $1
                AND v.org_id = $2
                AND {AVAILABLE_SQL}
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

/// Whether [`delete_volume`] must not be run for the volume `id`: a state
/// word, a sandbox or a mount row holds it, although [`lock_volume_owner`] may
/// read it as free, or some row refers to it, so that the delete would fail.
/// `false` for no row.
pub async fn volume_is_held(executor: impl Executor<'_>, id: Uuid) -> Result<bool, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        sql!(format!(
            "SELECT NOT {AVAILABLE_SQL} OR {HISTORY_SQL} FROM volumes v WHERE v.id = $1"
        ))
    });
    let held: Option<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(id)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(held.unwrap_or(false))
}

static PRUNE_QUERY: LazyLock<String> = LazyLock::new(|| {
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
///
/// Cost: `max_records` limits what is deleted, not what is judged. The rule
/// asks the attachment and mount tables about each volume it judges, and the
/// `DELETE` can judge every volume again, so with many expired volumes not
/// yet deleted one call costs time in proportion to them, as
/// [`count_expired_volumes`] does.
pub async fn prune_expired_volumes(
    executor: impl Executor<'_>,
    max_records: i64,
) -> Result<u64, DbError> {
    let result = sqlx::query(sqlx::AssertSqlSafe(PRUNE_QUERY.as_str()))
        .bind(max_records)
        .execute(executor.into_sqlx())
        .await?;
    Ok(result.rows_affected())
}

static COUNT_QUERY: LazyLock<String> = LazyLock::new(|| {
    let expired = expired_sql();
    sql!(format!(
        "SELECT COUNT(*)
           FROM volumes v
          WHERE {expired}"
    ))
});

/// The number of expired volume rows that [`prune_expired_volumes`] has not
/// deleted yet.
pub async fn count_expired_volumes(executor: impl Executor<'_>) -> Result<i64, DbError> {
    let count = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(COUNT_QUERY.as_str()))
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
    /// At least one of the rows is one that an expiry pass is not to delete:
    /// it is not expired, it has history, or a delete has started on it.
    Live,
    /// Every one of the rows is expired and has no history: an expiry pass is
    /// to delete them all. A row still marked by the old columns is counted
    /// here, but the expiry pass leaves it.
    ExpiredOnly,
}

impl VolumeRows {
    /// `live` is `bool_or` of "not to be deleted by expiry" over the owner's rows: NULL when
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
///
/// Before the first caller (the delete of a user), the expiry pass and this
/// verb must judge by one rule, with a test on a kept row.
pub async fn user_volume_rows(
    executor: impl Executor<'_>,
    user_id: UserId,
) -> Result<VolumeRows, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = read_expired_sql();
        sql!(format!(
            "SELECT bool_or(NOT ({KEPT_SQL} AND {expired} AND NOT {HISTORY_SQL}))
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
///
/// Before the first caller (the delete of an organization), the expiry pass
/// and this verb must judge by one rule, with a test on a kept row.
pub async fn org_volume_rows(
    executor: impl Executor<'_>,
    org_id: OrgId,
) -> Result<VolumeRows, DbError> {
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let expired = read_expired_sql();
        sql!(format!(
            "SELECT bool_or(NOT ({KEPT_SQL} AND {expired} AND NOT {HISTORY_SQL}))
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
mod read_rules_tests;
#[cfg(test)]
mod review_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod volume_tables_schema_tests;
