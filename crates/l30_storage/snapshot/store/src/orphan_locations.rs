//! Orphan storage locations: rows with no owning snapshot, whose bytes the
//! storage sweeper reaps.
//!
//! An orphan has both `orphaned_at` set and `snapshot_id` NULL. Every writer
//! that orphans a location sets both in one statement, so either column alone
//! identifies one today; every verb here checks both, so a row that has only
//! one half is never treated as an orphan.

use std::{collections::BTreeMap, sync::LazyLock, time::Duration};

use pplx_space_accounts::OrgId;
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_postgres_pool::{DbError, Executor, db::SqlxExecutor};
use pplx_space_snapshot_model::SnapshotId;
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use time::OffsetDateTime;
use uuid::Uuid;

const SNAPSHOT_LOCK_SEED: i64 = 0x5350_4143_455f_534e;
const ROUTE_LOCK_SEED: i64 = 0x5350_4143_455f_5254;

/// Token tying staged adoption and heartbeats to one `stage_unowned_location` call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StagedLocation(pub(crate) OffsetDateTime);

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

pub(crate) trait TxHandle {
    fn cx(&mut self) -> SqlxExecutor<'_>;
}

impl<C> TxHandle for C
where
    for<'a> &'a mut C: Executor<'a>,
{
    fn cx(&mut self) -> SqlxExecutor<'_> {
        self.into_sqlx()
    }
}

pub(crate) fn canonical_s3_prefix(uri: &ExactStorageUri) -> String {
    let p = uri.parsed();
    if p.key_prefix.is_empty() {
        format!("s3://{}", p.bucket)
    } else {
        format!("s3://{}/{}", p.bucket, p.key_prefix)
    }
}

pub(crate) fn route_parts(uri: &ExactStorageUri) -> (String, &str, Option<&str>, &'static str) {
    let p = uri.parsed();
    let ps = if p.endpoint.is_some() && p.path_style {
        "true"
    } else {
        "false"
    };
    (
        canonical_s3_prefix(uri),
        &p.region,
        p.endpoint.as_deref(),
        ps,
    )
}

#[cfg(test)]
pub(crate) fn canonical_route_key(uri: &ExactStorageUri) -> String {
    let (prefix, region, endpoint, path_style) = route_parts(uri);
    match endpoint {
        Some(ep) => format!("{prefix}\n{region}\n1:{ep}\n{path_style}"),
        None => format!("{prefix}\n{region}\n0:"),
    }
}

fn insert_route_lock(locks: &mut BTreeMap<String, bool>, key: String, exclusive: bool) {
    locks
        .entry(key)
        .and_modify(|ex| *ex |= exclusive)
        .or_insert(exclusive);
}

/// Record shared advisory locks for strict bucket/prefix ancestors and an
/// exclusive lock for `uri`'s normalized prefix in deterministic `BTreeMap`
/// key order so overlapping parent/child routes serialize without deadlocking.
fn collect_uri_locks(locks: &mut BTreeMap<String, bool>, uri: &ExactStorageUri) {
    let p = uri.parsed();
    let base = match p.endpoint.as_deref() {
        Some(ep) => format!("s3://{}\n{}\n1:{ep}\n", p.bucket, p.region),
        None => format!("s3://{}\n{}\n0:\n", p.bucket, p.region),
    };
    if p.key_prefix.is_empty() {
        insert_route_lock(locks, base, true);
        return;
    }
    insert_route_lock(locks, base.clone(), false);
    let mut anc = String::new();
    for seg in p.key_prefix.split('/').filter(|s| !s.is_empty()) {
        if !anc.is_empty() {
            insert_route_lock(locks, format!("{base}{anc}"), false);
            anc.push('/');
        }
        anc.push_str(seg);
    }
    insert_route_lock(locks, format!("{base}{anc}"), true);
}

fn collect_wire_locks(locks: &mut BTreeMap<String, bool>, wire: &str) {
    match ExactStorageUri::parse(wire) {
        Ok(uri) => collect_uri_locks(locks, &uri),
        Err(_) => insert_route_lock(locks, format!("raw\n{wire}"), true),
    }
}

async fn acquire_route_locks(
    tx: &mut impl TxHandle,
    locks: BTreeMap<String, bool>,
) -> Result<(), DbError> {
    if locks.is_empty() {
        return Ok(());
    }
    let (keys, exclusives): (Vec<String>, Vec<bool>) = locks.into_iter().unzip();
    let q = sql!(
        "SELECT CASE WHEN t.ex
                     THEN pg_advisory_xact_lock(hashtextextended(t.k, $3))
                     ELSE pg_advisory_xact_lock_shared(hashtextextended(t.k, $3))
                END
           FROM unnest($1::TEXT[], $2::BOOL[]) AS t(k, ex)"
    );
    sqlx::query(q)
        .bind(keys)
        .bind(exclusives)
        .bind(ROUTE_LOCK_SEED)
        .execute(tx.cx())
        .await?;
    Ok(())
}

async fn lock_advisory(tx: &mut impl TxHandle, key: &str, seed: i64) -> Result<(), DbError> {
    let q = sql!("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))");
    sqlx::query(q).bind(key).bind(seed).execute(tx.cx()).await?;
    Ok(())
}

pub(crate) async fn require_read_committed(tx: &mut impl TxHandle) -> Result<(), DbError> {
    let q = sql!("SELECT current_setting('transaction_isolation')");
    let iso: String = sqlx::query_scalar(q).fetch_one(tx.cx()).await?;
    if iso != "read committed" {
        return Err(sqlx::Error::Protocol(format!("expected read committed, got {iso}")).into());
    }
    Ok(())
}

/// Serialize per-snapshot staging, registration, and stage retirement across routes.
pub(crate) async fn lock_snapshot_stage(
    tx: &mut impl TxHandle,
    id: SnapshotId,
) -> Result<(), DbError> {
    lock_advisory(tx, &id.as_uuid().to_string(), SNAPSHOT_LOCK_SEED).await
}

/// Serialize staging, attachment, and orphan transitions on `storage_uri` and overlapping prefixes.
pub(crate) async fn lock_storage_route(
    tx: &mut impl TxHandle,
    storage_uri: &ExactStorageUri,
) -> Result<(), DbError> {
    let mut locks = BTreeMap::new();
    collect_uri_locks(&mut locks, storage_uri);
    acquire_route_locks(tx, locks).await
}

fn same_storage_route(existing_wire: &str, target: &ExactStorageUri) -> bool {
    ExactStorageUri::parse(existing_wire).map_or_else(
        |_| existing_wire == target.as_wire(),
        |existing| route_parts(&existing) == route_parts(target),
    )
}

fn prefixes_overlap(a: &str, b: &str) -> bool {
    a.is_empty()
        || b.is_empty()
        || a == b
        || a.strip_prefix(b).is_some_and(|rest| rest.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|rest| rest.starts_with('/'))
}

fn overlapping_storage_route(existing_wire: &str, target: &ExactStorageUri) -> bool {
    let Ok(existing) = ExactStorageUri::parse(existing_wire) else {
        return false;
    };
    let (old, new) = (existing.parsed(), target.parsed());
    old.bucket == new.bucket
        && old.region == new.region
        && old.endpoint == new.endpoint
        && prefixes_overlap(&old.key_prefix, &new.key_prefix)
}

fn route_sql(column: &str, wire_param: &str, p0: u8, overlap: bool) -> String {
    let (p_pfx, p_reg, p_ep, p_ps) = (p0, p0 + 1, p0 + 2, p0 + 3);
    let q = format!(
        "CASE WHEN strpos({column}, '?') > 0 THEN substr({column}, strpos({column}, '?') + 1) ELSE '' END"
    );
    let lp = |pfx: &str, n: usize| {
        format!(
            "(SELECT substr(t.p, {n}) FROM unnest(string_to_array({q}, '&')) WITH ORDINALITY AS t(p, ord) WHERE starts_with(t.p, '{pfx}') ORDER BY t.ord DESC LIMIT 1)"
        )
    };
    let (reg, ep, ps) = (lp("region=", 8), lp("endpoint=", 10), lp("path_style=", 12));
    let row_pfx = format!("regexp_replace(split_part({column}, '?', 1), '/+$', '')");
    if overlap {
        format!(
            "({column} = {wire_param} OR (starts_with({row_pfx}, 's3://') AND ({row_pfx} = ${p_pfx} OR starts_with({row_pfx}, ${p_pfx} || '/') OR starts_with(${p_pfx}, {row_pfx} || '/')) AND COALESCE({reg}, '') = ${p_reg} AND {ep} IS NOT DISTINCT FROM ${p_ep}))"
        )
    } else {
        format!(
            "({column} = {wire_param} OR ({row_pfx} = ${p_pfx} AND COALESCE({reg}, '') = ${p_reg} AND {ep} IS NOT DISTINCT FROM ${p_ep} AND CASE WHEN {ep} IS NULL THEN 'false' ELSE COALESCE({ps}, 'true') END = ${p_ps}))"
        )
    }
}

pub(crate) fn same_route_sql(column: &str, wire_param: &str, p0: u8) -> String {
    route_sql(column, wire_param, p0, false)
}

fn overlapping_route_sql(column: &str, wire_param: &str, p0: u8) -> String {
    route_sql(column, wire_param, p0, true)
}

static STAGE_BLOCKED_SQL: LazyLock<String> = LazyLock::new(|| {
    let same = same_route_sql("ssl.storage_connection_string", "$2", 3);
    let overlap = overlapping_route_sql("ssl.storage_connection_string", "$2", 3);
    sql!(format!(
        "SELECT EXISTS (SELECT 1 FROM snapshots WHERE id = $1)
             OR EXISTS (SELECT 1 FROM snapshot_storage_locations ssl
                         WHERE (ssl.orphaned_at IS NOT NULL AND {overlap})
                            OR ((ssl.snapshot_id IS NOT NULL OR ssl.id <> $1) AND ({same} OR {overlap})))"
    ))
});

static ORPHAN_UNOWNED_SQL: LazyLock<String> = LazyLock::new(|| {
    let s1 = same_route_sql("ssl.storage_connection_string", "$2", 4);
    let s2 = same_route_sql("other.storage_connection_string", "$2", 4);
    let o2 = overlapping_route_sql("other.storage_connection_string", "$2", 4);
    let s3 = same_route_sql("existing.storage_connection_string", "$2", 4);
    let o3 = overlapping_route_sql("live.storage_connection_string", "$2", 4);
    sql!(format!(
        "WITH retired_stage AS (
             UPDATE snapshot_storage_locations ssl SET orphaned_at = clock_timestamp()
              WHERE $8::TIMESTAMPTZ IS NOT NULL AND ssl.id = $1 AND ssl.created_at = $8
                AND ssl.snapshot_id IS NULL AND ssl.orphaned_at IS NULL AND {s1}
                AND NOT EXISTS (SELECT 1 FROM snapshots WHERE id = $1)
                AND NOT EXISTS (SELECT 1 FROM snapshot_storage_locations other
                                 WHERE other.id <> $1
                                   AND (other.orphaned_at IS NULL OR other.snapshot_id IS NOT NULL)
                                   AND ({s2} OR {o2}))
             RETURNING ssl.id
         ), inserted_orphan AS (
             INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id, orphaned_at)
             SELECT NULL, $2, $3, clock_timestamp()
              WHERE NOT EXISTS (SELECT 1 FROM snapshots WHERE id = $1)
                AND NOT EXISTS (SELECT 1 FROM retired_stage)
                AND NOT EXISTS (SELECT 1 FROM snapshot_storage_locations existing WHERE {s3})
                AND NOT EXISTS (SELECT 1 FROM snapshot_storage_locations live
                                 WHERE (live.orphaned_at IS NULL OR live.snapshot_id IS NOT NULL) AND {o3})
             RETURNING id
         )
         SELECT EXISTS (SELECT 1 FROM retired_stage) OR EXISTS (SELECT 1 FROM inserted_orphan)"
    ))
});

static ORPHAN_PENDING_SQL: LazyLock<String> = LazyLock::new(|| {
    let same = same_route_sql("storage_connection_string", "$1", 2);
    let overlap = overlapping_route_sql("storage_connection_string", "$1", 2);
    sql!(format!(
        "SELECT EXISTS (SELECT 1 FROM snapshot_storage_locations
                         WHERE snapshot_id IS NULL AND orphaned_at IS NOT NULL AND ({same} OR {overlap}))"
    ))
});

static ACTIVE_STAGE_CONFLICTS_SQL: LazyLock<String> = LazyLock::new(|| {
    let same = same_route_sql("ssl.storage_connection_string", "$2", 3);
    let overlap = overlapping_route_sql("ssl.storage_connection_string", "$2", 3);
    sql!(format!(
        "SELECT EXISTS (SELECT 1 FROM snapshot_storage_locations ssl
                         WHERE ssl.snapshot_id IS NULL AND ssl.orphaned_at IS NULL AND ssl.id <> $1 AND ({same} OR {overlap}))"
    ))
});

const EXPIRE_ELIGIBLE_SQL: &str = "ssl.snapshot_id IS NULL AND ssl.orphaned_at IS NULL
   AND starts_with(ssl.storage_connection_string, 's3://' || $2 || '/')
   AND regexp_replace(split_part(ssl.storage_connection_string, '?', 1), '^.*/', '') = ssl.id::text
   AND ssl.created_at < NOW() - make_interval(secs => $1::BIGINT)
   AND NOT EXISTS (SELECT 1 FROM snapshot_storage_location_encrypted_fields ef WHERE ef.snapshot_storage_location_id = ssl.id)
   AND NOT EXISTS (SELECT 1 FROM snapshots sn WHERE sn.id = ssl.id)";

static EXPIRE_SELECT_SQL: LazyLock<String> = LazyLock::new(|| {
    sql!(format!(
        "SELECT ssl.id, ssl.storage_connection_string FROM snapshot_storage_locations ssl WHERE {EXPIRE_ELIGIBLE_SQL} ORDER BY ssl.created_at ASC, ssl.id ASC LIMIT 256"
    ))
});

static EXPIRE_UPDATE_SQL: LazyLock<String> = LazyLock::new(|| {
    sql!(format!(
        "UPDATE snapshot_storage_locations ssl SET orphaned_at = clock_timestamp()
           FROM unnest($3::UUID[], $4::TEXT[]) AS locked(id, wire)
          WHERE ssl.id = locked.id AND ssl.storage_connection_string = locked.wire AND {EXPIRE_ELIGIBLE_SQL}"
    ))
});

async fn route_id_bool(
    tx: &mut impl TxHandle,
    stmt: &str,
    snapshot_id: SnapshotId,
    uri: &ExactStorageUri,
) -> Result<bool, DbError> {
    let (prefix, region, endpoint, path_style) = route_parts(uri);
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(stmt))
        .bind(snapshot_id.as_uuid())
        .bind(uri.as_wire())
        .bind(prefix)
        .bind(region)
        .bind(endpoint)
        .bind(path_style)
        .fetch_one(tx.cx())
        .await?)
}

pub(crate) async fn active_stage_conflicts(
    tx: &mut impl TxHandle,
    snapshot_id: SnapshotId,
    storage_uri: &ExactStorageUri,
) -> Result<bool, DbError> {
    route_id_bool(tx, &ACTIVE_STAGE_CONFLICTS_SQL, snapshot_id, storage_uri).await
}

async fn stage_unowned_in_tx(
    tx: &mut impl TxHandle,
    snapshot_id: SnapshotId,
    storage_uri: &ExactStorageUri,
    org_id: OrgId,
) -> Result<Option<StagedLocation>, DbError> {
    lock_snapshot_stage(tx, snapshot_id).await?;
    let peek: Option<String> = sqlx::query_scalar(sql!(
        "SELECT storage_connection_string FROM snapshot_storage_locations
          WHERE id = $1 AND snapshot_id IS NULL AND orphaned_at IS NULL"
    ))
    .bind(snapshot_id.as_uuid())
    .fetch_optional(tx.cx())
    .await?;
    let mut locks = BTreeMap::new();
    collect_uri_locks(&mut locks, storage_uri);
    if let Some(ref old_uri) = peek {
        collect_wire_locks(&mut locks, old_uri);
    }
    acquire_route_locks(tx, locks).await?;
    if route_id_bool(tx, &STAGE_BLOCKED_SQL, snapshot_id, storage_uri).await? {
        return Ok(None);
    }
    let existing: Option<(String, OrgId, bool)> = sqlx::query_as(sql!(
        "SELECT storage_connection_string, org_id, orphaned_at IS NOT NULL
           FROM snapshot_storage_locations WHERE id = $1 AND snapshot_id IS NULL FOR UPDATE"
    ))
    .bind(snapshot_id.as_uuid())
    .fetch_optional(tx.cx())
    .await?;
    match existing {
        Some((_, _, true)) => Ok(None),
        Some((old_uri, old_org_id, false)) => {
            if !same_storage_route(&old_uri, storage_uri) {
                if overlapping_storage_route(&old_uri, storage_uri) {
                    return Ok(None);
                }
                let ins_old = sql!(
                    "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id, orphaned_at)
                     VALUES ($1, NULL, $2, $3, clock_timestamp())"
                );
                sqlx::query(ins_old)
                    .bind(Uuid::now_v7())
                    .bind(old_uri)
                    .bind(old_org_id)
                    .execute(tx.cx())
                    .await?;
            }
            let upd = sql!(
                "UPDATE snapshot_storage_locations
                    SET storage_connection_string = $2, org_id = $3,
                        created_at = GREATEST(clock_timestamp(), snapshot_storage_locations.created_at + INTERVAL '1 microsecond')
                  WHERE id = $1 AND snapshot_id IS NULL AND orphaned_at IS NULL
                 RETURNING created_at"
            );
            Ok(sqlx::query_scalar(upd)
                .bind(snapshot_id.as_uuid())
                .bind(storage_uri.as_wire())
                .bind(org_id)
                .fetch_optional(tx.cx())
                .await?
                .map(StagedLocation))
        }
        None => {
            let ins = sql!(
                "INSERT INTO snapshot_storage_locations (id, snapshot_id, storage_connection_string, org_id, orphaned_at, created_at)
                 SELECT $1, NULL, $2, $3, NULL, clock_timestamp() WHERE NOT EXISTS (SELECT 1 FROM snapshots WHERE id = $1)
                 ON CONFLICT (id) DO NOTHING
                 RETURNING created_at"
            );
            Ok(sqlx::query_scalar(ins)
                .bind(snapshot_id.as_uuid())
                .bind(storage_uri.as_wire())
                .bind(org_id)
                .fetch_optional(tx.cx())
                .await?
                .map(StagedLocation))
        }
    }
}

/// Stage an unowned destination `storage_uri` at `id = snapshot_id` before
/// copying bytes into it, returning its [`StagedLocation`] token (`None` when blocked).
pub async fn stage_unowned_location<'c>(
    ex: impl OrphanLocationExecutor<'c>,
    id: SnapshotId,
    uri: &ExactStorageUri,
    org_id: OrgId,
) -> Result<Option<StagedLocation>, DbError> {
    Ok(ex.run(tx_sealed::Op::Stage(id, uri, org_id)).await?.1)
}

/// Whether an unowned staged location (`id = snapshot_id`) currently exists.
pub async fn has_staged_unowned_location(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
) -> Result<bool, DbError> {
    let q = sql!(
        "SELECT EXISTS (SELECT 1 FROM snapshot_storage_locations WHERE id = $1 AND snapshot_id IS NULL AND orphaned_at IS NULL)"
    );
    Ok(sqlx::query_scalar(q)
        .bind(snapshot_id.as_uuid())
        .fetch_one(executor.into_sqlx())
        .await?)
}

/// Refresh `created_at` on `stage` while an active copy renews its lease,
/// returning the updated [`StagedLocation`] token (`None` if gone or superseded).
pub async fn refresh_staged_unowned_location(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    stage: StagedLocation,
) -> Result<Option<StagedLocation>, DbError> {
    let q = sql!(
        "UPDATE snapshot_storage_locations
            SET created_at = GREATEST(clock_timestamp(), snapshot_storage_locations.created_at + INTERVAL '1 microsecond')
          WHERE id = $1 AND created_at = $2 AND snapshot_id IS NULL AND orphaned_at IS NULL
         RETURNING created_at"
    );
    Ok(sqlx::query_scalar(q)
        .bind(snapshot_id.as_uuid())
        .bind(stage.0)
        .fetch_optional(executor.into_sqlx())
        .await?
        .map(StagedLocation))
}

async fn orphan_staged_in_tx(
    tx: &mut impl TxHandle,
    snapshot_id: SnapshotId,
    stage: StagedLocation,
) -> Result<bool, DbError> {
    lock_snapshot_stage(tx, snapshot_id).await?;
    let q_wire = sql!(
        "SELECT storage_connection_string FROM snapshot_storage_locations WHERE id = $1 AND created_at = $2 AND snapshot_id IS NULL AND orphaned_at IS NULL"
    );
    let Some(wire): Option<String> = sqlx::query_scalar(q_wire)
        .bind(snapshot_id.as_uuid())
        .bind(stage.0)
        .fetch_optional(tx.cx())
        .await?
    else {
        return Ok(false);
    };
    let mut locks = BTreeMap::new();
    collect_wire_locks(&mut locks, &wire);
    acquire_route_locks(tx, locks).await?;
    let upd = sql!(
        "UPDATE snapshot_storage_locations SET orphaned_at = clock_timestamp()
          WHERE id = $1 AND storage_connection_string = $2 AND created_at = $3
            AND snapshot_id IS NULL AND orphaned_at IS NULL
            AND NOT EXISTS (SELECT 1 FROM snapshots WHERE id = $1)"
    );
    Ok(sqlx::query(upd)
        .bind(snapshot_id.as_uuid())
        .bind(wire)
        .bind(stage.0)
        .execute(tx.cx())
        .await?
        .rows_affected()
        == 1)
}

/// Transition `stage` to an orphan under snapshot and route locks when its
/// token is still active and no `snapshots` row owns `snapshot_id`.
pub async fn orphan_staged_unowned_location<'c>(
    ex: impl OrphanLocationExecutor<'c>,
    id: SnapshotId,
    stage: StagedLocation,
) -> Result<bool, DbError> {
    Ok(ex.run(tx_sealed::Op::OrphanStaged(id, stage)).await?.0 != 0)
}

async fn expire_abandoned_in_tx(
    tx: &mut impl TxHandle,
    max_age: Duration,
    scoped_bucket: &str,
) -> Result<u64, DbError> {
    let secs = max_age.as_secs().cast_signed();
    let sel = sqlx::AssertSqlSafe(EXPIRE_SELECT_SQL.as_str());
    let candidates: Vec<(Uuid, String)> = sqlx::query_as(sel)
        .bind(secs)
        .bind(scoped_bucket)
        .fetch_all(tx.cx())
        .await?;
    if candidates.is_empty() {
        return Ok(0);
    }
    let mut locks = BTreeMap::new();
    for (_, w) in &candidates {
        collect_wire_locks(&mut locks, w);
    }
    acquire_route_locks(tx, locks).await?;
    let (ids, wires): (Vec<Uuid>, Vec<String>) = candidates.into_iter().unzip();
    let upd = sqlx::AssertSqlSafe(EXPIRE_UPDATE_SQL.as_str());
    Ok(sqlx::query(upd)
        .bind(secs)
        .bind(scoped_bucket)
        .bind(ids)
        .bind(wires)
        .execute(tx.cx())
        .await?
        .rows_affected())
}

/// Stamp `orphaned_at = clock_timestamp()` on aged unowned per-attempt staged
/// locations in `scoped_bucket` with no custom encrypted credentials, taking
/// each route lock before stamping so expiry serializes with snapshot attachment.
pub async fn expire_abandoned_staged_locations<'c>(
    ex: impl OrphanLocationExecutor<'c>,
    max_age: Duration,
    scoped_bucket: &str,
) -> Result<u64, DbError> {
    Ok(ex
        .run(tx_sealed::Op::Expire(max_age, scoped_bucket))
        .await?
        .0)
}

async fn orphan_unowned_in_tx(
    tx: &mut impl TxHandle,
    snapshot_id: SnapshotId,
    storage_uri: &ExactStorageUri,
    org_id: OrgId,
    stage: Option<StagedLocation>,
) -> Result<bool, DbError> {
    lock_snapshot_stage(tx, snapshot_id).await?;
    lock_storage_route(tx, storage_uri).await?;
    let (prefix, region, endpoint, path_style) = route_parts(storage_uri);
    let q = sqlx::AssertSqlSafe(ORPHAN_UNOWNED_SQL.as_str());
    Ok(sqlx::query_scalar(q)
        .bind(snapshot_id.as_uuid())
        .bind(storage_uri.as_wire())
        .bind(org_id)
        .bind(prefix)
        .bind(region)
        .bind(endpoint)
        .bind(path_style)
        .bind(stage.map(|s| s.0))
        .fetch_one(tx.cx())
        .await?)
}

async fn dispatch_op(
    tx: &mut impl TxHandle,
    op: tx_sealed::Op<'_>,
) -> Result<(u64, Option<StagedLocation>), DbError> {
    match op {
        tx_sealed::Op::Stage(id, u, o) => Ok((0, stage_unowned_in_tx(tx, id, u, o).await?)),
        tx_sealed::Op::OrphanStaged(id, s) => {
            Ok((u64::from(orphan_staged_in_tx(tx, id, s).await?), None))
        }
        tx_sealed::Op::Expire(age, b) => Ok((expire_abandoned_in_tx(tx, age, b).await?, None)),
        tx_sealed::Op::Orphan(id, u, o, s) => Ok((
            u64::from(orphan_unowned_in_tx(tx, id, u, o, s).await?),
            None,
        )),
    }
}

mod tx_sealed {
    use super::StagedLocation;
    use pplx_space_accounts::OrgId;
    use pplx_space_artifact_model::ExactStorageUri;
    use pplx_space_postgres_pool::{Db, DbError, Tx};
    use pplx_space_snapshot_model::SnapshotId;
    use std::{future::Future, pin::Pin, time::Duration};

    pub type BoxFut<'a> =
        Pin<Box<dyn Future<Output = Result<(u64, Option<StagedLocation>), DbError>> + Send + 'a>>;

    pub enum Op<'a> {
        Stage(SnapshotId, &'a ExactStorageUri, OrgId),
        OrphanStaged(SnapshotId, StagedLocation),
        Expire(Duration, &'a str),
        Orphan(
            SnapshotId,
            &'a ExactStorageUri,
            OrgId,
            Option<StagedLocation>,
        ),
    }

    pub trait Sealed<'c> {
        fn run<'a>(self, op: Op<'a>) -> BoxFut<'a>
        where
            'c: 'a;
    }

    macro_rules! impl_pool {
        ($ty:ty, |$tx:ident| $h:expr) => {
            impl<'c> Sealed<'c> for $ty {
                fn run<'a>(self, op: Op<'a>) -> BoxFut<'a>
                where
                    'c: 'a,
                {
                    Box::pin(async move {
                        let mut $tx = self.begin().await?;
                        super::require_read_committed($h).await?;
                        let out = super::dispatch_op($h, op).await?;
                        $tx.commit().await?;
                        Ok(out)
                    })
                }
            }
        };
    }

    impl_pool!(&'c Db, |tx| &mut tx);
    impl_pool!(&'c sqlx::PgPool, |tx| &mut *tx);

    impl<'c> Sealed<'c> for &'c mut Tx<'_> {
        fn run<'a>(self, op: Op<'a>) -> BoxFut<'a>
        where
            'c: 'a,
        {
            Box::pin(async move {
                super::require_read_committed(self).await?;
                super::dispatch_op(self, op).await
            })
        }
    }

    impl<'c> Sealed<'c> for &'c mut sqlx::Transaction<'_, sqlx::Postgres> {
        fn run<'a>(self, op: Op<'a>) -> BoxFut<'a>
        where
            'c: 'a,
        {
            Box::pin(async move {
                let conn: &mut sqlx::PgConnection = &mut *self;
                super::require_read_committed(conn).await?;
                super::dispatch_op(conn, op).await
            })
        }
    }
}

/// Pool or open `READ COMMITTED` transaction handle accepted by staged/orphan mutators.
pub trait OrphanLocationExecutor<'c>: tx_sealed::Sealed<'c> + Send {}
impl<'c, T: tx_sealed::Sealed<'c> + Send> OrphanLocationExecutor<'c> for T {}

/// Retire `stage` on `storage_uri` (or insert an orphan row when already swept
/// and no active stage or owning `snapshots` row exists).
pub async fn orphan_staged_or_unowned_location<'c>(
    ex: impl OrphanLocationExecutor<'c>,
    id: SnapshotId,
    uri: &ExactStorageUri,
    org_id: OrgId,
    stage: StagedLocation,
) -> Result<bool, DbError> {
    Ok(ex
        .run(tx_sealed::Op::Orphan(id, uri, org_id, Some(stage)))
        .await?
        .0
        != 0)
}

/// Register `storage_uri` as an orphan, for bytes a caller wrote under the
/// prefix of a snapshot it then didn't register: the sweeper deletes them.
/// Returns whether it registered one.
///
/// Registers nothing when a `snapshots` row with `snapshot_id` exists, in the
/// same statement: a concurrent writer that derived the same prefix and won
/// owns those bytes.
pub async fn orphan_unowned_location<'c>(
    ex: impl OrphanLocationExecutor<'c>,
    id: SnapshotId,
    uri: &ExactStorageUri,
    org_id: OrgId,
) -> Result<bool, DbError> {
    Ok(ex
        .run(tx_sealed::Op::Orphan(id, uri, org_id, None))
        .await?
        .0
        != 0)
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
    let (prefix, region, endpoint, path_style) = route_parts(storage_uri);
    Ok(
        sqlx::query_scalar(sqlx::AssertSqlSafe(ORPHAN_PENDING_SQL.as_str()))
            .bind(storage_uri.as_wire())
            .bind(prefix)
            .bind(region)
            .bind(endpoint)
            .bind(path_style)
            .fetch_one(executor.into_sqlx())
            .await?,
    )
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod unowned_tests;
