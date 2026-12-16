//! Snapshots as time passing leaves them: dated before `NOW()`, or a set
//! distance from their sandbox's last lifecycle change.
//!
//! Every writer that registers a snapshot stamps `timestamp` with `NOW()`,
//! the column default (`pplx_space_snapshot_store::insert` for uploads,
//! `disk_artifact::insert_creating_fork_copy` for fork copies), and no verb
//! changes it afterwards. Production reaches an older snapshot by waiting;
//! these functions date the row instead. Each is one statement: an insert
//! that writes the dated row whole, an update that dates rows a verb
//! registered, or the storage location a dated row without an org needs
//! ([`insert_location_without_org`]).

use pplx_space_accounts::{NodeId, OrgId};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId};
use pplx_space_sql_locator::sql;
use sqlx::types::{Json, JsonValue, Uuid};

use crate::{DbError, DbTime, Executor};

/// Ready full captures taken a minute ago on `source_node_id`, each backing
/// its sandbox's current suspend artifact in that sandbox's organization.
///
/// Stands in for `pplx_space_snapshot_store::insert` followed by
/// `upload::finalize_attempt`. Registration dates a new suspend upload at
/// `NOW()` and finalization leaves that clock alone. The bulk insert returns
/// each generated capture key directly to its storage location write.
pub async fn insert_ready_full_captures_a_minute_ago(
    executor: impl Executor<'_>,
    source_node_id: NodeId,
    sandbox_ids: &[SandboxId],
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "WITH captures AS (
             INSERT INTO snapshots
                 (id, sandbox_id, source_node_id, type, state, timestamp,
                  local_artifact_id, artifact_kind, artifact_origin, org_id)
             SELECT space_uuid_v7(), id, $1, 'full', 'ready', NOW() - INTERVAL '1 minute',
                    current_local_artifact_id, 'full', 'suspend', org_id
               FROM sandboxes
              WHERE id = ANY($2)
             RETURNING id, sandbox_id, org_id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, 's3://test-bucket/readiness/' || sandbox_id || '?region=us-east-1', org_id
           FROM captures"
    ))
    .bind(source_node_id)
    .bind(sandbox_ids)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// The snapshot [`insert_snapshot_minutes_after_lifecycle_change`] writes,
/// in the migrations' seed org.
#[derive(Clone, Copy, Debug)]
pub struct MinutesAfterLifecycleChange<'a> {
    pub snapshot_id: SnapshotId,
    pub sandbox_id: SandboxId,
    /// `snapshots.type`: `full` or `disk`.
    pub snapshot_type: &'a str,
    pub state: &'a str,
    pub source_node_id: NodeId,
    /// Minutes after the sandbox's `lifecycle_changed_at`; negative for
    /// before it.
    pub offset_minutes: i32,
    /// The local artifact the snapshot holds, as a `full` artifact.
    pub local_artifact_id: Option<LocalArtifactId>,
    /// `artifact_origin`, set with an artifact.
    pub artifact_origin: Option<&'a str>,
}

/// Insert a snapshot of `seed.sandbox_id` taken `seed.offset_minutes` after
/// the sandbox's last lifecycle change, with no storage location.
///
/// Stands in for an upload `pplx_space_snapshot_store::insert` registered
/// that long after (or before) the lifecycle change a suspend or stop wrote.
/// No verb reaches it: `insert` stamps the snapshot with `NOW()`, and the
/// lifecycle writers stamp `lifecycle_changed_at` with theirs, so the gap
/// between the two is whatever the test's own clock left, not the minutes
/// the code under test compares.
pub async fn insert_snapshot_minutes_after_lifecycle_change(
    executor: impl Executor<'_>,
    seed: MinutesAfterLifecycleChange<'_>,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO snapshots
             (id, sandbox_id, type, state, source_node_id, timestamp, org_id,
              local_artifact_id, artifact_kind, artifact_origin)
         VALUES ($1, $2, $3, $4, $5,
                 (SELECT lifecycle_changed_at + ($6 * INTERVAL '1 minute')
                    FROM sandboxes WHERE id = $2),
                 '00000000-0000-0000-0000-000000000001',
                 $7,
                 CASE WHEN $7::uuid IS NULL THEN NULL ELSE 'full' END,
                 $8)"
    ))
    .bind(seed.snapshot_id)
    .bind(seed.sandbox_id)
    .bind(seed.snapshot_type)
    .bind(seed.state)
    .bind(seed.source_node_id)
    .bind(seed.offset_minutes)
    .bind(seed.local_artifact_id)
    .bind(seed.artifact_origin)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Insert a `ready` `full` snapshot of `sandbox_id` in `org_id`, taken at
/// `taken`, recording `execution_metadata` beside the legacy runtime columns
/// (Firecracker `1.15.1`, state format `firecracker-snapshot` `9.0.0`), with
/// no storage location. With `local_artifact_id` it backs that local
/// `full`/`suspend` artifact.
///
/// Stands in for a suspend upload `pplx_space_snapshot_store::insert`
/// registered at `taken`, which writes the same columns from the snapshot's
/// typed execution metadata. No verb reaches it: `insert` stamps the
/// snapshot with `NOW()`, and the tests compare snapshot ages, and take
/// `execution_metadata` as the document a node recorded, which may not
/// parse as this build's typed metadata.
///
/// # Panics
///
/// If `taken` isn't a whole number of seconds from `NOW()`, or is more
/// seconds than an `INTEGER` holds.
pub async fn insert_ready_full_snapshot_with_runtime_columns(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    sandbox_id: SandboxId,
    taken: DbTime,
    org_id: OrgId,
    local_artifact_id: Option<LocalArtifactId>,
    execution_metadata: JsonValue,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO snapshots
             (id, sandbox_id, type, state, timestamp, org_id, local_artifact_id,
              artifact_kind, artifact_origin, runtime, runtime_version,
              state_format_name, state_format_version, execution_metadata)
         VALUES ($1, $2, 'full', 'ready', NOW() - ($3 * INTERVAL '1 second'), $4, $5,
                 CASE WHEN $5::uuid IS NULL THEN NULL ELSE 'full' END,
                 CASE WHEN $5::uuid IS NULL THEN NULL ELSE 'suspend' END,
                 'firecracker', '1.15.1', 'firecracker-snapshot', '9.0.0', $6)"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(taken.secs_before_now_i32())
    .bind(org_id)
    .bind(local_artifact_id)
    .bind(Json(execution_metadata))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// The snapshot [`insert_disk_snapshot`] writes.
#[derive(Clone, Copy, Debug)]
pub struct DiskSnapshot<'a> {
    pub snapshot_id: SnapshotId,
    pub sandbox_id: SandboxId,
    pub state: &'a str,
    pub taken: DbTime,
    pub org_id: OrgId,
    pub local_artifact_id: Option<LocalArtifactId>,
    /// `artifact_kind`, set with an artifact.
    pub artifact_kind: Option<&'a str>,
    /// `artifact_origin`, set with an artifact.
    pub artifact_origin: Option<&'a str>,
}

/// Insert a `disk` snapshot of `seed.sandbox_id` in `seed.state`, taken at
/// `seed.taken`, with no storage location.
///
/// Stands in for a stop's disk upload that `pplx_space_snapshot_store::insert`
/// registered at that time. No verb reaches it: `insert` stamps the snapshot
/// with `NOW()`, and the stopped-restore selector the tests read orders
/// snapshots by age.
///
/// # Panics
///
/// If `seed.taken` isn't a whole number of seconds from `NOW()`, or is more
/// seconds than an `INTEGER` holds.
pub async fn insert_disk_snapshot(
    executor: impl Executor<'_>,
    seed: DiskSnapshot<'_>,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO snapshots
             (id, sandbox_id, type, state, timestamp, org_id,
              local_artifact_id, artifact_kind, artifact_origin)
         VALUES ($1, $2, 'disk', $3,
                 NOW() - ($4 * INTERVAL '1 second'),
                 $5, $6, $7, $8)"
    ))
    .bind(seed.snapshot_id)
    .bind(seed.sandbox_id)
    .bind(seed.state)
    .bind(seed.taken.secs_before_now_i32())
    .bind(seed.org_id)
    .bind(seed.local_artifact_id)
    .bind(seed.artifact_kind)
    .bind(seed.artifact_origin)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Insert a `full` snapshot of `sandbox_id` in `state`, taken at `taken`,
/// with no org and no storage location, and return its id. With
/// `artifact_origin` it backs a `full` local artifact of that origin,
/// `local_artifact_id` (absent for a `fork` copy).
///
/// Stands in for an upload `pplx_space_snapshot_store::insert` registered
/// at that time, but without the org `insert` always binds:
/// `NewSnapshot::new` takes an `OrgId`, and no writer this build ships
/// registers a snapshot without one. The tests that call this wrote their
/// rows without an org, and this move keeps them as they were. No verb
/// reaches the age either: `insert` stamps the snapshot with `NOW()`, and
/// the tests compare snapshot ages with a sandbox's placement and
/// lifecycle clocks.
pub async fn insert_full_snapshot_with_metadata(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    state: &str,
    artifact_origin: Option<&str>,
    local_artifact_id: Option<LocalArtifactId>,
    taken: DbTime,
    execution_metadata: Option<JsonValue>,
) -> Result<SnapshotId, DbError> {
    Ok(sqlx::query_scalar(sql!(
        "INSERT INTO snapshots (sandbox_id, type, state, artifact_origin, artifact_kind,
                                local_artifact_id, timestamp, execution_metadata)
         VALUES ($1, 'full', $2, $3, CASE WHEN $3::TEXT IS NULL THEN NULL ELSE 'full' END,
                 $4, NOW() - make_interval(secs => $5), $6)
         RETURNING id"
    ))
    .bind(sandbox_id)
    .bind(state)
    .bind(artifact_origin)
    .bind(local_artifact_id)
    .bind(taken.fractional_secs_before_now())
    .bind(execution_metadata.map(Json))
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Insert a `full` snapshot of `sandbox_id` in `state` from `source_node_id`,
/// taken `offset_secs` after the sandbox's last lifecycle change (negative:
/// before it), with no org and no storage location.
///
/// Stands in for an upload `pplx_space_snapshot_store::insert` registered
/// that long after (or before) the lifecycle change, but without the org
/// `insert` always binds: `NewSnapshot::new` takes an `OrgId`, and no
/// writer this build ships registers a snapshot without one. The tests
/// that call this wrote their rows without an org, and this move keeps
/// them as they were. No verb reaches the gap either: `insert` stamps the
/// snapshot with `NOW()` and the lifecycle writers stamp
/// `lifecycle_changed_at` with theirs, so a test can't choose it.
pub async fn insert_full_snapshot_after_lifecycle_change(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    sandbox_id: SandboxId,
    state: &str,
    source_node_id: NodeId,
    offset_secs: i64,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, source_node_id, timestamp)
         VALUES (
             $1, $2, 'full', $3, $4,
             (SELECT lifecycle_changed_at + make_interval(secs => $5::BIGINT)
                FROM sandboxes WHERE id = $2)
         )"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(state)
    .bind(source_node_id)
    .bind(offset_secs)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Give a snapshot written without an org
/// ([`insert_full_snapshot_with_metadata`],
/// [`insert_full_snapshot_after_lifecycle_change`]) its storage location at
/// `storage_connection_string`, with no org either.
///
/// Stands in for the location `pplx_space_snapshot_store::insert` writes in
/// the transaction that registers a snapshot. The missing org, not time, is
/// why this location is raw: every verb that writes a location binds an org
/// (`insert`, `disk_artifact::attach_fork_copy_location`), and the
/// `(snapshot_id, org_id)` foreign key refuses a location in an org its
/// snapshot isn't in.
pub async fn insert_location_without_org(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    storage_connection_string: &str,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string)
         VALUES ($1, $2)"
    ))
    .bind(snapshot_id)
    .bind(storage_connection_string)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Collapse every snapshot of `sandbox_id` onto the oldest one's timestamp,
/// and return how many rows it updated.
///
/// Stands in for uploads registered at one instant, which a selector that
/// orders by timestamp has to break the tie between. Rows written in one
/// transaction already share its `NOW()`; this collapses rows written in
/// separate transactions, which commit microseconds apart.
pub async fn tie_sandbox_snapshots(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = (SELECT MIN(timestamp) FROM snapshots WHERE sandbox_id = $1)
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date every snapshot of `sandbox_id` at the oldest timestamp among
/// `other_sandbox_id`'s snapshots, and return how many rows it updated.
///
/// Stands in for two sandboxes' uploads registered at one instant, as two
/// evacuations that publish in the same second are. No verb reaches it:
/// each registration commits separately with its own `NOW()`.
pub async fn tie_snapshots_to_sandbox(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    other_sandbox_id: SandboxId,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots sn
            SET timestamp = (
                SELECT MIN(inner_sn.timestamp) FROM snapshots inner_sn
                 WHERE inner_sn.sandbox_id = $2
            )
          WHERE sn.sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(other_sandbox_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date snapshot `snapshot_id` at `taken`, and return how many rows it
/// updated.
///
/// Stands in for a snapshot a verb registered that long ago. No verb
/// reaches it: registration stamps `NOW()`, and nothing moves it after.
pub async fn date_snapshot(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    taken: DbTime,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - $2::INTERVAL WHERE id = $1"
    ))
    .bind(snapshot_id)
    .bind(taken.interval_before_now())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date snapshot `snapshot_id` at `taken`, counted in whole seconds, and
/// return how many rows it updated.
///
/// Stands in for a snapshot a verb registered that long ago, as
/// [`date_snapshot`] does, for a statement that counts seconds.
///
/// # Panics
///
/// If `taken` isn't a whole number of seconds from `NOW()`.
pub async fn date_snapshot_in_seconds(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    taken: DbTime,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = NOW() - make_interval(secs => $2::BIGINT)
          WHERE id = $1"
    ))
    .bind(snapshot_id)
    .bind(taken.secs_before_now())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date snapshot `snapshot_id` a second after `NOW()`, and return how many
/// rows it updated.
///
/// Stands in for an upload attempt registered a second after the snapshots
/// the test registered before it. No verb reaches it: registrations a test
/// makes in a row commit microseconds apart, too close for the order the
/// code under test reads to be the order the test means.
pub async fn date_snapshot_a_second_ahead(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() + INTERVAL '1 second' WHERE id = $1"
    ))
    .bind(snapshot_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date snapshot `snapshot_id` `offset_secs` after `sandbox_id`'s last
/// lifecycle change (negative: before it), and return how many rows it
/// updated.
///
/// Stands in for an upload a verb registered that long after (or before)
/// the lifecycle change. No verb reaches it: registration stamps the
/// snapshot with `NOW()` and the lifecycle writers stamp
/// `lifecycle_changed_at` with theirs, so a test can't choose the gap.
pub async fn date_snapshot_after_lifecycle_change(
    executor: impl Executor<'_>,
    snapshot_id: SnapshotId,
    sandbox_id: SandboxId,
    offset_secs: i64,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = (SELECT lifecycle_changed_at + make_interval(secs => $3::BIGINT)
                               FROM sandboxes WHERE id = $2)
          WHERE id = $1"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(offset_secs)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date the snapshot of `sandbox_id`'s current local artifact a second
/// after the sandbox's last lifecycle change, and return how many rows it
/// updated.
///
/// Stands in for the marked artifact's upload registered just after the
/// lifecycle change, before the sandbox's later activity. No verb reaches
/// it, as with [`date_snapshot_after_lifecycle_change`].
pub async fn date_marked_snapshot_a_second_after_lifecycle_change(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots sn
            SET timestamp = s.lifecycle_changed_at + INTERVAL '1 second'
           FROM sandboxes s
          WHERE sn.sandbox_id = s.id
            AND s.id = $1
            AND sn.local_artifact_id = s.current_local_artifact_id"
    ))
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date every snapshot of `sandbox_id` at `taken`, and return how many rows
/// it updated.
///
/// Stands in for snapshots verbs registered that long ago. No verb reaches
/// it: registration stamps `NOW()`, and nothing moves it after.
pub async fn date_sandbox_snapshots(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    taken: DbTime,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - $2::INTERVAL WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(taken.interval_before_now())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date every snapshot of `sandbox_id` at `taken`, counted in whole minutes,
/// and return how many rows it updated. As [`date_sandbox_snapshots`].
///
/// # Panics
///
/// If `taken` isn't a whole number of minutes from `NOW()`, or is more
/// minutes than an `INTEGER` holds.
pub async fn date_sandbox_snapshots_in_minutes(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    taken: DbTime,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - make_interval(mins => $2::INTEGER)
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(taken.minutes_before_now())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date every snapshot of `sandbox_id` at `taken`, counted in whole hours,
/// and return how many rows it updated. As [`date_sandbox_snapshots`].
///
/// # Panics
///
/// If `taken` isn't a whole number of hours from `NOW()`, or is more hours
/// than an `INTEGER` holds.
pub async fn date_sandbox_snapshots_in_hours(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    taken: DbTime,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - make_interval(hours => $2)
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(taken.hours_before_now())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date every snapshot of `sandbox_id` at `taken` and clear its last upload
/// attempt, and return how many rows it updated: uploads quiet since then.
///
/// Stands in for `creating` uploads `pplx_space_snapshot_store::insert`
/// registered that long ago whose worker never heartbeated
/// (`upload::touch_attempt`). No verb reaches it: registration stamps
/// `NOW()`, and the settle guard the tests read measures quiet time from
/// the last attempt, or from the registration when there is none
/// (`COALESCE(last_attempt_at, timestamp)`).
///
/// # Panics
///
/// If `taken` isn't a whole number of seconds from `NOW()`.
pub async fn date_sandbox_uploads_unattempted(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    taken: DbTime,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots
            SET timestamp = NOW() - make_interval(secs => $2),
                last_attempt_at = NULL
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(taken.secs_before_now())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date every snapshot in `snapshot_ids` at `taken`, counted in whole
/// seconds, and return how many rows it updated.
///
/// Stands in for uploads verbs registered that long ago. No verb reaches
/// it: registration stamps `NOW()`, and nothing moves it after.
///
/// # Panics
///
/// If `taken` isn't a whole number of seconds from `NOW()`.
pub async fn date_snapshots_in_seconds(
    executor: impl Executor<'_>,
    snapshot_ids: &[SnapshotId],
    taken: DbTime,
) -> Result<u64, DbError> {
    Ok(sqlx::query(sql!(
        "UPDATE snapshots SET timestamp = NOW() - make_interval(secs => $2::BIGINT)
          WHERE id = ANY($1)"
    ))
    .bind(snapshot_ids)
    .bind(taken.secs_before_now())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}

/// Date each snapshot in `taken` at its own time, counted in whole seconds,
/// in one statement, and return how many rows it updated.
///
/// Stands in for snapshots verbs registered at those times. No verb reaches
/// it: registration stamps `NOW()`, and nothing moves it after.
///
/// # Panics
///
/// If a time isn't a whole number of seconds from `NOW()`.
pub async fn date_each_snapshot(
    executor: impl Executor<'_>,
    taken: &[(SnapshotId, DbTime)],
) -> Result<u64, DbError> {
    let (ids, ages): (Vec<Uuid>, Vec<i64>) = taken
        .iter()
        .map(|(id, taken)| (id.as_uuid(), taken.secs_before_now()))
        .unzip();
    Ok(sqlx::query(sql!(
        "UPDATE snapshots s
            SET timestamp = NOW() - make_interval(secs => aged.age_secs)
           FROM UNNEST($1::UUID[], $2::BIGINT[]) AS aged(id, age_secs)
          WHERE s.id = aged.id"
    ))
    .bind(&ids)
    .bind(&ages)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected())
}
