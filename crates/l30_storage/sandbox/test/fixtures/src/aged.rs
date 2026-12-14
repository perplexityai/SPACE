//! Time passing: rows whose only difference from what a verb wrote is how
//! long ago it wrote them, or how soon a lease runs out.
//!
//! Each function backdates or shortens timestamps against the database
//! clock, as the code under test measures it, on a row the test built
//! through the verbs, or, in the `restore_lease_taken_over` functions, swaps
//! in the token a takeover writes once those timestamps have run out.
//! `restore_lease_running_out_on_node` and `restore_lease_lapsed_on_node`
//! also put the row on an active node, a write that is not time passing:
//! the claim they stand in for leaves the active node as it found it, and
//! the placement verb (`wake::record_pod_node_placement`) would also set the
//! target node and stamp the placement clock, which their callers' rows
//! don't have.
//! `created_at`, `placement_changed_at` and `active_execution_last_updated_at`
//! set the instants a reader orders or compares rows by, and
//! `direct_resident_since` and `execution_written_an_hour_ago` insert a row
//! already that old.
//! Production reaches each state by waiting: the verbs write these
//! timestamps only as `NOW()` or `NOW()` plus a TTL, so a test can't reach
//! it without waiting.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{DbError, Executor, whole_secs, wrote_a_row};

/// Suspensions pinned to the node before their uploads. The stored ones have
/// a ready full capture newer than placement; the others still need the node.
/// A single statement gives the whole batch the same placement and capture
/// clocks without waiting between placement and upload.
pub async fn insert_suspended_pins(
    executor: impl Executor<'_> + Copy,
    node: NodeId,
    stored: &[(SandboxId, Uuid)],
    pending: &[SandboxId],
) -> Result<(), DbError> {
    let (ids, artifacts): (Vec<_>, Vec<_>) = stored
        .iter()
        .map(|(id, artifact)| (id.as_uuid(), Some(*artifact)))
        .chain(pending.iter().map(|id| (id.as_uuid(), None)))
        .unzip();
    sqlx::query(sql!(
        "WITH pins AS (
             INSERT INTO sandboxes
                 (id, user_id, org_id, managed_by, lifecycle, placement, active_node_id,
                  target_node_id, placement_changed_at, current_local_artifact_id,
                  current_local_artifact_kind, current_local_artifact_origin, network_policy_generation)
             SELECT id, $1, $2, $3, 'suspended', 'on_node',
                    CASE WHEN artifact IS NULL THEN $4::UUID END, $4, NOW() - INTERVAL '1 hour',
                    artifact, CASE WHEN artifact IS NOT NULL THEN 'full' END,
                    CASE WHEN artifact IS NOT NULL THEN 'suspend' END, 1
               FROM UNNEST($5::UUID[], $6::UUID[]) AS rows(id, artifact)
             RETURNING id, current_local_artifact_id, org_id
         ), captures AS (
             INSERT INTO snapshots
                 (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind,
                  artifact_origin, org_id)
             SELECT space_uuid_v7(), id, 'full', 'ready', NOW() - INTERVAL '1 minute',
                    current_local_artifact_id, 'full', 'suspend', org_id
               FROM pins WHERE current_local_artifact_id IS NOT NULL
             RETURNING id, sandbox_id, org_id
         )
         INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, 's3://test-bucket/readiness/' || sandbox_id || '?region=us-east-1', org_id
           FROM captures"
    ))
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Kubernetes)
    .bind(node)
    .bind(ids)
    .bind(artifacts)
    .execute(executor.into_sqlx())
    .await?;
    // Plan per-sandbox snapshot lookups against the batch, not empty tables.
    sqlx::query(sql!(
        "ANALYZE sandboxes, snapshots, snapshot_storage_locations"
    ))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Move `sandbox_id`'s execution at `generation` to last updated 301 seconds
/// ago, one second past the 300-second execution-ownership window a restore
/// redrive measures from `updated_at`. Fails with `DbErrorKind::NotFound`
/// when the execution doesn't exist.
///
/// Stands in for an execution whose pod-metadata write
/// (`k8s_executions::materialize::record_pod_metadata`) or claim was the last
/// write five minutes ago, with no attempt touching it since: every
/// execution write that moves `updated_at` sets it to `NOW()`.
pub async fn execution_idle_past_ownership_ttl(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET updated_at = NOW() - INTERVAL '301 seconds'
          WHERE sandbox_id = $1 AND generation = $2"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every execution of `sandbox_id` to last updated an hour ago, past
/// the execution-ownership window a user restore claim and a restore run's
/// owner check measure from `updated_at`. Fails with `DbErrorKind::NotFound`
/// when the sandbox has no execution.
///
/// Stands in for executions an hour after their last write, the claim
/// (`k8s_executions::claim::insert_creating_claim`,
/// `pool_claim::insert_first_generation`) or the pod metadata
/// (`materialize::record_pod_metadata`): each stamps `updated_at` with
/// `NOW()`, and only an hour without writes ages it.
pub async fn executions_idle_for_an_hour(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET updated_at = NOW() - INTERVAL '1 hour'
          WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s active execution to created ten minutes ago. Fails
/// with `DbErrorKind::NotFound` when no active execution exists.
///
/// Stands in for a claim (`k8s_executions::claim::insert_creating_claim`)
/// made ten minutes ago: the claim's `created_at` is its column default,
/// `NOW()`, and no write sets it again, so only waiting ages it.
pub async fn active_execution_claimed_ten_minutes_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET created_at = NOW() - INTERVAL '10 minutes'
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Shorten `sandbox_id`'s restore lease so it runs out 300 milliseconds from
/// now, leaving the token in place. Fails with `DbErrorKind::NotFound` when
/// the row doesn't exist.
///
/// Stands in for a user restore claim
/// (`restore_lease::claim_user_restore`) whose owner wrote no outcome and
/// whose lease has nearly run its TTL: the claim and its renewals set
/// `restore_lease_expires_at` to `NOW()` plus a TTL in whole seconds, so only
/// waiting brings the expiry under a second away.
pub async fn restore_lease_nearly_lapsed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET restore_lease_expires_at = NOW() + INTERVAL '300 milliseconds'
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Replace `sandbox_id`'s restore lease token with `token`, leaving its
/// expiry and lifecycle as they are. Fails with `DbErrorKind::NotFound` when
/// the row doesn't exist.
///
/// Stands in for another attempt's takeover of the restore
/// (`restore_lease::claim_user_restore`, redriving a `restoring` row) once
/// the first owner's lease and its execution's ownership window have both
/// expired, or for a memory drop retry's takeover of a seal that lapsed
/// (`memory_drop::seal`, which replaces an expired lease on a `suspended`
/// row): each claim refuses while the lease is live, so a test would wait out
/// its TTL to reach it.
pub async fn restore_lease_taken_over(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    token: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET restore_lease_token = $2 WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(token)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s restore lease to have run out a second ago, leaving
/// its token in place. Fails with `DbErrorKind::NotFound` when the row
/// doesn't exist. The row must hold a lease: `sandboxes_restore_lease_pair`
/// refuses an expiry without a token.
///
/// Stands in for a lease whose holder stopped renewing it: a memory drop's
/// seal (`memory_drop::seal`, renewed by `memory_drop::renew`) or a user
/// restore claim (`restore_lease::claim_user_restore`) that died before it
/// wrote an outcome. Each sets `restore_lease_expires_at` to the clock plus a
/// TTL, so only waiting that TTL out puts the expiry in the past.
pub async fn restore_lease_lapsed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET restore_lease_expires_at = NOW() - INTERVAL '1 second'
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to an hour ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a create (`create::insert_unplaced`) still `creating` an
/// hour after it began, past the transient-lifecycle sweeper's age
/// (`sweeper::fail_aged_candidate`), which compares `lifecycle_changed_at`
/// with `NOW()`. The lifecycle trigger stamps every change with `NOW()`, so
/// only an hour without one ages it.
///
/// It stands in as well for any other lifecycle change an hour old, such
/// as a restore claim (`restore_lease::claim_user_restore`) on a restore
/// still `restoring` an hour later: the trigger stamps that change with
/// `NOW()` too.
pub async fn lifecycle_changed_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to 100 seconds ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a restore claim (`restore_lease::claim_user_restore`,
/// `restore_lease::claim_evacuation_restore`, or Direct's
/// `direct::claim_restore_lease`) made 100 seconds ago, between two
/// snapshots a reader compares it with: the lifecycle trigger stamps the
/// claim with `NOW()`, so only waiting puts it between two older snapshots.
pub async fn lifecycle_changed_100_seconds_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '100 seconds' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to a minute ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a placement (`wake::record_pod_node_placement`,
/// `create::record_created_placement`) a minute old: each stamps
/// `placement_changed_at` with `NOW()`, so only waiting puts it behind a
/// snapshot a reader compares it with.
pub async fn placed_a_minute_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '1 minute' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Set `sandbox_id`'s `created_at` to `at`. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for rows created at the instants a test lists them by, a second
/// or more apart: the create (`create::insert_unplaced`) writes the column's
/// default, `NOW()`, and no write sets it again, so rows created in one test
/// share a transaction clock's handful of instants. The reader only orders
/// by `created_at` and compares it with no `NOW()`, so `at` is an instant,
/// not a [`DbTime`](crate::DbTime).
pub async fn created_at(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    at: OffsetDateTime,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!("UPDATE sandboxes SET created_at = $2 WHERE id = $1"))
            .bind(sandbox_id)
            .bind(at)
            .execute(executor.into_sqlx())
            .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to a minute ago, its last
/// command to 30 seconds ago and its last access to 40 seconds ago. Fails
/// with `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a suspend claim (`suspend::claim`) a minute old on a
/// sandbox used since: the lifecycle trigger stamps the claim with `NOW()`,
/// and a command or an access stamps `last_command_at` or `last_access_at`
/// with `NOW()`, so only waiting between them orders the three.
pub async fn suspend_claimed_a_minute_ago_and_used_since(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - INTERVAL '1 minute',
                last_command_at = NOW() - INTERVAL '30 seconds',
                last_access_at = NOW() - INTERVAL '40 seconds'
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s generation-2 execution to created and last updated
/// ten minutes ago. Fails with `DbErrorKind::NotFound` when that execution
/// doesn't exist.
///
/// Stands in for a restore's execution claim
/// (`k8s_executions::claim::insert_creating_claim`) and pod-metadata write
/// (`materialize::record_pod_metadata`) ten minutes old, with no attempt
/// touching it since: the claim's `created_at` is its column default and
/// every write that moves `updated_at` sets it to `NOW()`.
pub async fn restore_execution_interrupted_ten_minutes_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET created_at = NOW() - INTERVAL '10 minutes',
                updated_at = NOW() - INTERVAL '10 minutes'
          WHERE sandbox_id = $1 AND generation = 2"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Insert a Direct sandbox `sandbox_id` of the migrations' seed user and org,
/// `on_node` on `active_node_id` with `lifecycle`, a stored lifecycle's text,
/// whose lifecycle last changed `lifecycle_age` ago and whose placement two
/// hours ago.
///
/// Stands in for a create landed on the node two hours ago
/// (`create::record_created_placement`, `create::finalize_created`) and the
/// writer of `lifecycle` since, such as a start or a restore claim,
/// `lifecycle_age` ago: each stamps its column with `NOW()`, so only waiting
/// ages them, and a reader that measures a resident's age against `NOW()`
/// sees how long. A residency sweep stores each lifecycle on this one row,
/// as a matrix does: the transient values, and the tombstone and `created`,
/// which no writer leaves on a node but which reader arms still count.
pub async fn direct_resident_since(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    active_node_id: NodeId,
    lifecycle: &str,
    lifecycle_age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, placement, managed_by,
             active_node_id, lifecycle_changed_at, placement_changed_at,
             network_policy_generation
         )
         VALUES (
             $1,
             '00000000-0000-0000-0000-000000000010',
             '00000000-0000-0000-0000-000000000001',
             $3, 'on_node', 'space',
             $2, NOW() - make_interval(secs => $4::BIGINT),
             NOW() - INTERVAL '2 hours', 1
         )"
        ))
        .bind(sandbox_id)
        .bind(active_node_id)
        .bind(lifecycle)
        .bind(i64::try_from(lifecycle_age.as_secs()).unwrap_or(i64::MAX))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to `age` ago, in whole seconds.
/// Fails with `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for the writer of the row's lifecycle, such as a create
/// (`create::insert_unplaced`), a suspend claim (`suspend::claim`) or a
/// failed delete's compensation (`delete::restore_lifecycle_from_deleting`),
/// `age` before a reader that measures the row's age against `NOW()`, as the
/// transient-lifecycle sweeper and the suspended-execution reaper do. The
/// lifecycle trigger stamps every change with `NOW()`, so only waiting ages
/// it.
pub async fn lifecycle_changed_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = NOW() - make_interval(secs => $2::BIGINT)
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to `age` ago, in whole seconds,
/// and its restore lease's expiry to an hour ago, keeping the token. Fails
/// with `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a fork restore's create (`create::insert_unplaced` under a
/// restore lease) `age` old, whose owner stopped renewing its lease an hour
/// ago: the lifecycle trigger stamps the create with `NOW()` and the lease
/// writers set the expiry to `NOW()` plus a TTL, so only waiting ages both.
pub async fn lifecycle_changed_ago_with_lease_lapsed_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = NOW() - make_interval(secs => $2::BIGINT),
                    restore_lease_expires_at = NOW() - INTERVAL '1 hour'
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to `lifecycle_age` ago, its
/// last placement change an hour before that, and, when it holds a restore
/// lease, the lease's expiry to an hour ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for the writers that built the row (a create, its placement and
/// an unplace, then the lifecycle's writer, and a restore claim when it holds
/// a lease), `lifecycle_age` before the sweep reads it: each stamps its
/// column with `NOW()`, or `NOW()` plus a TTL for the lease, so only waiting
/// ages them.
pub async fn settled_with_lease_lapsed_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    lifecycle_age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - make_interval(secs => $2::BIGINT),
                placement_changed_at = NOW() - make_interval(secs => $2::BIGINT + 3600),
                restore_lease_expires_at = CASE
                    WHEN restore_lease_token IS NOT NULL THEN NOW() - INTERVAL '1 hour'
                END
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(lifecycle_age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle and placement changes both to `age`
/// ago, in whole seconds. Fails with `DbErrorKind::NotFound` when the row
/// doesn't exist.
///
/// Stands in for a pod placement (`wake::record_pod_node_placement`) and the
/// lifecycle's writer since, such as a failed restore's fail CAS, both `age`
/// before the repair reads the row: each stamps its column with `NOW()`, so
/// only waiting ages them.
pub async fn lifecycle_and_placement_changed_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - make_interval(secs => $2::BIGINT),
                placement_changed_at = NOW() - make_interval(secs => $2::BIGINT)
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to `lifecycle_age` ago and its
/// last placement change to `placement_age` ago, in whole seconds; `None`
/// leaves that column as it is. Fails with `DbErrorKind::NotFound` when the
/// row doesn't exist.
///
/// Stands in for the lifecycle's writer (a suspend, a restore claim) and the
/// placement's (a pod placement, an unplace) that long before snapshot
/// retention compares the row's clocks with its snapshots: each stamps its
/// column with `NOW()`, so only waiting ages them.
pub async fn lifecycle_and_placement_changed_ago_or_kept(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    lifecycle_age: Option<Duration>,
    placement_age: Option<Duration>,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = COALESCE(
                        NOW() - make_interval(secs => $2::BIGINT), lifecycle_changed_at),
                    placement_changed_at = COALESCE(
                        NOW() - make_interval(secs => $3::BIGINT), placement_changed_at)
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(lifecycle_age.map(whole_secs))
        .bind(placement_age.map(whole_secs))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to ten seconds ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a restore claim (`restore_lease::claim_user_restore`) ten
/// seconds old, younger than the sweep's age window but after a snapshot a
/// reader compares it with: the lifecycle trigger stamps the claim with
/// `NOW()`, so only waiting puts it behind that snapshot.
pub async fn lifecycle_changed_10_seconds_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '10 seconds'
                  WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to two minutes ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a create (`create::insert_unplaced`) two minutes old: the
/// lifecycle trigger stamps it with `NOW()`, so only waiting ages it into
/// the census's buckets.
pub async fn lifecycle_changed_two_minutes_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = NOW() - INTERVAL '2 minutes'
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to 600 seconds ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a restore claim (`restore_lease::claim_user_restore`) ten
/// minutes old whose lease a retry keeps renewing: the lifecycle trigger
/// stamps the claim with `NOW()`, and a renewal moves only the lease, so
/// only waiting ages the lifecycle past the sweep's window.
pub async fn lifecycle_changed_600_seconds_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET lifecycle_changed_at = NOW() - INTERVAL '600 seconds'
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to a minute ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a suspend (`suspend::claim`, then its finalize) a minute
/// old: the lifecycle trigger stamps each change with `NOW()`, so only
/// waiting puts it behind an older stop a reader orders it against.
pub async fn lifecycle_changed_a_minute_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - make_interval(mins => 1)
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to three weeks ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a user's stop (`action_stamp::stamp_action_lifecycle` with
/// `Stop`) three weeks old, which a stopped evacuation's claim and teardown
/// leave in place since they change no lifecycle: the lifecycle trigger
/// stamped the stop with `NOW()`, so only waiting ages it.
pub async fn lifecycle_changed_three_weeks_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - make_interval(weeks => 3)
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s restore lease's expiry to `age` ago, in whole
/// seconds, keeping its token. Fails with `DbErrorKind::NotFound` when the
/// row doesn't exist.
///
/// Stands in for a restore lease (`restore_lease::claim_markerless_restoring_lease`,
/// `restore_lease::claim_user_restore`) that ran out `age` ago: each claim
/// and renewal sets the expiry to `NOW()` plus a TTL, so only waiting puts
/// it in the past.
pub async fn restore_lease_ended_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET restore_lease_expires_at = NOW() - make_interval(secs => $2::BIGINT)
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s restore lease's expiry to an hour ago, keeping its
/// token. Fails with `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a restore lease (`restore_lease::claim_markerless_restoring_lease`,
/// `restore_lease::claim_user_restore`) whose owner stopped renewing it an
/// hour ago: each claim and renewal sets the expiry to `NOW()` plus a TTL,
/// so only waiting puts it an hour in the past.
pub async fn restore_lease_lapsed_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() - INTERVAL '1 hour'
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to `age` ago, in whole seconds.
/// Fails with `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for the placement writer (`wake::record_pod_node_placement`,
/// `create::record_created_placement`, or an unplace such as
/// `pod_tracking::unplace_after_pod_teardown`) `age` before a reader that
/// measures the placement's age against `NOW()`: each stamps
/// `placement_changed_at` with `NOW()`, so only waiting ages it.
pub async fn placement_changed_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET placement_changed_at = NOW() - make_interval(secs => $2::BIGINT)
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to `age` ago, to the
/// microsecond, as a census placement-settle window is measured. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a placement (`wake::record_pod_node_placement`,
/// `create::record_created_placement`) that settled `age` before a node's
/// census reads the row: each stamps `placement_changed_at` with `NOW()`,
/// so only waiting puts it outside the settle window.
pub async fn placement_settled_for(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET placement_changed_at = NOW() - make_interval(secs => $2)
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(age.as_secs_f64())
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to `age` ago, in whole seconds,
/// bound as an `INTERVAL`. Fails with `DbErrorKind::NotFound` when the row
/// doesn't exist.
///
/// Stands in for a pod teardown's unplace
/// (`pod_tracking::unplace_after_pod_teardown`) `age` before a delete
/// completion's ownership-evidence grace measures it: the unplace stamps
/// `placement_changed_at` with `NOW()`, so only waiting ages it past the
/// grace.
pub async fn placement_changed_interval_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET placement_changed_at = NOW() - $2::INTERVAL
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(format!("{} seconds", age.as_secs()))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to an hour ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a placement (`wake::record_pod_node_placement`,
/// `create::record_created_placement`) or an unplace an hour old, past the
/// windows a drain and its terminator wait out: each stamps
/// `placement_changed_at` with `NOW()`, so only waiting ages it.
pub async fn placement_changed_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement_changed_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to four hours ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a pod placement (`wake::record_pod_node_placement`) four
/// hours old: it stamps `placement_changed_at` with `NOW()`, so only waiting
/// ages it.
pub async fn placed_four_hours_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement_changed_at = NOW() - make_interval(hours => 4)
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement and lifecycle changes both to 30 days
/// ago. Fails with `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a placement and a suspend 30 days old: the placement
/// writers and the lifecycle trigger stamp their columns with `NOW()`, so
/// only waiting ages them.
pub async fn placed_and_changed_30_days_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET placement_changed_at = NOW() - INTERVAL '30 days',
                lifecycle_changed_at = NOW() - INTERVAL '30 days'
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to 30 seconds after its last
/// lifecycle change. Fails with `DbErrorKind::NotFound` when the row doesn't
/// exist.
///
/// Stands in for a restore's pod placement (`wake::record_pod_node_placement`)
/// 30 seconds into the restore, both since aged with the row: the restore
/// claim's lifecycle stamp and the placement's are each `NOW()` when
/// written, so only 30 seconds between them orders the two this way.
pub async fn placed_30_seconds_into_lifecycle(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET placement_changed_at = lifecycle_changed_at + INTERVAL '30 seconds'
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to an hour before its last
/// lifecycle change. Fails with `DbErrorKind::NotFound` when the row doesn't
/// exist.
///
/// Stands in for the row's last placement (`create::record_created_placement`
/// or `wake::record_pod_node_placement`) an hour before the lifecycle's
/// writer, kept through any unplace since that leaves the clock alone,
/// such as `sweeper::unplace_reverted_restore`. Each placement stamps
/// `placement_changed_at` with `NOW()`, so only an hour between it and the
/// lifecycle's writer orders the two this way.
pub async fn placed_an_hour_before_lifecycle_change(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET placement_changed_at = lifecycle_changed_at - INTERVAL '1 hour'
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s `updated_at` to `age` ago, in whole minutes. Fails
/// with `DbErrorKind::NotFound` when the row doesn't exist, and with an
/// encode error when `age` has more minutes than an `INTEGER` holds.
///
/// Stands in for the row's last write (a create's finalize, a suspend's
/// stamp) `age` before a reader that compares `updated_at` with `NOW()`, as
/// the observed-projection GC does: the `updated_at` trigger stamps every
/// change with `NOW()`, so only waiting ages it.
pub async fn last_updated_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    let minutes =
        i32::try_from(age.as_secs() / 60).map_err(|error| sqlx::Error::Encode(Box::new(error)))?;
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
         SET updated_at = NOW() - make_interval(mins => $2::INTEGER)
         WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(minutes)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// The execution row [`execution_written_an_hour_ago`] inserts.
#[derive(Clone, Copy, Debug)]
pub struct HourOldExecution<'a> {
    pub generation: i64,
    pub pod_name: &'a str,
    pub pod_uid: &'a str,
    /// The column's text, such as `running` or `replaced`.
    pub state: &'a str,
    pub active: bool,
}

/// Insert `execution` for `sandbox_id` in namespace `sandboxes`, created and
/// last updated an hour ago.
///
/// Stands in for an execution claimed (`k8s_executions::claim::insert_creating_claim`)
/// and given its pod (`materialize::record_pod_metadata`) an hour ago, and
/// retired since when inactive (`retire::finish_generation`): the claim's
/// `created_at` is its column default and every write that moves `updated_at`
/// sets it to `NOW()`, so only waiting puts both an hour back.
///
/// The insert leaves `pod_materialized_at` and `pod_ip` NULL, although
/// `record_pod_metadata` stamps `pod_materialized_at` with the UID and
/// moves a row to `running` only with an IP. A UID without the stamp is
/// also the shape [`crate::other_release::pod_recorded_before_materialization_record`]
/// leaves; the readers that ask whether an execution materialized treat
/// a non-blank UID as materialized, so they read this row as they read
/// one the claim and the pod record wrote.
pub async fn execution_written_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    execution: HourOldExecution<'_>,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, pod_uid,
             state, active, created_at, updated_at)
         VALUES ($1, $2, $3, 'sandboxes', $4, $5, $6,
                 NOW() - INTERVAL '1 hour', NOW() - INTERVAL '1 hour')"
        ))
        .bind(sandbox_id)
        .bind(execution.generation)
        .bind(execution.pod_name)
        .bind(execution.pod_uid)
        .bind(execution.state)
        .bind(execution.active)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every execution of `sandbox_id` to last updated `age` ago, in whole
/// seconds. Fails with `DbErrorKind::NotFound` when the sandbox has no
/// execution.
///
/// Stands in for executions whose last write (the claim, the pod metadata,
/// a node name or a retirement) was `age` ago: each stamps `updated_at` with
/// `NOW()`, so only waiting ages it.
pub async fn executions_idle_for(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET updated_at = NOW() - make_interval(secs => $2::BIGINT)
              WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s active execution to last updated `age` ago, in whole
/// seconds. Fails with `DbErrorKind::NotFound` when it has no active
/// execution.
///
/// Stands in for an active execution whose last write (the pod metadata,
/// `materialize::record_pod_metadata`, or a claim) was `age` ago: each
/// stamps `updated_at` with `NOW()`, so only waiting ages it.
pub async fn active_execution_idle_for(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET updated_at = NOW() - make_interval(secs => $2::BIGINT)
          WHERE sandbox_id = $1
            AND active"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s generation-2 execution to last updated `age` ago, in
/// whole seconds. Fails with `DbErrorKind::NotFound` when that execution
/// doesn't exist.
///
/// Stands in for a recovery's execution whose last write (its claim or its
/// retirement, `retire::finish_active`) was `age` ago: each stamps
/// `updated_at` with `NOW()`, so only waiting ages it.
pub async fn second_generation_idle_for(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET updated_at = NOW() - make_interval(secs => $2::BIGINT)
          WHERE sandbox_id = $1 AND generation = 2"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s execution at `generation` to created `age` ago, in
/// whole seconds. Fails with `DbErrorKind::NotFound` when that execution
/// doesn't exist.
///
/// Stands in for a claim (`k8s_executions::claim::insert_creating_claim`)
/// made `age` ago: its `created_at` is the column default, `NOW()`, and no
/// write sets it again, so only waiting ages it.
pub async fn execution_created_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                    SET created_at = NOW() - make_interval(secs => $3::BIGINT)
                  WHERE sandbox_id = $1 AND generation = $2"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s execution at `generation` to last updated `idle` ago
/// and created a minute before that, in whole seconds. Fails with
/// `DbErrorKind::NotFound` when that execution doesn't exist.
///
/// Stands in for a claim (`k8s_executions::claim::insert_creating_claim`)
/// and its last write since (a recovery's attempt claim, a retirement), a
/// minute apart and `idle` ago: the claim's `created_at` is its column
/// default and every write that moves `updated_at` sets it to `NOW()`, so
/// only waiting ages them.
pub async fn execution_created_and_idle_for(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    idle: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET created_at = NOW() - make_interval(secs => $3::BIGINT + 60),
                updated_at = NOW() - make_interval(secs => $3::BIGINT)
          WHERE sandbox_id = $1 AND generation = $2"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .bind(whole_secs(idle))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every execution of `sandbox_id` to created an hour ago. Fails with
/// `DbErrorKind::NotFound` when the sandbox has no execution.
///
/// Stands in for claims (`k8s_executions::claim::insert_creating_claim`)
/// made an hour ago, past the windows a quarantine-recovery scan waits out:
/// a claim's `created_at` is its column default, `NOW()`, and no write sets
/// it again.
pub async fn executions_created_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET created_at = NOW() - INTERVAL '1 hour'
          WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move the activation lease of `sandbox_id`'s active execution to have run
/// out `age` ago, in whole seconds. Fails with `DbErrorKind::NotFound` when
/// it has no active execution.
///
/// Stands in for an activation attempt
/// (`k8s_executions::activation_fence::claim_attempt_initializing_route`,
/// `claim_attempt_with_published_route`) whose owner stopped renewing it:
/// each claim sets `activation_attempt_expires_at` to `NOW()` plus a TTL, so
/// only waiting puts it `age` in the past.
pub async fn activation_attempt_ended_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - make_interval(secs => $2::BIGINT)
          WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move the activation lease of `sandbox_id`'s active execution to have run
/// out an hour ago. Fails with `DbErrorKind::NotFound` when it has no active
/// execution.
///
/// Stands in for the same attempt claims as [`activation_attempt_ended_ago`],
/// an hour after their owner stopped renewing them.
pub async fn activation_attempt_lapsed_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 hour'
          WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every execution of `sandbox_id` to an activation lease that ran out
/// an hour ago and a last update an hour ago. Fails with
/// `DbErrorKind::NotFound` when the sandbox has no execution.
///
/// Stands in for an activation attempt
/// (`k8s_executions::activation_fence::claim_attempt_with_published_route`)
/// an hour after it was claimed, with nothing written to the execution
/// since: the claim sets the lease to `NOW()` plus a TTL and `updated_at` to
/// `NOW()`, so only waiting ages both.
pub async fn activation_attempts_lapsed_and_idle_an_hour(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 hour',
                updated_at = NOW() - INTERVAL '1 hour'
          WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move the restore dispatch fence on `sandbox_id`'s active execution to
/// have run out a second ago, only while the execution holds one. Fails
/// with `DbErrorKind::NotFound` when no active execution holds a fence.
///
/// Stands in for a user restore owner that fenced its execution
/// (`restore_dispatch_fence::fence_unsent_user_restore`) and died before it
/// sent its Wake or renewed the fence
/// (`restore_dispatch_fence::renew_unsent_user_restore_fence`): each sets the
/// expiry to `NOW()` plus a TTL, so only waiting puts it in the past.
pub async fn restore_dispatch_fence_lapsed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET restore_dispatch_fence_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active AND restore_dispatch_fence_token IS NOT NULL"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move the restore dispatch fence expiry of `sandbox_id`'s active execution
/// to a second ago. Fails with `DbErrorKind::NotFound` when the sandbox has
/// no active execution. The execution must hold a fence:
/// `sandbox_k8s_executions_restore_dispatch_fence_check` refuses an expiry
/// without a token.
///
/// Stands in for the same lapsed fence as [`restore_dispatch_fence_lapsed`],
/// for a caller that fenced the execution itself.
pub async fn active_execution_fence_expiry_lapsed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET restore_dispatch_fence_expires_at = NOW() - INTERVAL '1 second'
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s active execution to last updated 301 seconds ago,
/// one second past the 300-second execution-ownership window. Fails with
/// `DbErrorKind::NotFound` when it has no active execution.
///
/// Stands in for the same idle execution as
/// [`execution_idle_past_ownership_ttl`], found by its `active` flag rather
/// than its generation.
pub async fn active_execution_idle_past_ownership_ttl(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET updated_at = NOW() - INTERVAL '301 seconds'
          WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s active execution to last updated 290 seconds ago, ten
/// seconds inside the 300-second execution-ownership window. Fails with
/// `DbErrorKind::NotFound` when it has no active execution.
///
/// Stands in for a restore owner whose execution claim
/// (`k8s_executions::claim::insert_creating_claim`) was its last write 290
/// seconds before it confirmed its dispatch: the claim stamps `updated_at`
/// with `NOW()`, so only waiting ages it.
pub async fn active_execution_idle_290_seconds(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET updated_at = NOW() - INTERVAL '290 seconds'
          WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s active execution to last updated six minutes ago,
/// and its activation lease to have run out a second ago. Fails with
/// `DbErrorKind::NotFound` when it has no active execution.
///
/// Stands in for a restore's execution whose activation owner
/// (`k8s_executions::activation_fence::claim_attempt_initializing_route`)
/// stopped renewing it and whose last write was six minutes ago: the claim
/// sets the lease to `NOW()` plus a TTL and every write that moves
/// `updated_at` sets it to `NOW()`, so only waiting ages both.
pub async fn active_execution_idle_six_minutes_with_activation_lapsed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET updated_at = NOW() - INTERVAL '6 minutes',
                    activation_attempt_expires_at = NOW() - INTERVAL '1 second'
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s active execution to last updated `age` ago, in whole
/// seconds. Fails with `DbErrorKind::NotFound` when it has no active
/// execution.
///
/// Stands in for an active execution whose owner (a claim, a started
/// recovery's attempt, `k8s_executions::started_recovery::claim`) last wrote
/// it `age` before a reader compares `updated_at` with a lease or ownership
/// window: each stamps `updated_at` with `NOW()`, so only waiting ages it.
pub async fn active_execution_last_written_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
         SET updated_at = NOW() - make_interval(secs => $2)
         WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s execution at `generation`, while active, to last
/// updated `age` ago, in whole seconds. Fails with `DbErrorKind::NotFound`
/// when no such active execution exists.
///
/// Stands in for the same writes as [`active_execution_last_written_ago`],
/// on the active execution of one generation: its pod-metadata write
/// (`materialize::record_pod_metadata`) `age` old.
pub async fn execution_last_written_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
         SET updated_at = NOW() - make_interval(secs => $2)
         WHERE sandbox_id = $1 AND generation = $3 AND active"
        ))
        .bind(sandbox_id)
        .bind(whole_secs(age))
        .bind(generation)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move the activation lease of every execution of `sandbox_id` to have run
/// out a second ago. Fails with `DbErrorKind::NotFound` when the sandbox has
/// no execution.
///
/// Stands in for an activation attempt
/// (`k8s_executions::activation_fence::claim_attempt_initializing_route`)
/// whose caller abandoned it: the claim sets the lease to `NOW()` plus a
/// TTL, so only waiting puts it in the past.
pub async fn activation_attempts_lapsed_a_second_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_expires_at = NOW() - INTERVAL '1 second' WHERE sandbox_id = $1"))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move the activation lease of `sandbox_id`'s active execution to have run
/// out a second ago. Fails with `DbErrorKind::NotFound` when it has no
/// active execution.
///
/// Stands in for an activation attempt (`activation_fence`'s
/// `claim_attempt_initializing_route`, `claim_attempt_with_published_route`
/// or `claim_attempt_adopting_legacy_route`) whose owner stopped renewing
/// it: each claim sets the lease to `NOW()` plus a TTL, so only waiting puts
/// it in the past.
pub async fn activation_attempt_lapsed_a_second_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move the activation lease of `sandbox_id`'s execution at `generation`,
/// while active, to have run out a second ago. Fails with
/// `DbErrorKind::NotFound` when no such active execution exists.
///
/// Stands in for the same lapsed attempt as
/// [`activation_attempt_lapsed_a_second_ago`], on a started recovery's
/// successor execution, which carried its owner's attempt over.
pub async fn execution_activation_lapsed_a_second_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND generation = $2 AND active"
        ))
        .bind(sandbox_id)
        .bind(generation)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Set `sandbox_id`'s active execution's `updated_at` to `at`. Fails with
/// `DbErrorKind::NotFound` when it has no active execution.
///
/// Stands in for an active execution last written long ago (its claim or
/// pod-metadata write), before a reader that compares `updated_at` with the
/// row's placement clock: each write stamps `updated_at` with `NOW()`, so
/// only waiting puts it behind a placement. The reader compares the two
/// stamps, so `at` is an instant, not a [`DbTime`](crate::DbTime).
pub async fn active_execution_last_updated_at(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    at: OffsetDateTime,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET updated_at = $2 WHERE sandbox_id = $1 AND active"
        ))
        .bind(sandbox_id)
        .bind(at)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Set `sandbox_id`'s `placement_changed_at` to `at`. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a placement (`wake::record_pod_node_placement`,
/// `create::record_created_placement`) made long ago, before a reader that
/// compares the placement clock with an execution's `updated_at`: each
/// stamps `placement_changed_at` with `NOW()`, so only waiting puts it
/// behind that write. The reader compares the two stamps, so `at` is an
/// instant, not a [`DbTime`](crate::DbTime).
pub async fn placement_changed_at(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    at: OffsetDateTime,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET placement_changed_at = $2 WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(at)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last placement change to half an hour before its last
/// lifecycle change. Fails with `DbErrorKind::NotFound` when the row doesn't
/// exist.
///
/// Stands in for the row's last placement change (an unplace such as
/// `pod_tracking::unplace_after_pod_teardown`) half an hour before a restore
/// claim (`restore_lease::claim_user_restore`): each stamps its clock with
/// `NOW()`, so only half an hour between them orders the two this way.
pub async fn placed_half_an_hour_before_lifecycle_change(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET placement_changed_at = lifecycle_changed_at - INTERVAL '30 minutes'
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s next restore attempt to a second ago, keeping its
/// attempt count. Fails with `DbErrorKind::NotFound` when the row doesn't
/// exist. The row must hold an evacuation marker: without one the
/// `sandboxes_clear_evacuation_restore_target` trigger clears the backoff.
///
/// Stands in for a drain's restore retry backoff
/// (`drain::schedule_restore_retry`) that has run out: the retry sets
/// `next_restore_attempt_at` to `NOW()` plus a positive backoff, so only
/// waiting puts it in the past.
pub async fn restore_retry_backoff_lapsed(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET next_restore_attempt_at = NOW() - INTERVAL '1 second' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last command to an hour ago. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a node's published activity
/// (`ingest::advance_published_activity`) whose last command ran an hour
/// before a reader compares it with `NOW()` and the row's snapshots. That
/// verb stores the instant the node reports, so a test reporting one would
/// compare its own clock with the database's; a command an hour old on the
/// database clock is reached only by waiting.
pub async fn last_command_an_hour_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET last_command_at = NOW() - INTERVAL '1 hour' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last command to a second from now. Fails with
/// `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for a node's published activity
/// (`ingest::advance_published_activity`) reporting a command that ran after
/// the suspend evidence a reader compares it with. That verb stores the
/// instant the node reports, which a test would take from its own clock; on
/// the database clock a command after the evidence is reached only by
/// waiting, so the fixture puts it a second ahead instead.
pub async fn last_command_a_second_ahead(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET last_command_at = NOW() + INTERVAL '1 second' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Replace `sandbox_id`'s restore lease with `token`, expiring 120 seconds
/// from now. Fails with `DbErrorKind::NotFound` when the row doesn't exist.
///
/// Stands in for another leader's takeover of a restore
/// (`restore_lease::claim_markerless_restoring_lease`) once the first
/// leader's lease and execution-ownership window have run out: the claim
/// refuses while either is live, so a test would wait out both to reach it.
/// Run in the caller's transaction, the write holds the row's lock until it
/// ends.
pub async fn restore_lease_taken_over_for_two_minutes(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    token: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '120 seconds'
          WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(token)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Put a restore lease under `token` on `sandbox_id`'s row, running out
/// `ttl` from now, to the millisecond, with the row on `active_node_id`.
/// Fails with `DbErrorKind::NotFound` when the row doesn't exist, and the
/// statement fails when `ttl` has more milliseconds than an `i64` holds.
///
/// Stands in for a user restore claim (`restore_lease::claim_user_restore`)
/// whose lease has `ttl` left, under a second for most callers, on a row
/// still on its node: the claim and its renewals lease whole seconds from
/// `NOW()`, so only waiting brings the expiry under a second away. The
/// placement clock is left as it is.
/// The active node is this function's own write, not the claim's (see the
/// module doc).
pub async fn restore_lease_running_out_on_node(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    ttl: Duration,
    token: Uuid,
    active_node_id: NodeId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET restore_lease_expires_at =
                        NOW() + ($2::bigint * INTERVAL '1 millisecond'),
                    restore_lease_token = $3,
                    active_node_id = $4
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX))
        .bind(token)
        .bind(active_node_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Put `sandbox_id`'s row on `active_node_id` under a restore lease `token`
/// that ran out a second ago. Fails with `DbErrorKind::NotFound` when the
/// row doesn't exist.
///
/// Stands in for a user restore claim (`restore_lease::claim_user_restore`)
/// on a row still on the node it last ran on, whose owner died before it
/// wrote an outcome: the claim leases from `NOW()` plus a TTL, so only
/// waiting puts the expiry in the past. The placement clock is left as it
/// is.
/// The active node is this function's own write, not the claim's (see the
/// module doc).
pub async fn restore_lease_lapsed_on_node(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    active_node_id: NodeId,
    token: Uuid,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET active_node_id = $2,
                    restore_lease_expires_at = NOW() - INTERVAL '1 second',
                    restore_lease_token = $3
              WHERE id = $1"
        ))
        .bind(sandbox_id)
        .bind(active_node_id)
        .bind(token)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every execution of `sandbox_id` to created `offset_secs` seconds
/// after the row's last lifecycle change, a negative offset before it.
/// Fails with `DbErrorKind::NotFound` when the sandbox has no execution.
///
/// Stands in for a claim (`k8s_executions::claim::insert_creating_claim`)
/// made a moment before or after the lifecycle's writer, such as a stop
/// (`action_stamp::stamp_action_lifecycle` with `Stop`): the claim's
/// `created_at` and the lifecycle trigger's stamp are each `NOW()` when
/// written, so only time between them orders the two.
pub async fn executions_created_around_lifecycle_change(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    offset_secs: f64,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET
                    created_at = (
                        SELECT lifecycle_changed_at + make_interval(secs => $2)
                        FROM sandboxes WHERE id = $1
                    )
                 WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .bind(offset_secs)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move every execution of `sandbox_id` to created and last updated ten
/// minutes ago. Fails with `DbErrorKind::NotFound` when the sandbox has no
/// execution.
///
/// Stands in for claims (`k8s_executions::claim::insert_creating_claim`),
/// and any replacement or node name recorded since, ten minutes old with no
/// attempt touching them since: a claim's `created_at` is its column default
/// and every write that moves `updated_at` sets it to `NOW()`.
pub async fn executions_claimed_and_idle_ten_minutes(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET created_at = NOW() - INTERVAL '10 minutes',
                    updated_at = NOW() - INTERVAL '10 minutes'
              WHERE sandbox_id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to a minute ago, as an
/// `INTERVAL` literal. Fails with `DbErrorKind::NotFound` when the row
/// doesn't exist.
///
/// Stands in for a stop (`action_stamp::stamp_action_lifecycle` with `Stop`)
/// a minute old, before a start's execution claim that a reader orders
/// against it: the lifecycle trigger stamps the stop with `NOW()`, so only
/// waiting puts it behind the claim.
pub async fn stopped_a_minute_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 minute' WHERE id = $1"
        ))
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}

/// Move `sandbox_id`'s last lifecycle change to `age` ago, to the
/// microsecond. Fails with `DbErrorKind::NotFound` when the row doesn't
/// exist.
///
/// Stands in for a wake's completion (`wake::complete_wake`) `age` before a
/// reader measures how recently the row flipped to `started`, as the
/// post-wake listener-rebind grace does: the lifecycle trigger stamps the
/// flip with `NOW()`, so only waiting ages it past the grace.
pub async fn wake_completed_ago(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    age: Duration,
) -> Result<(), DbError> {
    wrote_a_row(
        sqlx::query(sql!(
            "UPDATE sandboxes
            SET lifecycle_changed_at = NOW() - make_interval(secs => $1)
          WHERE id = $2"
        ))
        .bind(age.as_secs_f64())
        .bind(sandbox_id)
        .execute(executor.into_sqlx())
        .await?,
    )
}
