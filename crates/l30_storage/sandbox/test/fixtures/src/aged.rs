//! Time passing: rows whose only difference from what a verb wrote is how
//! long ago it wrote them, or how soon a lease runs out.
//!
//! Each function backdates or shortens timestamps against the database
//! clock, as the code under test measures it, on a row the test built
//! through the verbs, or, in `restore_lease_taken_over`, swaps in the token
//! a takeover writes once those timestamps have run out, keeping the expiry.
//! `created_at` sets the instants a list orders rows by, and
//! `direct_resident_since` inserts a resident row already that old.
//! Production reaches each state by waiting: the verbs write these
//! timestamps only as `NOW()` or `NOW()` plus a TTL, so a test can't reach
//! it without waiting.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{DbError, Executor, wrote_a_row};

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
