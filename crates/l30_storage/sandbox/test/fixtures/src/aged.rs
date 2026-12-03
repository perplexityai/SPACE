//! Time passing: rows whose only difference from what a verb wrote is how
//! long ago it wrote them, or how soon a lease runs out.
//!
//! Each function backdates or shortens one timestamp against the database
//! clock, as the code under test measures it, on a row the test built
//! through the verbs, or, in `restore_lease_taken_over`, swaps in the token
//! a takeover writes once those timestamps have run out, keeping the expiry.
//! Production reaches each state by waiting: the verbs write these
//! timestamps only as `NOW()` or `NOW()` plus a TTL, so a test can't reach
//! it without waiting.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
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
/// expired: the takeover's claim refuses while either is live, so a test
/// would wait out both TTLs to reach it.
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
