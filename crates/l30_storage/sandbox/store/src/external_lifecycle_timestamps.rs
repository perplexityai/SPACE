//! External caller-requested stop and activation timestamps on `sandboxes`.
//!
//! These verbs record external caller intent at the public, E2B, and admin
//! lifecycle handler boundaries so runtime-upgrade fences can tell whether an
//! external caller stopped or activated a sandbox after a baseline instant
//! without relying on `sandboxes.lifecycle_changed_at` (which internal
//! controller, drain, orphan, and campaign transitions also advance) or
//! retaining expired `public_operations` rows.
//!
//! Both columns stay permanently nullable and unindexed: newly created
//! sandboxes leave them `NULL`, internal controller transitions never touch
//! them, and each write advances the column monotonically on the database
//! clock (`GREATEST(NOW(), clock_timestamp(), COALESCE(col, '-infinity'))`).

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

/// **Intent.** Record the latest external stop, kill, or non-auto-restarting
/// rollback on `sandbox_id` (including repeated stop requests on an
/// already-stopped sandbox).
///
/// Advances `sandboxes.last_external_stopped_at` monotonically on the database
/// clock without modifying `lifecycle` or `lifecycle_changed_at`. Returns
/// `true` when the row existed and was updated, `false` when the row is gone.
pub async fn record_external_stopped(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "UPDATE sandboxes
            SET last_external_stopped_at = GREATEST(
                    NOW(),
                    clock_timestamp(),
                    COALESCE(last_external_stopped_at, '-infinity'::timestamptz)
                )
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

/// **Intent.** Record the latest external start, wake, restore, or
/// auto-restarting rollback after creation on `sandbox_id`.
///
/// Advances `sandboxes.last_external_activated_at` monotonically on the
/// database clock without modifying `lifecycle` or `lifecycle_changed_at`.
/// Returns `true` when the row existed and was updated, `false` when the row
/// is gone.
pub async fn record_external_activated(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<bool, DbError> {
    let result = sqlx::query(sql!(
        "UPDATE sandboxes
            SET last_external_activated_at = GREATEST(
                    NOW(),
                    clock_timestamp(),
                    COALESCE(last_external_activated_at, '-infinity'::timestamptz)
                )
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected() > 0)
}

#[cfg(test)]
mod tests;
