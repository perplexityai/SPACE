//! Another release's writes: statements an older release runs against this
//! release's rows while both are deployed, during a rollout or after a
//! rollback.
//!
//! The current store no longer has a verb that runs them, so a test that
//! checks this release's rows survive them runs them here.

use pplx_space_sql_locator::sql;

use crate::{DbError, Executor};

/// Delete up to 100 expired idempotency records, oldest first, by the ids
/// the inner select chose, without rechecking `expires_at` once a selected
/// row's lock is free: the retention delete of the operation collector in
/// the first public release, which bound its batch limit (100 here) and
/// returned the deleted ids.
///
/// Stands in for that release's collector, which a controller still running
/// it executes beside this release's API. The current
/// `idempotency::delete_expired_batch` rechecks the expiry in its outer
/// `WHERE`, so no verb of this release deletes a record that was renewed
/// while the delete waited on it; this statement deletes whatever row still
/// has the id it selected.
///
/// Keep it without the recheck: a test that runs it beside a renewal relies
/// on it matching by id alone, so that only the renewal's new id saves the
/// record. This crate's own pin can't tell the two statements apart; they
/// differ only when a renewal commits while this delete waits on the row.
pub async fn retention_delete_without_recheck(executor: impl Executor<'_>) -> Result<(), DbError> {
    sqlx::query(sql!(
        "DELETE FROM public_idempotency_records
             WHERE id IN (
                 SELECT id
                 FROM public_idempotency_records
                 WHERE expires_at <= NOW()
                 ORDER BY expires_at ASC, id ASC
                 LIMIT 100
             )"
    ))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}
