//! Time passing: a claim, backoff, retention or reservation that has run
//! out, or an operation requested, created or first claimed long enough ago.
//!
//! Every timestamp here is one that a store verb stamps from the database
//! clock at the moment it writes, and that the code under test compares with
//! `NOW()` later. Production reaches these states by waiting; no verb takes
//! a time to stamp instead, so a test backdates the column. The other
//! columns stay as the verbs left them.

use pplx_space_accounts::OrgId;
use pplx_space_public_api::OperationId;
use pplx_space_sql_locator::sql;

use crate::{DbError, DbTime, Executor};

/// Move `operation_id`'s `claimed_at` to `at`: a claim last stamped then,
/// as a claimant that stopped renewing leaves it once its staleness window
/// has passed.
///
/// Stands in for the claim stamp of `claim_queue::claim_due` or
/// `operations::claim_created` and the last `operations::renew_claim`, each
/// of which stamps the database clock's time; only that long without a
/// renewal makes the claim stale. Leaves the claim's token, generation and
/// state as they are.
pub async fn operation_claimed(
    executor: impl Executor<'_>,
    operation_id: OperationId,
    at: DbTime,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
         SET claimed_at = NOW() + $2::BIGINT * INTERVAL '1 microsecond'
         WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .bind(at.offset_micros())
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make `operation_id` due now: its backoff has run out.
///
/// Stands in for the wait after `operations::requeue_claimed`, which
/// schedules the next attempt a retry delay after the database clock's
/// time; only that delay passing makes the operation due.
pub async fn operation_due(
    executor: impl Executor<'_>,
    operation_id: OperationId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
         SET next_attempt_at = NOW()
         WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make every one of `operation_ids` due at one and the same time, as if
/// their backoffs had run out together; [`operation_due`] in a loop would
/// stamp each with its own statement's time.
///
/// Stands in for the wait after each operation's
/// `operations::requeue_claimed`; see [`operation_due`].
pub async fn operations_due_together(
    executor: impl Executor<'_>,
    operation_ids: &[OperationId],
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
         SET next_attempt_at = NOW()
         WHERE operation_id = ANY($1)"
    ))
    .bind(
        operation_ids
            .iter()
            .map(|operation_id| operation_id.as_uuid())
            .collect::<Vec<_>>(),
    )
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make queued `operation_id` requested, and due, 30 seconds ago: it has
/// waited 30 seconds in the queue.
///
/// Stands in for `operations::insert`, which stamps `requested_at` with the
/// statement's clock time and leaves the operation due at once; only 30
/// seconds without a claim make it wait that long.
pub async fn operation_requested_and_due_30_seconds_ago(
    executor: impl Executor<'_>,
    operation_id: OperationId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
         SET requested_at = NOW() - INTERVAL '30 seconds',
             next_attempt_at = NOW() - INTERVAL '30 seconds'
         WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make every one of `operation_ids` created 1801 seconds ago, a second
/// past half an hour, leaving when it was requested, claimed and due.
///
/// Stands in for `operations::insert`, whose `created_at` is the database
/// clock's time; only half an hour passing ages it.
pub async fn operations_created_1801_seconds_ago(
    executor: impl Executor<'_>,
    operation_ids: &[OperationId],
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
         SET created_at = NOW() - INTERVAL '1801 seconds'
         WHERE operation_id = ANY($1)"
    ))
    .bind(
        operation_ids
            .iter()
            .map(|operation_id| operation_id.as_uuid())
            .collect::<Vec<_>>(),
    )
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make `operation_id` created and requested `age_secs` seconds ago,
/// leaving when it was claimed and when it is due.
///
/// Stands in for `operations::insert`, which stamps both from the database
/// clock; only that long passing ages them.
pub async fn operation_created_and_requested_secs_ago(
    executor: impl Executor<'_>,
    operation_id: OperationId,
    age_secs: i64,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
         SET created_at = NOW() - make_interval(secs => $2::BIGINT),
             requested_at = NOW() - make_interval(secs => $2::BIGINT)
         WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .bind(age_secs)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make `operation_id` created, requested and first claimed `age_secs`
/// seconds ago, and due now: an operation that has been retrying that long
/// and whose latest backoff has run out.
///
/// Stands in for `operations::insert` and the first claim
/// (`claim_queue::claim_due` or `operations::claim_created`), which stamp
/// `created_at`, `requested_at` and `started_at` from the database clock,
/// and for the wait after the last `operations::requeue_claimed`; only that
/// long passing ages them.
pub async fn operation_aged_and_due(
    executor: impl Executor<'_>,
    operation_id: OperationId,
    age_secs: i64,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
         SET created_at = NOW() - make_interval(secs => $2::BIGINT),
             requested_at = NOW() - make_interval(secs => $2::BIGINT),
             started_at = NOW() - make_interval(secs => $2::BIGINT),
             next_attempt_at = NOW()
         WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .bind(age_secs)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make `operation_id` first claimed `age_secs` seconds ago.
///
/// Stands in for the first claim (`claim_queue::claim_due` or
/// `operations::claim_created`), which stamps `started_at` from the database
/// clock and keeps it on every later claim; only that long passing ages it.
pub async fn operation_first_claimed_secs_ago(
    executor: impl Executor<'_>,
    operation_id: OperationId,
    age_secs: i64,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
                 SET started_at = NOW() - make_interval(secs => $2::BIGINT)
                 WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .bind(age_secs)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make `operation_id` first claimed now, leaving when it was created: an
/// operation that waited in the queue as long as its age before its first
/// claim.
///
/// Stands in for a first claim that comes long after `operations::insert`:
/// the claim (`claim_queue::claim_due` or `operations::claim_created`)
/// stamps `started_at` from the database clock, so only time passing between
/// the two puts them apart.
pub async fn operation_first_claimed_now(
    executor: impl Executor<'_>,
    operation_id: OperationId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations SET started_at = NOW() WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// End `operation_id`'s retention: its `gc_after` passed a second ago.
///
/// Stands in for `operations::insert`, which sets `gc_after` days after the
/// database clock's time; production passes a fixed number of days, so only
/// those days passing make the operation due for collection once finished.
pub async fn operation_retention_ended(
    executor: impl Executor<'_>,
    operation_id: OperationId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_operations
         SET gc_after = NOW() - INTERVAL '1 second'
         WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Expire the idempotency record of `operation_id`: its retention ended a
/// second ago.
///
/// Stands in for `idempotency::insert_for_operation`, which sets the expiry
/// hours after the database clock's time; production passes a fixed
/// retention, so only it passing expires the record.
pub async fn operation_idempotency_record_expired(
    executor: impl Executor<'_>,
    operation_id: OperationId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_idempotency_records
         SET expires_at = NOW() - INTERVAL '1 second'
         WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Expire `org_id`'s idempotency records under `idempotency_key`, in every
/// product, method and path: their retention ended a second ago.
///
/// Stands in for the record writers (`idempotency::insert_for_operation`,
/// `idempotency::insert_reply`,
/// `idempotency::insert_native_post_reply_if_absent`,
/// `idempotency::bind_native_key`), which set the expiry a fixed retention
/// after the database clock's time; only it passing expires the record.
pub async fn idempotency_record_expired(
    executor: impl Executor<'_>,
    org_id: OrgId,
    idempotency_key: &str,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_idempotency_records
         SET expires_at = NOW() - INTERVAL '1 second'
         WHERE org_id = $1 AND idempotency_key = $2"
    ))
    .bind(org_id)
    .bind(idempotency_key)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Expire every idempotency record in the database: their retention ended a
/// second ago.
///
/// Stands in for the record writers' expiry; see
/// [`idempotency_record_expired`].
pub async fn every_idempotency_record_expired(executor: impl Executor<'_>) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_idempotency_records SET expires_at = NOW() - INTERVAL '1 second'"
    ))
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Make every idempotency record of `org_id` created 601 seconds ago, a
/// second past ten minutes, leaving when it expires: a response reservation
/// taken that long ago.
///
/// Stands in for the reservation's `idempotency::insert_reply`, whose
/// `created_at` is the database clock's time and which
/// `idempotency::find_live_reservation` compares with the reservation
/// lifetime; only that long passing ages it.
pub async fn org_idempotency_records_created_601_seconds_ago(
    executor: impl Executor<'_>,
    org_id: OrgId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_idempotency_records SET created_at = NOW() - INTERVAL '601 seconds'
         WHERE org_id = $1"
    ))
    .bind(org_id)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Move the `created_at` of every idempotency record under
/// `idempotency_key`, in any org, an hour earlier, leaving when it expires:
/// a response reservation taken an hour before it was.
///
/// Stands in for the reservation's `idempotency::insert_reply`; see
/// [`org_idempotency_records_created_601_seconds_ago`].
pub async fn idempotency_records_created_an_hour_earlier(
    executor: impl Executor<'_>,
    idempotency_key: &str,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE public_idempotency_records SET created_at = created_at - INTERVAL '1 hour'
         WHERE idempotency_key = $1"
    ))
    .bind(idempotency_key)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}
