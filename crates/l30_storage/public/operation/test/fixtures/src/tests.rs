//! Each fixture writes exactly the row it promises, read back through
//! `pplx-space-public-operation-store`'s reads.

use std::time::Duration;

use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_public_api::{OperationId, OperationKind, OperationTargetType, PublicSandboxId};
use pplx_space_public_operation_store::idempotency::{self, IdempotencyKeyRef};
use pplx_space_public_operation_store::operations::{self, PublicOperationRow, Requeue};
use pplx_space_public_operation_store::test_support;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use super::*;

const MINUTE: Duration = Duration::from_secs(60);

fn secs(secs: i64) -> time::Duration {
    time::Duration::seconds(secs)
}

/// Slack for comparing a timestamp the database wrote with the test
/// process's clock.
const CLOCK_SLACK: time::Duration = time::Duration::seconds(60);

const PATH: &str = "/v1/sandboxes/{sandbox_id}/files:write";

fn seed_org() -> OrgId {
    OrgId::from_uuid(SEED_ORG_ID)
}

fn key(idempotency_key: &str) -> IdempotencyKeyRef<'_> {
    IdempotencyKeyRef {
        org_id: seed_org(),
        method: "POST",
        path_template: PATH,
        idempotency_key,
    }
}

/// A queued operation, as the store's `insert` records it.
async fn queued(pool: &PgPool) -> TestResult<OperationId> {
    let operation_id = OperationId::new();
    operations::insert(
        pool,
        operations::NewOperation {
            operation_id,
            org_id: seed_org(),
            actor_user_id: Some(UserId::from_uuid(SEED_USER_ID)),
            api_product: "native",
            kind: OperationKind::WakeSandbox,
            target_type: Some(&OperationTargetType::Sandbox),
            target_id: Some(&format!("sbx_{}", Uuid::now_v7())),
            payload_json: serde_json::json!({}),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    Ok(operation_id)
}

/// Make a [`queued`] operation a delete, which alone lists releases.
async fn make_delete(pool: &PgPool, operation_id: OperationId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE public_operations SET kind = 'delete_sandbox' WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .execute(pool)
    .await?;
    Ok(())
}

/// The sandbox that the operation is on.
async fn target_of(pool: &PgPool, operation_id: OperationId) -> TestResult<SandboxId> {
    let target: String = sqlx::query_scalar(sql!(
        "SELECT target_id FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .fetch_one(pool)
    .await?;
    Ok(SandboxId::from(target.parse::<PublicSandboxId>()?))
}

/// Claim `operation_id` as the inline admission does, returning the token.
async fn claim(pool: &PgPool, operation_id: OperationId) -> TestResult<String> {
    let token = format!("claim-{operation_id}");
    let mut tx = pool.begin().await?;
    operations::claim_created(&mut *tx, operation_id, &token).await?;
    tx.commit().await?;
    Ok(token)
}

/// A claimed operation handed back into a five-minute backoff, its first
/// start kept.
async fn backed_off(pool: &PgPool) -> TestResult<OperationId> {
    let operation_id = queued(pool).await?;
    let token = claim(pool, operation_id).await?;
    assert!(
        operations::requeue_claimed(
            pool,
            operation_id,
            &token,
            Requeue {
                progress_message: "retry",
                retry_after_secs: 300.0,
                count_attempt: true,
                undo_first_start: false,
            },
        )
        .await?
    );
    Ok(operation_id)
}

async fn admin(
    pool: &PgPool,
    operation_id: OperationId,
) -> TestResult<operations::AdminPublicOperationRow> {
    Ok(operations::fetch_admin(pool, operation_id)
        .await?
        .ok_or("the operation is missing")?)
}

async fn row(pool: &PgPool, operation_id: OperationId) -> TestResult<PublicOperationRow> {
    Ok(admin(pool, operation_id).await?.operation)
}

/// The columns an `aged` fixture writes, with the operation's state and
/// attempts: what a fixture aimed at another operation must leave alone.
#[derive(Debug, PartialEq)]
struct Stamps {
    state: String,
    attempts: i32,
    created_at: OffsetDateTime,
    requested_at: OffsetDateTime,
    next_attempt_at: OffsetDateTime,
    started_at: Option<OffsetDateTime>,
    claimed_at: Option<OffsetDateTime>,
    updated_at: OffsetDateTime,
}

async fn stamps(pool: &PgPool, operation_id: OperationId) -> TestResult<Stamps> {
    let admin = admin(pool, operation_id).await?;
    Ok(Stamps {
        state: admin.operation.state,
        attempts: admin.operation.attempts,
        created_at: admin.operation.created_at,
        requested_at: admin.operation.requested_at,
        next_attempt_at: admin.operation.next_attempt_at,
        started_at: admin.operation.started_at,
        claimed_at: admin.claimed_at,
        updated_at: admin.operation.updated_at,
    })
}

/// `at` is `age` before the test process's clock, within [`CLOCK_SLACK`];
/// a negative age is a time ahead.
fn assert_ago(at: OffsetDateTime, age: time::Duration) {
    let expected = OffsetDateTime::now_utc() - age;
    assert!(
        (at - expected).abs() < CLOCK_SLACK,
        "{at} is not {age} ago ({expected})"
    );
}

async fn live(pool: &PgPool, idempotency_key: &str) -> TestResult<bool> {
    Ok(idempotency::find_live(pool, "native", key(idempotency_key))
        .await?
        .is_some())
}

async fn recorded_keys(pool: &PgPool) -> TestResult<Vec<String>> {
    Ok(test_support::idempotency_keys(pool)
        .await?
        .into_iter()
        .map(|record| record.idempotency_key)
        .collect())
}

/// Record a reply under `idempotency_key`, as a response reservation does.
async fn reply(pool: &PgPool, idempotency_key: &str) -> TestResult {
    let mut conn = pool.acquire().await?;
    idempotency::insert_reply(
        &mut *conn,
        Uuid::now_v7(),
        "native",
        key(idempotency_key),
        &"a".repeat(64),
        &serde_json::json!({}),
    )
    .await?;
    Ok(())
}

async fn reservation(
    pool: &PgPool,
    idempotency_key: &str,
    lifetime: Duration,
) -> TestResult<idempotency::ReservationRow> {
    Ok(idempotency::find_live_reservation(
        pool,
        "native",
        key(idempotency_key),
        lifetime.as_secs_f64(),
    )
    .await?
    .ok_or("the record is missing")?)
}

#[tokio::test(flavor = "current_thread")]
async fn operation_claimed_moves_only_the_claim_stamp() -> TestResult {
    let db = pg_test_db().await?;
    let operation_id = queued(&db.pool).await?;
    claim(&db.pool, operation_id).await?;
    let other = queued(&db.pool).await?;
    claim(&db.pool, other).await?;
    let before = admin(&db.pool, operation_id).await?;
    let other_before = stamps(&db.pool, other).await?;

    aged::operation_claimed(&db.pool, operation_id, DbTime::Ago(10 * MINUTE)).await?;

    let after = admin(&db.pool, operation_id).await?;
    assert_ago(after.claimed_at.ok_or("unclaimed")?, secs(600));
    assert_eq!(after.operation.state, "running");
    assert_eq!(after.operation.attempts, before.operation.attempts);
    assert_eq!(after.operation.updated_at, before.operation.updated_at);
    assert_eq!(
        test_support::claim_generation(&db.pool, operation_id).await?,
        Some(1)
    );

    // Offsets in one transaction share its `NOW()`.
    let mut tx = db.pool.begin().await?;
    aged::operation_claimed(&mut *tx, operation_id, DbTime::Ago(10 * MINUTE)).await?;
    let ten_ago = operations::fetch_admin(&mut *tx, operation_id)
        .await?
        .and_then(|row| row.claimed_at)
        .ok_or("unclaimed")?;
    aged::operation_claimed(&mut *tx, operation_id, DbTime::FromNow(2 * MINUTE)).await?;
    let ahead = operations::fetch_admin(&mut *tx, operation_id)
        .await?
        .and_then(|row| row.claimed_at)
        .ok_or("unclaimed")?;
    aged::operation_claimed(&mut *tx, operation_id, DbTime::Now).await?;
    let now = operations::fetch_admin(&mut *tx, operation_id)
        .await?
        .and_then(|row| row.claimed_at)
        .ok_or("unclaimed")?;
    tx.commit().await?;
    assert_eq!(now - ten_ago, time::Duration::minutes(10));
    assert_eq!(ahead - now, time::Duration::minutes(2));
    assert_eq!(stamps(&db.pool, other).await?, other_before);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operation_due_ends_only_that_backoff() -> TestResult {
    let db = pg_test_db().await?;
    let due = backed_off(&db.pool).await?;
    let other = backed_off(&db.pool).await?;

    aged::operation_due(&db.pool, due).await?;

    assert_ago(row(&db.pool, due).await?.next_attempt_at, secs(0));
    assert_ago(row(&db.pool, other).await?.next_attempt_at, secs(-300));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operations_due_together_share_one_due_time() -> TestResult {
    let db = pg_test_db().await?;
    let first = backed_off(&db.pool).await?;
    let second = backed_off(&db.pool).await?;
    let other = backed_off(&db.pool).await?;

    aged::operations_due_together(&db.pool, &[first, second]).await?;

    let due = row(&db.pool, first).await?.next_attempt_at;
    assert_ago(due, secs(0));
    assert_eq!(row(&db.pool, second).await?.next_attempt_at, due);
    assert_ago(row(&db.pool, other).await?.next_attempt_at, secs(-300));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operation_requested_and_due_30_seconds_ago_has_waited_that_long() -> TestResult {
    let db = pg_test_db().await?;
    let operation_id = queued(&db.pool).await?;
    let other = queued(&db.pool).await?;
    let created_at = row(&db.pool, operation_id).await?.created_at;
    let other_before = stamps(&db.pool, other).await?;

    aged::operation_requested_and_due_30_seconds_ago(&db.pool, operation_id).await?;

    let after = row(&db.pool, operation_id).await?;
    assert_ago(after.requested_at, secs(30));
    assert_eq!(after.next_attempt_at, after.requested_at);
    assert_eq!(after.created_at, created_at);
    // On the database clock alone: `created_at` is the insert's `NOW()`, a
    // moment before the fixture's, so the request is at most 30 s older.
    let waited = created_at - after.requested_at;
    assert!(
        waited > secs(20) && waited <= secs(30),
        "requested {waited} before it was created"
    );
    assert_eq!(stamps(&db.pool, other).await?, other_before);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operations_created_1801_seconds_ago_are_past_half_an_hour() -> TestResult {
    let db = pg_test_db().await?;
    let first = queued(&db.pool).await?;
    let second = queued(&db.pool).await?;
    let other = queued(&db.pool).await?;
    let requested_at = row(&db.pool, first).await?.requested_at;

    aged::operations_created_1801_seconds_ago(&db.pool, &[first, second]).await?;

    let aged = row(&db.pool, first).await?;
    assert_ago(aged.created_at, secs(1801));
    assert_eq!(aged.requested_at, requested_at);
    assert_eq!(row(&db.pool, second).await?.created_at, aged.created_at);
    let left = operations::remaining_deadline_secs(&db.pool, first, 1800).await?;
    assert_eq!(left, Some(0), "past a half-hour deadline");
    assert_ago(row(&db.pool, other).await?.created_at, secs(0));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operation_created_and_requested_secs_ago_ages_creation_and_request() -> TestResult {
    let db = pg_test_db().await?;
    let operation_id = queued(&db.pool).await?;
    let other = queued(&db.pool).await?;
    let next_attempt_at = row(&db.pool, operation_id).await?.next_attempt_at;
    let other_before = stamps(&db.pool, other).await?;

    aged::operation_created_and_requested_secs_ago(&db.pool, operation_id, 120).await?;

    let after = admin(&db.pool, operation_id).await?;
    assert_ago(after.operation.created_at, secs(120));
    assert_eq!(after.operation.requested_at, after.operation.created_at);
    assert_eq!(after.operation.next_attempt_at, next_attempt_at);
    assert_eq!(after.operation.started_at, None);
    assert_eq!(after.claimed_at, None);
    let left = operations::remaining_deadline_secs(&db.pool, operation_id, 600)
        .await?
        .ok_or("missing")?;
    assert!((420..=480).contains(&left), "{left}");
    assert_eq!(stamps(&db.pool, other).await?, other_before);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operation_aged_and_due_ages_every_start_and_ends_the_backoff() -> TestResult {
    let db = pg_test_db().await?;
    let operation_id = backed_off(&db.pool).await?;
    let other = backed_off(&db.pool).await?;
    let claimed_at = admin(&db.pool, operation_id).await?.claimed_at;
    let other_before = stamps(&db.pool, other).await?;

    aged::operation_aged_and_due(&db.pool, operation_id, 90).await?;

    let after = admin(&db.pool, operation_id).await?;
    assert_ago(after.operation.created_at, secs(90));
    assert_eq!(after.operation.requested_at, after.operation.created_at);
    assert_eq!(after.operation.started_at, Some(after.operation.created_at));
    assert_ago(after.operation.next_attempt_at, secs(0));
    assert_eq!(after.claimed_at, claimed_at);
    assert_eq!(stamps(&db.pool, other).await?, other_before);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operation_first_claimed_secs_ago_ages_only_the_first_start() -> TestResult {
    let db = pg_test_db().await?;
    let operation_id = queued(&db.pool).await?;
    claim(&db.pool, operation_id).await?;
    let other = queued(&db.pool).await?;
    claim(&db.pool, other).await?;
    let before = admin(&db.pool, operation_id).await?;
    let other_before = stamps(&db.pool, other).await?;

    aged::operation_first_claimed_secs_ago(&db.pool, operation_id, 45).await?;

    let after = admin(&db.pool, operation_id).await?;
    assert_ago(after.operation.started_at.ok_or("never started")?, secs(45));
    assert_eq!(after.operation.created_at, before.operation.created_at);
    assert_eq!(after.claimed_at, before.claimed_at);
    // On the database clock alone: this read's `NOW()` is never earlier
    // than the fixture's.
    let since = operations::secs_since_first_claim(&db.pool, operation_id)
        .await?
        .ok_or("never started")?;
    assert!((45.0..55.0).contains(&since), "first claimed {since} s ago");
    assert_eq!(stamps(&db.pool, other).await?, other_before);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operation_first_claimed_now_keeps_its_creation() -> TestResult {
    let db = pg_test_db().await?;
    let operation_id = backed_off(&db.pool).await?;
    aged::operation_aged_and_due(&db.pool, operation_id, 3600).await?;
    let other = backed_off(&db.pool).await?;
    aged::operation_aged_and_due(&db.pool, other, 3600).await?;
    let other_before = stamps(&db.pool, other).await?;

    aged::operation_first_claimed_now(&db.pool, operation_id).await?;

    let after = row(&db.pool, operation_id).await?;
    assert_ago(after.created_at, secs(3600));
    assert_ago(after.started_at.ok_or("never started")?, secs(0));
    assert_eq!(after.requested_at, after.created_at);
    assert_eq!(stamps(&db.pool, other).await?, other_before);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn an_operation_is_kept_until_every_volume_release_it_lists_is_forgotten() -> TestResult {
    let db = pg_test_db().await?;
    let finished = queued(&db.pool).await?;
    let sandbox_id = target_of(&db.pool, finished).await?;
    make_delete(&db.pool, finished).await?;
    let page = [sandbox_id];
    let token = claim(&db.pool, finished).await?;
    assert!(
        operations::complete_claimed(&db.pool, finished, &token, "done", serde_json::json!({}))
            .await?
    );
    aged::operation_retention_ended(&db.pool, finished).await?;
    let id = finished.as_uuid();
    let [first, second] = [1, 2].map(Uuid::from_u128);
    let releases = [first, second].map(|volume_id| operations::VolumeRelease {
        volume_id,
        node_id: Uuid::from_u128(9),
        attachment_id: Uuid::from_u128(5),
    });

    operations::remember_volume_releases(&db.pool, id, sandbox_id, &releases).await?;
    let no_such_operation = Uuid::from_u128(7);
    assert!(
        operations::remember_volume_releases(&db.pool, no_such_operation, sandbox_id, &releases)
            .await
            .is_err()
    );
    // A list on an operation of another sandbox would never be found.
    assert!(
        operations::remember_volume_releases(&db.pool, id, SandboxId::new(), &releases)
            .await
            .is_err()
    );
    // A repeat of the delete reads fewer and must not drop one.
    operations::remember_volume_releases(&db.pool, id, sandbox_id, &releases[..1]).await?;
    assert_eq!(
        operations::volume_releases(&db.pool, seed_org(), &page, second).await?,
        [releases[1]]
    );
    assert!(operations::due_for_gc(&db.pool, 10).await?.is_empty());
    operations::forget_volume_releases(&db.pool, seed_org(), &page, first).await?;
    assert!(
        operations::volume_releases(&db.pool, seed_org(), &page, first)
            .await?
            .is_empty()
    );
    assert!(operations::due_for_gc(&db.pool, 10).await?.is_empty());
    operations::forget_volume_releases(&db.pool, seed_org(), &page, second).await?;
    assert_eq!(operations::due_for_gc(&db.pool, 10).await?, [id]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operation_retention_ended_makes_a_finished_operation_collectable() -> TestResult {
    let db = pg_test_db().await?;
    let finished = queued(&db.pool).await?;
    let token = claim(&db.pool, finished).await?;
    assert!(
        operations::complete_claimed(&db.pool, finished, &token, "done", serde_json::json!({}))
            .await?
    );
    let still_queued = queued(&db.pool).await?;
    let kept = queued(&db.pool).await?;
    let kept_token = claim(&db.pool, kept).await?;
    assert!(
        operations::complete_claimed(&db.pool, kept, &kept_token, "done", serde_json::json!({}))
            .await?
    );
    assert!(operations::due_for_gc(&db.pool, 10).await?.is_empty());

    aged::operation_retention_ended(&db.pool, finished).await?;
    aged::operation_retention_ended(&db.pool, still_queued).await?;

    assert_eq!(
        operations::due_for_gc(&db.pool, 10).await?,
        [finished.as_uuid()],
        "only the finished operation past its retention"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn operation_idempotency_record_expired_expires_only_that_record() -> TestResult {
    let db = pg_test_db().await?;
    let mut records = Vec::new();
    for idempotency_key in ["expired", "live"] {
        let operation_id = queued(&db.pool).await?;
        idempotency::insert_for_operation(
            &db.pool,
            Uuid::now_v7(),
            "native",
            key(idempotency_key),
            &"a".repeat(64),
            operation_id.as_uuid(),
            24,
        )
        .await?;
        records.push(operation_id);
    }
    let expired = *records.first().ok_or("no record")?;

    aged::operation_idempotency_record_expired(&db.pool, expired).await?;

    assert!(!live(&db.pool, "expired").await?);
    assert!(live(&db.pool, "live").await?);
    assert_eq!(recorded_keys(&db.pool).await?, ["expired", "live"]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn idempotency_record_expired_expires_only_that_key() -> TestResult {
    let db = pg_test_db().await?;
    reply(&db.pool, "expired").await?;
    reply(&db.pool, "live").await?;

    aged::idempotency_record_expired(&db.pool, seed_org(), "expired").await?;

    assert!(!live(&db.pool, "expired").await?);
    assert!(live(&db.pool, "live").await?);
    assert_eq!(recorded_keys(&db.pool).await?, ["expired", "live"]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn every_idempotency_record_expired_expires_them_all() -> TestResult {
    let db = pg_test_db().await?;
    reply(&db.pool, "first").await?;
    reply(&db.pool, "second").await?;

    aged::every_idempotency_record_expired(&db.pool).await?;

    assert!(!live(&db.pool, "first").await?);
    assert!(!live(&db.pool, "second").await?);
    assert_eq!(recorded_keys(&db.pool).await?, ["first", "second"]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn org_idempotency_records_created_601_seconds_ago_outlive_a_ten_minute_reservation()
-> TestResult {
    let db = pg_test_db().await?;
    reply(&db.pool, "reserved").await?;
    assert!(
        !reservation(&db.pool, "reserved", 10 * MINUTE)
            .await?
            .reservation_expired
    );

    aged::org_idempotency_records_created_601_seconds_ago(&db.pool, seed_org()).await?;

    let aged = reservation(&db.pool, "reserved", 10 * MINUTE).await?;
    assert!(aged.reservation_expired);
    assert_ago(aged.created_at, secs(601));
    assert!(
        !reservation(&db.pool, "reserved", 11 * MINUTE)
            .await?
            .reservation_expired
    );
    assert!(
        live(&db.pool, "reserved").await?,
        "the record has not expired"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn idempotency_records_created_an_hour_earlier_moves_only_that_key() -> TestResult {
    let db = pg_test_db().await?;
    reply(&db.pool, "earlier").await?;
    reply(&db.pool, "other").await?;
    let before = reservation(&db.pool, "earlier", MINUTE).await?.created_at;
    let other = reservation(&db.pool, "other", MINUTE).await?.created_at;

    aged::idempotency_records_created_an_hour_earlier(&db.pool, "earlier").await?;

    let after = reservation(&db.pool, "earlier", 59 * MINUTE).await?;
    assert_eq!(before - after.created_at, time::Duration::hours(1));
    assert!(after.reservation_expired);
    assert_eq!(
        reservation(&db.pool, "other", MINUTE).await?.created_at,
        other
    );
    assert!(
        live(&db.pool, "earlier").await?,
        "the record has not expired"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn retention_delete_without_recheck_deletes_only_expired_records() -> TestResult {
    let db = pg_test_db().await?;
    reply(&db.pool, "expired").await?;
    reply(&db.pool, "live").await?;
    aged::idempotency_record_expired(&db.pool, seed_org(), "expired").await?;

    other_release::retention_delete_without_recheck(&db.pool).await?;

    assert_eq!(recorded_keys(&db.pool).await?, ["live"]);
    Ok(())
}
