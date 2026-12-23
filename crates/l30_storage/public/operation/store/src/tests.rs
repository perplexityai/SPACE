use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_public_api::{OperationId, OperationKind, OperationState, OperationTargetType};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use crate::{idempotency, operations, test_support};

mod guarded;

pub(super) const SEED_ORG: &str = "00000000-0000-0000-0000-000000000001";
pub(super) const SEED_USER: &str = "00000000-0000-0000-0000-000000000010";

pub(super) fn seed_org() -> TestResult<OrgId> {
    Ok(OrgId::from_uuid(Uuid::parse_str(SEED_ORG)?))
}

pub(super) async fn insert_queued(
    pool: &sqlx::PgPool,
    kind: OperationKind,
    target_id: &str,
) -> TestResult<OperationId> {
    let operation_id = OperationId::new();
    operations::insert(
        pool,
        operations::NewOperation {
            operation_id,
            org_id: seed_org()?,
            actor_user_id: Some(UserId::from_uuid(Uuid::parse_str(SEED_USER)?)),
            api_product: "native",
            kind,
            target_type: Some(&OperationTargetType::Sandbox),
            target_id: Some(target_id),
            payload_json: serde_json::json!({}),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    Ok(operation_id)
}

#[tokio::test(flavor = "current_thread")]
async fn an_operation_is_active_only_until_it_finishes() -> TestResult {
    let db = pg_test_db().await?;
    let target = format!("sbx_{}", Uuid::now_v7());
    let operation_id = insert_queued(&db.pool, OperationKind::CreateSandbox, &target).await?;
    assert!(operations::is_active(&db.pool, operation_id).await?);

    let mut tx = db.pool.begin().await?;
    operations::cancel_superseded_create(
        &mut *tx,
        operation_id,
        "superseded",
        "operation_failed",
        serde_json::json!({}),
    )
    .await?;
    tx.commit().await?;
    assert!(!operations::is_active(&db.pool, operation_id).await?);
    assert!(!operations::is_active(&db.pool, OperationId::new()).await?);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn another_operation_on_the_sandbox_counts_unless_its_kind_is_outside_the_queue() -> TestResult
{
    let db = pg_test_db().await?;
    let org_id = seed_org()?;
    let target = format!("sbx_{}", Uuid::now_v7());
    let resume = insert_queued(&db.pool, OperationKind::ResumeSandbox, &target).await?;
    assert!(
        !operations::other_active_on_sandbox(
            &db.pool,
            org_id,
            &target,
            &[OperationKind::ForkSandbox],
            resume,
        )
        .await?,
        "the operation itself does not count"
    );

    insert_queued(&db.pool, OperationKind::ForkSandbox, &target).await?;
    assert!(
        !operations::other_active_on_sandbox(
            &db.pool,
            org_id,
            &target,
            &[OperationKind::ForkSandbox],
            resume,
        )
        .await?,
        "a fork is outside the sandbox's queue"
    );
    assert!(
        operations::other_active_on_sandbox(&db.pool, org_id, &target, &[], resume).await?,
        "with no kinds outside the queue, the fork counts"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn the_backlog_counts_queued_and_running_operations_by_kind() -> TestResult {
    let db = pg_test_db().await?;
    let first = insert_queued(
        &db.pool,
        OperationKind::CreateSandbox,
        &format!("sbx_{}", Uuid::now_v7()),
    )
    .await?;
    insert_queued(
        &db.pool,
        OperationKind::CreateSandbox,
        &format!("sbx_{}", Uuid::now_v7()),
    )
    .await?;
    let running = insert_queued(
        &db.pool,
        OperationKind::WakeSandbox,
        &format!("sbx_{}", Uuid::now_v7()),
    )
    .await?;
    let finished = insert_queued(
        &db.pool,
        OperationKind::CreateSandbox,
        &format!("sbx_{}", Uuid::now_v7()),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE public_operations SET requested_at = NOW() - INTERVAL '90 seconds'
         WHERE operation_id = $1"
    ))
    .bind(first.as_uuid())
    .execute(&db.pool)
    .await?;
    let mut tx = db.pool.begin().await?;
    operations::claim_created(&mut *tx, running, "claim").await?;
    operations::cancel_superseded_create(
        &mut *tx,
        finished,
        "superseded",
        "operation_failed",
        serde_json::json!({}),
    )
    .await?;
    tx.commit().await?;

    let mut rows: Vec<_> = operations::backlog(&db.pool)
        .await?
        .into_iter()
        .map(|row| (row.kind, row.state, row.operations, row.oldest_age_secs))
        .collect();
    rows.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    let [
        (create, create_state, creates, oldest),
        (wake, wake_state, wakes, _),
    ] = &rows[..]
    else {
        panic!("one group per kind and state: {rows:?}");
    };
    assert_eq!(
        (create.as_str(), create_state.as_str(), *creates),
        ("create_sandbox", "queued", 2)
    );
    assert!((90.0..120.0).contains(oldest), "{oldest}");
    assert_eq!(
        (wake.as_str(), wake_state.as_str(), *wakes),
        ("wake_sandbox", "running", 1)
    );
    Ok(())
}

/// The admin reads carry the operation's `claimed_at`, `None` until a claim
/// stamps it.
#[tokio::test(flavor = "current_thread")]
async fn the_admin_reads_carry_claimed_at() -> TestResult {
    let db = pg_test_db().await?;
    let target = format!("sbx_{}", Uuid::now_v7());
    let operation_id = insert_queued(&db.pool, OperationKind::CreateSandbox, &target).await?;
    let admin = operations::fetch_admin(&db.pool, operation_id)
        .await?
        .expect("the inserted operation");
    assert_eq!(admin.claimed_at, None);

    let claimed_at = time::OffsetDateTime::from_unix_timestamp(1_900_000_000)?;
    sqlx::query(sql!(
        "UPDATE public_operations SET claimed_at = $2 WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .bind(claimed_at)
    .execute(&db.pool)
    .await?;

    let admin = operations::fetch_admin(&db.pool, operation_id)
        .await?
        .expect("the inserted operation");
    assert_eq!(admin.claimed_at, Some(claimed_at));
    let listed = operations::list_admin(
        &db.pool,
        operations::AdminOperationFilter {
            org_id: Some(seed_org()?),
            state: None,
            kind: None,
            target_type: None,
            target_ids: Some(vec![target]),
            limit: 10,
        },
    )
    .await?;
    assert_eq!(
        listed.iter().map(|row| row.claimed_at).collect::<Vec<_>>(),
        [Some(claimed_at)]
    );
    Ok(())
}

/// With finished operations the bulk of the table, as retention keeps them
/// for days, the backlog reads an index on `state` rather than scanning the
/// table. 5,000 finished rows are fewer than `ANALYZE` samples, so the
/// statistics and the plan are the same on every run.
#[tokio::test(flavor = "current_thread")]
async fn the_backlog_reads_a_state_index_not_the_table() -> TestResult {
    let db = pg_test_db().await?;
    sqlx::query(sql!(
        "INSERT INTO public_operations (operation_id, org_id, kind, state)
         SELECT gen_random_uuid(), $1, 'create_sandbox',
                (ARRAY['succeeded', 'failed', 'canceled', 'expired'])[1 + n % 4]
           FROM generate_series(1, 5000) AS n"
    ))
    .bind(seed_org()?)
    .execute(&db.pool)
    .await?;
    for _ in 0..5 {
        insert_queued(
            &db.pool,
            OperationKind::CreateSandbox,
            &format!("sbx_{}", Uuid::now_v7()),
        )
        .await?;
    }
    sqlx::query(sql!("VACUUM ANALYZE public_operations"))
        .execute(&db.pool)
        .await?;

    let explain = format!("EXPLAIN {}", operations::BACKLOG);
    let plan: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(explain))
        .bind(OperationState::Queued.as_str())
        .bind(OperationState::Running.as_str())
        .fetch_all(&db.pool)
        .await?;
    let plan = plan.join("\n");
    assert!(
        !plan.contains("Seq Scan"),
        "the backlog scans the table:\n{plan}"
    );
    Ok(())
}

/// `stored_payload` reads back the payload an insert stored, unchanged by
/// the claim that returns it, and nothing for an unknown operation.
#[tokio::test(flavor = "current_thread")]
async fn the_stored_payload_is_the_one_the_insert_wrote() -> TestResult {
    let db = pg_test_db().await?;
    let payload = serde_json::json!({
        "node_pool": "pool-a",
        "sandbox": {"env": {"KEY": "value"}},
    });
    let operation_id = OperationId::new();
    operations::insert(
        &db.pool,
        operations::NewOperation {
            operation_id,
            org_id: seed_org()?,
            actor_user_id: None,
            api_product: "native",
            kind: OperationKind::CreateSandbox,
            target_type: Some(&OperationTargetType::Sandbox),
            target_id: Some(&format!("sbx_{}", Uuid::now_v7())),
            payload_json: payload.clone(),
            gc_after_days: 7,
            traceparent: None,
        },
    )
    .await?;
    assert_eq!(
        test_support::stored_payload(&db.pool, operation_id).await?,
        Some(payload.clone())
    );

    let mut tx = db.pool.begin().await?;
    let claimed = operations::claim_created(&mut *tx, operation_id, "claim").await?;
    tx.commit().await?;
    assert_eq!(claimed.payload_json, payload);
    assert_eq!(
        test_support::stored_payload(&db.pool, operation_id).await?,
        Some(payload)
    );
    assert_eq!(
        test_support::stored_payload(&db.pool, OperationId::new()).await?,
        None
    );
    Ok(())
}

/// `claim_generation` reads the generation each claim returns, starting
/// from an unclaimed operation's, keeps it through a requeue that refunds
/// the claim's attempt, and reads nothing for an unknown operation.
#[tokio::test(flavor = "current_thread")]
async fn the_claim_generation_is_the_one_the_claim_returned() -> TestResult {
    let db = pg_test_db().await?;
    let target = format!("sbx_{}", Uuid::now_v7());
    let operation_id = insert_queued(&db.pool, OperationKind::CreateSandbox, &target).await?;
    assert_eq!(
        test_support::claim_generation(&db.pool, operation_id).await?,
        Some(0)
    );

    let mut tx = db.pool.begin().await?;
    let first = operations::claim_created(&mut *tx, operation_id, "claim").await?;
    tx.commit().await?;
    assert_eq!(
        test_support::claim_generation(&db.pool, operation_id).await?,
        Some(first.claim_generation)
    );

    // The requeue refunds the attempt and keeps the generation, so from
    // here on the two counters differ.
    assert!(
        operations::requeue_claimed(
            &db.pool,
            operation_id,
            "claim",
            operations::Requeue {
                progress_message: "requeued",
                retry_after_secs: 0.0,
                count_attempt: false,
                undo_first_start: false,
            },
        )
        .await?
    );
    let mut tx = db.pool.begin().await?;
    let second = operations::claim_created(&mut *tx, operation_id, "claim").await?;
    tx.commit().await?;
    assert_eq!((second.attempts, second.claim_generation), (1, 2));
    assert_eq!(
        test_support::claim_generation(&db.pool, operation_id).await?,
        Some(2)
    );
    assert_eq!(
        test_support::claim_generation(&db.pool, OperationId::new()).await?,
        None
    );
    Ok(())
}

/// `idempotency_keys` lists every record the inserts wrote, expired ones
/// included, in org, path template and key order.
#[tokio::test(flavor = "current_thread")]
async fn the_idempotency_keys_are_every_recorded_key() -> TestResult {
    let db = pg_test_db().await?;
    assert_eq!(test_support::idempotency_keys(&db.pool).await?, []);

    let org_id = seed_org()?;
    let target = format!("sbx_{}", Uuid::now_v7());
    // Inserted out of order, the first one already expired, and one under
    // another product and method.
    for (path_template, idempotency_key, ttl_hours, api_product, method) in [
        (
            "/v1/sandboxes/{sandbox_id}/wake",
            "key-b",
            -1,
            "native",
            "POST",
        ),
        ("/v1/sandboxes", "key-c", 24, "admin", "DELETE"),
        (
            "/v1/sandboxes/{sandbox_id}/wake",
            "key-a",
            24,
            "native",
            "POST",
        ),
    ] {
        let operation_id = insert_queued(&db.pool, OperationKind::WakeSandbox, &target).await?;
        idempotency::insert_for_operation(
            &db.pool,
            Uuid::now_v7(),
            api_product,
            idempotency::IdempotencyKeyRef {
                org_id,
                method,
                path_template,
                idempotency_key,
            },
            &"f".repeat(64),
            operation_id.as_uuid(),
            ttl_hours,
        )
        .await?;
    }

    let key = |path_template: &str, idempotency_key: &str| test_support::StoredIdempotencyKey {
        org_id,
        path_template: path_template.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
    };
    assert_eq!(
        test_support::idempotency_keys(&db.pool).await?,
        [
            key("/v1/sandboxes", "key-c"),
            key("/v1/sandboxes/{sandbox_id}/wake", "key-a"),
            key("/v1/sandboxes/{sandbox_id}/wake", "key-b"),
        ]
    );
    Ok(())
}

/// `delete_expired_and_lock_live` splits a record's life at its expiry: a
/// record that expires exactly at `NOW()` has expired, so it is deleted and
/// is not read as live, like one that expired a microsecond before, and one
/// that expires a microsecond after is read as live and kept. The records
/// are written, moved and read in one transaction, where `NOW()` is the
/// transaction's start and does not move, so the test waits for nothing.
#[tokio::test(flavor = "current_thread")]
async fn a_record_that_expires_exactly_now_is_deleted_and_not_read_as_live() -> TestResult {
    const KEYS: [&str; 3] = ["before-now", "at-now", "after-now"];
    let db = pg_test_db().await?;
    let org_id = seed_org()?;
    let key = |idempotency_key: &'static str| idempotency::IdempotencyKeyRef {
        org_id,
        method: "POST",
        path_template: "/v1/test",
        idempotency_key,
    };

    let mut tx = db.pool.begin().await?;
    for idempotency_key in KEYS {
        idempotency::insert_for_response_with_ttl(
            &mut *tx,
            Uuid::now_v7(),
            "native",
            key(idempotency_key),
            &"f".repeat(64),
            &serde_json::Value::from(idempotency_key),
            24,
        )
        .await?;
    }
    let moved = sqlx::query(sql!(
        "UPDATE public_idempotency_records AS r
         SET expires_at = NOW() + shift.micros * INTERVAL '1 microsecond'
         FROM (VALUES ('before-now', -1), ('at-now', 0), ('after-now', 1))
             AS shift (idempotency_key, micros)
         WHERE r.idempotency_key = shift.idempotency_key"
    ))
    .execute(&mut *tx)
    .await?;
    assert_eq!(moved.rows_affected(), 3, "each record gets its expiry");

    let mut read_as_live = Vec::new();
    for idempotency_key in KEYS {
        let live =
            idempotency::delete_expired_and_lock_live(&mut *tx, "native", key(idempotency_key))
                .await?;
        read_as_live.push(live.and_then(|record| record.response_json));
    }
    assert_eq!(
        read_as_live,
        [None, None, Some(serde_json::Value::from("after-now"))],
        "only the record that expires after NOW() is read as live"
    );
    assert_eq!(
        test_support::idempotency_keys(&mut *tx).await?,
        [test_support::StoredIdempotencyKey {
            org_id,
            path_template: "/v1/test".to_owned(),
            idempotency_key: "after-now".to_owned(),
        }],
        "the two expired records are deleted and the live one is kept"
    );
    tx.rollback().await?;
    Ok(())
}

/// `advisory_lock_key` gives the values that the operation engine's private
/// copy is pinned to (`public_operations::golden_tests` there), for the same
/// org and keys, so a writer that uses either takes the same lock. Do not
/// update a literal: a changed value splits one key's writers across locks.
#[test]
fn advisory_lock_key_keeps_the_engines_values() {
    let org_id = OrgId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0011));
    for (api_product, method, path_template, idempotency_key, expected) in [
        (
            "native",
            "POST",
            "/sandboxes/{sandboxID}/fork",
            "fork-retry-1",
            4_471_225_230_367_618_515_i64,
        ),
        (
            "admin",
            "POST",
            "/v1/sandboxes/{sandbox_id}:force-delete",
            "admin-delete-1",
            -8_554_937_569_431_419_415,
        ),
        (
            "native",
            "PATCH",
            "/v1/sandboxes/{sandbox_id}",
            "update-1",
            2_625_690_112_213_087_607,
        ),
    ] {
        let key = idempotency::IdempotencyKeyRef {
            org_id,
            method,
            path_template,
            idempotency_key,
        };
        assert_eq!(
            idempotency::advisory_lock_key(api_product, &key),
            expected,
            "{api_product} {method} {path_template} {idempotency_key}"
        );
    }
}

/// `advisory_lock_key` against values computed outside Rust by a second
/// implementation of the documented recipe. Each literal is the first 8 bytes,
/// read as a big-endian i64, of SHA-256 over the org id's 16 UUID bytes, then
/// a 0x00 byte and the UTF-8 bytes of each of the product, method, path
/// template and key, in that order. Covers the volumes routes, a second org,
/// a tab, an empty key, and two inputs that collide if a separator is dropped.
/// Pure: no database.
#[test]
fn advisory_lock_key_matches_a_second_implementation() {
    let o1 = OrgId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0011));
    let o2 = OrgId::from_uuid(Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0022));
    let cases: [(OrgId, &str, &str, &str, &str, i64); 7] = [
        (
            o1,
            "native",
            "POST",
            "/v1/volumes",
            "vol-create-1",
            4_787_455_101_407_048_306,
        ),
        (
            o2,
            "admin",
            "DELETE",
            "/v1/volumes/{volume_id}",
            "del 1\t",
            -534_549_023_979_019_965,
        ),
        (o1, "native", "POST", "/x", "yz", 720_099_506_201_852_997),
        (o1, "native", "POST", "/xy", "z", 7_050_679_365_940_992_996),
        (
            o1,
            "native",
            "POST",
            "/v1/volumes",
            "",
            5_319_709_173_151_236_037,
        ),
        (
            o1,
            "Native",
            "POST",
            "/v1/volumes",
            "vol-create-1",
            5_896_343_806_589_354_274,
        ),
        (
            o1,
            "native",
            "post",
            "/v1/volumes",
            "vol-create-1",
            -3_782_329_182_317_167_760,
        ),
    ];
    for (org_id, api_product, method, path_template, idempotency_key, expected) in cases {
        let key = idempotency::IdempotencyKeyRef {
            org_id,
            method,
            path_template,
            idempotency_key,
        };
        assert_eq!(
            idempotency::advisory_lock_key(api_product, &key),
            expected,
            "{api_product} {method} {path_template} {idempotency_key:?}"
        );
    }
}
