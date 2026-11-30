use pplx_space_accounts::{OrgId, UserId};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_public_api::{OperationId, OperationKind, OperationState, OperationTargetType};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use crate::operations;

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
