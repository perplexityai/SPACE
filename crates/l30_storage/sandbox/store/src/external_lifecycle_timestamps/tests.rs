use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, try_pg_test_db};
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::Duration;

use super::{record_external_activated, record_external_stopped};
use crate::action_stamp::{ActionStamp, StartSubstrate, stamp_action_lifecycle};
use crate::get;

async fn insert_sandbox(pool: &PgPool, lifecycle: &str) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    sqlx::query(sql!(
        "INSERT INTO sandboxes
            (id, user_id, org_id, managed_by, lifecycle, placement, template_id,
             network_policy_generation)
         VALUES ($1, $2, $3, $4, $5, 'unplaced', 'tmpl-ext-ts-test', 1)"
    ))
    .bind(id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(SubstrateKind::Space)
    .bind(lifecycle)
    .execute(pool)
    .await?;
    Ok(id)
}

#[tokio::test(flavor = "current_thread")]
async fn new_sandbox_starts_with_null_external_timestamps_and_internal_stamps_leave_them_null()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "started").await?;

    let initial = get(pool, id).await?.expect("inserted sandbox");
    assert_eq!(initial.last_external_stopped_at, None);
    assert_eq!(initial.last_external_activated_at, None);

    // Internal action stamps (shared controller/campaign/drain paths) must not
    // touch either external lifecycle timestamp.
    assert!(stamp_action_lifecycle(pool, id, ActionStamp::Stop).await?);
    assert!(
        stamp_action_lifecycle(
            pool,
            id,
            ActionStamp::Start(StartSubstrate::LeavesSuspended)
        )
        .await?
    );

    let after_internal = get(pool, id).await?.expect("sandbox still exists");
    assert_eq!(after_internal.last_external_stopped_at, None);
    assert_eq!(after_internal.last_external_activated_at, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn record_external_stopped_and_activated_advance_monotonically_without_touching_lifecycle_changed_at()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let id = insert_sandbox(pool, "stopped").await?;
    let initial = get(pool, id).await?.expect("inserted sandbox");

    assert!(record_external_stopped(pool, id).await?);
    let after_first_stop = get(pool, id).await?.expect("sandbox exists");
    let first_stop = after_first_stop
        .last_external_stopped_at
        .expect("first external stop stamped");
    assert_eq!(after_first_stop.last_external_activated_at, None);
    assert_eq!(
        after_first_stop.lifecycle_changed_at,
        initial.lifecycle_changed_at
    );

    // Repeated stop on an already-stopped sandbox advances monotonically.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    assert!(record_external_stopped(pool, id).await?);
    let after_second_stop = get(pool, id).await?.expect("sandbox exists");
    let second_stop = after_second_stop
        .last_external_stopped_at
        .expect("second external stop stamped");
    assert!(
        second_stop >= first_stop,
        "repeated stop must not move backward: first={first_stop}, second={second_stop}"
    );
    assert_eq!(after_second_stop.last_external_activated_at, None);

    // Recording activation leaves last_external_stopped_at intact.
    assert!(record_external_activated(pool, id).await?);
    let after_activate = get(pool, id).await?.expect("sandbox exists");
    let first_activate = after_activate
        .last_external_activated_at
        .expect("external activation stamped");
    assert_eq!(after_activate.last_external_stopped_at, Some(second_stop));
    assert_eq!(
        after_activate.lifecycle_changed_at,
        initial.lifecycle_changed_at
    );

    // Neither column moves backward when an existing value is already ahead of
    // the database clock (e.g. concurrent newer writer or clock skew).
    let future_stop = second_stop + Duration::hours(1);
    let future_activate = first_activate + Duration::hours(2);
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET last_external_stopped_at = $2,
                last_external_activated_at = $3
          WHERE id = $1"
    ))
    .bind(id)
    .bind(future_stop)
    .bind(future_activate)
    .execute(pool)
    .await?;

    assert!(record_external_stopped(pool, id).await?);
    assert!(record_external_activated(pool, id).await?);
    let after_future = get(pool, id).await?.expect("sandbox exists");
    assert_eq!(after_future.last_external_stopped_at, Some(future_stop));
    assert_eq!(
        after_future.last_external_activated_at,
        Some(future_activate)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn record_external_timestamps_return_false_for_missing_sandbox() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let missing = SandboxId::new();
    assert!(!record_external_stopped(&db.pool, missing).await?);
    assert!(!record_external_activated(&db.pool, missing).await?);
    Ok(())
}
