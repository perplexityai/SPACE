//! Store tests for [`WarmPoolStore::insert_warming_slot_tx`] and
//! [`WarmPoolStore::insert_warming_slot`] concurrency and eligibility guards.

use std::time::{Duration, Instant};

use pplx_space_db_test_fixtures::pg_test_db_with_max_connections;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    PoolError, TestResult, WarmPoolStore, default_shape, new_slot, postgres_fixture,
    seed_pool_config,
};
use crate::WarmingSlotRefusal;

async fn wait_for_config_row_lock_waiter(
    pool: &PgPool,
    task: &tokio::task::JoinHandle<crate::Result<crate::PoolSlot>>,
) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        assert!(
            !task.is_finished(),
            "insert_warming_slot finished before blocking on kubernetes_pool_configs row lock"
        );
        let waiting: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND pid <> pg_backend_pid()
                   AND wait_event_type = 'Lock'
                   AND state = 'active'
             )"
        ))
        .fetch_one(pool)
        .await?;
        if waiting {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    Err("timed out waiting for insert_warming_slot to block on pool config lock".into())
}

#[tokio::test(flavor = "current_thread")]
async fn insert_warming_slot_refuses_after_concurrent_disable_config() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let (pool, store) = (&db.pool, WarmPoolStore::new(Db::from(db.pool.clone())));
    let template = TemplateName::parse("seed")?;
    let (rel_id, cfg_id, content_hash) = seed_pool_config(pool, 0x71).await?;
    let (vcpu, memory) = default_shape()?;

    let mut disable_tx = pool.begin().await?;
    let disabled = WarmPoolStore::disable_config(&mut *disable_tx, cfg_id).await?;
    assert!(disabled.is_some());

    let store_clone = store.clone();
    let template_clone = template.clone();
    let insert_task = tokio::spawn(async move {
        let mut spec = new_slot(
            cfg_id,
            rel_id,
            &template_clone,
            content_hash,
            vcpu,
            memory,
            "space-sbx-race-disable-g1",
        );
        spec.reserved_sandbox_id = SandboxId::new();
        store_clone.insert_warming_slot(spec).await
    });

    wait_for_config_row_lock_waiter(pool, &insert_task).await?;
    disable_tx.commit().await?;

    let err = insert_task
        .await?
        .expect_err("insert must be refused after concurrent disable_config commits");
    assert!(
        matches!(
            err,
            PoolError::WarmingSlotRefused {
                config_id,
                reason: WarmingSlotRefusal::ConfigDisabled,
            } if config_id == cfg_id
        ),
        "unexpected error: {err:?}"
    );
    assert!(store.open_slots(cfg_id).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn insert_warming_slot_refuses_after_concurrent_encryptable_flip() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let (pool, store) = (&db.pool, WarmPoolStore::new(Db::from(db.pool.clone())));
    let template = TemplateName::parse("seed")?;
    let (rel_id, cfg_id, content_hash) = seed_pool_config(pool, 0x72).await?;
    let (vcpu, memory) = default_shape()?;

    let mut flip_tx = pool.begin().await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_configs
         SET encryptable = TRUE,
             updated_at = NOW()
         WHERE id = $1"
    ))
    .bind(cfg_id)
    .execute(&mut *flip_tx)
    .await?;

    let store_clone = store.clone();
    let template_clone = template.clone();
    let insert_task = tokio::spawn(async move {
        let mut spec = new_slot(
            cfg_id,
            rel_id,
            &template_clone,
            content_hash,
            vcpu,
            memory,
            "space-sbx-race-encryptable-g1",
        );
        spec.reserved_sandbox_id = SandboxId::new();
        store_clone.insert_warming_slot(spec).await
    });

    wait_for_config_row_lock_waiter(pool, &insert_task).await?;
    flip_tx.commit().await?;

    let err = insert_task
        .await?
        .expect_err("insert must be refused after concurrent encryptable = true commits");
    assert!(
        matches!(
            err,
            PoolError::WarmingSlotRefused {
                config_id,
                reason: WarmingSlotRefusal::ConfigEncryptable,
            } if config_id == cfg_id
        ),
        "unexpected error: {err:?}"
    );
    assert!(store.open_slots(cfg_id).await?.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn insert_warming_slot_enforces_max_warming_slots_and_missing_config() -> TestResult {
    let fixture = postgres_fixture().await?;
    let (pool, store) = (&fixture.pool, &fixture.store);
    let template = TemplateName::parse("seed")?;
    let (rel_id, cfg_id, content_hash) = seed_pool_config(pool, 0x73).await?;
    let (vcpu, memory) = default_shape()?;

    sqlx::query(sql!(
        "UPDATE kubernetes_pool_configs
         SET max_warming_slots = 1
         WHERE id = $1"
    ))
    .bind(cfg_id)
    .execute(pool)
    .await?;

    let first = {
        let store_clone = store.clone();
        let template_clone = template.clone();
        tokio::spawn(async move {
            let mut spec = new_slot(
                cfg_id,
                rel_id,
                &template_clone,
                content_hash,
                vcpu,
                memory,
                "space-sbx-cap-1-g1",
            );
            spec.reserved_sandbox_id = SandboxId::new();
            store_clone.insert_warming_slot(spec).await
        })
    };
    let second = {
        let store_clone = store.clone();
        let template_clone = template.clone();
        tokio::spawn(async move {
            let mut spec = new_slot(
                cfg_id,
                rel_id,
                &template_clone,
                content_hash,
                vcpu,
                memory,
                "space-sbx-cap-2-g1",
            );
            spec.reserved_sandbox_id = SandboxId::new();
            store_clone.insert_warming_slot(spec).await
        })
    };

    let (r1, r2) = tokio::join!(first, second);
    let results = [r1?, r2?];
    let ok_count = results.iter().filter(|r| r.is_ok()).count();
    let cap_refusals = results
        .iter()
        .filter(|r| {
            matches!(
                r,
                Err(PoolError::WarmingSlotRefused {
                    config_id,
                    reason: WarmingSlotRefusal::MaxWarmingSlotsReached,
                }) if *config_id == cfg_id
            )
        })
        .count();
    assert_eq!(
        ok_count, 1,
        "expected exactly one slot inserted: {results:?}"
    );
    assert_eq!(
        cap_refusals, 1,
        "expected exactly one max_warming_slots refusal: {results:?}"
    );
    assert_eq!(store.open_slots(cfg_id).await?.len(), 1);

    let missing_id = Uuid::now_v7();
    let mut missing_spec = new_slot(
        missing_id,
        rel_id,
        &template,
        content_hash,
        vcpu,
        memory,
        "space-sbx-missing-cfg-g1",
    );
    missing_spec.reserved_sandbox_id = SandboxId::new();
    let err = store
        .insert_warming_slot(missing_spec)
        .await
        .expect_err("missing config must be refused");
    assert!(
        matches!(
            err,
            PoolError::WarmingSlotRefused {
                config_id,
                reason: WarmingSlotRefusal::ConfigNotFound,
            } if config_id == missing_id
        ),
        "unexpected error: {err:?}"
    );
    Ok(())
}
