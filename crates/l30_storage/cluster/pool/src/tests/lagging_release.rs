//! Store tests for [`WarmPoolStore::release_lagging_claimed_slot`] and
//! [`WarmPoolStore::fence_stale_unbound_claimed_slot_for_delete`].

use std::time::Duration;

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use uuid::Uuid;

use super::{
    TestResult, WarmPoolStore, default_shape, new_slot, postgres_fixture, seed_pool_config,
};

#[tokio::test(flavor = "current_thread")]
async fn release_lagging_claimed_slot_rotates_ready_at_and_guards_claim_id() -> TestResult {
    let fixture = postgres_fixture().await?;
    let (pool, store) = (&fixture.pool, &fixture.store);
    let template = TemplateName::parse("seed")?;
    let (rel_id, cfg_id, content_hash) = seed_pool_config(pool, 0x41).await?;
    let (vcpu, memory) = default_shape()?;

    let insert_slot = async |pod_name: &'static str| -> TestResult<_> {
        let sandbox_id = SandboxId::new();
        let mut spec = new_slot(
            cfg_id,
            rel_id,
            &template,
            content_hash,
            vcpu,
            memory,
            pod_name,
        );
        spec.reserved_sandbox_id = sandbox_id;
        Ok((sandbox_id, store.insert_warming_slot(spec).await?))
    };
    let (lag_sbx, lagging) = insert_slot("space-sbx-lagging-g1").await?;
    let (set_sbx, settled) = insert_slot("space-sbx-settled-g1").await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'ready',
             ready_at = CASE id WHEN $1 THEN NOW() - INTERVAL '10s' ELSE NOW() - INTERVAL '5s' END,
             pod_uid = CASE id WHEN $1 THEN 'uid-lagging' ELSE 'uid-settled' END,
             pod_ip = '10.90.0.10',
             k8s_node_name = 'worker-1'
         WHERE id IN ($1, $2)"
    ))
    .bind(lagging.id)
    .bind(settled.id)
    .execute(pool)
    .await?;

    let claim_next = async |claim_id: Uuid| -> TestResult<Uuid> {
        let mut tx = pool.begin().await?;
        let slot = WarmPoolStore::claim_ready_slot(
            &mut *tx, rel_id, vcpu, memory, "space", claim_id, false,
        )
        .await?
        .expect("ready slot available");
        tx.commit().await?;
        Ok(slot.id)
    };
    let slot_state = async |slot_id: Uuid| -> TestResult<(String, Option<Uuid>)> {
        let q = sql!("SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1");
        Ok(sqlx::query_as(q).bind(slot_id).fetch_one(pool).await?)
    };

    let claim_1 = Uuid::now_v7();
    assert_eq!(claim_next(claim_1).await?, lagging.id);

    // Losing guards: wrong claim_id, wrong reserved_sandbox_id, unclaimed row, or materialized/legacy sandbox row.
    assert!(
        !store
            .release_lagging_claimed_slot(Uuid::now_v7(), lag_sbx)
            .await?
    );
    assert!(
        !store
            .release_lagging_claimed_slot(claim_1, SandboxId::new())
            .await?
    );
    assert!(!store.release_lagging_claimed_slot(claim_1, set_sbx).await?);
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, managed_by, lifecycle, placement,
             template_id, content_hash, vcpu, memory_mib, network_policy_generation
         ) VALUES (
             $1, '00000000-0000-0000-0000-000000000010', '00000000-0000-0000-0000-000000000001',
             'k8s', 'creating', 'on_node', 'seed', $2, 2, 1024, 1
         )"
    ))
    .bind(lag_sbx)
    .bind(content_hash.to_string())
    .execute(pool)
    .await?;
    assert!(!store.release_lagging_claimed_slot(claim_1, lag_sbx).await?);
    sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
        .bind(lag_sbx)
        .execute(pool)
        .await?;
    assert_eq!(
        slot_state(lagging.id).await?,
        ("claimed".into(), Some(claim_1))
    );

    // Winning guard rotates ready_at behind settled ready slots; bound rows reject release.
    assert!(store.release_lagging_claimed_slot(claim_1, lag_sbx).await?);
    let claim_2 = Uuid::now_v7();
    assert_eq!(claim_next(claim_2).await?, settled.id);
    let mut bind_tx = pool.begin().await?;
    assert!(WarmPoolStore::bind_claimed_slot(&mut *bind_tx, claim_2, set_sbx).await?);
    bind_tx.commit().await?;
    assert!(!store.release_lagging_claimed_slot(claim_2, set_sbx).await?);
    assert_eq!(
        slot_state(settled.id).await?,
        ("bound".into(), Some(claim_2))
    );

    // Reaper fence skips contended rows (`SKIP LOCKED`), then clears claim_id (blocking release/bind) while staying retryable.
    let claim_3 = Uuid::now_v7();
    assert_eq!(claim_next(claim_3).await?, lagging.id);
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots SET claimed_at = NOW() - INTERVAL '10m' WHERE id = $1"
    ))
    .bind(lagging.id)
    .execute(pool)
    .await?;
    let mut contended_tx = pool.begin().await?;
    sqlx::query(sql!(
        "SELECT id FROM kubernetes_pool_slots WHERE id = $1 FOR UPDATE"
    ))
    .bind(lagging.id)
    .fetch_one(&mut *contended_tx)
    .await?;
    assert!(
        !tokio::time::timeout(
            Duration::from_secs(2),
            store.fence_stale_unbound_claimed_slot_for_delete(lagging.id, Duration::from_secs(300)),
        )
        .await??
    );
    contended_tx.rollback().await?;
    assert_eq!(
        slot_state(lagging.id).await?,
        ("claimed".into(), Some(claim_3))
    );
    assert!(
        store
            .fence_stale_unbound_claimed_slot_for_delete(lagging.id, Duration::from_secs(300))
            .await?
    );
    assert!(!store.release_lagging_claimed_slot(claim_3, lag_sbx).await?);
    assert!(!store.release_claimed_slot(claim_3, lag_sbx).await?);
    let mut late_bind = pool.begin().await?;
    assert!(!WarmPoolStore::bind_claimed_slot(&mut *late_bind, claim_3, lag_sbx).await?);
    late_bind.rollback().await?;
    assert_eq!(slot_state(lagging.id).await?, ("claimed".into(), None));
    assert!(
        store
            .fence_stale_unbound_claimed_slot_for_delete(lagging.id, Duration::from_secs(300))
            .await?
    );

    // Duration::MAX clamps without overflowing Postgres interval arithmetic (SQLSTATE 22008).
    assert!(
        store
            .recently_disabled_configs(Duration::MAX)
            .await?
            .configs
            .is_empty()
    );
    assert!(
        store
            .stale_unbound_claimed_slots(Duration::MAX, 10)
            .await?
            .is_empty()
    );
    assert!(
        !store
            .fence_stale_unbound_claimed_slot_for_delete(lagging.id, Duration::MAX)
            .await?
    );
    Ok(())
}
