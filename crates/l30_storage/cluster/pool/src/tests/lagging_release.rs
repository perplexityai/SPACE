//! Store tests for [`WarmPoolStore::release_lagging_claimed_slot`].

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use uuid::Uuid;

use super::{
    NewPoolSlot, TestResult, WarmPoolStore, default_shape, new_slot, postgres_fixture,
    seed_pool_config,
};

#[tokio::test(flavor = "current_thread")]
async fn release_lagging_claimed_slot_rotates_ready_at_and_guards_claim_id() -> TestResult {
    let fixture = postgres_fixture().await?;
    let template = TemplateName::parse("seed")?;
    let (template_release_id, config_id, content_hash) =
        seed_pool_config(&fixture.pool, 0x41).await?;
    let (vcpu, memory) = default_shape()?;

    let lagging_sandbox_id = SandboxId::new();
    let settled_sandbox_id = SandboxId::new();
    let lagging = fixture
        .store
        .insert_warming_slot(NewPoolSlot {
            reserved_sandbox_id: lagging_sandbox_id,
            ..new_slot(
                config_id,
                template_release_id,
                &template,
                content_hash,
                vcpu,
                memory,
                "space-sbx-lagging-g1",
            )
        })
        .await?;
    let settled = fixture
        .store
        .insert_warming_slot(NewPoolSlot {
            reserved_sandbox_id: settled_sandbox_id,
            ..new_slot(
                config_id,
                template_release_id,
                &template,
                content_hash,
                vcpu,
                memory,
                "space-sbx-settled-g1",
            )
        })
        .await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'ready',
             ready_at = CASE id
                 WHEN $1 THEN NOW() - INTERVAL '10 seconds'
                 ELSE NOW() - INTERVAL '5 seconds'
             END,
             pod_uid = CASE id WHEN $1 THEN 'uid-lagging' ELSE 'uid-settled' END,
             pod_ip = '10.90.0.10',
             k8s_node_name = 'worker-1'
         WHERE id IN ($1, $2)"
    ))
    .bind(lagging.id)
    .bind(settled.id)
    .execute(&fixture.pool)
    .await?;

    let claim_1 = Uuid::now_v7();
    let mut tx = fixture.pool.begin().await?;
    let first_claimed = WarmPoolStore::claim_ready_slot(
        &mut *tx,
        template_release_id,
        vcpu,
        memory,
        "space",
        claim_1,
        false,
    )
    .await?
    .expect("oldest ready slot");
    tx.commit().await?;
    assert_eq!(first_claimed.id, lagging.id);

    // Losing guards: wrong `claim_id`, wrong `reserved_sandbox_id`, and an
    // unclaimed `'ready'` row must all return `false` without mutating rows.
    assert!(
        !fixture
            .store
            .release_lagging_claimed_slot(Uuid::now_v7(), lagging_sandbox_id)
            .await?
    );
    assert!(
        !fixture
            .store
            .release_lagging_claimed_slot(claim_1, SandboxId::new())
            .await?
    );
    assert!(
        !fixture
            .store
            .release_lagging_claimed_slot(claim_1, settled_sandbox_id)
            .await?
    );
    let still_claimed: (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(lagging.id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(still_claimed, ("claimed".to_string(), Some(claim_1)));

    // Winning guard: rotates `ready_at` to `NOW()` so the next FIFO claim picks
    // `settled` (`NOW() - 5s`) ahead of `lagging` (`NOW()`).
    assert!(
        fixture
            .store
            .release_lagging_claimed_slot(claim_1, lagging_sandbox_id)
            .await?
    );

    let claim_2 = Uuid::now_v7();
    let mut tx = fixture.pool.begin().await?;
    let next_claimed = WarmPoolStore::claim_ready_slot(
        &mut *tx,
        template_release_id,
        vcpu,
        memory,
        "space",
        claim_2,
        false,
    )
    .await?
    .expect("next oldest ready slot after rotation");
    tx.commit().await?;
    assert_eq!(
        next_claimed.id, settled.id,
        "lagging slot's ready_at must rotate behind older settled ready slots"
    );

    // State guard: once `settled` is `bound` (retaining both `claim_2` and
    // `settled_sandbox_id`), `release_lagging_claimed_slot` with both matching
    // IDs must return `false` and leave the slot `bound`.
    let mut bind_tx = fixture.pool.begin().await?;
    assert!(WarmPoolStore::bind_claimed_slot(&mut *bind_tx, claim_2, settled_sandbox_id).await?);
    bind_tx.commit().await?;
    assert!(
        !fixture
            .store
            .release_lagging_claimed_slot(claim_2, settled_sandbox_id)
            .await?,
        "state = 'claimed' guard must reject releasing an already-bound slot"
    );
    let still_bound: (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(settled.id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(still_bound, ("bound".to_string(), Some(claim_2)));

    // Reaper ownership fence: once `fence_stale_unbound_claimed_slot_for_delete`
    // reserves a stale claimed slot (`claim_id = NULL`), a concurrent
    // `release_lagging_claimed_slot` cannot return that slot to `ready`.
    let claim_3 = Uuid::now_v7();
    let mut tx = fixture.pool.begin().await?;
    let reclaimed = WarmPoolStore::claim_ready_slot(
        &mut *tx,
        template_release_id,
        vcpu,
        memory,
        "space",
        claim_3,
        false,
    )
    .await?
    .expect("lagging slot remains claimable");
    tx.commit().await?;
    assert_eq!(reclaimed.id, lagging.id);
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET claimed_at = NOW() - INTERVAL '10 minutes'
         WHERE id = $1"
    ))
    .bind(lagging.id)
    .execute(&fixture.pool)
    .await?;
    assert!(
        fixture
            .store
            .fence_stale_unbound_claimed_slot_for_delete(
                lagging.id,
                std::time::Duration::from_secs(5 * 60),
            )
            .await?
    );
    assert!(
        !fixture
            .store
            .release_lagging_claimed_slot(claim_3, lagging_sandbox_id)
            .await?,
        "fenced stale claimed slot must reject late release_lagging_claimed_slot"
    );
    let fenced_state: (String, Option<Uuid>) = sqlx::query_as(sql!(
        "SELECT state, claim_id FROM kubernetes_pool_slots WHERE id = $1"
    ))
    .bind(lagging.id)
    .fetch_one(&fixture.pool)
    .await?;
    assert_eq!(fenced_state, ("claimed".to_string(), None));
    Ok(())
}
