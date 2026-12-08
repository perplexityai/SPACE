//! The create test in the parent module whose outcome differs by substrate,
//! run against the Kubernetes substrate.

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store;

/// Twin of `postgres_failed_pooled_create_finalizes_after_claim_cleanup`,
/// renamed because the outcome differs. On direct the claim cleanup finds no
/// `node_direct`
/// endpoint to roll back through and the create finalizes by deleting the
/// row. The Kubernetes cleanup (`cleanup_failed_pooled_prepare`) marks the
/// claimed warm-pool slot `cleanup_pending` and defers to the reconciler, so
/// the rollback keeps the row for it.
#[tokio::test(flavor = "current_thread")]
async fn postgres_failed_pooled_create_defers_cleanup_to_the_reconciler() -> TestResult {
    let db = pg_test_db().await?;
    let actor = insert_actor(&db.pool).await?;
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let req = pooled_create_request("pooled-sandbox-cleanup", None);
    let template_network_policy = NetworkPolicyV1::deny_all();
    let requested_template = TemplateReference::latest(TemplateName::parse("seed").unwrap());
    let create_owner = SandboxCreateOwner::local(&actor);
    let pool_db = Db::from(db.pool.clone());
    let input = pooled_create_input(
        &pool_db,
        &req,
        &requested_template,
        &auto_lifecycle,
        &template_network_policy,
        &create_owner,
    );
    let mut claim = pooled_claim(sandbox_id, node_id);
    let release_id = insert_template_release(&db.pool, "seed", &claim.content_hash).await?;
    let pool_config_id = insert_pool_config(&db.pool, release_id).await?;
    claim.pool_slot_id =
        Some(seed_claimed_slot(&db.pool, pool_config_id, release_id, "seed", &claim).await?);
    let mut tx = pool_db.begin().await?;
    insert_pooled_sandbox(&mut tx, &input, &create_owner, &claim, "k8s").await?;
    tx.commit().await?;
    let substrate = substrate_with_store(db.pool.clone());

    let cleanup = SandboxController::rollback_failed_pooled_create_with_substrate(
        &substrate,
        &Db::from(db.pool.clone()),
        &claim,
    )
    .await?;

    let sandbox_exists = sandbox_exists(&db.pool, claim.sandbox_id).await?;

    assert_eq!(cleanup, PooledPrepareFailureCleanup::DeferredToReconciler);
    assert!(sandbox_exists);
    let (slot_state, _) = pooled_slot_and_sandbox_state(&db.pool, sandbox_id).await?;
    assert_eq!(slot_state, "cleanup_pending");
    Ok(())
}
