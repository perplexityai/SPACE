//! Template reconciles target every Kubernetes node, but only the Direct
//! nodes that keep a live registry row.

use super::*;
use pplx_space_node_model::{NodeRole, SubstrateKind};

#[tokio::test]
async fn reconcile_targets_require_a_live_registration_only_for_direct_nodes() -> TestResult {
    let db = pg_test_db().await?;
    let kubernetes = NodeId::new();
    let unregistered_direct = NodeId::new();
    let registered_direct = NodeId::new();
    seed_k8s_node(&db.pool, kubernetes, "10.0.0.80", NodeRole::Worker).await?;
    for node_id in [unregistered_direct, registered_direct] {
        seed_node(
            &db.pool,
            node_id,
            "10.0.0.80",
            NodeRole::Worker,
            SubstrateKind::Space,
            "ready",
        )
        .await?;
    }
    seed_direct_registration(&db.pool, registered_direct, None, "10.0.0.80:9802").await?;

    let mut tx = Db::from(db.pool.clone()).begin().await?;
    let targets = reconcile_target_node_ids(&mut tx).await?;
    tx.rollback().await?;

    assert!(targets.contains(&kubernetes), "{targets:?}");
    assert!(targets.contains(&registered_direct), "{targets:?}");
    assert!(!targets.contains(&unregistered_direct), "{targets:?}");
    Ok(())
}
