//! Cluster admission over Direct's own inventory count
//! (`DirectSubstrate::eligible_start_node_count`), which counts a registered
//! worker with a stale heartbeat as eligible, matching direct placement's
//! last-known-worker fallback. Kubernetes counts schedulable nodes from its
//! node cache instead.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_direct_coordinator::DirectNodeRegistration;
use pplx_space_feature_flags::FeatureFlagClient;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_postgres_pool::Db;
use pplx_space_test_env::TestResult;

use crate::cluster_admission::{ClusterActivationClass, ClusterSandboxAdmission};
use crate::test_support::{direct_substrate, enabled_config};

#[tokio::test]
async fn stale_heartbeat_direct_worker_is_not_empty_cluster() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    // A registered worker whose status heartbeat is stale is still
    // placement-eligible via direct placement's last-known fallback, so the
    // empty-cluster guard must count it rather than reject as `empty_cluster`.
    let node_id = NodeId::new();
    pplx_space_direct_coordinator::create_node(
        &Db::from(db.pool.clone()),
        &DirectNodeRegistration {
            node_id,
            name: Some("stale-worker"),
            address: Some("127.0.0.1"),
            node_api_endpoint: "127.0.0.1:9802",
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: None,
            metadata: &serde_json::json!({}),
            stamp_heartbeat: false,
        },
    )
    .await?;
    sqlx::query(
        "INSERT INTO node_status_snapshots (
             node_id, observed_at, stale_after, reachable, role,
             scheduling_status, services, updated_at
         )
         VALUES ($1, NOW() - INTERVAL '1 hour', NOW() - INTERVAL '30 minutes', true, 'worker', 'ready', '[]'::jsonb, NOW() - INTERVAL '1 hour')",
    )
    .bind(node_id)
    .execute(&db.pool)
    .await?;

    // No bucket → the only way this returns Ok is if the guard counted the
    // stale worker (fail open); a false empty_cluster would return EmptyCluster.
    let admission = ClusterSandboxAdmission::with_config(
        direct_substrate(&db.pool),
        enabled_config(),
        FeatureFlagClient::disabled(),
    );
    admission
        .admit_activation(ClusterActivationClass::Cold)
        .await?;
    Ok(())
}
