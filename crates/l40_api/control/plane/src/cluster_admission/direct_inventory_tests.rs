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
use pplx_space_node_status_store::test_support::SnapshotSeed;
use pplx_space_postgres_pool::Db;
use pplx_space_test_env::TestResult;
use std::time::Duration;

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
    // The worker published itself ready, then went quiet: its last
    // observation is an hour old and went stale half an hour ago.
    pplx_space_node_status_store::upsert_from_publish(
        &db.pool,
        &pplx_space_node_status_store::NodeStatusPublication {
            node_id,
            reported_window_secs: Some(Duration::from_secs(30 * 60).as_secs_f64()),
            scheduling_status: Some("ready"),
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            node_ctl: None,
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at:
                pplx_space_node_status_store::LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy: None,
            default_window_secs: Duration::from_secs(30 * 60).as_secs_f64(),
            environment_refs: pplx_space_node_status_store::EnvironmentRefsWrite::Clear,
        },
    )
    .await?;
    pplx_space_node_status_store::test_support::upsert_snapshot(
        &db.pool,
        node_id,
        SnapshotSeed {
            reachable: true,
            inventory: None,
            stale_in_secs: -30.0 * 60.0,
            observed_secs_ago: 60.0 * 60.0,
            environment_refs_secs_ago: None,
        },
    )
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
