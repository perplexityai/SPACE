use pplx_space_accounts::{OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;

use pplx_space_db_test_fixtures::pg_test_db;
use sqlx::PgPool;

use super::*;

use pplx_space_test_env::TestResult;

/// A sandbox row for the executions' foreign key; `fetch` reads only
/// `sandbox_k8s_executions`, so the row's lifecycle reaches no assertion.
async fn insert_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    pplx_space_sandbox_store::insert_unplaced(
        &Db::from(pool.clone()),
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(pplx_space_db_test_fixtures::SEED_USER_ID),
            org_id: OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by: "k8s",
            template: "base",
            content_hash: "synthetic-content-hash",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: Default::default(),
            env: &Default::default(),
            metadata: &Default::default(),
            auto_lifecycle: &Default::default(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
            tenant_id: Default::default(),
        },
        false,
        None,
        0,
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn fetch_treats_blank_pod_uid_as_absent() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_sandbox(&db.pool, sandbox_id).await?;
    // Generation 1, active and running, as a warm-pool claim records it; the
    // blank UID leaves the pod unmaterialized.
    let mut tx = db.pool.begin().await?;
    pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation(
        &mut *tx,
        sandbox_id,
        &pplx_space_cluster_pool::ClaimedSlotBindSource {
            pod_name: format!("space-sbx-{sandbox_id}-g1"),
            pod_namespace: "space".to_owned(),
            pod_uid: Some("   ".to_owned()),
            pod_ip: Some("10.90.0.8".to_owned()),
            k8s_node_name: Some("worker-1".to_owned()),
        },
        uuid::Uuid::now_v7(),
    )
    .await?;
    tx.commit().await?;

    let pods = fetch(&Db::from(db.pool.clone()), sandbox_id).await?;

    assert_eq!(pods.len(), 1);
    assert_eq!(pods[0].pod_uid, None);
    assert_eq!(pods[0].pod_ip.as_deref(), Some("10.90.0.8"));
    Ok(())
}
