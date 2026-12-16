use super::*;
use crate::tests::{insert_sandbox, node};
use crate::{LIVE_CENSUS_MAX_AGE, LIVE_PLACEMENT_SETTLE};
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_teardown::direct::observed_publication::{
    PublishedObservedState, write_published_observed_states,
};
use pplx_space_test_env::TestResult;

#[tokio::test(flavor = "current_thread")]
async fn live_execution_evidence_returns_unverified_when_direct_route_and_placement_disagree()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let active_node = node(pool).await?;
    let routed_node = node(pool).await?;
    let started_12d = time::OffsetDateTime::now_utc() - time::Duration::days(12);
    let sbx = insert_sandbox(pool, SubstrateKind::Space, SandboxLifecycle::Started, None).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement = 'on_node',
                active_node_id = $2,
                lifecycle_changed_at = $3,
                placement_changed_at = $3
          WHERE id = $1"
    ))
    .bind(sbx)
    .bind(active_node)
    .bind(started_12d)
    .execute(pool)
    .await?;
    for n in [active_node, routed_node] {
        sqlx::query(sql!(
            "UPDATE node_status_snapshots
                SET reachable = TRUE,
                    stale_after = NOW() + INTERVAL '5 minutes',
                    sandbox_inventory_pruned_at = NOW()
              WHERE node_id = $1"
        ))
        .bind(n)
        .execute(pool)
        .await?;
    }
    sqlx::query(sql!(
        "INSERT INTO sandbox_direct_route_identities (
             sandbox_id, route_generation, current_node_id, substrate_kind,
             execution_generation, activation_attempt_id
         )
         VALUES ($1, 1, $2, 'space', 1, $3)"
    ))
    .bind(sbx)
    .bind(routed_node)
    .bind(uuid::Uuid::now_v7())
    .execute(pool)
    .await?;

    // Even with a fresh settled census on `active_node` omitting the sandbox, conflicting
    // direct route ownership resolves to Unverified rather than Halted.
    assert_eq!(
        live_execution_evidence(pool, sbx, LIVE_CENSUS_MAX_AGE, LIVE_PLACEMENT_SETTLE).await?,
        LiveExecutionEvidence::Unverified
    );

    // An accepted live publish from `routed_node` still resolves to Unverified while
    // placement and direct routing disagree.
    let accepted = write_published_observed_states(
        pool,
        routed_node,
        &[PublishedObservedState {
            sandbox_id: SandboxId::from_uuid(sbx),
            status: Some("started"),
            template: None,
            runtime: Some("firecracker"),
            spaced_version: None,
            runtime_version: Some("1.0"),
            guest_os: None,
            guest_arch: None,
            state_format_name: None,
            state_format_version: None,
            execution_metadata: None,
            pid: Some(42),
            namespace: None,
            uptime: None,
            sandbox_owner: None,
            sandbox_user: None,
            image_hash: None,
            snapshots_enabled: false,
            pool_template: None,
            failure_reason: None,
            observed_created_at: None,
            network_tx_bytes: None,
            network_rx_bytes: None,
            disk_usage_bytes: None,
            auto_lifecycle_authority: None,
            state_changed_at: None,
            execution_generation: None,
            pod_uid: None,
        }],
    )
    .await?;
    assert_eq!(accepted.len(), 1);
    assert_eq!(
        live_execution_evidence(pool, sbx, LIVE_CENSUS_MAX_AGE, LIVE_PLACEMENT_SETTLE).await?,
        LiveExecutionEvidence::Unverified
    );
    Ok(())
}
