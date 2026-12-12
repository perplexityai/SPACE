//! Capture-order restore selection, unordered refusal fallback/classification,
//! `RefusedBeforeStaging` revert semantics, and clock-ahead claim refusal on
//! Kubernetes.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::restore_source_unordered_status;
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::*;
use crate::execution::wake_failure_should_revert_to_suspended;
use crate::pod_ops::WakeDispatchStatus;
use crate::store::RestoreSnapshotChoice;
use crate::support::{WakeRpcErrorDisposition, classify_wake_rpc_error};

#[test]
fn unordered_wake_status_classifies_and_refused_before_staging_allows_revert() {
    let status = restore_source_unordered_status("captures can't be ordered");
    assert_eq!(
        classify_wake_rpc_error(&status),
        WakeRpcErrorDisposition::RestoreSourceUnordered
    );

    assert!(WakeDispatchStatus::RefusedBeforeStaging.was_dispatched());
    assert!(WakeDispatchStatus::RefusedBeforeStaging.operation_release_is_safe());

    let err = SubstrateError::RestoreContextUnavailable {
        message: "captures can't be ordered".to_string(),
    };
    assert!(wake_failure_should_revert_to_suspended(
        Some(&err),
        WakeDispatchStatus::RefusedBeforeStaging
    ));
    assert!(!wake_failure_should_revert_to_suspended(
        Some(&err),
        WakeDispatchStatus::MayHaveLanded
    ));
}

async fn seed_k8s_worker(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    k8s_name: &str,
    state: &str,
) -> TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: k8s_name,
            uid: &format!("{k8s_name}-uid"),
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("10.0.0.1"),
            state,
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn insert_suspended_sandbox_with_snapshots(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    target_node_id: Option<NodeId>,
    snapshots: &[(Option<i64>, i32, &str)],
) -> TestResult<Sandbox> {
    sqlx::query(sql!(
        "INSERT INTO sandboxes (
             id, user_id, org_id, lifecycle, network_policy_generation,
             target_node_id, lifecycle_changed_at, placement_changed_at
         )
         VALUES (
             $1, $2::UUID, $3::UUID, 'suspended', 1, $4,
             NOW() - INTERVAL '2 minutes', NOW() - INTERVAL '30 minutes'
         )"
    ))
    .bind(sandbox_id.as_uuid())
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(target_node_id)
    .execute(pool)
    .await?;

    for (generation, mins_ago, uri) in snapshots {
        let snapshot_id = Uuid::now_v7();
        sqlx::query(sql!(
            "WITH inserted AS (
                 INSERT INTO snapshots (
                     id, sandbox_id, type, state, timestamp,
                     local_artifact_id, artifact_kind, artifact_origin,
                     generation, org_id
                 )
                 VALUES (
                     $1, $2, 'full', 'ready', NOW() - make_interval(mins => $3::INT),
                     $4, 'full', 'suspend', $5, $6
                 )
                 RETURNING id
             )
             INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
             SELECT id, $7, $6 FROM inserted"
        ))
        .bind(snapshot_id)
        .bind(sandbox_id.as_uuid())
        .bind(*mins_ago)
        .bind(Uuid::now_v7())
        .bind(*generation)
        .bind(SEED_ORG_ID)
        .bind(*uri)
        .execute(pool)
        .await?;
    }

    let sandbox = pplx_space_substrate::fetch_sandbox(pool, sandbox_id)
        .await?
        .expect("inserted sandbox exists");
    Ok(sandbox)
}

#[tokio::test(flavor = "current_thread")]
async fn k8s_suspend_restore_plan_selects_by_capture_generation_and_routes_unordered_refusals()
-> TestResult {
    let db = pg_test_db().await?;
    let substrate =
        substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone());

    // 1. Capture-generation ordering picks higher generation (2 at -15m) over
    //    newer-timestamp lower generation (1 at -5m).
    let ordered_sb = SandboxId::new();
    let ordered = insert_suspended_sandbox_with_snapshots(
        &db.pool,
        ordered_sb,
        None,
        &[
            (Some(2), 15, "s3://bucket/gen2?region=us-east-1"),
            (Some(1), 5, "s3://bucket/gen1?region=us-east-1"),
        ],
    )
    .await?;
    let selected = substrate
        .store
        .selected_suspend_restore_storage_uri(&ordered, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(
        selected.as_deref(),
        Some("s3://bucket/gen2?region=us-east-1")
    );

    // 2. Unordered history (gen 1 at -10m + ungenerated at -5m) branches by
    //    snapshot choice and source-node readiness/registration.
    let unordered_snaps = [
        (Some(1), 10, "s3://bucket/u-gen1?region=us-east-1"),
        (None, 5, "s3://bucket/u-ungen?region=us-east-1"),
    ];

    // 2a. Ready source node -> SourceNodeOrFresh falls back to source-node-only
    //     plan; NewestRemote refuses with RestoreContextUnavailable.
    let ready_node = NodeId::new();
    seed_k8s_worker(&db.pool, ready_node, "k8s-ready-node", "ready").await?;
    let ready_sb = insert_suspended_sandbox_with_snapshots(
        &db.pool,
        SandboxId::new(),
        Some(ready_node),
        &unordered_snaps,
    )
    .await?;
    let plan = substrate
        .suspend_restore_plan(&ready_sb, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await?;
    assert_eq!(plan.source_node_name.as_deref(), Some("k8s-ready-node"));
    assert_eq!(plan.storage_uri, None);
    let evac_err = substrate
        .suspend_restore_plan(&ready_sb, RestoreSnapshotChoice::NewestRemote)
        .await
        .err()
        .expect("NewestRemote must refuse unordered history");
    assert!(matches!(
        evac_err,
        SubstrateError::RestoreContextUnavailable { .. }
    ));

    // 2b. Registered but unready source node -> transient Unavailable (503).
    let unready_node = NodeId::new();
    seed_k8s_worker(&db.pool, unready_node, "k8s-unready-node", "draining").await?;
    let unready_sb = insert_suspended_sandbox_with_snapshots(
        &db.pool,
        SandboxId::new(),
        Some(unready_node),
        &unordered_snaps,
    )
    .await?;
    let err = substrate
        .suspend_restore_plan(&unready_sb, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await
        .err()
        .expect("unready source node must return Unavailable");
    assert!(
        matches!(err, SubstrateError::Unavailable { .. }),
        "expected Unavailable, got {err:?}"
    );

    // 2c. No source node -> terminal RestoreContextUnavailable (412).
    let nodeless_sb =
        insert_suspended_sandbox_with_snapshots(&db.pool, SandboxId::new(), None, &unordered_snaps)
            .await?;
    let err = substrate
        .suspend_restore_plan(&nodeless_sb, RestoreSnapshotChoice::SourceNodeOrFresh)
        .await
        .err()
        .expect("missing source node must return RestoreContextUnavailable");
    assert!(
        matches!(err, SubstrateError::RestoreContextUnavailable { .. }),
        "expected RestoreContextUnavailable, got {err:?}"
    );

    // 3. Capture stamped ahead of DB clock -> begin_restore_lifecycle maps
    //    RestoreClaimError::CaptureAheadOfClock to LockContention (503).
    let clock_sb = SandboxId::new();
    insert_suspended_sandbox_with_snapshots(
        &db.pool,
        clock_sb,
        None,
        &[(Some(1), -5, "s3://bucket/future?region=us-east-1")],
    )
    .await?;
    let err = substrate
        .store
        .begin_restore_lifecycle(clock_sb, false)
        .await
        .expect_err("future-stamped capture must refuse claim");
    assert!(
        matches!(err, SubstrateError::LockContention { .. }),
        "expected LockContention, got {err:?}"
    );

    Ok(())
}
