//! Each [`crate::other_release`] scenario writes the older release's row it
//! names, read back through `pplx-space-sandbox-store`.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{debug_reads, get};
use pplx_space_test_env::TestResult;

use crate::other_release::{self, LegacyLifecycle};
use crate::{ExecutionSeed, Placement, SandboxSeed, matrix, seed_execution, seed_sandbox};

#[tokio::test(flavor = "current_thread")]
async fn legacy_lifecycle_stores_the_older_release_value() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Started.into(),
            placement: Placement::OnNode,
            active_node_id: Some(NodeId::new()),
            ..SandboxSeed::default()
        },
    )
    .await?;
    let before = get(&db.pool, sandbox_id).await?.ok_or("missing")?;

    other_release::legacy_lifecycle(&db.pool, sandbox_id, LegacyLifecycle::Stopping).await?;
    assert_eq!(
        other_release::legacy_lifecycle(&db.pool, SandboxId::new(), LegacyLifecycle::Stopping)
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "stopping");
    assert_eq!(
        (row.placement, row.active_node_id),
        (before.placement, before.active_node_id)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stopped_row_unplaced_by_pod_teardown_clears_placement_and_keeps_the_execution()
-> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Stopped.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    // Placed and marked for the evacuation: the older unplace cleared the
    // placement whatever the marker said.
    matrix::placed_an_hour_ago(&db.pool, sandbox_id, NodeId::new(), NodeId::new(), true).await?;
    seed_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            k8s_node_name: Some("since-terminated-node".to_owned()),
            state: "replaced".to_owned(),
            active: false,
            ..ExecutionSeed::default()
        },
    )
    .await?;

    other_release::stopped_row_unplaced_by_pod_teardown(&db.pool, sandbox_id).await?;
    assert_eq!(
        other_release::stopped_row_unplaced_by_pod_teardown(&db.pool, SandboxId::new())
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "stopped");
    assert_eq!(row.placement, "unplaced");
    assert_eq!((row.active_node_id, row.target_node_id), (None, None));
    assert_eq!(row.evacuation_restore_target.as_deref(), Some("stopped"));
    // The `updated_at` trigger and the clock share the statement's `NOW()`.
    assert_eq!(row.placement_changed_at, Some(row.updated_at));
    let executions = debug_reads::executions(&db.pool, sandbox_id).await?;
    assert_eq!(
        executions
            .iter()
            .map(|row| row.k8s_node_name.as_deref())
            .collect::<Vec<_>>(),
        [Some("since-terminated-node")]
    );
    Ok(())
}
