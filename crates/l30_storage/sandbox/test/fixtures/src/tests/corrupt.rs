//! Each [`crate::corrupt`] scenario stores exactly the value it names, read
//! back through `pplx-space-sandbox-store`.

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{StoredSandboxLifecycle, debug_reads, get};
use pplx_space_test_env::TestResult;
use uuid::Uuid;

use super::assert_not_found;
use crate::{ExecutionSeed, SandboxSeed, corrupt, seed_execution, seed_sandbox};

#[tokio::test(flavor = "current_thread")]
async fn node_local_cleanup_status_as_lifecycle_stores_a_value_no_reader_parses() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = seed_sandbox(
        &db.pool,
        SandboxSeed {
            lifecycle: SandboxLifecycle::Started.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;

    corrupt::node_local_cleanup_status_as_lifecycle(&db.pool, sandbox_id).await?;
    assert_eq!(
        corrupt::node_local_cleanup_status_as_lifecycle(&db.pool, SandboxId::new())
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );

    let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "cleanup_required");
    assert_eq!(row.lifecycle.parse::<StoredSandboxLifecycle>().ok(), None);
    Ok(())
}

/// A Kubernetes `suspended` sandbox with an active `creating` execution at
/// generation 1, as a user restore rolled back before its Wake leaves it.
async fn rolled_back_restore(pool: &sqlx::PgPool) -> TestResult<SandboxId> {
    let sandbox_id = seed_sandbox(
        pool,
        SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            lifecycle: SandboxLifecycle::Suspended.into(),
            ..SandboxSeed::default()
        },
    )
    .await?;
    seed_execution(pool, sandbox_id, ExecutionSeed::default()).await?;
    Ok(sandbox_id)
}

#[tokio::test(flavor = "current_thread")]
async fn rolled_back_restore_scenarios_write_only_their_columns() -> TestResult {
    let db = pg_test_db().await?;
    let sealed = rolled_back_restore(&db.pool).await?;
    let marked = rolled_back_restore(&db.pool).await?;
    let before = get(&db.pool, marked).await?.ok_or("missing")?;
    let token = Uuid::now_v7();

    corrupt::suspended_row_sealed_beside_its_active_execution(&db.pool, sealed, token).await?;
    corrupt::evacuation_marker_on_a_rolled_back_user_restore(&db.pool, marked).await?;
    assert_not_found(
        corrupt::suspended_row_sealed_beside_its_active_execution(
            &db.pool,
            SandboxId::new(),
            token,
        )
        .await,
    );
    assert_not_found(
        corrupt::evacuation_marker_on_a_rolled_back_user_restore(&db.pool, SandboxId::new()).await,
    );

    let row = get(&db.pool, sealed).await?.ok_or("missing")?;
    assert_eq!(row.lifecycle, "suspended");
    assert_eq!(row.restore_lease_token, Some(token));
    assert_eq!(
        row.restore_lease_expires_at,
        Some(row.updated_at + time::Duration::seconds(60))
    );
    let row = get(&db.pool, marked).await?.ok_or("missing")?;
    assert_eq!(row.evacuation_restore_target.as_deref(), Some("started"));
    assert_eq!(
        (
            row.lifecycle,
            row.lifecycle_changed_at,
            row.restore_lease_token
        ),
        (before.lifecycle, before.lifecycle_changed_at, None)
    );
    for id in [sealed, marked] {
        let executions = debug_reads::executions(&db.pool, id).await?;
        assert!(executions.iter().all(|execution| execution.active));
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn execution_generation_rewritten_in_place_keeps_the_execution() -> TestResult {
    let db = pg_test_db().await?;
    let sandbox_id = rolled_back_restore(&db.pool).await?;
    let before = debug_reads::executions(&db.pool, sandbox_id).await?;

    corrupt::execution_generation_rewritten_in_place(&db.pool, sandbox_id).await?;
    assert_not_found(
        corrupt::execution_generation_rewritten_in_place(&db.pool, SandboxId::new()).await,
    );

    let after = debug_reads::executions(&db.pool, sandbox_id).await?;
    assert_eq!(
        after
            .iter()
            .map(|row| (row.id, row.generation, row.pod_name.as_str()))
            .collect::<Vec<_>>(),
        before
            .iter()
            .map(|row| (row.id, 2, row.pod_name.as_str()))
            .collect::<Vec<_>>()
    );
    Ok(())
}
