//! Each [`crate::matrix`] seed stores what a matrix row asks for, read back
//! through `pplx-space-sandbox-store`.

use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::test_support::NON_CANONICAL_ROWS;
use pplx_space_sandbox_store::{StoredSandboxLifecycle, get};
use pplx_space_test_env::TestResult;

use crate::{DbTime, SandboxSeed, matrix, seed_sandbox};

/// Every value a matrix stores: the stored vocabulary and the non-canonical
/// rows.
fn matrix_values() -> Vec<&'static str> {
    StoredSandboxLifecycle::all()
        .iter()
        .map(|lifecycle| lifecycle.as_str())
        .chain(NON_CANONICAL_ROWS.iter().map(|(_, value)| *value))
        .collect()
}

#[tokio::test(flavor = "current_thread")]
async fn stored_lifecycle_stores_every_matrix_value() -> TestResult {
    let db = pg_test_db().await?;
    for stored in matrix_values() {
        let sandbox_id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Started.into(),
                ..SandboxSeed::default()
            },
        )
        .await?;

        matrix::stored_lifecycle(&db.pool, sandbox_id, stored).await?;

        let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
        assert_eq!(row.lifecycle, stored);
    }
    assert_eq!(
        matrix::stored_lifecycle(&db.pool, SandboxId::new(), "started")
            .await
            .err()
            .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stored_lifecycle_keeping_its_stamp_puts_the_stamp_back() -> TestResult {
    let db = pg_test_db().await?;
    for stored in matrix_values() {
        let sandbox_id = seed_sandbox(
            &db.pool,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Started.into(),
                lifecycle_changed_at: DbTime::Ago(Duration::from_secs(2 * 60 * 60)),
                ..SandboxSeed::default()
            },
        )
        .await?;
        let changed_at = get(&db.pool, sandbox_id)
            .await?
            .ok_or("missing")?
            .lifecycle_changed_at;

        let mut tx = db.pool.begin().await?;
        matrix::stored_lifecycle_keeping_its_stamp(&mut *tx, sandbox_id, stored, changed_at)
            .await?;
        tx.commit().await?;

        let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
        assert_eq!(
            (row.lifecycle.as_str(), row.lifecycle_changed_at),
            (stored, changed_at)
        );
    }
    let mut tx = db.pool.begin().await?;
    assert_eq!(
        matrix::stored_lifecycle_keeping_its_stamp(
            &mut *tx,
            SandboxId::new(),
            "started",
            time::OffsetDateTime::now_utc(),
        )
        .await
        .err()
        .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn placed_an_hour_ago_places_on_two_nodes_and_sets_the_marker() -> TestResult {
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
    // Marking and then clearing one row shows that each call writes the
    // marker, rather than leaving the one the row had.
    for marked in [true, false] {
        let (active, target) = (NodeId::new(), NodeId::new());

        matrix::placed_an_hour_ago(&db.pool, sandbox_id, active, target, marked).await?;

        let row = get(&db.pool, sandbox_id).await?.ok_or("missing")?;
        assert_eq!(row.lifecycle, "stopped");
        assert_eq!(row.placement, "on_node");
        assert_eq!(
            (row.active_node_id, row.target_node_id),
            (Some(active), Some(target))
        );
        assert_eq!(
            row.evacuation_restore_target.as_deref(),
            marked.then_some("stopped")
        );
        // The `updated_at` trigger stamps the statement's `NOW()`.
        assert_eq!(
            row.placement_changed_at,
            Some(row.updated_at - time::Duration::hours(1))
        );
    }
    assert_eq!(
        matrix::placed_an_hour_ago(
            &db.pool,
            SandboxId::new(),
            NodeId::new(),
            NodeId::new(),
            true
        )
        .await
        .err()
        .map(|error| error.kind()),
        Some(DbErrorKind::NotFound)
    );
    Ok(())
}
