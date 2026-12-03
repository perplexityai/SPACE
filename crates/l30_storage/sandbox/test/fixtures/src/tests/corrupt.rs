//! Each [`crate::corrupt`] scenario stores exactly the value it names, read
//! back through `pplx-space-sandbox-store`.

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_postgres_pool::DbErrorKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{StoredSandboxLifecycle, get};
use pplx_space_test_env::TestResult;

use crate::{SandboxSeed, corrupt, seed_sandbox};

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
