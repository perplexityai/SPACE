//! Policy seeding for other crates' tests. Compiled for this crate's tests and
//! behind the `test-support` feature; enable it only from
//! `[dev-dependencies]`.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use sqlx::PgPool;

/// Make `environment` the cluster default through the policy store, which
/// records it as `allowed`, as an operator's `PUT .../default` does.
pub async fn set_default_environment(
    pool: &PgPool,
    environment: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use crate::{PolicyChange, PolicyChangeReason, set_default};
    let change = PolicyChange {
        actor: None,
        reason: PolicyChangeReason::new("test")?,
    };
    let mut tx = pool.begin().await?;
    set_default(&mut *tx, environment.parse()?, &change).await?;
    tx.commit().await?;
    Ok(())
}

/// Reset an isolated test database to the pre-migration `runtime_environment_states`
/// shape (unconditionally drops the memory-retirement columns for test fixtures).
pub async fn reset_to_pre_memory_retirement_schema(ex: impl Executor<'_>) -> Result<(), DbError> {
    let q = sql!(
        "CREATE OR REPLACE TRIGGER runtime_environment_states_set_updated_at
             BEFORE UPDATE ON runtime_environment_states FOR EACH ROW EXECUTE FUNCTION set_updated_at();
         ALTER TABLE runtime_environment_states
             DROP COLUMN IF EXISTS memory_retired, DROP COLUMN IF EXISTS memory_updated_at,
             DROP COLUMN IF EXISTS memory_updated_by_user_id, DROP COLUMN IF EXISTS memory_reason;"
    );
    sqlx::Executor::execute(ex.into_sqlx(), q).await?;
    Ok(())
}
