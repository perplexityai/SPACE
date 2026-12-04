//! Test-only reads of this store's tables, for this crate's tests and, under
//! the `test-support` feature, other crates' tests.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;

/// The sandbox's stored provenance as `(last_route_generation,
/// last_execution_generation)`, or `None` when it has none. No production
/// verb returns both without changing them:
/// [`crate::route_provenance::advance_generations`] returns them once it has
/// advanced them, and `pplx-space-sandbox-store`'s `direct::adoption` reads
/// use only `last_execution_generation`, inside guarded statements on the
/// `sandboxes` row.
pub async fn provenance(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<(i64, i64)>, DbError> {
    Ok(sqlx::query_as::<_, (i64, i64)>(sql!(
        "SELECT last_route_generation, last_execution_generation
         FROM sandbox_direct_route_provenance
         WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await?)
}
