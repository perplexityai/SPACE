//! For other crates' tests: this crate's production statements, so their
//! plan-cost tests `EXPLAIN` the text the verbs run, and reads no
//! production verb offers: an operation's payload and claim generation,
//! whatever its kind, without claiming it, and every idempotency record
//! rather than one key's. Compiled for this crate's tests and behind the
//! `test-support` feature; enable it only from `[dev-dependencies]`.

use pplx_space_accounts::OrgId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_public_api::OperationId;
use pplx_space_sql_locator::sql;
use sqlx::types::Json;

/// The statement [`crate::operations::inline_org_at_limit`] runs.
pub const INLINE_ORG_AT_LIMIT: &str = crate::operations::INLINE_ORG_AT_LIMIT;

/// The statement [`crate::quota::sandboxes_held`] runs.
pub const SANDBOXES_HELD: &str = crate::quota::SANDBOXES_HELD;

/// `operation_id`'s stored `payload_json`, whatever its kind, or `None`
/// if there is no such operation. Production returns a whole payload only
/// from the claims, which move the operation to `running`, and, for a
/// fork, from [`crate::operations::fork_payload`],
/// [`crate::operations::fork_state`] and
/// [`crate::operations::active_forks_of_source`];
/// [`crate::operations::fetch`] leaves it out because it holds a create's
/// environment and service grant.
pub async fn stored_payload(
    executor: impl Executor<'_>,
    operation_id: OperationId,
) -> Result<Option<serde_json::Value>, DbError> {
    Ok(sqlx::query_scalar::<_, Json<serde_json::Value>>(sql!(
        "SELECT payload_json FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await?
    .map(|payload| payload.0))
}

/// `operation_id`'s `claim_generation`, `None` if there is no such
/// operation. Production reads it only where a claim returns it and in the
/// guards that fence a stale claim's writes.
pub async fn claim_generation(
    executor: impl Executor<'_>,
    operation_id: OperationId,
) -> Result<Option<i64>, DbError> {
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "SELECT claim_generation FROM public_operations WHERE operation_id = $1"
    ))
    .bind(operation_id.as_uuid())
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Where a [`idempotency_keys`] record sits: its org, path template and key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredIdempotencyKey {
    pub org_id: OrgId,
    pub path_template: String,
    pub idempotency_key: String,
}

/// Every idempotency record's key, expired or not, in any org, product and
/// method, ordered by org, path template and key. Production reads records
/// only by one whole key; a test that checks what was recorded, or that
/// nothing was, has to see all of them.
pub async fn idempotency_keys(
    executor: impl Executor<'_>,
) -> Result<Vec<StoredIdempotencyKey>, DbError> {
    Ok(sqlx::query_as::<_, (OrgId, String, String)>(sql!(
        "SELECT org_id, path_template, idempotency_key
             FROM public_idempotency_records
             ORDER BY org_id, path_template, idempotency_key, method, api_product"
    ))
    .fetch_all(executor.into_sqlx())
    .await?
    .into_iter()
    .map(
        |(org_id, path_template, idempotency_key)| StoredIdempotencyKey {
            org_id,
            path_template,
            idempotency_key,
        },
    )
    .collect())
}
