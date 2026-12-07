//! Keyset-paginated scan of `suspended` sandboxes for the idle-delete reconciler.

use pplx_space_accounts::OrgId;
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;
use uuid::Uuid;

/// Keyset position in `(lifecycle_changed_at ASC, id ASC)` order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleDeleteCursor {
    pub lifecycle_changed_at: OffsetDateTime,
    pub sandbox_id: SandboxId,
}

impl IdleDeleteCursor {
    /// Starting position before any real sandbox row.
    pub const MIN: Self = Self {
        lifecycle_changed_at: OffsetDateTime::UNIX_EPOCH,
        sandbox_id: SandboxId::from_uuid(Uuid::nil()),
    };
}

/// One `suspended` sandbox row eligible for idle-delete policy evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SuspendedIdleDeleteCandidate {
    pub sandbox_id: SandboxId,
    pub org_id: OrgId,
    pub lifecycle_changed_at: OffsetDateTime,
    pub suspended_for_secs: u64,
    pub auto_lifecycle: AutoLifecyclePolicy,
}

#[derive(sqlx::FromRow)]
struct CandidateRow {
    id: SandboxId,
    org_id: OrgId,
    lifecycle_changed_at: OffsetDateTime,
    suspended_for_secs: i64,
    auto_lifecycle_json: sqlx::types::Json<AutoLifecyclePolicy>,
}

/// Read up to `limit` `suspended` sandboxes managed by `managed_by` after `cursor`
/// whose auto-lifecycle policy has a delete stage.
///
/// Sandboxes without a delete stage can never be due, so they are skipped. Reads
/// through `idx_sandboxes_lifecycle_delete_stage_changed_at`, whose key repeats
/// the containment test with the same literal so the planner matches it.
pub async fn candidates_page(
    executor: impl Executor<'_>,
    managed_by: SubstrateKind,
    cursor: IdleDeleteCursor,
    limit: u32,
) -> Result<Vec<SuspendedIdleDeleteCandidate>, DbError> {
    let rows: Vec<CandidateRow> = sqlx::query_as(sql!(
        r#"SELECT id,
                org_id,
                lifecycle_changed_at,
                GREATEST(0, FLOOR(EXTRACT(EPOCH FROM NOW() - lifecycle_changed_at)))::BIGINT
                    AS suspended_for_secs,
                auto_lifecycle_json
           FROM sandboxes
          WHERE lifecycle = $1
            AND managed_by = $2
            AND auto_lifecycle_json @> '{"stages":[{"action":"delete"}]}'
            AND (lifecycle_changed_at, id) > ($3, $4)
          ORDER BY lifecycle_changed_at ASC, id ASC
          LIMIT $5"#
    ))
    .bind(SandboxLifecycle::Suspended.as_str())
    .bind(managed_by)
    .bind(cursor.lifecycle_changed_at)
    .bind(cursor.sandbox_id)
    .bind(i64::from(limit))
    .fetch_all(executor.into_sqlx())
    .await?;

    Ok(rows
        .into_iter()
        .map(|row| SuspendedIdleDeleteCandidate {
            sandbox_id: row.id,
            org_id: row.org_id,
            lifecycle_changed_at: row.lifecycle_changed_at,
            suspended_for_secs: u64::try_from(row.suspended_for_secs).unwrap_or(0),
            auto_lifecycle: row.auto_lifecycle_json.0,
        })
        .collect())
}

#[cfg(test)]
mod tests;
