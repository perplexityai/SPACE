//! Reads of stored values that no verb of this crate returns for a row the
//! caller names, for other crates' tests that check what a writer stored or
//! that it wrote nothing. No verb reads a `sandboxes` row's `xmin`. An
//! execution's untrimmed `pod_uid` comes back only from two sweeps' candidate
//! lists, and a node's pending-local-backup rows only filtered
//! ([`crate::node_local_backup_pending::queued_candidates`]) or counted
//! ([`crate::node_local_backup_pending::depth`]).

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

/// The tag on an existing sandbox. A missing row is an error, not an unset tenant.
pub async fn stored_tenant_id(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<Uuid>, DbError> {
    Ok(
        sqlx::query_scalar(sql!("SELECT tenant_id FROM sandboxes WHERE id = $1"))
            .bind(sandbox_id)
            .fetch_one(executor.into_sqlx())
            .await?,
    )
}

/// The `pod_uid` of `sandbox_id`'s execution at `generation`, exactly as
/// stored: a blank or padded UID reads as written, where
/// [`crate::debug_reads::executions`] returns `NULLIF(BTRIM(pod_uid), '')`.
/// `None` when the sandbox has no execution at `generation`; `Some(None)`
/// when the execution stores NULL.
pub async fn stored_pod_uid(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<Option<Option<String>>, DbError> {
    Ok(sqlx::query_scalar::<_, Option<String>>(sql!(
        "SELECT pod_uid
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The `restore_dispatch_fence_token` of `sandbox_id`'s execution at
/// `generation`, as stored: whether or not the sandbox row still carries
/// the token, and whether or not the fence has expired. What a stored
/// token means is up to [`crate::restore_dispatch_fence`]'s statements,
/// the only production code that reads the column. The token is the
/// fencing restore's lease token, so no verb or debug read returns it.
/// `None` when the sandbox has no execution at `generation`;
/// `Some(None)` when the execution stores no token.
pub async fn stored_restore_dispatch_fence_token(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> Result<Option<Option<Uuid>>, DbError> {
    Ok(sqlx::query_scalar::<_, Option<Uuid>>(sql!(
        "SELECT restore_dispatch_fence_token
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = $2"
    ))
    .bind(sandbox_id)
    .bind(generation)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// The version of a `sandboxes` row that [`sandbox_row_version`] reads.
/// Only equality means anything.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SandboxRowVersion(i64);

/// The version of `sandbox_id`'s `sandboxes` row: the `xmin` of its current
/// tuple, the transaction that last wrote it. Every `UPDATE` of the row
/// writes a new tuple, one that changes no value included, while a row lock
/// (`FOR UPDATE`, `FOR SHARE` and their weaker forms) writes none. Two equal
/// versions therefore mean no other transaction wrote the row in between,
/// which is at least as strict as comparing every column. Read both versions
/// outside the transaction under test: a transaction that wrote the row
/// leaves its own id, so a second write in it keeps the version. `None` when
/// the row is absent.
pub async fn sandbox_row_version(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<SandboxRowVersion>, DbError> {
    Ok(sqlx::query_scalar::<_, i64>(sql!(
        "SELECT xmin::TEXT::BIGINT FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(executor.into_sqlx())
    .await?
    .map(SandboxRowVersion))
}

/// One `node_local_backup_pending` row of a node, as stored.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct PendingLocalBackupRow {
    pub sandbox_id: SandboxId,
    pub artifact_id: LocalArtifactId,
    /// The stored text (`full` or `disk`).
    pub artifact_kind: String,
}

/// Every `node_local_backup_pending` row of `node_id`, by sandbox id.
/// Unlike [`crate::node_local_backup_pending::queued_candidates`] it filters
/// on nothing else, and unlike
/// [`crate::node_local_backup_pending::depth`] it returns the rows.
pub async fn node_local_backup_rows(
    executor: impl Executor<'_>,
    node_id: NodeId,
) -> Result<Vec<PendingLocalBackupRow>, DbError> {
    Ok(sqlx::query_as::<_, PendingLocalBackupRow>(sql!(
        "SELECT sandbox_id, artifact_id, artifact_kind
           FROM node_local_backup_pending
          WHERE node_id = $1
          ORDER BY sandbox_id"
    ))
    .bind(node_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

#[cfg(test)]
#[path = "reads/tests.rs"]
mod tests;
