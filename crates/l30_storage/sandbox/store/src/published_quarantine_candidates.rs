//! Which of a node's published quarantine reports name a sandbox that the
//! quarantine projection may still move.

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::Executor;
use pplx_space_sql_locator::sql;
use sqlx::types::{Json, JsonValue};
use uuid::Uuid;

use crate::SandboxStoreError;

/// One published quarantine report joined to the row it names.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct PublishedQuarantineCandidate {
    /// `sandboxes.id`.
    pub id: Uuid,
    /// The row's stored lifecycle, the one the projection would leave.
    pub lifecycle: String,
    pub failure_reason: Option<String>,
    pub source: String,
    pub reason_code: String,
    pub quarantine_id: Uuid,
    pub history_id: Uuid,
    pub execution_generation: Option<i64>,
    pub pod_uid: Option<String>,
}

/// The reports in `inputs` (a JSON array of `{sandbox_id, failure_reason,
/// source, reason_code, quarantine_id, history_id, execution_generation?,
/// pod_uid?}`) whose sandbox is active on `node_id`, neither quarantined nor
/// deleted, and (for Kubernetes sandboxes carrying execution identity) not
/// from an execution superseded by a newer one.
///
/// A plain read that takes no lock: the projection's own write,
/// [`crate::ingest::mark_published_quarantined`], re-checks the row, and the
/// caller keeps only the ids it moved.
pub async fn list(
    executor: impl Executor<'_>,
    node_id: NodeId,
    inputs: JsonValue,
) -> Result<Vec<PublishedQuarantineCandidate>, SandboxStoreError> {
    Ok(sqlx::query_as::<_, PublishedQuarantineCandidate>(sql!(
        "SELECT
                     s.id,
                     s.lifecycle,
                     input.failure_reason,
                     input.source,
                     input.reason_code,
                     input.quarantine_id,
                     input.history_id,
                     input.execution_generation,
                     input.pod_uid
                 FROM sandboxes s
                 JOIN jsonb_to_recordset($2::jsonb) AS input(
                     sandbox_id UUID,
                     failure_reason TEXT,
                     source TEXT,
                     reason_code TEXT,
                     quarantine_id UUID,
                     history_id UUID,
                     execution_generation BIGINT,
                     pod_uid TEXT
                 ) ON input.sandbox_id = s.id
                 LEFT JOIN LATERAL (
                     SELECT e.generation, NULLIF(BTRIM(e.pod_uid), '') AS pod_uid
                       FROM sandbox_k8s_executions e
                      WHERE s.managed_by = $3
                        AND e.sandbox_id = s.id
                      ORDER BY e.active DESC, e.generation DESC
                      LIMIT 1
                 ) latest ON TRUE
                 WHERE s.active_node_id = $1
                   AND LOWER(TRIM(s.lifecycle)) NOT IN ('quarantined', 'deleted')
                   AND NOT (
                       s.managed_by = $3
                       AND latest.generation IS NOT NULL
                       AND (
                           (input.execution_generation IS NOT NULL AND latest.generation <> input.execution_generation)
                           OR (
                               NULLIF(BTRIM(input.pod_uid), '') IS NOT NULL
                               AND latest.pod_uid IS NOT NULL
                               AND latest.pod_uid <> NULLIF(BTRIM(input.pod_uid), '')
                           )
                       )
                   )"
    ))
    .bind(node_id)
    .bind(Json(inputs))
    .bind(SubstrateKind::Kubernetes)
    .fetch_all(executor.into_sqlx())
    .await?)
}
