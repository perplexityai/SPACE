//! Read-only evidence for local sandbox IDs that may be warm-pool reservations.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use uuid::Uuid;

use crate::PoolSlotState;

/// A reservation is evidence, not permission to discard a local sandbox.
/// In particular, an unnamed warming slot and a named ready slot both match
/// by reserved ID. Claimed and bound slots retain their ownership evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolReservationEvidence {
    pub slot_id: Uuid,
    pub reserved_sandbox_id: SandboxId,
    pub state: PoolSlotState,
    pub k8s_node_name: Option<String>,
    pub claim_id: Option<Uuid>,
}

#[derive(sqlx::FromRow)]
struct Row {
    slot_id: Uuid,
    reserved_sandbox_id: SandboxId,
    state: String,
    k8s_node_name: Option<String>,
    claim_id: Option<Uuid>,
}

/// Match a caller-bounded local ID list to reservations in any state, without
/// filtering by node name: unnamed and mismatched names are evidence the API
/// needs to classify. Unknown IDs are omitted; repeating an input ID does
/// not repeat its rows.
/// One statement with no writes or locks, composable in the API's short
/// read-only snapshot alongside node registration and sandbox evidence.
pub async fn reservation_evidence(
    executor: impl Executor<'_>,
    sandbox_ids: &[SandboxId],
) -> Result<Vec<PoolReservationEvidence>, DbError> {
    let rows: Vec<Row> = sqlx::query_as(sql!(
        "SELECT id AS slot_id, reserved_sandbox_id, state, k8s_node_name, claim_id
           FROM kubernetes_pool_slots
          WHERE reserved_sandbox_id = ANY($1)
          ORDER BY reserved_sandbox_id"
    ))
    .bind(sandbox_ids)
    .fetch_all(executor.into_sqlx())
    .await?;
    rows.into_iter()
        .map(|row| {
            Ok(PoolReservationEvidence {
                slot_id: row.slot_id,
                reserved_sandbox_id: row.reserved_sandbox_id,
                state: row
                    .state
                    .parse()
                    .map_err(|error| sqlx::Error::Decode(Box::new(error)))?,
                k8s_node_name: row.k8s_node_name,
                claim_id: row.claim_id,
            })
        })
        .collect()
}
