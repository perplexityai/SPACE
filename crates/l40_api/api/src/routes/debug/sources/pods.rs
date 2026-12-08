use pplx_space_sandbox_model::SandboxId;

use pplx_space_postgres_pool::{Db, DbError};
use pplx_space_sandbox_store::debug_reads::{self, ExecutionRow};

use crate::routes::debug::response::PodExecution;

pub(in crate::routes::debug) async fn fetch(
    db: &Db,
    sandbox_id: SandboxId,
) -> Result<Vec<PodExecution>, DbError> {
    let mut tx = db.begin_snapshot().await?;
    let pods = debug_reads::executions(&mut tx, sandbox_id).await?;
    tx.commit().await?;
    Ok(pods.into_iter().map(PodExecution::from).collect())
}

impl From<ExecutionRow> for PodExecution {
    fn from(row: ExecutionRow) -> Self {
        let ExecutionRow {
            id,
            sandbox_id,
            generation,
            pod_name,
            pod_namespace,
            pod_uid,
            pod_ip,
            k8s_node_name,
            state,
            active,
            created_at,
            updated_at,
            terminated_at,
            activation_attempt_id: _,
            route_activation_id: _,
            pod_materialized_at,
            activation_attempt_expires_at,
            activation_attempt_target_state,
        } = row;
        Self {
            id,
            sandbox_id,
            generation,
            pod_name,
            pod_namespace,
            pod_uid,
            pod_ip,
            k8s_node_name,
            state,
            active,
            created_at,
            updated_at,
            terminated_at,
            pod_materialized_at,
            activation_attempt_expires_at,
            activation_attempt_target_state,
        }
    }
}

#[cfg(test)]
mod tests;
