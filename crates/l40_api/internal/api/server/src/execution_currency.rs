//! `GetExecutionCurrency`: whether an execution generation is still a
//! sandbox's active execution, asked by the node its pod was placed on.

use std::str::FromStr;

use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId};
use tonic::{Request, Response, Status};

use crate::ClusterApiService;
use crate::proto::{ExecutionCurrency, GetExecutionCurrencyRequest, GetExecutionCurrencyResponse};

impl ClusterApiService {
    pub(crate) async fn get_execution_currency(
        &self,
        request: Request<GetExecutionCurrencyRequest>,
    ) -> Result<Response<GetExecutionCurrencyResponse>, Status> {
        let node_ids = self.caller_node_ids(&request).await?;
        let req = request.into_inner();
        let sandbox_id = SandboxId::from_str(req.sandbox_id.trim())
            .map_err(|e| Status::invalid_argument(format!("invalid sandbox_id: {e}")))?;
        let generation = ExecutionGeneration::new(req.execution_generation)
            .map_err(|e| Status::invalid_argument(format!("invalid execution_generation: {e}")))?;
        // Scoped to the execution's own node, the way the node-bound reads are
        // scoped to sandboxes placed on the caller: only the node that may run
        // the runtime learns whether it may.
        let execution = pplx_space_sandbox_store::k8s_executions::execution_currency_on_nodes(
            &self.db, sandbox_id, generation, &node_ids,
        )
        .await
        .map_err(|e| Status::internal(format!("execution currency lookup: {e}")))?;
        let reply = match execution {
            Some(row) if row.active => GetExecutionCurrencyResponse {
                currency: ExecutionCurrency::Current.into(),
                pod_uid: row.pod_uid,
                route_activation_id: row.route_activation_id.map(|id| id.to_string()),
            },
            Some(_) => GetExecutionCurrencyResponse {
                currency: ExecutionCurrency::Retired.into(),
                ..Default::default()
            },
            None => GetExecutionCurrencyResponse::default(),
        };
        Ok(Response::new(reply))
    }
}
