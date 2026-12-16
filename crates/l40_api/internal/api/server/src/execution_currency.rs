//! `GetExecutionCurrency`: whether an execution generation is still a
//! sandbox's active execution, asked by the node its pod was placed on.

use std::str::FromStr;

use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId, SandboxId};
use pplx_space_sandbox_store::{k8s_executions, row_locks};
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::{Request, Response, Status};

use crate::ClusterApiService;
use crate::proto::{ExecutionCurrency, GetExecutionCurrencyRequest, GetExecutionCurrencyResponse};

impl ClusterApiService {
    pub(crate) async fn get_execution_currency(
        &self,
        request: Request<GetExecutionCurrencyRequest>,
    ) -> Result<Response<GetExecutionCurrencyResponse>, Status> {
        let node_ids = self.caller_node_ids(&request).await?;
        let req = request.get_ref();
        let sandbox_id = SandboxId::from_str(req.sandbox_id.trim())
            .map_err(|e| Status::invalid_argument(format!("invalid sandbox_id: {e}")))?;
        let generation = ExecutionGeneration::new(req.execution_generation)
            .map_err(|e| Status::invalid_argument(format!("invalid execution_generation: {e}")))?;
        // Scoped to the execution's own node, the way the node-bound reads are
        // scoped to sandboxes placed on the caller: only the node that may run
        // the runtime learns whether it may.
        let active =
            k8s_executions::generation_active_on_nodes(&self.db, sandbox_id, generation, &node_ids)
                .await
                .map_err(|e| Status::internal(format!("execution currency lookup: {e}")))?;
        let currency = match active {
            Some(true) => ExecutionCurrency::Current,
            Some(false) => ExecutionCurrency::Retired,
            None => ExecutionCurrency::Unspecified,
        };
        let mut discard_unregistered_capture = false;
        if let Some(capture) = &req.capture {
            let origin = self
                .authenticated_origin_node_id(
                    &request,
                    &capture.node_id,
                    Some(crate::SpaceNodeRole::Worker),
                )
                .await?;
            let pod = PodUid::parse(&capture.pod_uid)
                .map_err(|e| Status::invalid_argument(format!("invalid pod UID: {e}")))?;
            let route = SandboxActivationAttemptId::from_str(&capture.route_activation_id)
                .map_err(|e| Status::invalid_argument(format!("invalid route activation: {e}")))?;
            let artifact = LocalArtifactId::from_str(&capture.local_artifact_id)
                .map_err(|e| Status::invalid_argument(format!("invalid local artifact: {e}")))?;
            if currency == ExecutionCurrency::Retired {
                let failure = |e| Status::internal(format!("retired capture lookup: {e}"));
                let mut tx = self.db.begin().await.map_err(failure)?;
                if row_locks::lock_lifecycle(&mut tx, sandbox_id)
                    .await
                    .map_err(failure)?
                    .is_some()
                {
                    discard_unregistered_capture =
                        k8s_executions::backup_generation_fence::can_discard_capture(
                            &mut tx, sandbox_id, generation, origin.id, &pod, route, artifact,
                        )
                        .await
                        .map_err(failure)?;
                }
                tx.commit().await.map_err(failure)?;
            }
        }
        Ok(Response::new(GetExecutionCurrencyResponse {
            currency: currency.into(),
            discard_unregistered_capture,
        }))
    }
}
