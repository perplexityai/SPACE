use std::time::Duration;

use futures_util::{StreamExt, stream};
use pplx_space_node_api_client::{WorkerApiClient, connected::retrying_worker_node_api};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::{
    EnqueueArtifactBackupRequest, PromoteSuspendUpload, enqueue_artifact_backup_request::Source,
};
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_snapshot_store::upload::{SuspendUpload, pending_suspends};

use super::SandboxController;
use super::lifecycle_controller::LifecycleController;
use crate::controllers::substrate::NodeApiTarget;
use crate::models::Sandbox;
use pplx_space_sbx_mgr_client::proto::{
    ArtifactKind, ArtifactOrigin, SandboxInfo, SandboxLifecycleState, StateRequest,
};

const HINT_BUDGET: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Resident {
    Confirmed,
    CheckPin(LocalArtifactId, i64),
}

/// A paused VM can have rolled back a different suspend on the same pod.
/// Never use a mismatched pin to authorize a restore or a recovery claim.
pub(super) fn resident(
    info: &SandboxInfo,
    sandbox: &Sandbox,
    upload: SuspendUpload,
) -> Option<Resident> {
    if info.sandbox_id != sandbox.id.to_string()
        || !info.runtime_alive
        || info.cleanup.is_some()
        || info.state_degraded
        || sandbox.active_node_id != upload.source_node_id
        || sandbox.active_execution_generation != info.execution_generation
        || sandbox
            .active_pod_uid
            .as_ref()
            .is_some_and(|uid| info.pod_uid.as_ref() != Some(&uid.to_string()))
        || sandbox
            .active_activation_attempt_id
            .as_ref()
            .is_some_and(|id| info.activation_attempt_id.as_ref() != Some(&id.to_string()))
    {
        return None;
    }
    match info.lifecycle() {
        SandboxLifecycleState::Started => info
            .execution_generation
            .filter(|g| *g > 0)
            .map(|_| Resident::Confirmed),
        SandboxLifecycleState::Paused
            if info.current_local_artifact_kind == Some(ArtifactKind::Full as i32)
                && info.current_local_artifact_origin == Some(ArtifactOrigin::Suspend as i32) =>
        {
            let pin = info
                .current_local_artifact_id
                .as_deref()?
                .parse::<LocalArtifactId>()
                .ok()?;
            if pin == upload.local_artifact_id? {
                return Some(Resident::Confirmed);
            }
            let generation = info.execution_generation.filter(|g| *g > 0)?;
            (sandbox.lifecycle == "started"
                && sandbox.active_pod_uid.is_some()
                && upload.source_node_id.is_some()
                && !pin.as_uuid().is_nil())
            .then_some(Resident::CheckPin(pin, generation))
        }
        _ => None,
    }
}

fn promotion_request(
    id: SandboxId,
    artifact: pplx_space_snapshot_model::LocalArtifactId,
    attempt: pplx_space_snapshot_model::SnapshotId,
) -> EnqueueArtifactBackupRequest {
    EnqueueArtifactBackupRequest {
        sandbox_id: id.to_string(),
        // Unknown oneof arms decode as no source on old nodes. Invalid
        // kind prevents their current-instance fallback.
        expected_artifact_kind: 0,
        source: Some(Source::PromoteSuspendUpload(PromoteSuspendUpload {
            local_artifact_id: artifact.to_string(),
            backup_attempt_id: attempt.to_string(),
        })),
    }
}

#[cfg(test)]
mod tests;

impl SandboxController {
    /// The execution is already retired. Even a stalled catalog read must
    /// only cost the hint budget, never refuse a local restore or lease join.
    pub(crate) async fn promote_committed_suspend(&self, db: &Db, id: SandboxId) {
        self.lifecycle
            .promote_without_probe(db, id, Hint::Committed)
            .await;
    }

    pub(crate) async fn promote_suspend_upload(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        upload: SuspendUpload,
    ) -> Option<SandboxLifecycleState> {
        self.lifecycle
            .promote_suspend_upload(db, sandbox.id, upload, Some(sandbox))
            .await
    }
}

pub(super) enum Hint {
    Committed,
    Delete,
}

impl LifecycleController {
    pub(super) async fn promote_without_probe(&self, db: &Db, id: SandboxId, hint: Hint) {
        // The locked delete gate remains authoritative, even if the node
        // disappeared or doesn't implement promotion yet.
        let promote = async {
            use pplx_space_snapshot_store::upload::reconnect_upload;
            let uploads = match hint {
                Hint::Delete => pending_suspends(db, id).await?,
                Hint::Committed => reconnect_upload(db, id, None).await?.into_iter().collect(),
            };
            stream::iter(uploads)
                .for_each_concurrent(4, |upload| async move {
                    self.promote_suspend_upload(db, id, upload, None).await;
                })
                .await;
            Ok::<_, pplx_space_postgres_pool::DbError>(())
        };
        match tokio::time::timeout(HINT_BUDGET, promote).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%id, %error, "failed to look up suspend uploads"),
            Err(_) => tracing::debug!(%id, "suspend promotion budget exhausted"),
        }
    }

    /// Only a waiting connect needs resident evidence. Delete and a
    /// committed restore send the hint without probing runtime state.
    async fn promote_suspend_upload(
        &self,
        db: &Db,
        id: SandboxId,
        upload: SuspendUpload,
        waiting: Option<&Sandbox>,
    ) -> Option<SandboxLifecycleState> {
        let (Some(node_id), Some(artifact)) = (upload.source_node_id, upload.local_artifact_id)
        else {
            return None;
        };
        let send = async {
            let Some(node) =
                pplx_space_node_registration_store::direct::registry::registry_node(db, node_id)
                    .await
                    .map_err(|e| e.to_string())?
            else {
                return Ok(None);
            };
            if node.deleted_at.is_some() || node.state.as_deref() == Some("deleted") {
                return Ok(None);
            }
            let endpoint = self
                .substrate
                .try_resolve_node_api_endpoint(&NodeApiTarget {
                    role: node.role,
                    managed_by: node.managed_by,
                    direct_endpoint: node.node_api_endpoint.as_deref(),
                    substrate_node_id: node.node_name.as_deref(),
                })
                .await
                .map_err(|e| e.to_string())?;
            let mut node_api =
                retrying_worker_node_api(&endpoint, HINT_BUDGET).map_err(|e| e.to_string())?;
            let mut client = WorkerApiClient::new(&mut node_api);
            // Reserve time for State even if promotion stalls or retries.
            // Only State proves a live resident on both old and new workers.
            let hint = client.enqueue_sandbox_artifact_backup(
                promotion_request(id, artifact, upload.id),
                HINT_BUDGET,
            );
            let Some(sandbox) = waiting else {
                let _ = hint.await;
                return Ok(None);
            };
            let _ = tokio::time::timeout(HINT_BUDGET / 4, hint).await;
            let state = client
                .sandbox_state(
                    StateRequest {
                        sandbox_ids: vec![id.to_string()],
                    },
                    HINT_BUDGET,
                )
                .await
                .map_err(|error| error.to_string())?
                .into_inner();
            let [info] = state.sandboxes.as_slice() else {
                return Ok(None);
            };
            if !state.missing_ids.is_empty() {
                return Ok(None);
            }
            match resident(info, sandbox, upload) {
                None => return Ok(None),
                Some(Resident::Confirmed) => {}
                Some(Resident::CheckPin(pin, generation)) => {
                    if !pplx_space_snapshot_store::upload::ready_backup_with_unregistered_pin(
                        db, id, upload.id, generation, pin,
                    )
                    .await
                    .map_err(|error| error.to_string())?
                    {
                        return Ok(None);
                    }
                }
            }
            Ok::<_, String>(Some(info.lifecycle()))
        };
        match tokio::time::timeout(HINT_BUDGET, send).await {
            Ok(Ok(proof)) => return proof,
            Ok(Err(error)) => tracing::debug!(%id, %error, "suspend promotion unavailable"),
            Err(_) => tracing::debug!(%id, "suspend promotion timed out"),
        }
        None
    }
}
