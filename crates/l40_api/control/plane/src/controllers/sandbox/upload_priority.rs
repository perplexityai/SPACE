use std::time::Duration;

use futures_util::{StreamExt, stream};
use pplx_space_node_api_client::{WorkerApiClient, connected::retrying_worker_node_api};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::{
    EnqueueArtifactBackupRequest, PromoteSuspendUpload, enqueue_artifact_backup_request::Source,
};
use pplx_space_snapshot_store::upload::{SuspendUpload, pending_suspends};

use super::SandboxController;
use super::lifecycle_controller::LifecycleController;
use crate::controllers::substrate::NodeApiTarget;
use crate::models::Sandbox;
use pplx_space_sbx_mgr_client::proto::{
    ArtifactKind, ArtifactOrigin, SandboxInfo, SandboxLifecycleState, StateRequest,
};

const HINT_BUDGET: Duration = Duration::from_secs(2);

/// A rollback keeps the pin. A completed resume can clear it, but must
/// still name the same active execution on the original worker.
pub(super) fn resident(info: &SandboxInfo, sandbox: &Sandbox, upload: SuspendUpload) -> bool {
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
        return false;
    }
    match info
        .lifecycle
        .and_then(|value| SandboxLifecycleState::try_from(value).ok())
    {
        Some(SandboxLifecycleState::Started) => info.execution_generation.is_some_and(|g| g > 0),
        Some(SandboxLifecycleState::Paused) => {
            upload.local_artifact_id.is_some()
                && info.current_local_artifact_id
                    == upload.local_artifact_id.map(|id| id.to_string())
                && info.current_local_artifact_kind == Some(ArtifactKind::Full as i32)
                && info.current_local_artifact_origin == Some(ArtifactOrigin::Suspend as i32)
        }
        _ => false,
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

#[test]
fn legacy_receiver_cannot_interpret_promotion_as_a_current_instance_backup() {
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    struct LegacyRequest {
        #[prost(string, tag = "1")]
        sandbox_id: String,
        #[prost(int32, tag = "2")]
        expected_artifact_kind: i32,
    }
    let id = SandboxId::new();
    let hint = promotion_request(
        id,
        pplx_space_snapshot_model::LocalArtifactId::new(),
        pplx_space_snapshot_model::SnapshotId::new(),
    );
    let legacy = LegacyRequest::decode(hint.encode_to_vec().as_slice()).unwrap();
    assert_eq!(legacy.sandbox_id, id.to_string());
    assert_eq!(legacy.expected_artifact_kind, 0);
    let forwarded =
        EnqueueArtifactBackupRequest::decode(legacy.encode_to_vec().as_slice()).unwrap();
    assert!(forwarded.source.is_none());
    assert_eq!(forwarded.expected_artifact_kind, 0);
}

impl SandboxController {
    /// The execution is already retired. Even a stalled catalog read must
    /// only cost the hint budget, never refuse a local restore or lease join.
    pub(crate) async fn promote_committed_suspend(&self, db: &Db, id: SandboxId) {
        let hint = async {
            if let Some(upload) =
                pplx_space_snapshot_store::upload::reconnect_upload(db, id, None).await?
            {
                self.lifecycle
                    .promote_suspend_upload(db, id, upload, None)
                    .await;
            }
            Ok::<_, pplx_space_postgres_pool::DbError>(())
        };
        match tokio::time::timeout(HINT_BUDGET, hint).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::warn!(%id, %error, "committed suspend lookup unavailable"),
            Err(_) => tracing::debug!(%id, "committed suspend promotion budget exhausted"),
        }
    }

    pub(crate) async fn promote_suspend_upload(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        upload: SuspendUpload,
    ) -> bool {
        self.lifecycle
            .promote_suspend_upload(db, sandbox.id, upload, Some(sandbox))
            .await
    }
}

impl LifecycleController {
    pub(super) async fn promote_before_delete(&self, db: &Db, id: SandboxId) {
        // The locked delete gate remains authoritative, even if the node
        // disappeared or doesn't implement promotion yet.
        let promote = async {
            let uploads = pending_suspends(db, id).await?;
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
            Err(_) => tracing::debug!(%id, "delete promotion budget exhausted"),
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
    ) -> bool {
        let (Some(node_id), Some(artifact)) = (upload.source_node_id, upload.local_artifact_id)
        else {
            return false;
        };
        let send = async {
            let Some(node) =
                pplx_space_node_registration_store::direct::registry::registry_node(db, node_id)
                    .await
                    .map_err(|e| e.to_string())?
            else {
                return Ok(false);
            };
            if node.deleted_at.is_some() || node.state.as_deref() == Some("deleted") {
                return Ok(false);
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
            let promoted = client
                .enqueue_sandbox_artifact_backup(
                    promotion_request(id, artifact, upload.id),
                    HINT_BUDGET,
                )
                .await
                .is_ok_and(|response| {
                    let reply = response.into_inner();
                    reply.resident_paused
                        && reply.local_artifact_id == artifact.to_string()
                        && reply.backup_attempt_id == upload.id.to_string()
                });
            let Some(sandbox) = waiting else {
                return Ok(false);
            };
            if promoted && sandbox.active_node_id == Some(node_id) {
                return Ok(true);
            }
            // Old nodes reject the unknown promotion arm. Their State RPC
            // still knows the live runtime, its pin and execution identity.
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
            Ok::<_, String>(
                state.missing_ids.is_empty()
                    && matches!(state.sandboxes.as_slice(), [info] if resident(info, sandbox, upload)),
            )
        };
        match tokio::time::timeout(HINT_BUDGET, send).await {
            Ok(Ok(resident_paused)) => return resident_paused,
            Ok(Err(error)) => tracing::debug!(%id, %error, "suspend promotion unavailable"),
            Err(_) => tracing::debug!(%id, "suspend promotion timed out"),
        }
        false
    }
}
