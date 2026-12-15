use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use pplx_space_volmgr_client::FOREGROUND_PUSH_PRIORITY;
use tonic::{Response, Status};

use crate::proto::{EnqueueArtifactBackupResponse, PromoteSuspendUpload};
use crate::service::SandboxManagerService;
use crate::snapshot_upload::SnapshotUploadJobs;
use crate::snapshot_upload_jobs::{SNAPSHOT_UPLOAD_JOB_KIND, artifact_backup_dedup_key};

impl SandboxManagerService {
    /// A delayed hint after eviction or retry must never publish another
    /// capture or resubmit bytes.
    pub(super) async fn promote_suspend_upload(
        &self,
        sandbox_id: &str,
        hint: &PromoteSuspendUpload,
    ) -> Result<Response<EnqueueArtifactBackupResponse>, Status> {
        let artifact = hint
            .local_artifact_id
            .parse::<LocalArtifactId>()
            .map_err(|_| Status::invalid_argument("invalid local artifact id"))?;
        let job = self
            .snapshot_upload_worker
            .find_job_by_dedup_key(
                SNAPSHOT_UPLOAD_JOB_KIND,
                &artifact_backup_dedup_key(artifact),
            )?
            .ok_or_else(|| Status::not_found("upload no longer queued"))?;
        let payload = job
            .payload_as::<SnapshotUploadJobs>()
            .map_err(|_| Status::internal("invalid upload payload"))?;
        if payload.meta.sandbox_id != sandbox_id
            || payload.snapshot_id != hint.backup_attempt_id
            || payload.meta.local_artifact_id != Some(artifact)
            || payload.meta.artifact_origin != Some(ArtifactOrigin::Suspend)
            || payload.meta.artifact_kind != Some(ArtifactKind::Full)
        {
            return Err(Status::failed_precondition("suspend attempt changed"));
        }
        let priority = crate::db::jobs::JobPriority::new(FOREGROUND_PUSH_PRIORITY);
        // Cover both sides of a retry in one write, then notify the scheduler.
        crate::db::snapshot_upload_jobs::promote_active_upload(
            &*self.db_conn()?,
            &job.job_id,
            priority,
        )
        .map_err(|error| Status::internal(format!("persist upload priority: {error}")))?;
        self.snapshot_upload_worker.promote_pending_job(
            SNAPSHOT_UPLOAD_JOB_KIND,
            &job.job_id,
            priority,
        )?;
        // Read again after publishing priority: a handoff can have persisted
        // new transfer IDs since the identity check above.
        if let Some(current) = self.snapshot_upload_worker.get_job(&job.job_id)? {
            let current = current
                .payload_as::<SnapshotUploadJobs>()
                .map_err(|_| Status::internal("invalid upload payload"))?;
            crate::snapshot_upload_jobs::priority::promote_pushes(
                &self.volume_manager_socket_path,
                &current.job_ids,
            )
            .await;
        }
        // A failed plaintext handoff can leave a live VM and a durable
        // backup of the same capture. Don't make resume wait on replication.
        let resident_paused = self.lookup_sandbox(sandbox_id).is_ok_and(|row| {
            row.id == sandbox_id
                && row.state.is_unowned(crate::state::SandboxState::Paused)
                && row.current_local_artifact_id == Some(artifact)
                && row.current_local_artifact_origin == Some(ArtifactOrigin::Suspend)
                && row.current_local_artifact_kind == Some(ArtifactKind::Full)
                && (self.sandbox_runtime_live)(sandbox_id)
        });
        Ok(Response::new(EnqueueArtifactBackupResponse {
            resident_paused,
            local_artifact_id: artifact.to_string(),
            artifact_kind: crate::proto::ArtifactKind::Full as i32,
            backup_attempt_id: payload.snapshot_id,
        }))
    }
}
