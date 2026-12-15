//! A sealed drain's retained-capture check, not an alternative Delete RPC.

use std::path::{Path, PathBuf};
use std::time::Duration;

use pplx_space_node_api_client::proto::{
    ExecutionCurrency, GetExecutionCurrencyRequest, RetiredCapture,
};
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::Status;

use crate::db;
use crate::service::SandboxManagerService;
use crate::service::cleanup_support::CleanupLockTryResult;
use crate::service::suspend_snapshot_publication::{
    canonical_suspend_snapshot_dir, validate_suspend_snapshot_metadata,
};
use crate::snapshot_upload::SnapshotUploadJobs;
use crate::snapshot_upload_jobs::{self, RegistrationProbe};

impl SandboxManagerService {
    /// Caller owns the wake and artifact locks. Only Current falls back to
    /// ordinary retained-capture resolution. Bound the entire check, including
    /// connection and cancellation. No host work starts until the commit.
    pub(super) async fn reclaim_retired_capture(
        &self,
        seal: u64,
        row: &db::SandboxRow,
        pin: LocalArtifactId,
    ) -> Result<bool, Status> {
        tokio::time::timeout(
            Duration::from_secs(15),
            self.check_retired_capture(seal, row, pin),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("retired capture check timed out"))?
    }

    async fn check_retired_capture(
        &self,
        seal: u64,
        row: &db::SandboxRow,
        pin: LocalArtifactId,
    ) -> Result<bool, Status> {
        let route = row
            .space_api_route_identity
            .clone()
            .try_into_complete()
            .map_err(|e| Status::failed_precondition(format!("incomplete retired route: {e}")))?;
        let generation = route.execution_generation();
        let Some(pod) = route.pod_uid() else {
            return Err(Status::failed_precondition("missing retired pod identity"));
        };
        if self.node_local_capture_generation(row) != Some(generation)
            || self.local_node_id != Some(route.current_node_id())
            || route.sandbox_id().to_string() != row.id
        {
            return Err(Status::failed_precondition(
                "retired runtime identity mismatch",
            ));
        }
        let mut api = pplx_space_node_api_client::cluster::connect_from_env()
            .await
            .map_err(|e| Status::unavailable(format!("check retired capture: {e}")))?;
        let request = |id: LocalArtifactId| GetExecutionCurrencyRequest {
            sandbox_id: row.id.clone(),
            execution_generation: generation.get(),
            capture: Some(RetiredCapture {
                node_id: route.current_node_id().to_string(),
                pod_uid: pod.as_str().to_owned(),
                route_activation_id: route.activation_attempt_id().to_string(),
                local_artifact_id: id.to_string(),
            }),
        };
        let reply = api.get_execution_currency(request(pin)).await?.into_inner();
        if reply.currency() == ExecutionCurrency::Current {
            return Ok(false);
        }
        if reply.currency() != ExecutionCurrency::Retired || !reply.discard_unregistered_capture {
            return Err(Status::failed_precondition(
                "no permanent retirement and non-registration proof for this capture",
            ));
        }
        let CleanupLockTryResult::Acquired(_fence) = self.try_cleanup_fence(&row.id) else {
            return Err(Status::aborted("retired runtime cleanup is busy"));
        };
        let _staging = self
            .auto_lifecycle
            .try_staging_guard(&row.id)
            .ok_or_else(|| Status::aborted("restore staging still owns the runtime"))?;
        let node_execution = row
            .node_execution_id
            .ok_or_else(|| Status::failed_precondition("missing node execution identity"))?;
        let receiver = pplx_space_node_mgr_client::execution_fence::inspect_execution(
            &mut self.node_manager.lazy(),
            route.sandbox_id(),
        )
        .await?;
        if receiver.map(|f| f.current()) != Some(node_execution) {
            return Err(Status::failed_precondition(
                "node-manager execution differs from retired runtime",
            ));
        }
        let unknown = || {
            Status::failed_precondition(
                "retained capture has no matching original execution evidence",
            )
        };
        let artifact = self
            .local_artifacts
            .get(pin)
            .map_err(|e| Status::internal(format!("read retired capture: {e}")))?
            .ok_or_else(unknown)?;
        let root = self.cache_root().join(&row.id);
        let dir = canonical_suspend_snapshot_dir(&root);
        if artifact.sandbox_id != row.id || Path::new(&artifact.local_path) != dir {
            return Err(unknown());
        }
        let read_job = |id| {
            db::read::local_artifact_upload(&*self.db_conn()?, id)
                .map_err(|e| Status::internal(format!("read capture upload: {e}")))
        };
        let original = |job: &db::jobs::Job, id| {
            let payload = job
                .payload_as::<SnapshotUploadJobs>()
                .map_err(|_| unknown())?;
            // A node-local suspend vouched in its durable handoff even
            // before it wrote capture.json. Recovery does not vouch.
            if job.subject_id.as_deref() != Some(&row.id)
                || payload.meta.sandbox_id != row.id
                || payload.meta.local_artifact_id != Some(id)
                || payload.meta.artifact_kind != Some(artifact.artifact_kind)
                || payload.meta.artifact_origin != Some(artifact.artifact_origin)
                || payload.superseded
                || payload.snapshot_dir != dir
                || payload.execution_generation != Some(generation)
                || !payload.execution_generation_names_capture
                || !snapshot_upload_jobs::prepared_upload_requires_begin(&payload)
                || !payload.job_ids.is_empty()
            {
                return Err(unknown());
            }
            Ok(payload)
        };
        // A displaced suspend no longer has a catalog row or canonical
        // bytes. Its upload may still own a separate remote metadata copy.
        // Check that attempt too; a filename alone never admits a directory.
        for path in metadata_staging(&root)? {
            let id = crate::snapshot_upload::sidecar_artifact_id(&path).ok_or_else(unknown)?;
            let owner = read_job(id)?.ok_or_else(unknown)?;
            let payload = original(&owner, id)?;
            if !owner.is_terminal()
                || owner.status == db::jobs::JobStatus::Completed.as_str()
                || !crate::snapshot_upload::owns_staged_metadata(&payload, &path)
                    .map_err(|_| unknown())?
                || (id != pin
                    && !db::read::local_artifact_unowned(&*self.db_conn()?, id)
                        .map_err(|_| unknown())?)
            {
                return Err(unknown());
            }
            if id != pin {
                let prior = api.get_execution_currency(request(id)).await?.into_inner();
                if prior.currency() != ExecutionCurrency::Retired
                    || !prior.discard_unregistered_capture
                {
                    return Err(Status::failed_precondition(
                        "prior upload metadata still has an owner",
                    ));
                }
            }
        }
        let mut settled = None;
        if let Some(job) = read_job(pin)? {
            let payload = original(&job, pin)?;
            if job.status == db::jobs::JobStatus::Cancelling.as_str() {
                return Err(Status::aborted("the capture worker is still cancelling"));
            }
            if !matches!(snapshot_upload_jobs::prepared_begin_refused_as_superseded(&payload).await,
                    RegistrationProbe::Superseded(g) if g == generation)
            {
                return Err(Status::failed_precondition(
                    "capture registration refusal not confirmed",
                ));
            }
            // A prepared worker MUST register before handing a source
            // to volume-manager. No admitted attempt, no transfer IDs,
            // and no future first registration: only that worker can
            // remain. Cancellation alone isn't a join.
            let done = self
                .snapshot_upload_worker
                .cancel_job_and_wait(&job.job_id, Duration::from_secs(5))
                .await?;
            if !done.is_terminal()
                || done.status == db::jobs::JobStatus::Completed.as_str()
                || done.payload != job.payload
            {
                return Err(Status::aborted("capture upload ownership changed"));
            }
            settled = Some(done);
        }
        let metadata = validate_suspend_snapshot_metadata(&dir, Some(route.sandbox_id()))
            .map_err(|_| unknown())?;
        if metadata.local_artifact_id != pin {
            return Err(unknown());
        }
        if dir
            .join(crate::capture_record::CAPTURE_RECORD_FILENAME)
            .try_exists()
            .map_err(|_| unknown())?
            && crate::capture_record::read_capture_order(&dir, pin).map_err(|_| unknown())?
                != Some(generation)
        {
            return Err(unknown());
        }
        if settled.is_none()
            && crate::capture_record::superseded_generation(&dir, pin).map_err(|_| unknown())?
                != Some(generation)
        {
            return Err(unknown());
        }
        if self.activation_seal.status().sealed_generation != Some(seal) {
            return Err(Status::aborted("drain cancelled before cleanup"));
        }
        db::claim_retired_resident(&*self.db_conn()?, row, &artifact, settled.as_ref())
            .map_err(|e| Status::internal(format!("schedule retired execution cleanup: {e}")))?
            .ok_or_else(|| {
                Status::failed_precondition(
                    "retired execution changed or another local owner remains",
                )
            })?;
        self.ensure_cleanup_executor();
        self.cleanup_executor.notify();
        Ok(true)
    }
}

/// DeleteRow removes a whole local cache. Even unregistered staging or
/// another operation's retained disk must keep that cache out of its hands.
fn metadata_staging(root: &Path) -> Result<Vec<PathBuf>, Status> {
    let failed = |e| Status::failed_precondition(format!("cannot verify exclusive capture: {e}"));
    let mut staging = Vec::new();
    for entry in root.read_dir().map_err(failed)? {
        let entry = entry.map_err(failed)?;
        let kind = entry.file_type().map_err(failed)?;
        if kind.is_file() && entry.file_name() == "metadata.json" {
            continue;
        }
        if kind.is_dir() {
            match entry.file_name().to_str() {
                Some("instance" | "snapshot") => continue,
                Some(name) if name.starts_with(".artifact-metadata-") => {
                    staging.push(entry.path());
                    continue;
                }
                Some("snapshots") if entry.path().read_dir().map_err(failed)?.next().is_none() => {
                    continue;
                }
                _ => {}
            }
        }
        return Err(Status::failed_precondition(
            "other local cache contents prevent retired execution cleanup",
        ));
    }
    Ok(staging)
}
