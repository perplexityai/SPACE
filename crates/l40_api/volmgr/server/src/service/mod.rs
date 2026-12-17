mod admission;
mod artifacts;
mod auth;
mod rpc;
mod transfers;

#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pplx_space_host_layout::identities::users;
use pplx_space_uds_peer_auth::{UdsPeerAccount, UdsPeerAuthorizer};
use pplx_space_volmgr_client::proto::SubmitTransferResponse;
use pplx_space_volmgr_store::jobs::{JobWorker, PriorityBand, WorkerConfig};
use pplx_space_volmgr_store::{
    Connection, ConnectionGuard, JobPayloadRow, JobPayloadsError, SharedConnection,
    count_active_jobs, pending_or_running_job_payloads,
};
use tonic::{Request, Response, Status};

use crate::db;
use crate::executor::{
    ArtifactPayload, ShadowComparisonController, TransferExecutor, TransferExecutorConfig,
    TransferPayload,
};
use crate::staging::{StagingDir, StagingError};

pub use admission::TransferAdmission;
use auth::SANDBOX_MANAGER_PEERS;

#[cfg(test)]
use {
    crate::artifact::ArtifactId,
    crate::executor::{
        ArtifactEntryPayload, FileMode, PullExistingPolicy, TransferDedupOptions,
        TransferEncryption, dedup_key, snapshot_artifact_from_entry_role,
        snapshot_artifact_from_local_path,
    },
    crate::materialization::MaterializationMode,
    artifacts::{
        ArtifactRetryIdentity, artifact_request_matches, classify_artifact_retry,
        classify_pull_artifact_retry, parse_artifact_id, parse_batch_decryption_config,
        pull_artifact_dedup_key, pull_batch_entry_payload, push_batch_entry_payload,
        subject_class_artifact_dedup_key, validate_entry_roles,
    },
    pplx_space_accounts::JobId,
    pplx_space_artifact_model::SnapshotArtifact,
    pplx_space_byok_model::KekProvider,
    pplx_space_snapshot_model::TransferScopeId,
    pplx_space_subject_model::SubjectId,
    pplx_space_volmgr_client::proto::{
        AttachVolumeRequest, BatchDecryptionConfig, CancelTransferRequest, DetachVolumeRequest,
        ExistingFilePolicy, GetTransferJobRequest, ListTransferJobsRequest, PullFileBatchEntry,
        PullFileRequest, PullFilesAsyncRequest, PushFileBatchEntry, PushFileRequest,
        SnapshotArtifact as ProtoSnapshotArtifact, TransferJobStatus, VolumeSpec,
        cancel_transfer_request::Selector as CancelTransferSelector,
        volume_manager_server::VolumeManager,
    },
    pplx_space_volmgr_store::jobs::{JobExecutor, JobFailure, JobFailureReason, JobPriority},
    pplx_space_volmgr_store::transfer_scope_job_ids,
    std::path::Path,
    transfers::{
        MaterializationAssignment, artifact_materialization_mode, job_to_proto, parse_subject,
        pull_job_failure_status, push_duplicate_policy, rootfs_materialization_mode, submit_pull,
    },
};

const PUSH_KIND: &str = "push";
const PULL_KIND: &str = "pull";
const PUSH_ARTIFACT_KIND: &str = "push_artifact";
const PULL_ARTIFACT_KIND: &str = "pull_artifact";

#[derive(Clone)]
pub struct VolumeManagerService {
    db: SharedConnection,
    pub(crate) worker: JobWorker<TransferExecutor>,
    pub(crate) btrfs_submission: Arc<tokio::sync::Mutex<()>>,
    pub(crate) btrfs_push_enabled: bool,
    /// The node-manager `get_push_capabilities` asks; `None` dials the
    /// node-local socket. Tests set a served one.
    node_manager: Option<pplx_space_node_mgr_client::NodeManagerGrpcClient>,
    shadow_comparisons: ShadowComparisonController,
    staging: StagingDir,
    transfer_admission: TransferAdmission,
    peer_authorizer: UdsPeerAuthorizer,
}

pub struct VolumeManagerServiceConfig {
    pub push_concurrency: usize,
    pub push_priority_bands: Vec<PriorityBand>,
    pub pull_concurrency: usize,
    pub pull_priority_bands: Vec<PriorityBand>,
    pub transfer_timeout: Duration,
    pub max_attempts: i32,
    pub executor: TransferExecutorConfig,
}

impl VolumeManagerService {
    pub fn new(
        db_path: &str,
        staging_dir: impl Into<PathBuf>,
        config: VolumeManagerServiceConfig,
    ) -> Result<Self, NewServiceError> {
        let conn = db::open(db_path).map_err(NewServiceError::OpenDb)?;
        let db = SharedConnection::new(conn);
        let staging = StagingDir::ensure(staging_dir)?;
        let worker_config = WorkerConfig::new(1, config.transfer_timeout, config.max_attempts)
            .with_kind_concurrency(PUSH_KIND, config.push_concurrency)
            .with_kind_priority_bands(PUSH_KIND, config.push_priority_bands.clone())
            .with_kind_concurrency(crate::executor::copy::KIND, config.push_concurrency)
            .with_kind_concurrency(crate::btrfs_push::KIND, config.push_concurrency)
            .with_kind_priority_bands(crate::btrfs_push::KIND, config.push_priority_bands)
            .with_kind_concurrency(PULL_KIND, config.pull_concurrency)
            .with_kind_active_job_limit(PULL_KIND, config.pull_concurrency)
            .with_kind_priority_bands(PULL_KIND, config.pull_priority_bands);
        let btrfs_push_enabled = config.executor.compress
            && config.executor.snapshot_upload_mode.buffer_budget_bytes() > 0;
        let executor = TransferExecutor::new(config.executor, staging.root().to_path_buf());
        let shadow_comparisons = executor.shadow_comparison_controller();
        let worker = db.background_worker(executor, worker_config);
        Ok(Self {
            db,
            worker,
            shadow_comparisons,
            btrfs_submission: Default::default(),
            btrfs_push_enabled,
            node_manager: None,
            staging,
            transfer_admission: TransferAdmission::open(),
            peer_authorizer: UdsPeerAuthorizer::new(
                crate::SERVICE_NAME,
                [
                    UdsPeerAccount::with_fallback_uid(
                        users::SPACE_SBXMGR.name,
                        users::SPACE_SBXMGR.uid,
                    ),
                    UdsPeerAccount::with_fallback_uid(
                        users::SPACE_TMPLMGR.name,
                        users::SPACE_TMPLMGR.uid,
                    ),
                ],
            ),
        })
    }

    fn submit_object_copy(
        &self,
        request: Request<crate::proto::CopyObjectRequest>,
        operation: &'static str,
        kind: &'static str,
    ) -> Result<Response<SubmitTransferResponse>, Status> {
        let peer =
            self.peer_authorizer
                .authorize_request(&request, operation, SANDBOX_MANAGER_PEERS)?;
        let _admission = self.transfer_admission.enter_queued()?;
        let payload = crate::executor::copy::CopyPayload::try_from(request.into_inner())
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        self.authorize_sandbox_subject(&peer, payload.subject(), operation)?;
        let json =
            serde_json::to_string(&payload).map_err(|error| Status::internal(error.to_string()))?;
        // Reuse live work, but reverify after completion: retention may have
        // removed a previous destination before this new submission.
        let job_id = self.worker.submit(
            kind,
            &json,
            Some(&payload.subject().to_string()),
            Some(&payload.dedup_key()),
        )?;
        Ok(Response::new(SubmitTransferResponse {
            job_id: job_id.to_string(),
        }))
    }

    /// Returns a clone of the worker handle for [`run`](fn@crate::run): startup
    /// recovery, the terminal-job pruner and queue-metrics loops, and the drain
    /// sequence.
    pub fn worker(&self) -> JobWorker<TransferExecutor> {
        self.worker.clone()
    }

    pub fn shadow_comparison_controller(&self) -> ShadowComparisonController {
        self.shadow_comparisons.clone()
    }

    pub fn transfer_admission(&self) -> TransferAdmission {
        self.transfer_admission.clone()
    }

    /// Count durable transfer rows that have not reached a terminal state.
    pub fn active_transfer_count(&self) -> Result<u64, Status> {
        let conn = self.lock_db()?;
        count_active_jobs(&conn)
            .map_err(|error| Status::internal(format!("count active transfers: {error}")))
    }

    /// Sweep the staging dir, removing any file whose owning push job is
    /// no longer in `pending`/`running`. Call once at startup, **before**
    /// [`JobWorker::recover_and_log`], so that:
    ///   * files left by jobs that completed or permanently failed before
    ///     a prior process exit are reclaimed; and
    ///   * files still owned by jobs that the worker is about to re-spawn
    ///     are preserved.
    pub fn cleanup_staging_orphans(&self) -> Result<crate::staging::SweepReport, Status> {
        let keep = {
            let conn = self.lock_db()?;
            Self::collect_active_staged_paths(&conn)?
        };
        Ok(crate::staging::cleanup_orphans(self.staging.root(), &keep))
    }

    /// Collect every `staged_path` referenced by a push or artifact push job
    /// currently in `pending` or `running`. Goes through the worker's SQLite
    /// connection directly (rather than `worker.list_jobs`, which is bounded
    /// by a caller-supplied limit) because the keep-set **must be complete**:
    /// if a single staged_path were missing, `cleanup_orphans` would
    /// delete a file the worker is about to re-execute, reproducing the
    /// exact "entity not found" failure this module exists to prevent.
    fn collect_active_staged_paths(conn: &Connection) -> Result<HashSet<PathBuf>, Status> {
        let rows = pending_or_running_job_payloads(conn, [PUSH_KIND, PUSH_ARTIFACT_KIND]).map_err(
            |error| match error {
                JobPayloadsError::Prepare(e) => {
                    Status::internal(format!("prepare staged-paths query: {e}"))
                }
                JobPayloadsError::Execute(e) => {
                    Status::internal(format!("execute staged-paths query: {e}"))
                }
                JobPayloadsError::Row(e) => Status::internal(format!("read staged-paths row: {e}")),
            },
        )?;

        let mut out = HashSet::new();
        for JobPayloadRow { kind, payload } in rows {
            if kind == PUSH_ARTIFACT_KIND {
                if let Ok(artifact) = serde_json::from_str::<ArtifactPayload>(&payload) {
                    out.extend(
                        artifact
                            .entries
                            .into_iter()
                            .filter_map(|entry| entry.staged_path)
                            .map(PathBuf::from),
                    );
                }
            } else if let Ok(p) = serde_json::from_str::<TransferPayload>(&payload)
                && let Some(staged) = p.staged_path
            {
                out.insert(PathBuf::from(staged));
            }
        }
        Ok(out)
    }

    /// Publish a read-only view of the staging directory every `interval`
    /// until `shutdown`: file counts, bytes and oldest age by kind, and
    /// job-owned files older than `unreferenced_after` that no pending or
    /// running job names. It never removes a file. The directory is read on
    /// a blocking thread that stops between entries once `shutdown` fires.
    /// The job set is read only when an old job-owned file exists, and only
    /// if the shared database connection is free at that moment: the census
    /// never waits for it and skips that count for the tick instead. While
    /// it holds the connection for that one query, a submission waits for
    /// the query just as it does for the worker's queue-metrics read.
    pub async fn run_staging_census(
        self,
        interval: Duration,
        unreferenced_after: Duration,
        shutdown: tokio_util::sync::CancellationToken,
    ) {
        let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { biased; _ = shutdown.cancelled() => return, _ = tick.tick() => {} }
            let service = self.clone();
            let cancel = shutdown.clone();
            let read = tokio::task::spawn_blocking(move || {
                service.staging_census(unreferenced_after, &cancel)
            });
            let census = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                census = read => census,
            };
            match census {
                Ok(Some(census)) => crate::metrics::staging_census(&census),
                Ok(None) => return,
                Err(error) => tracing::warn!(%error, "staging census task failed"),
            }
        }
    }

    pub(crate) fn staging_census(
        &self,
        unreferenced_after: Duration,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Option<crate::staging::StagingCensus> {
        crate::staging::census(
            self.staging.root(),
            std::time::SystemTime::now(),
            unreferenced_after,
            cancel,
            || {
                let conn = self.db.try_lock()?;
                Self::collect_active_staged_paths(&conn)
                    .inspect_err(
                        |error| tracing::warn!(%error, "staging census could not read active jobs"),
                    )
                    .ok()
            },
        )
    }

    pub(crate) fn lock_db(&self) -> Result<ConnectionGuard<'_>, Status> {
        self.db
            .lock()
            .map_err(|e| Status::internal(format!("lock vol-mgr db: {e}")))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum NewServiceError {
    #[error("open volume-manager db: {0}")]
    OpenDb(#[source] pplx_space_volmgr_store::Error),
    #[error(transparent)]
    Staging(#[from] StagingError),
}
