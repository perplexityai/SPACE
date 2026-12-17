use std::path::{Path, PathBuf};

use pplx_space_accounts::JobId;
use pplx_space_artifact_model::{SnapshotArtifact, StorageUri, parse_snapshot_object_key};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::TransferScopeId;
use pplx_space_subject_model::SubjectId;
use pplx_space_volmgr_client::proto::{
    ExistingFilePolicy, GetTransferJobResponse, PullFileRequest, PushFileRequest, TransferJob,
    TransferJobStatus, VolumeSpec,
};
use pplx_space_volmgr_store::VolumeAttachment;
use pplx_space_volmgr_store::jobs::{
    DuplicatePolicy, Job, JobExecutor, JobFailure, JobFailureReason, JobPriority, JobWorker,
};
use tonic::Status;

use crate::executor::{
    FileMode, PullExistingPolicy, TransferDedupOptions, TransferPayload, dedup_key,
    parse_subject_id_with_legacy_fallback, snapshot_artifact_from_entry_role,
    snapshot_artifact_from_local_path,
};
use crate::materialization::MaterializationMode;
use crate::staging::{StagingDir, StagingError};

use super::artifacts::parse_snapshot_artifact;
use super::{PULL_KIND, PUSH_KIND, VolumeManagerService};

impl VolumeManagerService {
    pub(super) fn materialization_assignment(
        &self,
        subject: &SubjectId,
        artifacts: impl IntoIterator<Item = Option<SnapshotArtifact>>,
    ) -> MaterializationAssignment {
        let mut has_memory = false;
        let mut has_rootfs = false;
        for artifact in artifacts.into_iter().flatten() {
            has_memory |= artifact == SnapshotArtifact::Memory;
            has_rootfs |= artifact == SnapshotArtifact::Rootfs;
        }

        let rootfs_assignment = if has_rootfs {
            rootfs_materialization_mode(subject)
        } else {
            MaterializationMode::Disabled
        };
        MaterializationAssignment {
            mode: artifact_materialization_mode(subject, has_memory, has_rootfs, rootfs_assignment),
            rootfs_mode: has_rootfs.then_some(rootfs_assignment),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct MaterializationAssignment {
    pub(super) mode: MaterializationMode,
    pub(super) rootfs_mode: Option<MaterializationMode>,
}

impl From<MaterializationMode> for MaterializationAssignment {
    fn from(mode: MaterializationMode) -> Self {
        Self {
            mode,
            rootfs_mode: None,
        }
    }
}

pub(super) fn artifact_materialization_mode(
    subject: &SubjectId,
    has_memory: bool,
    has_rootfs: bool,
    rootfs_assignment: MaterializationMode,
) -> MaterializationMode {
    if !matches!(subject, SubjectId::Sandbox(_)) {
        MaterializationMode::Disabled
    } else if has_memory {
        MaterializationMode::Enabled
    } else if has_rootfs {
        rootfs_assignment
    } else {
        MaterializationMode::Disabled
    }
}

pub(super) fn rootfs_materialization_mode(subject: &SubjectId) -> MaterializationMode {
    if matches!(subject, SubjectId::Sandbox(_)) {
        MaterializationMode::Enabled
    } else {
        MaterializationMode::Disabled
    }
}

pub(super) fn attachment_to_proto(a: VolumeAttachment) -> VolumeSpec {
    VolumeSpec {
        name: a.name,
        s3_bucket: a.s3_bucket,
        s3_prefix: a.s3_prefix,
        s3_region: a.s3_region,
        read_only: a.read_only,
        byok_key_id: a.byok_key_id,
    }
}

pub(super) fn proto_to_attachment(spec: VolumeSpec) -> VolumeAttachment {
    VolumeAttachment {
        name: spec.name,
        s3_bucket: spec.s3_bucket,
        s3_prefix: spec.s3_prefix,
        s3_region: spec.s3_region,
        read_only: spec.read_only,
        byok_key_id: spec.byok_key_id,
    }
}

pub(super) fn db_err(e: pplx_space_volmgr_store::Error) -> Status {
    Status::internal(format!("volume-manager db error: {e}"))
}

pub(super) fn parse_uri(raw: &str) -> Result<StorageUri, Status> {
    StorageUri::parse(raw).map_err(|e| Status::invalid_argument(format!("invalid s3_uri: {e}")))
}

/// Parse the wire `subject_id` field into a typed [`SubjectId`].
///
/// Accepts two shapes via [`parse_subject_id_with_legacy_fallback`]:
///
/// - The kinded `"<kind>:<id>"` form — used by future template-manager
///   pulls (`"template:<name>"`) and by any caller that wants the kind
///   tag explicit on the wire.
/// - A bare sandbox UUID, including messages from older sandbox-manager
///   binaries during a rollout. Resolves to [`SubjectId::Sandbox`] without
///   requiring a coordinated client upgrade.
pub(super) fn parse_subject(raw: &str) -> Result<SubjectId, Status> {
    parse_subject_id_with_legacy_fallback(raw)
        .map_err(|e| Status::invalid_argument(format!("invalid subject_id: {e}")))
}

/// [`parse_subject`] for a request's subject, recording a sandbox subject's
/// canonical `sandbox_id` on the request span so the RPC is found by the same
/// value as the sandbox's other telemetry.
pub(super) fn parse_request_subject(raw: &str) -> Result<SubjectId, Status> {
    let subject = parse_subject(raw)?;
    if let SubjectId::Sandbox(sandbox_id) = &subject {
        tracing::Span::current().record("sandbox_id", tracing::field::display(sandbox_id));
    }
    Ok(subject)
}

pub(super) fn job_bytes_to_u64(bytes: i64) -> Result<u64, Status> {
    u64::try_from(bytes).map_err(|source| {
        Status::internal(format!(
            "job byte count must be non-negative: {bytes}: {source}"
        ))
    })
}

pub(super) fn pull_job_failure_status(job: &Job) -> Status {
    let message = format!(
        "pull failed: {}",
        job.error.as_deref().unwrap_or("unknown error")
    );
    match job.failure {
        Some(JobFailure::Permanent { reason }) => match reason {
            Some(JobFailureReason::NotFound) => Status::not_found(message),
            Some(JobFailureReason::PermissionDenied) => Status::permission_denied(message),
            Some(JobFailureReason::InvalidInput) => Status::invalid_argument(message),
            Some(JobFailureReason::Internal) => Status::internal(message),
            None => Status::failed_precondition(message),
        },
        Some(JobFailure::Retriable) => Status::unavailable(message),
        None => Status::internal(message),
    }
}

pub(super) fn parse_existing_file_policy(raw: i32) -> Result<PullExistingPolicy, Status> {
    match ExistingFilePolicy::try_from(raw) {
        Ok(ExistingFilePolicy::LegacySkipPresent) => Ok(PullExistingPolicy::LegacySkipPresent),
        Ok(ExistingFilePolicy::VerifiedReplica) => Ok(PullExistingPolicy::VerifiedReplica),
        Err(_) => Err(Status::invalid_argument(format!(
            "invalid existing_file_policy: {raw}"
        ))),
    }
}

fn transfer_job_status_code(status: TransferJobStatus) -> i32 {
    match status {
        TransferJobStatus::Unspecified => 0,
        TransferJobStatus::Pending => 1,
        TransferJobStatus::Running => 2,
        TransferJobStatus::Completed => 3,
        TransferJobStatus::Failed => 4,
        TransferJobStatus::Cancelling => 5,
        TransferJobStatus::Cancelled => 6,
    }
}

pub(super) fn job_to_proto(job: Job) -> Result<TransferJob, Status> {
    let payload = serde_json::from_str::<TransferPayload>(&job.payload).ok();
    let local_path = payload
        .as_ref()
        .map(|p| p.local_path.clone())
        .unwrap_or_default();
    let mut s3_uri = payload
        .as_ref()
        .map(|p| p.s3_uri.clone())
        .unwrap_or_default();
    if job.kind == crate::executor::copy::KIND {
        let copy: crate::executor::copy::CopyPayload = job
            .payload_as()
            .map_err(|error| Status::internal(format!("invalid copy job: {error}")))?;
        s3_uri = copy.destination().as_wire().to_string();
    }
    let transfer_scope_id = payload
        .as_ref()
        .and_then(|payload| payload.transfer_scope_id)
        .map(|scope| scope.to_string());
    let status = match job.status.as_str() {
        "pending" => TransferJobStatus::Pending,
        "running" => TransferJobStatus::Running,
        "completed" => TransferJobStatus::Completed,
        "failed" => TransferJobStatus::Failed,
        "cancelling" => TransferJobStatus::Cancelling,
        "cancelled" => TransferJobStatus::Cancelled,
        _ => TransferJobStatus::Unspecified,
    };
    Ok(TransferJob {
        job_id: job.job_id.to_string(),
        status: transfer_job_status_code(status),
        kind: job.kind,
        subject_id: job.subject_id.unwrap_or_default(),
        local_path,
        s3_uri,
        bytes_transferred: job_bytes_to_u64(job.bytes_processed)?,
        error: job.error,
        created_at: job.created_at,
        started_at: job.started_at,
        completed_at: job.completed_at,
        transfer_scope_id,
        attempts: u32::try_from(job.attempts).unwrap_or_default(),
    })
}

pub(super) async fn wait_for_transfer_job<E: JobExecutor>(
    worker: &JobWorker<E>,
    job_id: &JobId,
) -> Result<GetTransferJobResponse, Status> {
    let job = worker
        .wait_for_job(job_id, worker.worst_case_runtime())
        .await?;
    Ok(GetTransferJobResponse {
        job: Some(job_to_proto(job)?),
    })
}

pub(super) async fn submit_push<E: JobExecutor>(
    worker: &JobWorker<E>,
    staging: &StagingDir,
    req: &PushFileRequest,
) -> Result<JobId, Status> {
    // Reflink the caller's source into vol-mgr-owned staging first. The
    // upload reads bytes from the staged copy, so an unlink or rewrite of
    // the original between submit time and worker dequeue (e.g. a later
    // cleanup pass over the same paths) can no longer race the upload.
    // Done before submit so failures here surface synchronously and we
    // never enqueue a job that can't reach its data.
    let staged = stage_push_source(staging, &req.local_path).await?;
    register_push_job(worker, req, staged).await
}

/// Stage a push source file into vol-mgr-owned staging. Split out of
/// [`submit_push`] so batched callers can pre-stage every source up front
/// — fail-fast before any irreversible side effect like a credmgr
/// `IssueDek` round-trip — and then call [`register_push_job`] per file
/// with the already-staged path.
pub(super) async fn stage_push_source(
    staging: &StagingDir,
    local_path: &str,
) -> Result<PathBuf, Status> {
    let src = Path::new(local_path);
    staging.stage(src).await.map_err(|e| match e {
        StagingError::Stage { .. } => Status::failed_precondition(e.to_string()),
        StagingError::CreateDir { .. } => Status::internal(e.to_string()),
    })
}

/// Best-effort unlink of a pre-staged path. Used to roll back the
/// partial result of a `stage_push_source` batch when a later file in
/// the batch fails to stage.
pub(super) async fn unstage_push_source(path: &Path) {
    if let Err(e) = tokio::fs::remove_file(path).await
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            staged_path = %path.display(),
            error = %e,
            "failed to remove pre-staged file during batch rollback",
        );
    }
}

/// Register the upload job for an already-staged push request. Mirrors
/// the second half of the single-file [`submit_push`] flow — dedup-key
/// computation, worker submit, post-submit orphan cleanup — taking the
/// pre-staged path explicitly so batched callers can hand in paths from
/// [`stage_push_source`].
pub(super) async fn register_push_job<E: JobExecutor>(
    worker: &JobWorker<E>,
    req: &PushFileRequest,
    staged: PathBuf,
) -> Result<JobId, Status> {
    let staged_str = staged.to_string_lossy().into_owned();

    // Single-file pushes are always plaintext: envelope encryption is a
    // property of an artifact (`PushFilesAsync`), never a single file.
    let payload = TransferPayload {
        subject_id: req.subject_id.clone(),
        local_path: req.local_path.clone(),
        s3_uri: req.s3_uri.clone(),
        transfer_scope_id: None,
        snapshot_artifact: snapshot_artifact_from_local_path(Path::new(&req.local_path)),
        staged_path: Some(staged_str.clone()),
        raw: false,
        file_mode: None,
        existing_file_policy: PullExistingPolicy::LegacySkipPresent,
        materialization_mode: MaterializationMode::Disabled,
        rootfs_materialization_mode: None,
        encryption: None,
        artifact_id: None,
        entry_role: None,
    }
    .to_json();
    // `raw` is meaningless on push (we always upload exactly the bytes the
    // caller gave us, optionally pre-compressed by vol-mgr's `compress`
    // config); pass `false` so push jobs share the same dedup namespace.
    let dk = dedup_key(
        "push",
        &req.subject_id,
        &req.local_path,
        &req.s3_uri,
        false,
        TransferDedupOptions::default(),
    );

    // Submit. On error the freshly reflinked file is an orphan in the
    // staging dir — the startup GC would reclaim it eventually, but a
    // flapping submitter could fill the staging dir in the meantime.
    // Best-effort unlink on the spot, then propagate the original error.
    let duplicate_policy = push_duplicate_policy(req);
    let job_id = match worker.submit_with_priority_and_duplicate_policy(
        PUSH_KIND,
        &payload,
        Some(&req.subject_id),
        Some(&dk),
        JobPriority::new(req.priority),
        duplicate_policy,
    ) {
        Ok(id) => id,
        Err(submit_err) => {
            if !crate::staging::is_memory_lease(&staged)
                && let Err(remove_err) = tokio::fs::remove_file(&staged).await
                && remove_err.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(
                    staged_path = %staged_str,
                    subject_id = %req.subject_id,
                    error = %remove_err,
                    "failed to remove staged file after submit error"
                );
            }
            return Err(submit_err);
        }
    };

    // Dedup detection: if the worker returned an existing job (same
    // dedup_key in `pending`/`running`), our just-reflinked file is an
    // orphan — the running job's payload still points at its own staged
    // path. Read-only leases are collected from the durable census instead.
    if !crate::staging::is_memory_lease(&staged)
        && let Ok(Some(job)) = worker.get_job(&job_id)
        && let Ok(persisted) = serde_json::from_str::<TransferPayload>(&job.payload)
        && persisted.staged_path.as_deref() != Some(staged_str.as_str())
        && let Err(e) = tokio::fs::remove_file(&staged).await
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            job_id = %job_id,
            staged_path = %staged_str,
            subject_id = %req.subject_id,
            error = %e,
            "failed to remove orphan staged file after dedup hit"
        );
    }

    Ok(job_id)
}

pub(super) fn push_duplicate_policy(req: &PushFileRequest) -> DuplicatePolicy {
    if immutable_suspend_artifact(req).is_some() {
        // Snapshot object keys include an immutable backup-attempt identity.
        // A retry may therefore rejoin a completed transfer across the
        // caller's submit-to-persist gap. Generic PushFile callers can reuse
        // paths and destinations for changed bytes and remain active-only.
        DuplicatePolicy::ReuseExistingOrCompleted
    } else {
        DuplicatePolicy::ReuseExisting
    }
}

fn immutable_suspend_artifact(req: &PushFileRequest) -> Option<(SandboxId, SnapshotArtifact)> {
    let subject = req.subject_id.strip_prefix("sandbox:")?;
    let sandbox = subject.parse().ok()?;
    let storage = StorageUri::parse(&req.s3_uri).ok()?;
    let object = parse_snapshot_object_key(&storage.key_prefix)?;
    if object.sandbox_id != subject {
        return None;
    }
    object.snapshot_id.parse::<uuid::Uuid>().ok()?;
    Some((
        sandbox,
        snapshot_artifact_from_entry_role(object.file_name)?,
    ))
}

/// Skip the RPC for ordinary directories. This is only a hint: node-manager
/// reopens the canonical source and verifies it is a Btrfs subvolume.
async fn memory_candidate(req: &PushFileRequest) -> Option<SandboxId> {
    use std::os::unix::fs::MetadataExt;
    let (sandbox, SnapshotArtifact::Memory) = immutable_suspend_artifact(req)? else {
        return None;
    };
    let cache = pplx_space_host_layout::paths::sandbox_cache_dir(&sandbox.to_string());
    if req.local_path != format!("{cache}/snapshot/memory") {
        return None;
    }
    let parent = tokio::fs::symlink_metadata(&cache).await.ok()?;
    let source = tokio::fs::symlink_metadata(Path::new(&cache).join("snapshot"))
        .await
        .ok()?;
    (source.dev() != parent.dev()).then_some(sandbox)
}

impl VolumeManagerService {
    pub(super) async fn submit_snapshot_or_file(
        &self,
        req: &PushFileRequest,
    ) -> Result<JobId, Status> {
        use pplx_space_node_mgr_client::proto::BtrfsStageMemoryRequest;
        if let Some(sandbox) = memory_candidate(req).await {
            let _submission = self.memory_submission.read().await;
            let mut node = self
                .node_manager
                .clone()
                .unwrap_or_else(pplx_space_node_mgr_client::lazy);
            let lease = crate::staging::MemoryLease(uuid::Uuid::now_v7());
            let result = node
                .btrfs_stage_memory(BtrfsStageMemoryRequest {
                    sandbox_id: sandbox.to_string(),
                    lease_id: lease.0.to_string(),
                })
                .await;
            match result {
                Ok(reply) if reply.get_ref().staged => {
                    let staged = lease.path();
                    tokio::fs::File::open(&staged).await.map_err(|e| {
                        Status::failed_precondition(format!("open memory lease: {e}"))
                    })?;
                    return register_push_job(&self.worker, req, staged).await;
                }
                Ok(_) => (),
                Err(status) if status.code() == tonic::Code::Unimplemented => (),
                Err(status) => return Err(status),
            }
        }
        submit_push(&self.worker, &self.staging, req).await
    }
}

pub(super) fn submit_pull<E: JobExecutor>(
    worker: &JobWorker<E>,
    req: &PullFileRequest,
    assignment: impl Into<MaterializationAssignment>,
) -> Result<JobId, Status> {
    let assignment = assignment.into();
    let file_mode = req
        .file_mode
        .map(FileMode::new)
        .transpose()
        .map_err(|e| Status::invalid_argument(e.to_string()))?;
    let existing_file_policy = parse_existing_file_policy(req.existing_file_policy)?;
    let requested_snapshot_artifact =
        parse_snapshot_artifact(req.snapshot_artifact, "snapshot_artifact")?;
    let transfer_scope_id = req
        .transfer_scope_id
        .as_deref()
        .map(str::parse::<TransferScopeId>)
        .transpose()
        .map_err(|error| Status::invalid_argument(format!("transfer_scope_id: {error}")))?;
    // Single-file pulls are always plaintext; encrypted transfers go
    // through `PullFilesAsync` as an artifact.
    // Pull writes to `local_path` (it doesn't read from it), so there's
    // no submit-time-vs-execute-time race to defend against: nothing in
    // the staging area would help.
    let payload = TransferPayload {
        subject_id: req.subject_id.clone(),
        local_path: req.local_path.clone(),
        s3_uri: req.s3_uri.clone(),
        transfer_scope_id,
        snapshot_artifact: requested_snapshot_artifact,
        staged_path: None,
        raw: req.raw,
        file_mode,
        existing_file_policy,
        materialization_mode: assignment.mode,
        rootfs_materialization_mode: assignment.rootfs_mode,
        encryption: None,
        artifact_id: None,
        entry_role: None,
    }
    .to_json();
    let mut dk = dedup_key(
        PULL_KIND,
        &req.subject_id,
        &req.local_path,
        &req.s3_uri,
        req.raw,
        TransferDedupOptions {
            file_mode,
            existing_file_policy,
            snapshot_artifact: requested_snapshot_artifact,
            materialization_mode: assignment.mode,
            encryption: None,
        },
    );
    if let Some(rootfs_mode) = assignment.rootfs_mode {
        dk.push_str("\0rootfs-materialization=");
        dk.push_str(rootfs_mode.as_str());
    }
    if let Some(scope) = transfer_scope_id {
        dk.push_str("\0scope=");
        dk.push_str(&scope.to_string());
    }
    worker.submit_with_priority(
        PULL_KIND,
        &payload,
        Some(&req.subject_id),
        Some(&dk),
        JobPriority::new(req.priority),
    )
}

pub(super) fn effective_pull_snapshot_artifact(
    req: &PullFileRequest,
) -> Result<Option<SnapshotArtifact>, Status> {
    Ok(
        parse_snapshot_artifact(req.snapshot_artifact, "snapshot_artifact")?
            .or_else(|| snapshot_artifact_from_local_path(Path::new(&req.local_path))),
    )
}

pub(super) fn parse_job_id(raw: &str) -> Result<JobId, Status> {
    raw.parse()
        .map_err(|error| Status::invalid_argument(format!("job_id: {error}")))
}
