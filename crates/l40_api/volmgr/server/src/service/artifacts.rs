use std::collections::HashSet;
use std::path::PathBuf;

use pplx_space_accounts::OrgId;
use pplx_space_artifact_model::SnapshotArtifact;
use pplx_space_byok_model::{KekProvider, MasterKeyIdentifier};
use pplx_space_subject_model::SubjectId;
use pplx_space_volmgr_client::proto::{
    BatchDecryptionConfig, BatchEncryptionConfig, PullFileBatchEntry, PullFilesAsyncRequest,
    PullFilesAsyncResponse, PushFileBatchEntry, PushFilesAsyncRequest, PushFilesAsyncResponse,
    SnapshotArtifact as ProtoSnapshotArtifact,
};
use pplx_space_volmgr_client::snapshot_artifact_from_proto;
use pplx_space_volmgr_store::jobs::{Job, JobExecutor, JobWorker};
use tonic::{Request, Response, Status};

use crate::artifact::{ArtifactEntryRole, ArtifactId};
use crate::crypto::wrap_aad;
use crate::executor::{
    ArtifactEntryPayload, ArtifactPayload, FileMode, TransferEncryption,
    snapshot_artifact_from_entry_role,
};
use crate::materialization::MaterializationMode;

use super::auth::{TRANSFER_MANAGER_PEERS, artifact_job_matches_subject_class};
use super::transfers::{
    MaterializationAssignment, parse_request_subject, parse_uri, stage_push_source,
    unstage_push_source,
};
use super::{PULL_ARTIFACT_KIND, PUSH_ARTIFACT_KIND, VolumeManagerService};

pub(super) fn pull_artifact_dedup_key(
    artifact_dedup: &str,
    assignment: impl Into<MaterializationAssignment>,
) -> String {
    let assignment = assignment.into();
    let mut key = format!("{artifact_dedup}{}", assignment.mode.dedup_suffix());
    if let Some(rootfs_mode) = assignment.rootfs_mode {
        key.push_str("\0rootfs-materialization=");
        key.push_str(rootfs_mode.as_str());
    }
    key
}

pub(super) fn subject_class_artifact_dedup_key(
    subject: &SubjectId,
    artifact_id: &ArtifactId,
) -> String {
    format!("subject-kind={}\0artifact-id={artifact_id}", subject.kind())
}

#[derive(Clone, Copy, Debug)]
pub(super) struct ArtifactRetryIdentity<'a> {
    artifact_id: &'a str,
    dedup: &'a str,
}

impl<'a> ArtifactRetryIdentity<'a> {
    pub(super) fn scoped(artifact_id: &'a str, dedup: &'a str) -> Self {
        Self { artifact_id, dedup }
    }

    #[cfg(test)]
    pub(super) fn legacy(artifact_id: &'a str) -> Self {
        Self::scoped(artifact_id, artifact_id)
    }
}

/// Within one subject class, an artifact id identifies one immutable file set
/// and key across every materialization layout. Validate all durable mode
/// records against that identity, but only reuse a job whose layout contract
/// matches the request. A live job from before rootfs-scoped assignments
/// either satisfies a dense rootfs request or blocks an incompatible retry
/// until it becomes terminal.
pub(super) fn classify_pull_artifact_retry<E: JobExecutor>(
    worker: &JobWorker<E>,
    identity: ArtifactRetryIdentity<'_>,
    assignment: impl Into<MaterializationAssignment>,
    entries: &[ArtifactEntryPayload],
    kek: Option<(&OrgId, &KekProvider, &MasterKeyIdentifier)>,
    wrapped_dek: Option<&[u8]>,
    mut is_authorized: impl FnMut(&Job) -> bool,
) -> Result<Option<Job>, Status> {
    let ArtifactRetryIdentity { artifact_id, dedup } = identity;
    let assignment = assignment.into();
    let mut reusable = None;
    let mut incompatible_legacy_live = None;
    for existing_mode in [
        MaterializationMode::Disabled,
        MaterializationMode::Shadow,
        MaterializationMode::Enabled,
    ] {
        let rootfs_modes = if assignment.rootfs_mode.is_some() {
            [
                None,
                Some(MaterializationMode::Disabled),
                Some(MaterializationMode::Shadow),
                Some(MaterializationMode::Enabled),
            ]
            .as_slice()
        } else {
            [None].as_slice()
        };
        for &rootfs_mode in rootfs_modes {
            let existing_assignment = MaterializationAssignment {
                mode: existing_mode,
                rootfs_mode,
            };
            let dedup_key = pull_artifact_dedup_key(dedup, existing_assignment);
            let Some(existing) = worker.find_job_by_dedup_key(PULL_ARTIFACT_KIND, &dedup_key)?
            else {
                continue;
            };
            if !is_authorized(&existing) {
                continue;
            }
            let Some((job, _)) =
                classify_artifact_retry(existing, artifact_id, entries, kek, wrapped_dek)?
            else {
                continue;
            };
            if existing_assignment == assignment
                || (existing_assignment.rootfs_mode.is_none()
                    && assignment.rootfs_mode == Some(MaterializationMode::Disabled)
                    && existing_assignment.mode == assignment.mode)
            {
                reusable = Some(job);
            } else if existing_assignment.rootfs_mode.is_none()
                && assignment.rootfs_mode.is_some()
                && !job.is_terminal()
            {
                incompatible_legacy_live = Some(job);
            }
        }
    }
    if reusable.is_some() {
        return Ok(reusable);
    }
    if let Some(job) = incompatible_legacy_live {
        return Err(Status::unavailable(format!(
            "artifact_id {artifact_id} has legacy materialization job {} still {}; retry after it reaches a terminal state",
            job.job_id, job.status
        )));
    }
    Ok(None)
}

impl VolumeManagerService {
    pub(super) async fn handle_push_files_async(
        &self,
        request: Request<PushFilesAsyncRequest>,
    ) -> Result<Response<PushFilesAsyncResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "push_files_async",
            TRANSFER_MANAGER_PEERS,
        )?;
        let _admission = self.transfer_admission.enter_queued()?;
        let req = request.into_inner();
        if req.files.is_empty() {
            return Err(Status::invalid_argument("files must not be empty"));
        }
        let artifact_id = parse_artifact_id(&req.artifact_id)?;
        let subject = parse_request_subject(&req.subject_id)?;
        self.authorize_sandbox_subject(&peer, &subject, "push_files_async")?;
        // Encrypted artifacts bind the wrap AAD to (org, sandbox), so they
        // require a sandbox subject; plaintext pushes accept any valid
        // subject (matching pull — vol-mgr stays artifact-generic).
        let sandbox_id = if req.encryption.is_some() {
            match &subject {
                SubjectId::Sandbox(id) => Some(*id),
                SubjectId::Template(_) => {
                    return Err(Status::invalid_argument(
                        "PushFilesAsync / PullFilesAsync require a sandbox subject",
                    ));
                }
            }
        } else {
            None
        };
        let dedup = artifact_id.to_string();

        // Validate every entry URI up front, and — for encrypted artifacts —
        // every role (non-empty, bounded, NUL-free, and unique so two
        // entries can't share a per-chunk AAD). Fail synchronously here
        // rather than after a DEK is issued or a job submitted.
        for (idx, entry) in req.files.iter().enumerate() {
            parse_uri(&entry.s3_uri).map_err(|e| {
                Status::invalid_argument(format!("files[{idx}].s3_uri: {}", e.message()))
            })?;
        }
        if req.encryption.is_some() {
            validate_entry_roles(req.files.iter().map(|f| f.role.as_str()))?;
        }

        // Parse the KEK identity once (push carries no wrapped DEK — vol-mgr
        // mints it). Reused for the retry-equivalence check and IssueDek.
        let kek = req
            .encryption
            .map(parse_batch_encryption_config)
            .transpose()?;
        let subject_id = req.subject_id;

        // The artifact's entries as they will persist, minus `staged_path`
        // (filled after staging). Built now so the retry-equivalence check can
        // compare against the persisted record.
        let mut entries: Vec<ArtifactEntryPayload> = req
            .files
            .into_iter()
            .enumerate()
            .map(|(index, entry)| push_batch_entry_payload(entry, index))
            .collect::<Result<_, Status>>()?;

        // Idempotent recovery, before any filesystem work or DEK issue: an
        // equivalent retry returns the same job + persisted wrap; a retry whose
        // contents diverge from the persisted artifact is rejected; a retry
        // after a terminally-failed attempt falls through to mint a fresh job
        // (returning the failed job would report failure as success and leak
        // its wrap back as if the upload had landed).
        if let Some(existing) = self
            .worker
            .find_job_by_dedup_key(PUSH_ARTIFACT_KIND, &dedup)?
        {
            let kek_id = kek
                .as_ref()
                .map(|k| (&k.organization_id, &k.provider, &k.master_key_identifier));
            if let Some((existing, persisted)) =
                classify_artifact_retry(existing, &dedup, &entries, kek_id, None)?
            {
                return Ok(Response::new(PushFilesAsyncResponse {
                    job_id: existing.job_id.to_string(),
                    wrapped_dek: persisted.encryption.map(|e| e.wrapped_dek),
                }));
            }
        }

        // Pre-stage every source into vol-mgr-owned staging before issuing
        // the DEK: a missing/unreadable source fails fast, and the upload is
        // insulated from a later unlink of the caller's original between
        // submit and execute. On any staging failure, unstage what we
        // already staged.
        let mut staged_paths: Vec<PathBuf> = Vec::with_capacity(entries.len());
        for (idx, entry) in entries.iter().enumerate() {
            match stage_push_source(&self.staging, &entry.local_path).await {
                Ok(staged) => staged_paths.push(staged),
                Err(status) => {
                    for already in &staged_paths {
                        unstage_push_source(already).await;
                    }
                    return Err(Status::new(
                        status.code(),
                        format!("files[{idx}].local_path: {}", status.message()),
                    ));
                }
            }
        }

        // Issue exactly one DEK for the artifact when encryption is set,
        // bound to the artifact-level wrap AAD `(org, sandbox)`. The
        // plaintext DEK is dropped here (the `Zeroizing` wrapper scrubs
        // it); every entry re-unwraps from the persisted wrap at execute
        // time, so the caller never sees the plaintext bytes.
        let encryption = match kek {
            None => None,
            Some(parsed) => {
                // `kek.is_some()` iff `req.encryption.is_some()`, which is the
                // exact condition under which `sandbox_id` was resolved above.
                let sandbox_id =
                    sandbox_id.expect("encrypted artifact ⇒ sandbox subject resolved above");
                let aad = wrap_aad(parsed.organization_id, &sandbox_id);
                let issued = match crate::credentials::issue_dek(
                    parsed.organization_id,
                    parsed.provider,
                    &parsed.master_key_identifier,
                    &aad,
                )
                .await
                {
                    Ok(issued) => issued,
                    Err(e) => {
                        for already in &staged_paths {
                            unstage_push_source(already).await;
                        }
                        return Err(issue_dek_error_to_status(e));
                    }
                };
                Some(TransferEncryption {
                    organization_id: parsed.organization_id,
                    provider: parsed.provider,
                    master_key_identifier: parsed.master_key_identifier,
                    wrapped_dek: issued.wrapped_dek,
                })
            }
        };

        // Fill staged paths and submit the durable artifact record as ONE job.
        // The submit persists the record — including the wrap — BEFORE any
        // upload runs, so recovery never depends on this response.
        for (entry, staged) in entries.iter_mut().zip(staged_paths.iter()) {
            entry.staged_path = Some(staged.to_string_lossy().into_owned());
        }
        let payload = ArtifactPayload {
            subject_id: subject_id.clone(),
            artifact_id: dedup.clone(),
            entries,
            materialization_mode: MaterializationMode::Disabled,
            rootfs_materialization_mode: None,
            encryption,
        };
        let job_id = self.worker.submit(
            PUSH_ARTIFACT_KIND,
            &payload.to_json(),
            Some(&subject_id),
            Some(&dedup),
        )?;

        // Race guard for two concurrent first submits of the same artifact_id:
        // `submit` dedups onto the winner's pending/running job, so the
        // persisted payload is the winner's and our staged copies are orphans.
        // Compare the full staged-path set (not just the first entry) to decide
        // whether we won; unstage our copies on a dedup loss; return the wrap
        // that is actually persisted (== what execute will use).
        let persisted = self
            .worker
            .get_job(&job_id)?
            .ok_or_else(|| Status::internal("submitted artifact job vanished"))?;
        let persisted_payload = ArtifactPayload::from_json(&persisted.payload)
            .map_err(|e| Status::internal(format!("read artifact payload: {}", e.message())))?;
        let ours_won = persisted_payload.entries.len() == staged_paths.len()
            && persisted_payload
                .entries
                .iter()
                .zip(&staged_paths)
                .all(|(e, s)| e.staged_path.as_deref() == Some(s.to_string_lossy().as_ref()));
        if !ours_won {
            for staged in &staged_paths {
                unstage_push_source(staged).await;
            }
        }

        Ok(Response::new(PushFilesAsyncResponse {
            job_id: job_id.to_string(),
            wrapped_dek: persisted_payload.encryption.map(|e| e.wrapped_dek),
        }))
    }

    pub(super) async fn handle_pull_files_async(
        &self,
        request: Request<PullFilesAsyncRequest>,
    ) -> Result<Response<PullFilesAsyncResponse>, Status> {
        let peer = self.peer_authorizer.authorize_request(
            &request,
            "pull_files_async",
            TRANSFER_MANAGER_PEERS,
        )?;
        let _admission = self.transfer_admission.enter_queued()?;
        let req = request.into_inner();
        if req.files.is_empty() {
            return Err(Status::invalid_argument("files must not be empty"));
        }
        let artifact_id = parse_artifact_id(&req.artifact_id)?;
        let subject = parse_request_subject(&req.subject_id)?;
        self.authorize_transfer_subject(&peer, &subject, "pull_files_async")?;
        // Encrypted artifacts require a sandbox subject so the wrap AAD's
        // `(org, sandbox, artifact_id)` reproduces at execute time; plaintext
        // pulls accept any subject.
        let subject = if req.encryption.is_some() {
            match subject {
                SubjectId::Sandbox(id) => SubjectId::Sandbox(id),
                SubjectId::Template(_) => {
                    return Err(Status::invalid_argument(
                        "PushFilesAsync / PullFilesAsync require a sandbox subject",
                    ));
                }
            }
        } else {
            subject
        };
        for (idx, entry) in req.files.iter().enumerate() {
            parse_uri(&entry.s3_uri).map_err(|e| {
                Status::invalid_argument(format!("files[{idx}].s3_uri: {}", e.message()))
            })?;
        }
        if req.encryption.is_some() {
            validate_entry_roles(req.files.iter().map(|f| f.role.as_str()))?;
        }

        // Batch entries don't carry `raw`; the standard transparent-
        // decompress path runs on every entry. Raw-byte pulls
        // (template-manager) keep using single-file `SubmitPullFile`.
        let entries: Vec<ArtifactEntryPayload> = req
            .files
            .into_iter()
            .enumerate()
            .map(|(index, entry)| pull_batch_entry_payload(entry, index))
            .collect::<Result<_, Status>>()?;

        let dedup = artifact_id.to_string();
        let scoped_dedup = subject_class_artifact_dedup_key(&subject, &artifact_id);
        let assignment = self.materialization_assignment(
            &subject,
            entries.iter().map(effective_entry_snapshot_artifact),
        );
        let job_dedup = pull_artifact_dedup_key(&scoped_dedup, assignment);
        let encryption = req
            .encryption
            .map(parse_batch_decryption_config)
            .transpose()?;
        let subject_id = req.subject_id;

        // Idempotent recovery: an equivalent retry returns the same job;
        // contents that diverge from the persisted artifact (entries or the
        // supplied wrap) are rejected; a terminally-failed prior attempt falls
        // through to mint a fresh job so a corrected retry can make progress
        // (returning the failed job would let a `GetTransferJob` poll see the
        // old failure and never advance).
        let kek_id = encryption
            .as_ref()
            .map(|e| (&e.organization_id, &e.provider, &e.master_key_identifier));
        let wrap = encryption.as_ref().map(|e| e.wrapped_dek.as_slice());
        let existing = classify_pull_artifact_retry(
            &self.worker,
            ArtifactRetryIdentity::scoped(&dedup, &scoped_dedup),
            assignment,
            &entries,
            kek_id,
            wrap,
            |job| artifact_job_matches_subject_class(job, &subject),
        )?;
        // During rollout, recover a same-class job written with the old
        // subject-agnostic key. A collision owned by the other manager class
        // is ignored so the class-scoped submission below can make progress.
        let existing = match existing {
            Some(existing) => Some(existing),
            None => classify_pull_artifact_retry(
                &self.worker,
                ArtifactRetryIdentity::scoped(&dedup, &dedup),
                assignment,
                &entries,
                kek_id,
                wrap,
                |job| artifact_job_matches_subject_class(job, &subject),
            )?,
        };
        if let Some(existing) = existing {
            self.authorize_artifact_job(&peer, &subject, &existing, "pull_files_async")?;
            return Ok(Response::new(PullFilesAsyncResponse {
                job_id: existing.job_id.to_string(),
            }));
        }

        let payload = ArtifactPayload {
            subject_id: subject_id.clone(),
            artifact_id: dedup.clone(),
            entries,
            materialization_mode: assignment.mode,
            rootfs_materialization_mode: assignment.rootfs_mode,
            encryption,
        };
        let job_id = self.worker.submit(
            PULL_ARTIFACT_KIND,
            &payload.to_json(),
            Some(&subject_id),
            Some(&job_dedup),
        )?;
        let persisted = self
            .worker
            .get_job(&job_id)?
            .ok_or_else(|| Status::internal("submitted artifact job vanished"))?;
        self.authorize_artifact_job(&peer, &subject, &persisted, "pull_files_async")?;
        Ok(Response::new(PullFilesAsyncResponse {
            job_id: job_id.to_string(),
        }))
    }
}

/// Parsed shape of [`BatchEncryptionConfig`] after the gRPC boundary.
pub(super) struct ParsedBatchEncryption {
    pub(super) organization_id: OrgId,
    pub(super) provider: KekProvider,
    pub(super) master_key_identifier: MasterKeyIdentifier,
}

pub(super) fn parse_batch_encryption_config(
    cfg: BatchEncryptionConfig,
) -> Result<ParsedBatchEncryption, Status> {
    let organization_id: OrgId = cfg
        .organization_id
        .trim()
        .parse()
        .map_err(|e| Status::invalid_argument(format!("encryption.organization_id: {e}")))?;
    let provider: KekProvider = cfg
        .provider
        .trim()
        .parse()
        .map_err(|e| Status::invalid_argument(format!("encryption.provider: {e}")))?;
    let master_key_identifier: MasterKeyIdentifier =
        cfg.master_key_identifier.trim().parse().map_err(|e| {
            Status::invalid_argument(format!("encryption.master_key_identifier: {e}"))
        })?;
    Ok(ParsedBatchEncryption {
        organization_id,
        provider,
        master_key_identifier,
    })
}

/// Parse a pull-side [`BatchDecryptionConfig`] into the typed
/// [`TransferEncryption`] stored on the artifact's entries. The
/// caller-supplied `wrapped_dek` is the wrap recorded from the paired
/// `PushFilesAsync`; vol-mgr re-unwraps it (bound to the artifact wrap
/// AAD) at execute time.
pub(super) fn parse_batch_decryption_config(
    cfg: BatchDecryptionConfig,
) -> Result<TransferEncryption, Status> {
    let organization_id: OrgId = cfg
        .organization_id
        .trim()
        .parse()
        .map_err(|e| Status::invalid_argument(format!("encryption.organization_id: {e}")))?;
    let provider: KekProvider = cfg
        .provider
        .trim()
        .parse()
        .map_err(|e| Status::invalid_argument(format!("encryption.provider: {e}")))?;
    let master_key_identifier: MasterKeyIdentifier =
        cfg.master_key_identifier.trim().parse().map_err(|e| {
            Status::invalid_argument(format!("encryption.master_key_identifier: {e}"))
        })?;
    if cfg.wrapped_dek.is_empty() {
        return Err(Status::invalid_argument(
            "encryption.wrapped_dek must not be empty",
        ));
    }
    Ok(TransferEncryption {
        organization_id,
        provider,
        master_key_identifier,
        wrapped_dek: cfg.wrapped_dek,
    })
}

/// Parse the caller-minted artifact id at the gRPC boundary.
pub(super) fn parse_artifact_id(raw: &str) -> Result<ArtifactId, Status> {
    raw.trim()
        .parse()
        .map_err(|e| Status::invalid_argument(format!("artifact_id: {e}")))
}

pub(super) fn parse_snapshot_artifact(
    raw: i32,
    field: &str,
) -> Result<Option<SnapshotArtifact>, Status> {
    ProtoSnapshotArtifact::try_from(raw)
        .map(snapshot_artifact_from_proto)
        .map_err(|_| Status::invalid_argument(format!("{field}: unknown enum value {raw}")))
}

pub(super) fn push_batch_entry_payload(
    entry: PushFileBatchEntry,
    index: usize,
) -> Result<ArtifactEntryPayload, Status> {
    let snapshot_artifact = parse_snapshot_artifact(
        entry.snapshot_artifact,
        &format!("files[{index}].snapshot_artifact"),
    )?
    .or_else(|| snapshot_artifact_from_entry_role(&entry.role));
    Ok(ArtifactEntryPayload {
        snapshot_artifact,
        role: entry.role,
        local_path: entry.local_path,
        s3_uri: entry.s3_uri,
        staged_path: None,
        file_mode: None,
    })
}

pub(super) fn pull_batch_entry_payload(
    entry: PullFileBatchEntry,
    index: usize,
) -> Result<ArtifactEntryPayload, Status> {
    let snapshot_artifact = parse_snapshot_artifact(
        entry.snapshot_artifact,
        &format!("files[{index}].snapshot_artifact"),
    )?
    .or_else(|| snapshot_artifact_from_entry_role(&entry.role));
    let file_mode = entry
        .file_mode
        .map(FileMode::new)
        .transpose()
        .map_err(|e| Status::invalid_argument(format!("files[{index}].file_mode: {e}")))?;
    Ok(ArtifactEntryPayload {
        snapshot_artifact,
        role: entry.role,
        local_path: entry.local_path,
        s3_uri: entry.s3_uri,
        staged_path: None,
        file_mode,
    })
}

/// Whether an idempotent retry's intended artifact matches the one already
/// persisted under the same `artifact_id`. Compares the entry tuples
/// (role, snapshot artifact, local_path, s3_uri, file_mode) and the KEK identity
/// (organization / provider / master key). The server-minted `wrapped_dek` is
/// compared only when the caller supplied one (pull): the push caller never
/// sends a wrap, so there is nothing to compare on that side. `staged_path` is
/// excluded — it is server-assigned and differs per attempt.
pub(super) fn artifact_request_matches(
    persisted: &ArtifactPayload,
    entries: &[ArtifactEntryPayload],
    kek: Option<(&OrgId, &KekProvider, &MasterKeyIdentifier)>,
    wrapped_dek: Option<&[u8]>,
) -> bool {
    if persisted.entries.len() != entries.len() {
        return false;
    }
    let entries_match = persisted.entries.iter().zip(entries).all(|(p, r)| {
        p.role == r.role
            && effective_entry_snapshot_artifact(p) == effective_entry_snapshot_artifact(r)
            && p.local_path == r.local_path
            && p.s3_uri == r.s3_uri
            && p.file_mode == r.file_mode
    });
    if !entries_match {
        return false;
    }
    match (persisted.encryption.as_ref(), kek) {
        (None, None) => true,
        (Some(p), Some((org, provider, master_key))) => {
            p.organization_id == *org
                && p.provider == *provider
                && p.master_key_identifier == *master_key
                && wrapped_dek.is_none_or(|w| p.wrapped_dek == w)
        }
        _ => false,
    }
}

fn effective_entry_snapshot_artifact(entry: &ArtifactEntryPayload) -> Option<SnapshotArtifact> {
    entry
        .snapshot_artifact
        .or_else(|| snapshot_artifact_from_entry_role(&entry.role))
}

/// Decide how to handle a [`JobWorker::find_job_by_dedup_key`] hit for an
/// artifact retry:
///
/// - `Ok(Some((job, payload)))` — reuse the existing job: an equivalent retry
///   of a still-live or completed artifact. Idempotent.
/// - `Ok(None)` — the prior attempt is terminally `failed`; the caller mints a
///   fresh job for the same dedup key so a corrected retry can make progress.
///   Returning the failed job would report a failure as a success (and, on
///   push, leak its wrap back as if the upload had landed).
/// - `Err(FailedPrecondition)` — the same `artifact_id` is in use for a
///   *different* file set or KEK; surface loudly rather than acting on stale
///   persisted state (e.g. an upstream bug that derives the id from too few
///   inputs, or a stale id resurrected after a crash).
pub(super) fn classify_artifact_retry(
    existing: Job,
    artifact_id: &str,
    entries: &[ArtifactEntryPayload],
    kek: Option<(&OrgId, &KekProvider, &MasterKeyIdentifier)>,
    wrapped_dek: Option<&[u8]>,
) -> Result<Option<(Job, ArtifactPayload)>, Status> {
    if existing.status == "failed" {
        return Ok(None);
    }
    let persisted = ArtifactPayload::from_json(&existing.payload)
        .map_err(|e| Status::internal(format!("recover artifact payload: {}", e.message())))?;
    if !artifact_request_matches(&persisted, entries, kek, wrapped_dek) {
        return Err(Status::failed_precondition(format!(
            "artifact_id {artifact_id} is already in use for a different file set or key"
        )));
    }
    Ok(Some((existing, persisted)))
}

/// Validate the per-entry roles of an encrypted artifact: each must be a
/// well-formed [`ArtifactEntryRole`] (non-empty, bounded, NUL-free), and
/// they must be **unique** across the artifact. Uniqueness is
/// load-bearing for non-interchangeability — two entries sharing a role
/// would derive the same per-chunk AAD under the one artifact DEK and so
/// become cryptographically swappable.
pub(super) fn validate_entry_roles<'a>(roles: impl Iterator<Item = &'a str>) -> Result<(), Status> {
    let mut seen = HashSet::new();
    for (idx, raw) in roles.enumerate() {
        let role: ArtifactEntryRole = raw
            .parse()
            .map_err(|e| Status::invalid_argument(format!("files[{idx}].role: {e}")))?;
        if !seen.insert(role) {
            return Err(Status::invalid_argument(format!(
                "files[{idx}].role: duplicate role {raw:?} in artifact (entries must be distinct)"
            )));
        }
    }
    Ok(())
}

pub(super) fn issue_dek_error_to_status(e: crate::credentials::IssueDekError) -> Status {
    use crate::credentials::IssueDekError;
    match e {
        IssueDekError::Connect(msg) => Status::unavailable(format!("credmgr connect: {msg}")),
        IssueDekError::Transient { code, message } => Status::new(code, message),
        IssueDekError::Permanent { code, message } => Status::new(code, message),
    }
}
