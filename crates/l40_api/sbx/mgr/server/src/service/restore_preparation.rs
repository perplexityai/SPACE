//! Completion is a one-use handoff between the existing staging and activation
//! owners. A disconnected Start retains its bounded state-writer lease and
//! staging lock through the pulls and receive, but not permission to launch.
//! The SQLite scope outlives publication; activation consumes it before any
//! guest can write the instance. No receipt is authoritative by itself.

use std::os::unix::fs::MetadataExt;
use std::path::Path;

use pplx_space_artifact_model::{ExactStorageUri, SnapshotArtifact};
use pplx_space_node_api_client::proto::ExecutionCurrency;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_snapshot_model::{
    ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, TransferScopeId,
};
use pplx_space_volmgr_client::read_verified_replica_provenance;
use sha2::{Digest, Sha256};
use tonic::Status;

use super::SandboxManagerService;
use super::recovery_cross_node::CrossNodeRestoreTarget;
use crate::db::{self, RestoreTransferScopeRow, route_activation_claims::OpenRouteActivationClaim};
use crate::snapshot_restore::{
    RestoreError, remote_restore_metadata_staging_dir, restore_source_from_artifact_location,
};
use crate::snapshot_upload::{
    ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1, SNAPSHOT_METADATA_VERSION, SnapshotMeta,
};
use crate::state::SandboxState;

pub(super) const RECEIPT: &str = ".prepared-restore-v1";

/// Decide from the metadata the pull selected. Version one derives its
/// execution from flat fields at launch; it has no explicit binding to seal.
/// Once admitted, a failed verification is never an ordinary restore.
pub(super) fn reusable_checkpoint(
    meta: &SnapshotMeta,
) -> Result<Option<LocalArtifactId>, RestoreError> {
    if meta.encrypted
        || meta.rootfs_diff_format.as_deref() != Some(ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1)
        || meta.version == 1
        || meta.artifact_kind != Some(ArtifactKind::Full)
        || meta.artifact_origin != Some(ArtifactOrigin::Suspend)
    {
        return Ok(None);
    }
    if meta.version != SNAPSHOT_METADATA_VERSION
        || meta.execution.is_none()
        || meta.source.content_hash.is_none()
        || meta.rootfs_send_source_id.is_some()
        || meta.artifact_snapshot_name.is_some()
    {
        return Err(RestoreError::Other(
            "invalid prepared checkpoint metadata".into(),
        ));
    }
    // The ordinary loader also accepts a checkpoint without a local pin.
    // It can restore the bytes, but cannot prove a reusable artifact identity.
    Ok(meta.local_artifact_id)
}

/// A missing row first becomes eligible when its metadata arrives. A retry
/// already checked the binding before touching the previous transfer.
pub(super) enum CheckpointClaim<'a> {
    Initial(&'a OpenRouteActivationClaim),
    Bound(&'a OpenRouteActivationClaim),
}

pub(super) async fn admit_checkpoint<'a>(
    claim: Option<CheckpointClaim<'a>>,
    meta: &SnapshotMeta,
) -> Result<Option<(&'a OpenRouteActivationClaim, LocalArtifactId)>, RestoreError> {
    let Some(claim) = claim else { return Ok(None) };
    let Some(artifact) = reusable_checkpoint(meta)? else {
        return Ok(None);
    };
    let claim = match claim {
        CheckpointClaim::Initial(claim) => current_claim(&meta.sandbox_id, claim).await,
        CheckpointClaim::Bound(claim) => require_current(&meta.sandbox_id, claim)
            .await
            .map(|()| Some(claim)),
    }
    .map_err(RestoreError::AdmissionRejected)?;
    Ok(claim.map(|claim| (claim, artifact)))
}

/// Unlike ordinary first starts, a prepared activation must have affirmative
/// evidence. A peer that can answer only for the generation cannot grant it.
pub(super) async fn require_current(
    id: &str,
    claim: &OpenRouteActivationClaim,
) -> Result<(), Status> {
    current_claim(id, claim)
        .await?
        .map(|_| ())
        .ok_or_else(missing_binding)
}

fn missing_binding() -> Status {
    Status::unavailable("no confirmed execution binding for prepared restore")
}

/// A legacy pod publishes its first route only after Wake acknowledges the
/// activation. It can restore normally, but cannot authorize a handoff.
async fn current_claim<'a>(
    id: &str,
    claim: &'a OpenRouteActivationClaim,
) -> Result<Option<&'a OpenRouteActivationClaim>, Status> {
    let reply = crate::route_activation_claims::execution_binding_on_cluster(
        id,
        claim.execution_generation(),
    )
    .await;
    match reply.currency() {
        ExecutionCurrency::Retired => Err(Status::failed_precondition(
            "prepared restore execution was retired",
        )),
        ExecutionCurrency::Current
            if reply.pod_uid.as_deref() == Some(claim.pod_uid().as_str()) =>
        {
            match reply.route_activation_id {
                None => Ok(None),
                Some(route) if route.parse().ok() == Some(claim.activation_attempt_id()) => {
                    Ok(Some(claim))
                }
                Some(_) => Err(Status::failed_precondition(
                    "prepared restore activation was replaced",
                )),
            }
        }
        ExecutionCurrency::Current if reply.pod_uid.is_some() => Err(Status::failed_precondition(
            "prepared restore activation was replaced",
        )),
        ExecutionCurrency::Unspecified | ExecutionCurrency::Current => Err(missing_binding()),
    }
}

#[derive(Clone, Debug)]
pub(super) struct Preparation {
    pub(super) scope: RestoreTransferScopeRow,
    pub(super) claim: OpenRouteActivationClaim,
    pub(super) artifact: LocalArtifactId,
    pub(super) node_execution: SandboxActivationAttemptId,
    pub(super) source: ExactStorageUri,
    id: SandboxId,
}

impl Preparation {
    pub(super) fn publish(
        &self,
        conn: &db::Connection,
        canonical: &Path,
        target: CrossNodeRestoreTarget,
    ) -> Result<(), RestoreError> {
        self.check_owner(conn, SandboxState::Restoring)
            .map_err(RestoreError::AdmissionRejected)?;
        db::publish_suspended_checkpoint(
            conn,
            &self.id.to_string(),
            self.artifact,
            &canonical.join("snapshot").to_string_lossy(),
            match target {
                CrossNodeRestoreTarget::SuspendedCheckpoint => {
                    db::CheckpointTransfer::ForActivation(&self.scope)
                }
                CrossNodeRestoreTarget::UpgradeCheckpoint => {
                    db::CheckpointTransfer::StageOnly(&self.scope)
                }
                CrossNodeRestoreTarget::StoppedDiskArtifact { .. } => {
                    return Err(RestoreError::Other(
                        "a stopped disk cannot publish a prepared checkpoint".into(),
                    ));
                }
            },
        )
        .map_err(|source| RestoreError::AdvanceRestorePhase { source })
    }

    pub(super) fn consume(&self, conn: &db::Connection) -> Result<(), Status> {
        let published = self.check_owner(conn, SandboxState::Suspended)?;
        if !db::consume_prepared_checkpoint(conn, &published, &self.scope)
            .map_err(|e| Status::internal(format!("consume restore scope: {e}")))?
        {
            return Err(Status::aborted("prepared scope lost before launch"));
        }
        Ok(())
    }

    pub(super) fn new(
        id: SandboxId,
        scope: TransferScopeId,
        claim: &OpenRouteActivationClaim,
        node_execution: SandboxActivationAttemptId,
        source: ExactStorageUri,
        artifact: LocalArtifactId,
    ) -> Self {
        Self {
            scope: RestoreTransferScopeRow {
                transfer_scope_id: scope,
                execution_generation: Some(claim.execution_generation()),
                activation_attempt_id: Some(claim.activation_attempt_id()),
                staging_dir: remote_restore_metadata_staging_dir(&id.to_string(), scope)
                    .to_string_lossy()
                    .into_owned(),
            },
            claim: claim.clone(),
            artifact,
            node_execution,
            source,
            id,
        }
    }

    /// Recheck under the same connection guard as publication or consumption.
    pub(super) fn check_owner(
        &self,
        conn: &db::Connection,
        state: SandboxState,
    ) -> Result<db::SandboxRow, Status> {
        let id = self.id.to_string();
        let view = db::read::sandbox_view(conn, &id);
        let error = |e: db::Error| Status::internal(format!("read restore preparation: {e}"));
        let current = db::read::sandbox(conn, &id).map_err(error)?;
        let current = current.filter(|row| {
            row.state.is_unowned(state)
                && row.node_execution_id == Some(self.node_execution)
                && !row.volume_encryption
                && !row.has_runtime_fields()
                && row.cleanup_completion.is_none()
                && row.cleanup_keep_filesystem.is_none()
                && if state == SandboxState::Restoring {
                    row.is_retryable_interrupted_restore()
                        && row
                            .restore_operation
                            .as_ref()
                            .and_then(|op| op.remote_source())
                            == Some(&self.source)
                } else {
                    row.current_local_artifact_id == Some(self.artifact)
                        && row.current_local_artifact_kind == Some(ArtifactKind::Full)
                        && row.current_local_artifact_origin == Some(ArtifactOrigin::Suspend)
                }
        });
        if view.cleanup_episode().strict().map_err(error)?.is_some()
            || view.restore_scope().scope().map_err(error)?.as_ref() != Some(&self.scope)
        {
            return Err(Status::aborted("restore preparation ownership changed"));
        }
        current.ok_or_else(|| Status::aborted("restore preparation ownership changed"))
    }

    /// The source identity includes the exact immutable snapshot, not a
    /// template tag or a latest-snapshot lookup. The receive input is a cache:
    /// it need not survive once node-manager has acknowledged reconstruction.
    fn fingerprint(&self, root: &Path) -> Option<[u8; 32]> {
        let dir = root.join("snapshot");
        for directory in [root, &dir, &root.join("instance")] {
            if !directory.symlink_metadata().ok()?.is_dir() {
                return None;
            }
        }
        let mut segments = self.source.parsed().key_prefix.rsplit('/');
        let _: SnapshotId = segments.next()?.parse().ok()?;
        if segments.next()?.parse::<SandboxId>().ok()? != self.id {
            return None;
        }
        let bytes = std::fs::read(dir.join("snapshot.json")).ok()?;
        let meta: SnapshotMeta = serde_json::from_slice(&bytes).ok()?;
        if meta.sandbox_id != self.id.to_string()
            || reusable_checkpoint(&meta).ok()? != Some(self.artifact)
        {
            return None;
        }
        let mut hash = Sha256::new();
        hash.update(
            serde_json::to_vec(&(
                self.id,
                self.node_execution,
                self.scope.transfer_scope_id,
                &self.claim,
                self.source.as_wire(),
            ))
            .ok()?,
        );
        hash.update(Sha256::digest(bytes));
        // Local loaders give this optional override priority over snapshot.json;
        // remote-staged restores ignore and unlink it.
        let runtime = dir.join("runtime.json");
        if runtime.try_exists().ok()? {
            let bytes = std::fs::read(&runtime).ok()?;
            if serde_json::from_slice::<pplx_space_execution_spec::SnapshotExecutionMetadata>(
                &bytes,
            )
            .ok()?
                != meta.execution?
            {
                return None;
            }
            hash_file_identity(&mut hash, &runtime)?;
        }
        for (name, kind) in [
            ("snapshot.json", SnapshotArtifact::Metadata),
            ("vmstate", SnapshotArtifact::VmState),
            ("memory", SnapshotArtifact::Memory),
        ] {
            let path = dir.join(name);
            if !self.verified(&path, kind) {
                return None;
            }
            hash_file_identity(&mut hash, &path)?;
        }
        hash_file_identity(&mut hash, &root.join("instance/rootfs.ext4"))?;
        Some(hash.finalize().into())
    }

    fn verified(&self, path: &Path, kind: SnapshotArtifact) -> bool {
        read_verified_replica_provenance(path).is_ok_and(|verified| {
            verified.subject_id == pplx_space_subject_model::SubjectId::Sandbox(self.id)
                && restore_source_from_artifact_location(&verified.storage_uri, kind)
                    .as_ref()
                    .ok()
                    == Some(&self.source)
        })
    }

    pub(super) fn matches(&self, root: &Path) -> bool {
        std::fs::read(root.join(RECEIPT)).is_ok_and(|bytes| {
            self.fingerprint(root)
                .is_some_and(|expected| bytes == expected)
        })
    }

    pub(super) fn seal(
        &self,
        root: &Path,
        publish: impl FnOnce() -> Result<(), Status>,
    ) -> Result<(), Status> {
        if !self.verified(
            &root.join("snapshot/rootfs.btrfs-send"),
            SnapshotArtifact::RootfsBtrfsSend,
        ) {
            return Err(Status::failed_precondition("unverified restore stream"));
        }
        let fingerprint = self.fingerprint(root).ok_or_else(|| {
            Status::failed_precondition("cannot verify completed restore inputs and instance")
        })?;
        publish()?;
        crate::snapshot_scheduler::write_file_atomic(root.join(RECEIPT), &fingerprint)
            .map_err(|e| Status::internal(format!("write restore preparation receipt: {e}")))
    }
}

// A changed or replaced file invalidates completion. The scope and execution
// fences, not file attributes, exclude writers and prevent post-boot reuse.
fn hash_file_identity(hash: &mut Sha256, path: &Path) -> Option<()> {
    let stat = path.symlink_metadata().ok()?;
    if !stat.is_file() || stat.len() == 0 {
        return None;
    }
    hash.update(stat.dev().to_le_bytes());
    hash.update(stat.ino().to_le_bytes());
    hash.update(stat.len().to_le_bytes());
    hash.update(stat.ctime().to_le_bytes());
    hash.update(stat.ctime_nsec().to_le_bytes());
    Some(())
}

impl SandboxManagerService {
    /// Under the staging lock, a scope alone can be an interrupted ordinary
    /// transfer. A receipt on either side of the rename, even an unreadable
    /// one, must never be mistaken for an ordinary checkpoint on binding loss.
    pub(super) async fn retry_preparation_claim<'a>(
        &self,
        row: &db::SandboxRow,
        claim: &'a OpenRouteActivationClaim,
    ) -> Result<Option<&'a OpenRouteActivationClaim>, Status> {
        if let Some(bound) = current_claim(&row.id, claim).await? {
            return Ok(Some(bound));
        }
        let scope = db::read::sandbox_view(&*self.db_conn()?, &row.id)
            .restore_scope()
            .scope()
            .map_err(|e| Status::internal(format!("read preparation scope: {e}")))?;
        if let Some(scope) = &scope
            && !scope.admits_attempt(
                Some(claim.execution_generation()),
                Some(claim.activation_attempt_id()),
            )
        {
            return Err(Status::aborted(
                "restore transfer belongs to another activation",
            ));
        }
        if scope.is_some() || row.is_retryable_interrupted_restore() {
            let id: SandboxId = row
                .id
                .parse()
                .map_err(|_| Status::internal("invalid restore sandbox"))?;
            self.blocking_artifact_io(move |service| {
                let canonical = service.cache_root().join(id.to_string());
                let staged = scope.map(|s| service.restore_staging_root(id, s.transfer_scope_id));
                for root in std::iter::once(canonical).chain(staged) {
                    match root.join(RECEIPT).symlink_metadata() {
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        _ => return Err(missing_binding()),
                    }
                }
                Ok(())
            })
            .await?;
        }
        Ok(None)
    }

    pub(super) fn checkpoint_replacement_pending(&self, id: &str) -> Result<bool, Status> {
        Ok(db::read::sandbox_view(&*self.db_conn()?, id)
            .restore_scope()
            .scope()
            .map_err(|e| Status::internal(format!("read pending restore: {e}")))?
            .is_some())
    }

    /// Call under the artifact lock before reading a suspended checkpoint
    /// on behalf of a local start, backup or drain publication.
    pub(super) fn require_published_checkpoint(&self, id: &str) -> Result<(), Status> {
        if self.checkpoint_replacement_pending(id)? {
            return Err(Status::unavailable(
                "checkpoint replacement awaits publication or consumption; retry remote restore",
            ));
        }
        Ok(())
    }

    /// A completion can survive either side of the atomic root rename.
    /// Never read through a staging path supplied by the database.
    pub(super) async fn prepared_restore(
        &self,
        row: &db::SandboxRow,
        claim: &OpenRouteActivationClaim,
        source: &ExactStorageUri,
        target: CrossNodeRestoreTarget,
    ) -> Result<Option<Preparation>, Status> {
        let id: SandboxId = row
            .id
            .parse()
            .map_err(|_| Status::internal("invalid restore sandbox"))?;
        let Some(node_execution) = row.node_execution_id else {
            return Ok(None);
        };
        let Some(scope) = db::read::sandbox_view(&*self.db_conn()?, &row.id)
            .restore_scope()
            .scope()
            .map_err(|e| Status::internal(format!("read preparation scope: {e}")))?
        else {
            return Ok(None);
        };
        if scope.execution_generation != Some(claim.execution_generation())
            || scope.activation_attempt_id != Some(claim.activation_attempt_id())
        {
            return Ok(None);
        }
        let canonical = self.cache_root().join(&row.id);
        let staged = self.restore_staging_root(id, scope.transfer_scope_id);
        let state = row.state.lifecycle();
        let claim = claim.clone();
        let source = source.clone();
        let Some((prepared, root, exchanged)) = self
            .blocking_artifact_io(move |_| {
                let (root, exchanged) = match (canonical.try_exists(), staged.try_exists()) {
                    (Ok(true), Ok(false)) => (canonical, false),
                    (Ok(false), Ok(true)) if state == SandboxState::Restoring => (staged, false),
                    (Ok(true), Ok(true)) if state == SandboxState::Restoring => (canonical, true),
                    _ => return Ok(None),
                };
                if !root.join(RECEIPT).is_file() {
                    return Ok(None);
                }
                let Some(artifact) = std::fs::read(root.join("snapshot/snapshot.json"))
                    .ok()
                    .and_then(|data| serde_json::from_slice::<SnapshotMeta>(&data).ok())
                    .and_then(|meta| meta.local_artifact_id)
                else {
                    return Ok(None);
                };
                let prepared = Preparation::new(
                    id,
                    scope.transfer_scope_id,
                    &claim,
                    node_execution,
                    source,
                    artifact,
                );
                Ok(prepared
                    .matches(&root)
                    .then_some((prepared, root, exchanged)))
            })
            .await?
        else {
            return Ok(None);
        };
        prepared.check_owner(&*self.db_conn()?, state)?;
        // A crash may leave volume-manager alive. The staging lock excludes
        // submissions; the barrier also excludes already admitted writers.
        let client = pplx_space_volmgr_client::lazy(&self.volume_manager_socket_path);
        let jobs = pplx_space_volmgr_client::cancel_transfer_scope(
            client,
            prepared.scope.transfer_scope_id,
        )
        .await
        .map_err(|e| Status::unavailable(format!("quiesce prepared restore: {e}")))?;
        if jobs.iter().any(|job| {
            job.status() != pplx_space_volmgr_client::proto::TransferJobStatus::Completed
        }) {
            if exchanged {
                return Err(Status::unavailable(
                    "exchanged restore still has unsettled transfers",
                ));
            }
            return Ok(None);
        }
        if exchanged {
            // A crash after exchange but before cleanup leaves the old root
            // in the scope. Remove only that proven remnant, then repeat the
            // normal fingerprint, liveness, binding and owner checks below.
            let proof = prepared.clone();
            let canonical = root.clone();
            self.blocking_artifact_io(move |service| {
                if !proof.matches(&canonical) {
                    return Err(Status::aborted("exchanged restore changed while quiescing"));
                }
                service
                    .verify_exchanged_restore_remnant(id, &proof.scope, &proof.source)
                    .map_err(|e| Status::failed_precondition(e.to_string()))
            })
            .await?;
            require_current(&row.id, &prepared.claim).await?;
            prepared.check_owner(&*self.db_conn()?, state)?;
            if (self.sandbox_runtime_live)(&row.id) {
                return Err(Status::failed_precondition(
                    "refusing to clean a live restore",
                ));
            }
            self.cancel_restore_transfer_scope_and_remove_staging(&row.id, &prepared.scope)
                .await?;
        }
        let recheck = prepared.clone();
        let path = root.clone();
        if !self
            .blocking_artifact_io(move |_| Ok(recheck.matches(&path)))
            .await?
        {
            return Ok(None);
        }
        if (self.sandbox_runtime_live)(&row.id) {
            return Err(Status::failed_precondition(
                "refusing to reuse a live instance",
            ));
        }
        require_current(&row.id, &prepared.claim).await?;
        let db = self.db_conn()?;
        prepared.check_owner(&db, state)?;
        if state == SandboxState::Restoring {
            let canonical = self.cache_root().join(&row.id);
            if root != canonical {
                crate::snapshot_restore::publish_staged_root(&root, &canonical)
                    .map_err(|e| Status::internal(format!("publish prepared root: {e}")))?;
            }
            prepared
                .publish(&db, &canonical, target)
                .map_err(|e| Status::internal(e.to_string()))?;
        }
        Ok(Some(prepared))
    }

    /// A first materialization is still private until the root rename. An
    /// in-place receive has already replaced the canonical snapshot's bytes:
    /// publish their identity under the original fences before sealing it.
    pub(super) async fn seal_preparation(
        &self,
        prepared: &Preparation,
        root: &Path,
        in_place: Option<&db::SandboxRow>,
    ) -> Result<(), Status> {
        let state = if in_place.is_some() {
            SandboxState::Suspended
        } else {
            SandboxState::Restoring
        };
        let before = in_place.cloned();
        let owned = prepared.clone();
        let root = root.to_owned();
        self.blocking_artifact_io(move |service| {
            if (service.sandbox_runtime_live)(&owned.id.to_string()) {
                return Err(Status::failed_precondition("restore has a live runtime"));
            }
            owned.seal(&root, || {
                let db = service.db_conn()?;
                if let Some(before) = before
                    && (before.id != owned.id.to_string()
                        || before.node_execution_id != Some(owned.node_execution)
                        || !db::repin_received_checkpoint(
                            &db,
                            &before,
                            db::CheckpointTransfer::ForActivation(&owned.scope),
                            owned.artifact,
                            &root.join("snapshot").to_string_lossy(),
                        )
                        .map_err(|e| {
                            Status::internal(format!("publish received checkpoint: {e}"))
                        })?)
                {
                    return Err(Status::aborted("in-place restore ownership changed"));
                }
                owned.check_owner(&db, state)?;
                Ok(())
            })
        })
        .await?;
        require_current(&prepared.id.to_string(), &prepared.claim).await?;
        prepared.check_owner(&*self.db_conn()?, state)?;
        Ok(())
    }
}
