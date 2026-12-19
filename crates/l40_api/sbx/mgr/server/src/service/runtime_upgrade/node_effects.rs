//! The production [`RuntimeUpgradeEffects`]: node-manager RPCs for the
//! preserved copy, the service's own Start and Stop for the lifecycle, and the
//! local-artifact catalog for checkpoint retirement.

use std::os::unix::fs::MetadataExt;
use std::path::Path;

use pplx_space_execution_spec::{EnvironmentReference, ExecutionMetadata};
use pplx_space_node_mgr_client::proto::{
    CreateBtrfsSnapshotRequest, DeleteBtrfsSnapshotRequest, RestoreInstanceSnapshotRequest,
};
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::metadata::MetadataMap;
use tonic::{Extensions, Request, Status};

use super::{LocalDisk, Refusal, RuntimeUpgradeEffects};
use crate::db::{RuntimeUpgradeOperationId, RuntimeUpgradeRecord, SandboxRow};
use crate::local_artifacts::CheckoutError;
use crate::proto::{StartRequest, StartResponse};
use crate::service::SandboxManagerService;
use crate::service::cleanup_support::read_node_execution_fence;
use crate::service::suspend_snapshot_publication::{
    canonical_suspend_snapshot_dir, garbage_suspend_snapshot_dir,
    suspend_snapshot_staging_parent_dir,
};
use crate::service::tail_support::{
    RuntimeArtifactReadError, checkpoint_execution_metadata, sandbox_execution_metadata_in,
};
use crate::service::write_gate::{DrainCompatible, LockedWriter};
use crate::state::SandboxState;

/// How long retirement, and a failed upgrade's restore of a suspended
/// sandbox's disk, wait for a restore or publication holding the
/// sandbox's artifacts, so one busy sandbox can't stall the recovery loop.
const ARTIFACT_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

pub(super) struct NodeRuntimeUpgradeEffects {
    service: SandboxManagerService,
    /// The `UpgradeRuntime` caller's metadata and peer extensions. The
    /// upgrade's Start runs as that caller, through Start's authorization; its
    /// guarded stop needs no more than the caller already proved, since the
    /// upgrade's principals are a subset of Stop's. The recovery loop has no
    /// caller and never boots or stops anything.
    caller: Option<(MetadataMap, Extensions)>,
}

impl NodeRuntimeUpgradeEffects {
    pub(super) fn for_caller(
        service: SandboxManagerService,
        metadata: MetadataMap,
        extensions: Extensions,
    ) -> Self {
        Self {
            service,
            caller: Some((metadata, extensions)),
        }
    }

    pub(super) fn for_recovery(service: SandboxManagerService) -> Self {
        Self {
            service,
            caller: None,
        }
    }

    fn caller_request<T>(&self, message: T) -> Result<Request<T>, Status> {
        let (metadata, extensions) = self.caller.clone().ok_or_else(|| {
            Status::failed_precondition("runtime upgrade recovery never starts or stops a sandbox")
        })?;
        Ok(Request::from_parts(metadata, extensions, message))
    }

    fn node(&self) -> pplx_space_node_mgr_client::NodeManagerGrpcClient {
        self.service.node_manager.lazy()
    }
}

/// Device, inode and birth time: a subvolume root's inode is always 256 and
/// a freed device number is reused, so those two alone can match a newer
/// directory. Filesystems without a birth time fall back to the change time.
pub(in crate::service) fn directory_identity(path: &Path) -> std::io::Result<Option<String>> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => {
            let born = metadata
                .created()
                .ok()
                .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
                .map_or_else(
                    || format!("c{}.{}", metadata.ctime(), metadata.ctime_nsec()),
                    |since| format!("b{}", since.as_nanos()),
                );
            Ok(Some(format!(
                "{}:{}:{born}",
                metadata.dev(),
                metadata.ino()
            )))
        }
        Ok(_) => Ok(None),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// An absent file is final for the attempt: nothing a retry does brings it
/// back. One that can't be checked may be readable on a retry.
fn required_file(path: &Path, what: &str) -> Result<(), Refusal> {
    match path.try_exists() {
        Ok(true) => Ok(()),
        Ok(false) => Err(Refusal::Final(Status::failed_precondition(format!(
            "a runtime upgrade needs the sandbox's local {what}; {} is absent",
            path.display()
        )))),
        Err(error) => Err(Refusal::Retry(Status::failed_precondition(format!(
            "inspect {}: {error}",
            path.display()
        )))),
    }
}

/// Runtime metadata that can't be read may be readable on a retry; metadata
/// that reads but doesn't parse or validate answers every retry the same way.
pub(super) fn artifact_read_refusal(error: RuntimeArtifactReadError) -> Refusal {
    let status = Status::failed_precondition(error.to_string());
    match error {
        RuntimeArtifactReadError::Read { .. } => Refusal::Retry(status),
        _ => Refusal::Final(status),
    }
}

/// An unencrypted disk is its `rootfs.ext4`, which must be one node-manager's
/// rollback of the preserved copy restores: a non-empty regular file with one
/// link, found without following a final symlink
/// (`sandbox_storage::restorable_disk`). Only an absent file is final for
/// the attempt, as [`required_file`] says; any other shape is retryable.
pub(super) fn require_plaintext_rootfs(rootfs: &Path) -> Result<(), Refusal> {
    use pplx_space_sandbox_model::sandbox_storage::{DiskFile, DiskForm, restorable_disk};
    let found = crate::rootfs_encryption::disk_file(rootfs).map_err(|error| {
        Refusal::Retry(Status::failed_precondition(format!(
            "inspect {}: {error}",
            rootfs.display()
        )))
    })?;
    if found == DiskFile::Absent {
        return required_file(rootfs, "rootfs");
    }
    restorable_disk(DiskForm::Rootfs, found, DiskFile::Absent).map_err(|incomplete| {
        Refusal::Retry(Status::failed_precondition(format!(
            "a runtime upgrade needs a local disk it can roll back; {incomplete} at {}",
            rootfs.display()
        )))
    })
}

/// The superseded checkpoint can't be told apart from bytes another catalog
/// row owns. Nothing is deleted, and the upgrade stays verified, refusing
/// warm start and restore, until the conflict clears: the sandbox's next
/// suspend replaces every older suspend row, or an operator resolves it.
fn catalog_conflict(sandbox_id: &str, detail: &str) -> Status {
    tracing::warn!(
        sandbox_id,
        detail,
        "superseded checkpoint has conflicting catalog rows; leaving it unretired"
    );
    Status::failed_precondition(format!(
        "sandbox {sandbox_id}'s superseded checkpoint has conflicting catalog rows ({detail}); \
         it stays in place and unretired"
    ))
}

impl NodeRuntimeUpgradeEffects {
    /// Where the sandbox's `metadata.json` is kept while the instance is
    /// preserved under `name`. The boot rewrites that record of the disk's
    /// execution, and it lives outside the instance subvolume the preserved
    /// copy holds; backup reads it.
    fn preserved_metadata(&self, sandbox_id: &str, name: &str) -> std::path::PathBuf {
        preserved_metadata_path(self.service.cache_root(), sandbox_id, name)
    }
}

pub(in crate::service) fn preserved_metadata_path(
    cache_root: &Path,
    sandbox_id: &str,
    name: &str,
) -> std::path::PathBuf {
    cache_root
        .join(sandbox_id)
        .join(format!(".metadata.json.{name}"))
}

/// Protect canonical `metadata.json` and read-only btrfs snapshot `name`
/// without discarding or overwriting an existing backup.
pub(in crate::service) async fn preserve_disk_without_discard(
    service: &SandboxManagerService,
    sandbox_id: &str,
    name: &str,
) -> Result<(), Status> {
    let preserved = preserved_metadata_path(service.cache_root(), sandbox_id, name);
    if preserved.exists() {
        return Err(Status::already_exists(format!(
            "preserved source metadata {} already exists; refusing to overwrite",
            preserved.display()
        )));
    }
    let metadata = service.cache_root().join(sandbox_id).join("metadata.json");
    let bytes = std::fs::read(&metadata).map_err(|error| {
        Status::failed_precondition(format!("read {}: {error}", metadata.display()))
    })?;
    crate::snapshot_scheduler::write_file_atomic(preserved, &bytes)
        .map_err(|error| Status::internal(format!("preserve {}: {error}", metadata.display())))?;
    let mut node = service.node_manager.lazy();
    node.create_btrfs_snapshot(CreateBtrfsSnapshotRequest {
        sandbox_id: sandbox_id.to_string(),
        snapshot_name: name.to_string(),
        writable: false,
        execution_fence: read_node_execution_fence(&service.db, sandbox_id)?.map(Into::into),
    })
    .await?;
    Ok(())
}

/// Resolve the exact target execution metadata on the node for `target`.
pub(in crate::service) async fn resolve_target_execution(
    service: &SandboxManagerService,
    target: EnvironmentReference,
    source: &ExecutionMetadata,
) -> Result<ExecutionMetadata, Status> {
    use crate::service::environment_selection as sel;
    let boot = sel::compiled_custom_kernel_environment(target).and_then(|e| {
        source.environment()?;
        let b = e
            .cold_boot_execution(source)
            .ok()?
            .components()
            .first()?
            .clone();
        e.kernel()
            .is_none_or(|k| Some(k.sha256) != b.digest)
            .then_some(b)
    });
    let mut node = service.node_manager.lazy();
    sel::resolve_exact(&mut node, target, boot.as_ref())
        .await
        .map(|selected| selected.execution)
}

fn retire_catalogued_for_service(
    service: &SandboxManagerService,
    sandbox_id: &str,
    artifact: LocalArtifactId,
) -> Result<Option<std::path::PathBuf>, Status> {
    let mut lease = match service.local_artifacts.check_out_for_delete(artifact) {
        Ok(lease) => lease,
        // Superseded by a newer suspend, or already retired.
        Err(CheckoutError::NotFound(_)) => return Ok(None),
        // Another row claims the same bytes, so they aren't identifiably
        // this checkpoint's. Leave them, as the reaper does, and stay
        // unretired: a warm start or restore would otherwise load them.
        Err(error @ CheckoutError::SharedLocalPath { .. }) => {
            return Err(catalog_conflict(sandbox_id, &error.to_string()));
        }
        Err(error) if error.is_in_use() => {
            return Err(Status::unavailable(format!(
                "retire checkpoint {artifact}: {error}"
            )));
        }
        Err(error) => {
            return Err(Status::internal(format!(
                "retire checkpoint {artifact}: {error}"
            )));
        }
    };
    // A rename error drops the lease, which returns the row to `ready`.
    let staged = lease
        .vacate_to_gc_staging()
        .map_err(|error| Status::internal(format!("retire checkpoint {artifact}: {error}")))?;
    lease
        .commit()
        .map_err(|error| Status::internal(format!("retire checkpoint {artifact}: {error}")))?;
    Ok(staged.map(std::path::PathBuf::from))
}

/// Retire a catalogued or uncatalogued suspend checkpoint using the same
/// durable staging/garbage moves as `NodeRuntimeUpgradeEffects::retire_checkpoint`,
/// acquiring `write_gate` itself.
pub(in crate::service) async fn retire_checkpoint_artifact(
    service: &SandboxManagerService,
    sandbox_id: &str,
    checkpoint_artifact_id: Option<LocalArtifactId>,
    checkpoint_dir_identity: Option<&str>,
) -> Result<(), Status> {
    if checkpoint_artifact_id.is_none() && checkpoint_dir_identity.is_none() {
        return Ok(());
    }
    let artifact = tokio::time::timeout(
        ARTIFACT_LOCK_WAIT,
        service
            .write_gate
            .lock(sandbox_id, DrainCompatible::CheckpointRetirement),
    )
    .await
    .map_err(|_| {
        Status::unavailable("the sandbox's artifacts are busy; retirement retries later")
    })?;
    retire_checkpoint_artifact_under_guard(
        service,
        sandbox_id,
        &artifact,
        checkpoint_artifact_id,
        checkpoint_dir_identity,
    )
    .await
}

/// Retire a catalogued or uncatalogued suspend checkpoint using the same
/// durable staging/garbage moves as `NodeRuntimeUpgradeEffects::retire_checkpoint`,
/// reusing an already-held `ArtifactWriteGuard` to avoid self-deadlock.
pub(in crate::service) async fn retire_checkpoint_artifact_under_guard(
    service: &SandboxManagerService,
    sandbox_id: &str,
    _artifact: &crate::service::write_gate::ArtifactWriteGuard,
    checkpoint_artifact_id: Option<LocalArtifactId>,
    checkpoint_dir_identity: Option<&str>,
) -> Result<(), Status> {
    if checkpoint_artifact_id.is_none() && checkpoint_dir_identity.is_none() {
        return Ok(());
    }
    let retired = match checkpoint_artifact_id {
        Some(artifact) => retire_catalogued_for_service(service, sandbox_id, artifact)?,
        None => {
            let sandbox_dir = service.cache_root().join(sandbox_id);
            let checkpoint = canonical_suspend_snapshot_dir(&sandbox_dir);
            let current = directory_identity(&checkpoint).map_err(|error| {
                Status::internal(format!("inspect {}: {error}", checkpoint.display()))
            })?;
            if current.is_none() || current.as_deref() != checkpoint_dir_identity {
                return Ok(());
            }
            let catalogued = crate::db::read::local_artifacts_at_path(
                &*service.db_conn()?,
                sandbox_id,
                &checkpoint.to_string_lossy(),
            )
            .map_err(|error| Status::internal(format!("read checkpoint catalog: {error}")))?;
            match catalogued.as_slice() {
                [] => {
                    let garbage = garbage_suspend_snapshot_dir(&sandbox_dir);
                    std::fs::create_dir_all(suspend_snapshot_staging_parent_dir(&sandbox_dir))
                        .and_then(|()| std::fs::rename(&checkpoint, &garbage))
                        .map_err(|error| {
                            Status::internal(format!("retire {}: {error}", checkpoint.display()))
                        })?;
                    Some(garbage)
                }
                [artifact] => retire_catalogued_for_service(service, sandbox_id, *artifact)?,
                _ => {
                    return Err(catalog_conflict(
                        sandbox_id,
                        &format!("{} catalog rows claim it", catalogued.len()),
                    ));
                }
            }
        }
    };
    if let Some(retired) = retired {
        drop(
            crate::service::recovery::staging_cleanup::reclaim_garbage_now(
                sandbox_id.to_string(),
                retired,
                service.node_manager.clone(),
            ),
        );
    }
    Ok(())
}

#[tonic::async_trait]
impl RuntimeUpgradeEffects for NodeRuntimeUpgradeEffects {
    async fn complete_staged_disk(&self, sandbox: &SandboxRow) -> Result<(), Refusal> {
        self.service.complete_staged_upgrade_disk(sandbox).await
    }

    async fn checkpoint_execution(
        &self,
        sandbox: &SandboxRow,
    ) -> Result<ExecutionMetadata, Refusal> {
        let checkpoint =
            canonical_suspend_snapshot_dir(&self.service.cache_root().join(&sandbox.id));
        Ok(checkpoint_execution_metadata(&checkpoint.to_string_lossy())
            .map_err(artifact_read_refusal)?
            .into_execution())
    }

    async fn require_pinned_checkpoint(&self, sandbox: &SandboxRow) -> Result<(), Status> {
        let checkpoint =
            canonical_suspend_snapshot_dir(&self.service.cache_root().join(&sandbox.id));
        super::staged_disk::require_pinned_checkpoint_identity(sandbox, &checkpoint).map(drop)
    }

    async fn inspect_local_disk(&self, sandbox: &SandboxRow) -> Result<LocalDisk, Refusal> {
        let cache_root = self.service.cache_root();
        crate::service::create_support::repair_retained_instance_traversal(
            &self.service.node_manager,
            cache_root,
            &sandbox.id,
        )
        .await?;
        let sandbox_dir = cache_root.join(&sandbox.id);
        let instance = sandbox_dir.join("instance");
        let rootfs = instance.join("rootfs.ext4");
        if sandbox.volume_encryption {
            // The guest's writes are all in the COW, which the cold start
            // reopens. The rootfs is the read-only origin under it, which the
            // cold start clones from the template when absent, as a restore
            // staged on another node does
            // (`template_source_for_sandbox_prepare_in`), so only the
            // template's digest names it then. And the disk must be one
            // node-manager's rollback of the preserved copy restores, which
            // the same rule requires.
            let cow = instance.join(crate::rootfs_encryption::ROOTFS_COW_FILE);
            let file = |path: &Path| {
                crate::rootfs_encryption::disk_file(path).map_err(|error| {
                    Status::failed_precondition(format!("inspect {}: {error}", path.display()))
                })
            };
            let origin_named = sandbox.template_hash.as_deref().is_some_and(|digest| {
                digest
                    .parse::<pplx_space_content_digest::ContentHash>()
                    .is_ok()
            });
            let rootfs_file = file(&rootfs)?;
            pplx_space_sandbox_model::sandbox_storage::bootable_encrypted_disk(
                rootfs_file,
                file(&cow)?,
                origin_named,
            )
            .map_err(|incomplete| {
                Status::failed_precondition(format!(
                    "a runtime upgrade needs a local encrypted disk it can boot and roll back; in \
                     {}, {incomplete}",
                    instance.display()
                ))
            })?;
            // A copy without the rootfs is one only a node-manager that
            // advertises it restores, asked per call because a node-manager
            // replaced since may be older, whoever asked for the upgrade.
            // With the switch off it's refused before that, as it was before
            // the switch existed, so a copy an earlier upgrade finished
            // starts no new one once the switch is off ahead of a
            // node-manager downgrade.
            if rootfs_file == pplx_space_sandbox_model::sandbox_storage::DiskFile::Absent {
                // Both refusals clear once the switch is on or node-manager
                // is rolled out, so neither is final for the attempt.
                if !self.service.staged_checkpoint_disk {
                    return Err(Refusal::Retry(Status::failed_precondition(format!(
                        "sandbox {}'s encrypted disk has no rootfs.ext4, which a runtime upgrade \
                         admits only with {} on",
                        sandbox.id,
                        crate::service::STAGED_CHECKPOINT_DISK_ENV
                    ))));
                }
                let mut client = self.service.node_manager.connect().await.map_err(|error| {
                    Status::unavailable(format!("connect to node-manager: {error}"))
                })?;
                if !super::staged_disk::supports_staged_checkpoint_disk(&mut client).await? {
                    return Err(Refusal::Retry(Status::failed_precondition(format!(
                        "sandbox {}'s encrypted disk has no rootfs.ext4, and this node-manager \
                         can't restore such a copy if the upgrade's boot fails; roll \
                         node-manager out first",
                        sandbox.id
                    ))));
                }
            }
        } else {
            require_plaintext_rootfs(&rootfs)?;
        }
        let execution = sandbox_execution_metadata_in(cache_root, &sandbox.id)
            .map_err(artifact_read_refusal)?;
        // A stopped sandbox can keep the checkpoint of a suspend before its
        // stop, which a warm start would load over the disk the boot writes,
        // so its identity is recorded for retirement too.
        let checkpoint = canonical_suspend_snapshot_dir(&sandbox_dir);
        let checkpoint_dir_identity = directory_identity(&checkpoint).map_err(|error| {
            Refusal::Retry(Status::failed_precondition(format!(
                "inspect {}: {error}",
                checkpoint.display()
            )))
        })?;
        let checkpoint_execution = if sandbox.state.is_unowned(SandboxState::Suspended) {
            Some(
                checkpoint_execution_metadata(&checkpoint.to_string_lossy())
                    .map_err(artifact_read_refusal)?
                    .into_execution(),
            )
        } else {
            None
        };
        Ok(LocalDisk {
            execution,
            checkpoint_execution,
            checkpoint_dir_identity,
        })
    }

    async fn preserve_disk(&self, sandbox_id: &str, name: &str) -> Result<(), Status> {
        // A copy left by an interrupted attempt of this operation predates no
        // boot, but replacing it keeps the copy exactly the current instance.
        self.discard_disk(sandbox_id, name).await?;
        preserve_disk_without_discard(&self.service, sandbox_id, name).await
    }

    async fn restore_disk(&self, sandbox_id: &str, name: &str) -> Result<(), Status> {
        self.node()
            .restore_instance_snapshot(RestoreInstanceSnapshotRequest {
                sandbox_id: sandbox_id.to_string(),
                snapshot_name: name.to_string(),
                execution_fence: read_node_execution_fence(&self.service.db, sandbox_id)?
                    .map(Into::into),
            })
            .await?;
        let preserved = self.preserved_metadata(sandbox_id, name);
        match std::fs::read(&preserved) {
            Ok(bytes) => crate::snapshot_scheduler::write_file_atomic(
                self.service
                    .cache_root()
                    .join(sandbox_id)
                    .join("metadata.json"),
                &bytes,
            )
            .map_err(|error| Status::internal(format!("restore metadata.json: {error}"))),
            // Kept before the instance copy, so without it nothing booted.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(Status::internal(format!(
                "read {}: {error}",
                preserved.display()
            ))),
        }
    }

    async fn discard_disk(&self, sandbox_id: &str, name: &str) -> Result<(), Status> {
        match self
            .node()
            .delete_btrfs_snapshot(DeleteBtrfsSnapshotRequest {
                sandbox_id: sandbox_id.to_string(),
                snapshot_name: name.to_string(),
            })
            .await
        {
            Ok(_) => {}
            Err(status) if status.code() == tonic::Code::NotFound => {}
            Err(status) => return Err(status),
        }
        let preserved = self.preserved_metadata(sandbox_id, name);
        match std::fs::remove_file(&preserved) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(Status::internal(format!(
                "discard {}: {error}",
                preserved.display()
            ))),
        }
    }

    async fn resolve_target(
        &self,
        target: EnvironmentReference,
        source: &ExecutionMetadata,
    ) -> Result<ExecutionMetadata, Status> {
        resolve_target_execution(&self.service, target, source).await
    }

    async fn cold_boot(
        &self,
        operation_id: RuntimeUpgradeOperationId,
        start: StartRequest,
    ) -> Result<StartResponse, Status> {
        self.service
            .start_with_runtime_upgrade(
                self.caller_request(start)?,
                crate::service::start::StartAdmission {
                    runtime_upgrade: Some(operation_id),
                    ..Default::default()
                },
            )
            .await
            .map(tonic::Response::into_inner)
    }

    async fn stop(
        &self,
        sandbox_id: &str,
        execution: SandboxActivationAttemptId,
    ) -> Result<(), Status> {
        // The upgrade's caller holds Stop's authority (its principals are a
        // subset of Stop's), which the recovery loop has none of.
        if self.caller.is_none() {
            return Err(Status::failed_precondition(
                "runtime upgrade recovery never starts or stops a sandbox",
            ));
        }
        self.service
            .stop_activation(sandbox_id, execution)
            .await
            .map(drop)
    }

    /// Snapshot rollback and checkpoint publication take the artifact
    /// lock before they touch the instance or the checkpoint.
    async fn exclude_disk_mutations(&self, sandbox_id: &str) -> Result<Box<dyn Send>, Status> {
        Ok(Box::new(
            self.service
                .write_gate
                .lock_for_write(sandbox_id, LockedWriter::RuntimeUpgrade)
                .await?,
        ))
    }

    async fn exclude_disk_mutations_to_restore(
        &self,
        sandbox_id: &str,
    ) -> Result<Box<dyn Send>, Status> {
        let artifact = tokio::time::timeout(
            ARTIFACT_LOCK_WAIT,
            self.service
                .write_gate
                .lock(sandbox_id, DrainCompatible::UpgradeRollback),
        )
        .await
        .map_err(|_| {
            Status::unavailable("the sandbox's artifacts are busy; the rollback retries later")
        })?;
        Ok(Box::new(artifact))
    }

    /// Retire the checkpoint the upgrade superseded, by identity only: the
    /// catalog row it pinned when fenced, or for an uncatalogued legacy
    /// checkpoint the directory it saw. A newer checkpoint at the same path
    /// has another identity and is left alone. Moving the bytes out of the
    /// checkpoint path is the durable retirement: a catalogued checkpoint goes
    /// to the reaper's GC staging, an uncatalogued one to the suspend-garbage
    /// lane, and each lane's sweep deletes whatever the immediate reclaim
    /// leaves.
    async fn retire_checkpoint(&self, record: &RuntimeUpgradeRecord) -> Result<(), Status> {
        retire_checkpoint_artifact(
            &self.service,
            &record.sandbox_id,
            record.checkpoint_artifact_id,
            record.checkpoint_dir_identity.as_deref(),
        )
        .await
    }
}

/// Internal snapshot name for a restore-upgrade pre-write backup copy.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "cold-boot restore activation names pre-write backup snapshots in a later change"
    )
)]
pub(in crate::service) fn backup_snapshot_name(
    attempt_id: pplx_space_sandbox_model::SandboxActivationAttemptId,
) -> String {
    format!("d-operation-restore-upgrade-{attempt_id}")
}

/// Whether two environment definitions are restore-compatible for `producer` and
/// `consumer`, matching `selection::select` for `CompatibleSelection::Restore`
/// (same Firecracker runtime family, memory-state support, host, guest,
/// backend, isolation, boot profile, and snapshot compatibility profile).
fn definitions_restore_compatible(
    source_def: &pplx_space_execution_common::environment::EnvironmentDefinition,
    producer: &pplx_space_execution_spec::ExecutionMetadata,
    consumer_def: &pplx_space_execution_common::environment::EnvironmentDefinition,
    consumer: &pplx_space_execution_spec::ExecutionMetadata,
) -> bool {
    if source_def.reference() == consumer_def.reference() {
        return true;
    }
    if consumer.runtime().kind != pplx_space_execution_spec::RuntimeKind::Firecracker
        || producer.runtime().kind != pplx_space_execution_spec::RuntimeKind::Firecracker
    {
        return false;
    }
    if source_def.check_execution(producer).is_err()
        || consumer_def.check_execution(consumer).is_err()
    {
        return false;
    }
    let src = source_def.descriptor().spec();
    let cand = consumer_def.descriptor().spec();
    src.compatibility.state_format().is_some()
        && cand.compatibility.state_format().is_some()
        && src.host == cand.host
        && src.guest == cand.guest
        && src.backend == cand.backend
        && src.isolation == cand.isolation
        && src.boot == cand.boot
        && src.compatibility == cand.compatibility
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LocalRestoreCompatibility {
    Compatible,
    Incompatible,
    UnknownToLocalCatalog,
}

fn local_restore_compatibility(
    producer: &pplx_space_execution_spec::ExecutionMetadata,
    consumer: &pplx_space_execution_spec::ExecutionMetadata,
) -> LocalRestoreCompatibility {
    if consumer.runtime().kind != producer.runtime().kind || consumer.guest() != producer.guest() {
        return LocalRestoreCompatibility::Incompatible;
    }
    if consumer.environment() == producer.environment() {
        return LocalRestoreCompatibility::Compatible;
    }
    if !crate::service::validation::is_non_default_execution(consumer)
        && !crate::service::validation::is_non_default_execution(producer)
    {
        return LocalRestoreCompatibility::Compatible;
    }
    let Ok(catalog) =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::cached_for_architecture(
            producer.guest().architecture,
        )
    else {
        return LocalRestoreCompatibility::UnknownToLocalCatalog;
    };
    let (Some(source_entry), Some(consumer_entry)) = (
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::of_execution(catalog, producer),
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::of_execution(catalog, consumer),
    ) else {
        return LocalRestoreCompatibility::UnknownToLocalCatalog;
    };
    if source_entry.definition().reference() == consumer_entry.definition().reference() {
        return LocalRestoreCompatibility::Compatible;
    }
    if consumer_entry.release().release.kind != pplx_space_execution_spec::RuntimeKind::Firecracker
        || !source_entry.supports_memory_state()
        || !consumer_entry.supports_memory_state()
    {
        return LocalRestoreCompatibility::Incompatible;
    }
    if definitions_restore_compatible(
        source_entry.definition(),
        producer,
        consumer_entry.definition(),
        consumer,
    ) {
        LocalRestoreCompatibility::Compatible
    } else {
        LocalRestoreCompatibility::Incompatible
    }
}

/// Whether `consumer` is a restore-compatible execution environment for a
/// checkpoint produced by `producer` according to this binary's compiled
/// environment catalog.
pub(in crate::service) fn is_restore_compatible_consumer(
    producer: &pplx_space_execution_spec::ExecutionMetadata,
    consumer: &pplx_space_execution_spec::ExecutionMetadata,
) -> bool {
    local_restore_compatibility(producer, consumer) == LocalRestoreCompatibility::Compatible
}

/// Read the checkpoint's producer execution metadata, inspecting both
/// `runtime.json` and `snapshot.json` when present and failing closed if either
/// sidecar is corrupt or the two sidecars disagree on execution identity.
pub(in crate::service) fn checkpoint_producer_execution(
    snapshot_dir: &Path,
) -> Result<pplx_space_execution_spec::ExecutionMetadata, String> {
    let runtime_path = snapshot_dir.join("runtime.json");
    let runtime_exec = match std::fs::read(&runtime_path) {
        Ok(bytes) => Some(
            serde_json::from_slice::<pplx_space_execution_spec::SnapshotExecutionMetadata>(&bytes)
                .map_err(|error| format!("parse {}: {error}", runtime_path.display()))?
                .into_execution(),
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("read {}: {error}", runtime_path.display())),
    };

    let snapshot_path = snapshot_dir.join("snapshot.json");
    let snapshot_exec = match std::fs::read(&snapshot_path) {
        Ok(bytes) => match serde_json::from_slice::<crate::snapshot_upload::SnapshotMeta>(&bytes) {
            Ok(metadata) => {
                let arch = crate::service::tail_support::host_architecture()
                    .map_err(|error| error.to_string())?;
                Some(
                    metadata
                        .execution_metadata(arch)
                        .map_err(|error| format!("decode {}: {error}", snapshot_path.display()))?
                        .into_execution(),
                )
            }
            // Scheduled legacy sidecars contain only name/type/timestamp without
            // a `version` field; reject versioned or non-JSON corrupt sidecars.
            Err(error)
                if error.is_data()
                    && serde_json::from_slice::<serde_json::Value>(&bytes)
                        .is_ok_and(|value| value.get("version").is_none()) =>
            {
                None
            }
            Err(error) => return Err(format!("parse {}: {error}", snapshot_path.display())),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("read {}: {error}", snapshot_path.display())),
    };

    match (runtime_exec, snapshot_exec) {
        (Some(runtime), Some(snapshot)) => {
            if runtime.runtime().kind != snapshot.runtime().kind
                || runtime.guest() != snapshot.guest()
                || runtime.environment() != snapshot.environment()
            {
                return Err(format!(
                    "checkpoint sidecars disagree in {}: runtime.json={:?} vs snapshot.json={:?}",
                    snapshot_dir.display(),
                    runtime.environment(),
                    snapshot.environment(),
                ));
            }
            Ok(runtime)
        }
        (Some(runtime), None) => Ok(runtime),
        (None, Some(snapshot)) => Ok(snapshot),
        (None, None) => {
            let snapshot_dir_str = snapshot_dir.to_string_lossy();
            crate::service::tail_support::checkpoint_execution_metadata(&snapshot_dir_str)
                .map(pplx_space_execution_spec::SnapshotExecutionMetadata::into_execution)
                .map_err(|error| error.to_string())
        }
    }
}

fn superseded_checkpoint_error(
    sandbox: &crate::db::SandboxRow,
    producer: &pplx_space_execution_spec::ExecutionMetadata,
    saved: &pplx_space_execution_spec::ExecutionMetadata,
) -> Status {
    Status::failed_precondition(format!(
        "checkpoint execution ({:?}) was superseded by sandbox {} binding ({:?})",
        producer.environment(),
        sandbox.id,
        saved.environment(),
    ))
}

async fn resolve_environment_definition(
    client: &mut pplx_space_node_mgr_client::NodeManagerGrpcClient,
    local_catalog: Option<&[pplx_space_node_runtime_core::catalog::CompiledEnvironment]>,
    exec: &pplx_space_execution_spec::ExecutionMetadata,
) -> Option<pplx_space_execution_common::environment::EnvironmentDefinition> {
    if let Some(catalog) = local_catalog
        && let Some(entry) =
            pplx_space_node_runtime_core::catalog::CompiledEnvironment::of_execution(catalog, exec)
    {
        return Some(entry.definition().clone());
    }
    let reference = exec.environment()?;
    let boot = match exec.components() {
        [c] if c.kind == pplx_space_execution_spec::ArtifactComponentKind::Kernel => Some(c),
        _ => None,
    };
    crate::service::environment_selection::resolve_exact(client, reference, boot)
        .await
        .ok()
        .map(|selected| selected.definition)
}

/// Refuse any checkpoint adoption or backup path when the sandbox row already
/// records a restore-incompatible execution environment compared to `producer`.
/// When either environment is unknown to this binary's compiled catalog (for
/// example a newer node-manager patched consumer during a mixed-version
/// rollout), falls back to node-manager's authoritative environment resolver.
pub(in crate::service) async fn refuse_superseded_execution_with_node(
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    sandbox: &crate::db::SandboxRow,
    producer: &pplx_space_execution_spec::ExecutionMetadata,
) -> Result<(), Status> {
    let Some(saved) = sandbox.execution_metadata.as_ref() else {
        return Ok(());
    };
    match local_restore_compatibility(producer, saved) {
        LocalRestoreCompatibility::Compatible => return Ok(()),
        LocalRestoreCompatibility::Incompatible => {
            return Err(superseded_checkpoint_error(sandbox, producer, saved));
        }
        LocalRestoreCompatibility::UnknownToLocalCatalog => {}
    }

    let mut client = crate::service::tail_support::connect_node(node_manager)
        .await
        .map_err(|error| {
            Status::failed_precondition(format!(
                "cannot verify checkpoint compatibility for sandbox {}: {error}",
                sandbox.id
            ))
        })?;
    if let Ok(selected) = crate::service::environment_selection::select_with_client(
        &mut client,
        producer,
        pplx_space_node_mgr_client::proto::ExecutionEnvironmentSelection::Restore,
    )
    .await
        && selected.environment() == saved.environment()
        && selected.runtime().kind == saved.runtime().kind
        && selected.guest() == saved.guest()
    {
        return Ok(());
    }

    let local_catalog =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::cached_for_architecture(
            producer.guest().architecture,
        )
        .ok();
    if let (Some(src_def), Some(cand_def)) = (
        resolve_environment_definition(&mut client, local_catalog, producer).await,
        resolve_environment_definition(&mut client, local_catalog, saved).await,
    ) && definitions_restore_compatible(&src_def, producer, &cand_def, saved)
    {
        return Ok(());
    }

    Err(superseded_checkpoint_error(sandbox, producer, saved))
}

/// Async node-aware supersession fence for a local checkpoint directory.
pub(in crate::service) async fn refuse_superseded_checkpoint_with_node(
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    sandbox: &crate::db::SandboxRow,
    snapshot_dir: &Path,
) -> Result<(), Status> {
    if sandbox.execution_metadata.is_none() {
        return Ok(());
    }
    let producer = checkpoint_producer_execution(snapshot_dir).map_err(|error| {
        Status::failed_precondition(format!(
            "refusing superseded or unreadable checkpoint for sandbox {}: {error}",
            sandbox.id
        ))
    })?;
    refuse_superseded_execution_with_node(node_manager, sandbox, &producer).await
}

/// Synchronous local-catalog supersession check for unit tests and local
/// compiled-catalog callers.
#[cfg(test)]
pub(in crate::service) fn refuse_superseded_checkpoint(
    sandbox: &crate::db::SandboxRow,
    snapshot_dir: &Path,
) -> Result<(), Status> {
    let Some(saved) = sandbox.execution_metadata.as_ref() else {
        return Ok(());
    };
    let producer = checkpoint_producer_execution(snapshot_dir).map_err(|error| {
        Status::failed_precondition(format!(
            "refusing superseded or unreadable checkpoint for sandbox {}: {error}",
            sandbox.id
        ))
    })?;
    match local_restore_compatibility(&producer, saved) {
        LocalRestoreCompatibility::Compatible => Ok(()),
        LocalRestoreCompatibility::Incompatible
        | LocalRestoreCompatibility::UnknownToLocalCatalog => {
            Err(superseded_checkpoint_error(sandbox, &producer, saved))
        }
    }
}

#[cfg(test)]
mod restore_retention_tests;

#[cfg(test)]
pub(in crate::service::runtime_upgrade) mod tests;
