//! The production [`RuntimeUpgradeEffects`]: node-manager RPCs for the
//! preserved copy, the service's own Start and Stop for the lifecycle, and the
//! local-artifact catalog for checkpoint retirement.

use std::os::unix::fs::MetadataExt;
use std::path::Path;

use pplx_space_execution_common::environment::EnvironmentDefinition;
use pplx_space_execution_spec::{
    EnvironmentReference, ExecutionMetadata, FIRECRACKER_STATE_FORMAT, RuntimeKind,
    SnapshotExecutionMetadata,
};
use pplx_space_node_mgr_client::NodeManagerGrpcClient;
use pplx_space_node_mgr_client::environment_selection::SelectedEnvironment;
use pplx_space_node_mgr_client::proto::{
    CreateBtrfsSnapshotRequest, DeleteBtrfsSnapshotRequest, RestoreInstanceSnapshotRequest,
};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxId};
use pplx_space_snapshot_model::{ArtifactOrigin, LocalArtifactId};
use tonic::metadata::MetadataMap;
use tonic::{Extensions, Request, Status};

use super::{LocalDisk, Refusal, RuntimeUpgradeEffects};
use crate::db::{RuntimeUpgradeOperationId, RuntimeUpgradeRecord, SandboxRow};
use crate::local_artifacts::CheckoutError;
use crate::node_manager_transport::NodeManagerConnector;
use crate::proto::{StartRequest, StartResponse};
use crate::service::SandboxManagerService;
use crate::service::cleanup_support::read_node_execution_fence;
use crate::service::environment_selection::select_restore_with_client;
use crate::service::suspend_snapshot_publication::{
    canonical_suspend_snapshot_dir, garbage_suspend_snapshot_dir,
    suspend_snapshot_staging_parent_dir,
};
use crate::service::tail_support::{
    RuntimeArtifactReadError, checkpoint_execution_metadata, connect_node, host_architecture,
    sandbox_execution_metadata_in,
};
use crate::service::validation::is_non_default_execution;
use crate::service::write_gate::{DrainCompatible, LockedWriter};
use crate::snapshot_upload::SnapshotMeta;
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

    /// Hand retired bytes to the bounded immediate reclaim, which removes
    /// them locally or through node-manager. Whatever it can't remove stays
    /// where a sweep finds it.
    fn reclaim(&self, sandbox_id: &str, retired: std::path::PathBuf) {
        drop(
            crate::service::recovery::staging_cleanup::reclaim_garbage_now(
                sandbox_id.to_string(),
                retired,
                self.service.node_manager.clone(),
            ),
        );
    }
}

/// Device, inode and birth time: a subvolume root's inode is always 256 and
/// a freed device number is reused, so those two alone can match a newer
/// directory. Filesystems without a birth time fall back to the change time.
fn directory_identity(path: &Path) -> std::io::Result<Option<String>> {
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
        self.service
            .cache_root()
            .join(sandbox_id)
            .join(format!(".metadata.json.{name}"))
    }

    /// Retire one catalogued checkpoint through a delete lease, as the reaper
    /// does, returning where its bytes went. The caller holds the artifact
    /// lock.
    fn retire_catalogued(
        &self,
        sandbox_id: &str,
        artifact: LocalArtifactId,
    ) -> Result<Option<std::path::PathBuf>, Status> {
        let mut lease = match self.service.local_artifacts.check_out_for_delete(artifact) {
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
        let metadata = self
            .service
            .cache_root()
            .join(sandbox_id)
            .join("metadata.json");
        let bytes = std::fs::read(&metadata).map_err(|error| {
            Status::failed_precondition(format!("read {}: {error}", metadata.display()))
        })?;
        crate::snapshot_scheduler::write_file_atomic(
            self.preserved_metadata(sandbox_id, name),
            &bytes,
        )
        .map_err(|error| Status::internal(format!("preserve {}: {error}", metadata.display())))?;
        self.node()
            .create_btrfs_snapshot(CreateBtrfsSnapshotRequest {
                sandbox_id: sandbox_id.to_string(),
                snapshot_name: name.to_string(),
                writable: false,
                execution_fence: read_node_execution_fence(&self.service.db, sandbox_id)?
                    .map(Into::into),
            })
            .await?;
        Ok(())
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
        sel::resolve_exact(&mut self.node(), target, boot.as_ref())
            .await
            .map(|selected| selected.execution)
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
        if record.checkpoint_artifact_id.is_none() && record.checkpoint_dir_identity.is_none() {
            return Ok(());
        }
        // Excludes suspend publication, restore staging and the reaper, as the
        // reaper's own deletions do.
        let _artifact = tokio::time::timeout(
            ARTIFACT_LOCK_WAIT,
            self.service
                .write_gate
                .lock(&record.sandbox_id, DrainCompatible::CheckpointRetirement),
        )
        .await
        .map_err(|_| {
            Status::unavailable("the sandbox's artifacts are busy; retirement retries later")
        })?;
        let retired = match record.checkpoint_artifact_id {
            Some(artifact) => self.retire_catalogued(&record.sandbox_id, artifact)?,
            None => {
                let sandbox_dir = self.service.cache_root().join(&record.sandbox_id);
                let checkpoint = canonical_suspend_snapshot_dir(&sandbox_dir);
                let current = directory_identity(&checkpoint).map_err(|error| {
                    Status::internal(format!("inspect {}: {error}", checkpoint.display()))
                })?;
                if current.is_none() || current != record.checkpoint_dir_identity {
                    return Ok(());
                }
                // The directory the upgrade saw. Catalogued since, it is
                // retired through its catalog row, never behind it.
                let catalogued = crate::db::read::local_artifacts_at_path(
                    &*self.service.db_conn()?,
                    &record.sandbox_id,
                    &checkpoint.to_string_lossy(),
                )
                .map_err(|error| Status::internal(format!("read checkpoint catalog: {error}")))?;
                match catalogued.as_slice() {
                    [] => {
                        let garbage = garbage_suspend_snapshot_dir(&sandbox_dir);
                        std::fs::create_dir_all(suspend_snapshot_staging_parent_dir(&sandbox_dir))
                            .and_then(|()| std::fs::rename(&checkpoint, &garbage))
                            .map_err(|error| {
                                Status::internal(format!(
                                    "retire {}: {error}",
                                    checkpoint.display()
                                ))
                            })?;
                        Some(garbage)
                    }
                    [artifact] => self.retire_catalogued(&record.sandbox_id, *artifact)?,
                    _ => {
                        return Err(catalog_conflict(
                            &record.sandbox_id,
                            &format!("{} catalog rows claim it", catalogued.len()),
                        ));
                    }
                }
            }
        };
        if let Some(retired) = retired {
            self.reclaim(&record.sandbox_id, retired);
        }
        Ok(())
    }
}

const MAX_SIDECAR_JSON_BYTES: u64 = 16 * 1024 * 1024;
const SUPERSESSION_NODE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(in crate::service) struct CheckpointSidecarOptions {
    pub(in crate::service) remote_staged: bool,
    pub(in crate::service) allow_instance_only_encrypted: bool,
    pub(in crate::service) require_memory_file: bool,
    retry_pin: Option<(String, Option<LocalArtifactId>, Option<ArtifactOrigin>)>,
}

impl CheckpointSidecarOptions {
    pub(in crate::service) fn for_suspend_sandbox(sbx: &SandboxRow, remote_staged: bool) -> Self {
        Self {
            remote_staged,
            allow_instance_only_encrypted: sbx.volume_encryption && !remote_staged,
            require_memory_file: false,
            retry_pin: Some((
                sbx.id.clone(),
                sbx.current_local_artifact_id,
                sbx.current_local_artifact_origin,
            )),
        }
    }

    pub(in crate::service) fn for_warm_existing(sbx: &SandboxRow) -> Self {
        Self {
            require_memory_file: !sbx.volume_encryption,
            ..Default::default()
        }
    }
}

fn execution_components_compatible(l: &ExecutionMetadata, r: &ExecutionMetadata) -> bool {
    let (le, re) = (l.components().is_empty(), r.components().is_empty());
    if le && re {
        return true;
    }
    if le || re {
        let (empty, pop) = if le { (l, r) } else { (r, l) };
        if empty.environment().is_some()
            || is_non_default_execution(empty)
            || is_non_default_execution(pop)
        {
            return false;
        }
        let Ok(cat) = CompiledEnvironment::cached_for_architecture(empty.guest().architecture)
        else {
            return true;
        };
        return cat.is_empty()
            || (CompiledEnvironment::of_execution(cat, empty).is_some_and(|e| e.is_initial())
                && CompiledEnvironment::of_execution(cat, pop).is_some_and(|e| {
                    e.is_initial() && e.definition().check_execution(pop).is_ok()
                }));
    }
    l.components().len() == r.components().len()
        && l.components().iter().all(|e| {
            r.component(e.kind, e.role.as_ref()).is_some_and(|a| {
                e.format
                    .as_ref()
                    .zip(a.format.as_ref())
                    .is_none_or(|(x, y)| x == y)
                    && e.digest
                        .map_or(a.digest.is_none() && a.version == e.version, |d| {
                            a.digest == Some(d)
                        })
            })
        })
}

fn definition_accepts_execution(def: &EnvironmentDefinition, exec: &ExecutionMetadata) -> bool {
    if exec.environment().is_none() && exec.components().is_empty() {
        def.check_runtime(exec).is_ok()
    } else {
        def.check_execution(exec).is_ok()
    }
}

fn definitions_restore_compatible(
    sdef: &EnvironmentDefinition,
    prod: &ExecutionMetadata,
    cdef: &EnvironmentDefinition,
    cons: &ExecutionMetadata,
) -> bool {
    if !execution_components_compatible(prod, cons)
        || !definition_accepts_execution(sdef, prod)
        || !definition_accepts_execution(cdef, cons)
    {
        return false;
    }
    if sdef.reference() == cdef.reference() {
        return true;
    }
    if cons.runtime().kind != RuntimeKind::Firecracker
        || prod.runtime().kind != RuntimeKind::Firecracker
    {
        return false;
    }
    let (s, c) = (sdef.descriptor().spec(), cdef.descriptor().spec());
    s.compatibility.state_format().is_some()
        && c.compatibility.state_format().is_some()
        && (&s.host, &s.guest, &s.backend) == (&c.host, &c.guest, &c.backend)
        && (&s.isolation, &s.boot, &s.compatibility) == (&c.isolation, &c.boot, &c.compatibility)
}

fn state_format_restore_compatible(prod: &ExecutionMetadata, cons: &ExecutionMetadata) -> bool {
    if cons.runtime().kind != RuntimeKind::Firecracker {
        return prod.state_format() == cons.state_format();
    }
    let (Some(pf), Some(cf)) = (prod.state_format(), cons.state_format()) else {
        return false;
    };
    let parse = |raw: &str| semver::Version::parse(raw.strip_prefix('v').unwrap_or(raw)).ok();
    pf.format == cf.format
        && cf.format.as_str() == FIRECRACKER_STATE_FORMAT
        && parse(pf.version.as_str())
            .zip(parse(cf.version.as_str()))
            .is_some_and(|(pv, cv)| cv.major == pv.major && pv.minor <= cv.minor)
}

fn compiled_entry_accepts_restore(entry: &CompiledEnvironment, exec: &ExecutionMetadata) -> bool {
    entry.supports_memory_state()
        && (entry.definition().check_execution(exec).is_ok()
            || (entry.is_initial() && definition_accepts_execution(entry.definition(), exec)))
}

/// `Some(true)` = compatible, `Some(false)` = incompatible, `None` = unknown to local catalog.
fn local_restore_compatibility(prod: &ExecutionMetadata, cons: &ExecutionMetadata) -> Option<bool> {
    if cons.runtime().kind != prod.runtime().kind
        || cons.guest() != prod.guest()
        || !state_format_restore_compatible(prod, cons)
        || !execution_components_compatible(prod, cons)
    {
        return Some(false);
    }
    if prod.environment().is_none()
        && cons.environment().is_none()
        && !is_non_default_execution(cons)
        && !is_non_default_execution(prod)
    {
        return Some(true);
    }
    let cat = CompiledEnvironment::cached_for_architecture(prod.guest().architecture).ok()?;
    let src = CompiledEnvironment::of_execution(cat, prod)?;
    let cand = CompiledEnvironment::of_execution(cat, cons)?;
    if !compiled_entry_accepts_restore(src, prod) || !compiled_entry_accepts_restore(cand, cons) {
        return Some(false);
    }
    let (sd, cd) = (src.definition(), cand.definition());
    Some(
        sd.reference() == cd.reference()
            || (cand.release().release.kind == RuntimeKind::Firecracker
                && definitions_restore_compatible(sd, prod, cd, cons)),
    )
}

#[derive(Clone, Copy)]
enum AbsentDir {
    Reject,
    Leaf,
    Any,
}

/// Pin one dir fd walking `segs` from `root` with `O_NOFOLLOW` per segment.
fn open_pinned_sidecar_dir(
    root: &Path,
    segs: &[&str],
    absent: AbsentDir,
) -> Result<Option<std::fs::File>, String> {
    use nix::{errno::Errno::ENOENT, fcntl::*, sys::stat::Mode};
    #[cfg(target_os = "linux")]
    let base = OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let base = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
    let mut cur = std::fs::File::from(
        open(root, base, Mode::empty()).map_err(|e| format!("open {}: {e}", root.display()))?,
    );
    for (idx, seg) in segs.iter().enumerate() {
        let mut c = Path::new(seg).components();
        if !matches!((c.next(), c.next()), (Some(std::path::Component::Normal(s)), None) if s == *seg)
        {
            return Err(format!("invalid path segment {seg:?}"));
        }
        match openat(&cur, *seg, base | OFlag::O_NOFOLLOW, Mode::empty()) {
            Ok(fd) => cur = std::fs::File::from(fd),
            Err(ENOENT)
                if matches!(absent, AbsentDir::Any)
                    || (matches!(absent, AbsentDir::Leaf) && idx + 1 == segs.len()) =>
            {
                return Ok(None);
            }
            Err(e) => return Err(format!("open {seg} under {}: {e}", root.display())),
        }
    }
    Ok(Some(cur))
}

fn open_regular_file_at(
    dir_fd: &std::fs::File,
    label: &Path,
    name: &str,
) -> Result<Option<(std::fs::File, std::fs::Metadata)>, String> {
    use nix::{errno::Errno::ENOENT, fcntl::*, sys::stat::Mode};
    let ff = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let file = match openat(dir_fd, name, ff, Mode::empty()) {
        Ok(fd) => std::fs::File::from(fd),
        Err(ENOENT) => return Ok(None),
        Err(e) => return Err(format!("open {}: {e}", label.join(name).display())),
    };
    let meta = file.metadata().map_err(|e| format!("stat {name}: {e}"))?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "{} is not a regular file",
            label.join(name).display()
        ));
    }
    Ok(Some((file, meta)))
}

fn read_optional_sidecar_at(
    dir_fd: &std::fs::File,
    label: &Path,
    name: &str,
) -> Result<Option<Vec<u8>>, String> {
    use std::io::Read as _;
    let Some((file, meta)) = open_regular_file_at(dir_fd, label, name)? else {
        return Ok(None);
    };
    if meta.len() > MAX_SIDECAR_JSON_BYTES {
        return Err(format!("{name} exceeds max sidecar size"));
    }
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(0));
    file.take(MAX_SIDECAR_JSON_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|e| format!("read {name}: {e}"))?;
    if buf.len() as u64 > MAX_SIDECAR_JSON_BYTES {
        return Err(format!("{name} grew past max sidecar size"));
    }
    Ok(Some(buf))
}

pub(in crate::service) fn read_bounded_regular_file(
    dir: &Path,
    name: &str,
) -> Result<Option<Vec<u8>>, String> {
    open_pinned_sidecar_dir(dir, &[], AbsentDir::Reject)?
        .map_or(Ok(None), |fd| read_optional_sidecar_at(&fd, dir, name))
}

fn merge_agreeing(
    a: SnapshotExecutionMetadata,
    b: SnapshotExecutionMetadata,
) -> SnapshotExecutionMetadata {
    let key = |m: &SnapshotExecutionMetadata| {
        (
            m.execution().environment().is_some(),
            !m.execution().components().is_empty(),
        )
    };
    let (p, fb) = if key(&a) >= key(&b) { (a, b) } else { (b, a) };
    let cpu = p.cpu_budget().or_else(|| fb.cpu_budget());
    let mem = p.guest_memory().or_else(|| fb.guest_memory());
    let host = p.host_cpu().or_else(|| fb.host_cpu()).cloned();
    p.with_cpu_budget(cpu)
        .with_guest_memory(mem)
        .with_host_cpu(host)
}

fn opt_ne<T: PartialEq>(a: Option<T>, b: Option<T>) -> bool {
    a.zip(b).is_some_and(|(x, y)| x != y)
}

fn reconcile_sidecar_pair(
    dir: &Path,
    rt: SnapshotExecutionMetadata,
    snap: SnapshotExecutionMetadata,
) -> Result<SnapshotExecutionMetadata, String> {
    if !sidecar_executions_agree(rt.execution(), snap.execution())
        || opt_ne(rt.cpu_budget(), snap.cpu_budget())
        || opt_ne(rt.guest_memory(), snap.guest_memory())
        || opt_ne(rt.host_cpu(), snap.host_cpu())
    {
        return Err(format!("sidecars disagree in {}", dir.display()));
    }
    Ok(merge_agreeing(rt, snap))
}

fn resolve_snapshot_meta_execution(
    meta: &SnapshotMeta,
    arch: pplx_space_cpu_arch::Arch,
) -> Result<SnapshotExecutionMetadata, String> {
    let declared = meta
        .source
        .runtime
        .parse::<RuntimeKind>()
        .map_err(|e| format!("invalid source.runtime {:?}: {e}", meta.source.runtime))?;
    let decoded = meta.execution_metadata(arch).map_err(|e| e.to_string())?;
    if decoded.execution().runtime().kind != declared {
        return Err(format!(
            "source.runtime ({declared}) disagrees with {}",
            decoded.execution().runtime().kind
        ));
    }
    if meta.version == 1
        && let Some(explicit) = meta.execution.as_ref()
    {
        if !sidecar_executions_agree(explicit.execution(), decoded.execution()) {
            return Err(format!(
                "v1 explicit {:?} contradicts legacy {:?}",
                explicit.execution().environment(),
                decoded.execution().environment()
            ));
        }
        return Ok(merge_agreeing(explicit.clone(), decoded));
    }
    Ok(decoded)
}

fn read_snapshot_json_at(
    dir_fd: &std::fs::File,
    label: &Path,
) -> Result<Option<(SnapshotMeta, u64, SnapshotExecutionMetadata)>, String> {
    let Some(bytes) = read_optional_sidecar_at(dir_fd, label, "snapshot.json")? else {
        return Ok(None);
    };
    match serde_json::from_slice::<SnapshotMeta>(&bytes) {
        Ok(meta) => {
            let arch = host_architecture().map_err(|e| e.to_string())?;
            let exec = resolve_snapshot_meta_execution(&meta, arch)?;
            Ok(Some((meta, bytes.len() as u64, exec)))
        }
        Err(e)
            if e.is_data()
                && serde_json::from_slice::<serde_json::Value>(&bytes)
                    .is_ok_and(|v| is_scheduled_snapshot_sidecar(&v)) =>
        {
            Ok(None)
        }
        Err(e) => Err(format!("parse snapshot.json: {e}")),
    }
}

fn regular_file_len_at(dir_fd: &std::fs::File, name: &str) -> Option<u64> {
    use nix::{fcntl::AtFlags, sys::stat::*};
    let st = fstatat(dir_fd, name, AtFlags::AT_SYMLINK_NOFOLLOW).ok()?;
    ((SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT) == SFlag::S_IFREG)
        .then(|| u64::try_from(st.st_size).ok())?
}

fn verified_replica_source_at(
    dir_fd: &std::fs::File,
    label: &Path,
    name: &str,
    artifact: pplx_space_artifact_model::SnapshotArtifact,
    sid: SandboxId,
    expected_size: Option<u64>,
) -> Option<(pplx_space_artifact_model::ExactStorageUri, u64)> {
    use crate::snapshot_restore::restore_source_from_artifact_location as parse_src;
    use pplx_space_artifact_model::ExactStorageUri;
    use pplx_space_subject_model::SubjectId::Sandbox;
    use pplx_space_volmgr_client::{
        VERIFIED_REPLICA_PROVENANCE_VERSION as VER, VerifiedReplicaProvenance,
        verified_replica_provenance_path,
    };
    let bytes = verified_replica_provenance_path(name)
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(|n| read_optional_sidecar_at(dir_fd, label, n).ok().flatten())?;
    let prov = serde_json::from_slice::<VerifiedReplicaProvenance>(&bytes).ok()?;
    if prov.version != VER
        || prov.raw
        || !prov.snapshot_artifact.is_none_or(|a| a == artifact)
        || expected_size.is_some_and(|len| prov.local_size != len)
        || prov.subject_id.parse().ok() != Some(Sandbox(sid))
    {
        return None;
    }
    let src = parse_src(&ExactStorageUri::parse(&prov.s3_uri).ok()?, artifact).ok()?;
    Some((src, prov.local_size))
}

fn has_verified_remote_retry_provenance(
    dir_fd: &std::fs::File,
    label: &Path,
    opts: &CheckpointSidecarOptions,
    meta: &SnapshotMeta,
    snap_len: u64,
) -> bool {
    use pplx_space_artifact_model::SnapshotArtifact::{
        EncryptedRootfsCow as EncCow, EncryptedSnapshotVolume as EncSnap, Memory, Metadata, VmState,
    };
    let Some((id, pin_id, pin_orig)) = opts.retry_pin.as_ref() else {
        return false;
    };
    if meta.sandbox_id != *id
        || *pin_orig != Some(ArtifactOrigin::Suspend)
        || pin_id.is_none()
        || !meta.local_artifact_id.is_none_or(|a| *pin_id == Some(a))
    {
        return false;
    }
    let Ok(sid) = id.parse::<SandboxId>() else {
        return false;
    };
    let Some((base_src, prov_len)) =
        verified_replica_source_at(dir_fd, label, "snapshot.json", Metadata, sid, None)
    else {
        return false;
    };
    if prov_len == snap_len {
        return true;
    }
    if meta.rootfs_send_source_id.is_some()
        || serde_json::to_vec_pretty(meta).ok().map(|b| b.len() as u64) != Some(snap_len)
    {
        return false;
    }
    let mut orig = meta.clone();
    orig.rootfs_send_source_id = Some(uuid::Uuid::nil());
    let len_eq =
        |r: serde_json::Result<Vec<u8>>| r.ok().is_some_and(|b| b.len() as u64 == prov_len);
    if len_eq(serde_json::to_vec_pretty(&orig)) || len_eq(serde_json::to_vec(&orig)) {
        return true;
    }
    let sibs = if meta.encrypted {
        [("snapshot.luks", EncSnap), ("cow.luks", EncCow)]
    } else {
        [("vmstate", VmState), ("memory", Memory)]
    };
    sibs.into_iter().all(|(name, art)| {
        regular_file_len_at(dir_fd, name).is_some_and(|len| {
            verified_replica_source_at(dir_fd, label, name, art, sid, Some(len))
                .is_some_and(|(src, _)| src == base_src)
        })
    })
}

fn initial_fc_snapshot() -> Result<SnapshotExecutionMetadata, String> {
    let arch = host_architecture().map_err(|e| e.to_string())?;
    SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(arch, vec![]))
        .map_err(|e| e.to_string())
}

fn read_checkpoint_execution_and_memory_with_options(
    trusted_root: &Path,
    relative_segments: &[&str],
    opts: &CheckpointSidecarOptions,
    verify_memory: bool,
) -> Result<SnapshotExecutionMetadata, String> {
    let label = relative_segments
        .iter()
        .fold(trusted_root.to_path_buf(), |a, s| a.join(s));
    let absent = if opts.allow_instance_only_encrypted {
        AbsentDir::Leaf
    } else {
        AbsentDir::Reject
    };
    let Some(dir_fd) = open_pinned_sidecar_dir(trusted_root, relative_segments, absent)? else {
        let sbx_id = relative_segments
            .first()
            .copied()
            .ok_or_else(|| format!("checkpoint dir {} does not exist", label.display()))?;
        let inst_label = trusted_root.join(sbx_id).join("instance");
        let inst_fd =
            open_pinned_sidecar_dir(trusted_root, &[sbx_id, "instance"], AbsentDir::Reject)?
                .ok_or_else(|| format!("instance dir {} does not exist", inst_label.display()))?;
        for name in ["cow.luks", "snapshot.luks"] {
            if regular_file_len_at(&inst_fd, name).is_none() {
                return Err(format!("{name} missing or not a regular file"));
            }
        }
        return initial_fc_snapshot();
    };
    let snap = read_snapshot_json_at(&dir_fd, &label)?;
    let remote = opts.remote_staged
        || snap.as_ref().is_some_and(|(m, len, _)| {
            has_verified_remote_retry_provenance(&dir_fd, &label, opts, m, *len)
        });
    let rt = if remote {
        None
    } else {
        read_optional_sidecar_at(&dir_fd, &label, "runtime.json")?
            .map(|b| {
                serde_json::from_slice::<SnapshotExecutionMetadata>(&b)
                    .map_err(|e| format!("parse {}: {e}", label.join("runtime.json").display()))
            })
            .transpose()?
    };
    let resolved = match (rt, snap.map(|(_, _, e)| e)) {
        (Some(rt), Some(snap)) => reconcile_sidecar_pair(&label, rt, snap)?,
        (Some(rt), None) => rt,
        (None, Some(snap)) => snap,
        (None, None) if remote => {
            return Err(format!(
                "remote checkpoint in {} missing snapshot.json",
                label.display()
            ));
        }
        (None, None) => initial_fc_snapshot()?,
    };
    if verify_memory {
        let file_mib = match open_regular_file_at(&dir_fd, &label, "memory")? {
            Some((_, m)) if m.len() == 0 => {
                return Err(format!("{} is empty", label.join("memory").display()));
            }
            Some((_, m)) => Some(m.len().div_ceil(1024 * 1024)),
            None if opts.require_memory_file => {
                return Err(format!("{} is missing", label.join("memory").display()));
            }
            None => None,
        };
        crate::service::create::restored_guest_memory_mib(resolved.guest_memory(), file_mib)
            .map_err(|e| e.message().to_owned())?;
    }
    Ok(resolved)
}

fn is_scheduled_snapshot_sidecar(value: &serde_json::Value) -> bool {
    const REQ: [&str; 3] = ["name", "type", "timestamp"];
    const ALLOW: [&str; 6] = [
        "name",
        "type",
        "timestamp",
        "sandbox_id",
        "retention_tier",
        "label",
    ];
    value.as_object().is_some_and(|o| {
        REQ.iter().all(|k| o.contains_key(*k))
            && o.iter()
                .all(|(k, v)| ALLOW.contains(&k.as_str()) && v.is_string())
    })
}

fn sidecar_executions_agree(rt: &ExecutionMetadata, snap: &ExecutionMetadata) -> bool {
    if rt.runtime() != snap.runtime()
        || rt.guest() != snap.guest()
        || rt.state_format() != snap.state_format()
        || !execution_components_compatible(rt, snap)
    {
        return false;
    }
    match (rt.environment(), snap.environment()) {
        (a, b) if a == b => true,
        (Some(_), None) => local_restore_compatibility(rt, snap) == Some(true),
        (None, Some(_)) => local_restore_compatibility(snap, rt) == Some(true),
        _ => false,
    }
}

fn superseded_error(
    sbx: &SandboxRow,
    prod: &ExecutionMetadata,
    saved: &ExecutionMetadata,
) -> Status {
    Status::failed_precondition(format!(
        "checkpoint ({:?}) superseded by {} ({:?})",
        prod.environment(),
        sbx.id,
        saved.environment()
    ))
}

async fn timeout_supersession<T>(
    id: &str,
    fut: impl std::future::Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    tokio::time::timeout(SUPERSESSION_NODE_TIMEOUT, fut)
        .await
        .map_err(|_| Status::deadline_exceeded(format!("checkpoint check timed out for {id}")))?
}

fn check_local_supersession(sbx: &SandboxRow, prod: &ExecutionMetadata) -> Result<bool, Status> {
    let Some(saved) = sbx.execution_metadata.as_ref() else {
        return Ok(true);
    };
    match local_restore_compatibility(prod, saved) {
        Some(true) => Ok(true),
        Some(false) => Err(superseded_error(sbx, prod, saved)),
        None => Ok(false),
    }
}

fn selected_consumer_matches_saved(sel: &ExecutionMetadata, saved: &ExecutionMetadata) -> bool {
    sel.environment() == saved.environment()
        && sel.guest() == saved.guest()
        && execution_components_compatible(sel, saved)
        && if sel.environment().is_some() {
            sel.runtime() == saved.runtime() && sel.state_format() == saved.state_format()
        } else {
            sel.runtime().kind == saved.runtime().kind
                && state_format_restore_compatible(sel, saved)
        }
}

fn sel_matches(sel: &SelectedEnvironment, other: &ExecutionMetadata) -> bool {
    selected_consumer_matches_saved(&sel.execution, other)
        && definition_accepts_execution(&sel.definition, other)
}

fn selection_accepts_input(sel: &SelectedEnvironment, input: &ExecutionMetadata) -> bool {
    if sel.execution.environment() == input.environment() {
        sel_matches(sel, input)
    } else {
        sel.execution.guest() == input.guest()
            && execution_components_compatible(&sel.execution, input)
            && state_format_restore_compatible(input, &sel.execution)
    }
}

pub(in crate::service) enum PriorRestoreSelection<'a> {
    Unchecked,
    Selected(&'a SelectedEnvironment),
    Unsupported,
}

pub(in crate::service) async fn refuse_superseded_execution_with_client(
    client: &mut NodeManagerGrpcClient,
    sandbox: &SandboxRow,
    producer: &ExecutionMetadata,
    prior_selection: PriorRestoreSelection<'_>,
) -> Result<(), Status> {
    use tonic::Code as C;
    let Some(saved) = sandbox.execution_metadata.as_ref() else {
        return Ok(());
    };
    if check_local_supersession(sandbox, producer)? {
        if let PriorRestoreSelection::Selected(sel) = prior_selection
            && !selected_consumer_matches_saved(&sel.execution, saved)
            && local_restore_compatibility(&sel.execution, saved) == Some(false)
        {
            return Err(superseded_error(sandbox, &sel.execution, saved));
        }
        return Ok(());
    }
    let fail = || Err(superseded_error(sandbox, producer, saved));
    let exact = || {
        selected_consumer_matches_saved(producer, saved)
            .then_some(())
            .ok_or_else(|| superseded_error(sandbox, producer, saved))
    };
    let owned_sel;
    let prod_selected = match prior_selection {
        PriorRestoreSelection::Selected(sel) => Some(sel),
        PriorRestoreSelection::Unsupported => return exact(),
        PriorRestoreSelection::Unchecked if producer.environment().is_some() => {
            let Some(sel) = select_restore_with_client(client, producer).await? else {
                return exact();
            };
            owned_sel = sel;
            Some(&owned_sel)
        }
        PriorRestoreSelection::Unchecked => None,
    };
    if let Some(sel) = prod_selected {
        if !selection_accepts_input(sel, producer) {
            return fail();
        }
        if sel_matches(sel, saved) {
            return Ok(());
        }
    }
    if saved.environment().is_none() {
        return fail();
    }
    let saved_sel = match select_restore_with_client(client, saved).await {
        Ok(Some(sel)) if selection_accepts_input(&sel, saved) => sel,
        Err(s)
            if !matches!(
                s.code(),
                C::FailedPrecondition | C::NotFound | C::InvalidArgument | C::Unimplemented
            ) =>
        {
            return Err(s);
        }
        _ => return fail(),
    };
    let prod_exec = prod_selected.map_or(producer, |s| &s.execution);
    if sel_matches(&saved_sel, prod_exec) {
        return Ok(());
    }
    let prod_def = prod_selected.map(|s| s.definition.clone()).or_else(|| {
        CompiledEnvironment::cached_for_architecture(prod_exec.guest().architecture)
            .ok()
            .and_then(|c| CompiledEnvironment::of_execution(c, prod_exec))
            .filter(|e| compiled_entry_accepts_restore(e, prod_exec))
            .map(|e| e.definition().clone())
    });
    if prod_def.is_some_and(|d| {
        definitions_restore_compatible(&d, prod_exec, &saved_sel.definition, &saved_sel.execution)
    }) {
        Ok(())
    } else {
        fail()
    }
}

pub(in crate::service) async fn refuse_superseded_execution_with_node(
    node_manager: &NodeManagerConnector,
    sandbox: &SandboxRow,
    producer: &ExecutionMetadata,
) -> Result<(), Status> {
    if check_local_supersession(sandbox, producer)? {
        return Ok(());
    }
    timeout_supersession(&sandbox.id, async {
        let mut client = connect_node(node_manager).await.map_err(|e| {
            Status::unavailable(format!(
                "cannot verify checkpoint compatibility for {}: {e}",
                sandbox.id
            ))
        })?;
        refuse_superseded_execution_with_client(
            &mut client,
            sandbox,
            producer,
            PriorRestoreSelection::Unchecked,
        )
        .await
    })
    .await
}

pub(in crate::service) fn check_sandbox_runtime_and_guest(
    sandbox: &SandboxRow,
    prod: &ExecutionMetadata,
) -> Result<(), Status> {
    let row_rt = sandbox
        .runtime
        .parse::<RuntimeKind>()
        .map_err(|e| Status::failed_precondition(format!("invalid sandbox runtime: {e}")))?;
    let binding_clash = sandbox
        .execution_metadata
        .as_ref()
        .is_some_and(|s| s.runtime().kind != prod.runtime().kind || s.guest() != prod.guest());
    if row_rt != prod.runtime().kind || binding_clash {
        return Err(Status::failed_precondition(
            "checkpoint runtime or guest differs from the sandbox binding",
        ));
    }
    Ok(())
}

async fn read_sidecar_async<T: Send + 'static>(
    id: &str,
    f: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, Status> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| Status::internal(format!("sidecar read task failed: {e}")))?
        .map_err(|e| Status::failed_precondition(format!("unreadable checkpoint for {id}: {e}")))
}

pub(in crate::service) async fn read_checkpoint_snapshot_execution(
    id: &str,
    root: &Path,
    segs: &[&str],
    opts: CheckpointSidecarOptions,
    verify_memory: bool,
) -> Result<SnapshotExecutionMetadata, Status> {
    let root = root.to_path_buf();
    let segs: Vec<String> = segs.iter().map(|s| (*s).to_owned()).collect();
    read_sidecar_async(id, move || {
        let refs: Vec<&str> = segs.iter().map(String::as_str).collect();
        read_checkpoint_execution_and_memory_with_options(&root, &refs, &opts, verify_memory)
    })
    .await
}

async fn read_checked_checkpoint_under(
    sbx: &SandboxRow,
    root: &Path,
    segs: &[&str],
    opts: CheckpointSidecarOptions,
    enforce: bool,
) -> Result<Option<ExecutionMetadata>, Status> {
    let prod = read_checkpoint_snapshot_execution(&sbx.id, root, segs, opts, true)
        .await?
        .into_execution();
    check_sandbox_runtime_and_guest(sbx, &prod)?;
    Ok((enforce && sbx.execution_metadata.is_some()).then_some(prod))
}

pub(in crate::service) async fn refuse_superseded_checkpoint_with_client(
    client: &mut NodeManagerGrpcClient,
    sbx: &SandboxRow,
    root: &Path,
    segs: &[&str],
    opts: CheckpointSidecarOptions,
    enforce: bool,
) -> Result<(), Status> {
    if let Some(prod) = read_checked_checkpoint_under(sbx, root, segs, opts, enforce).await? {
        let f = refuse_superseded_execution_with_client(
            client,
            sbx,
            &prod,
            PriorRestoreSelection::Unchecked,
        );
        timeout_supersession(&sbx.id, f).await?;
    }
    Ok(())
}

pub(in crate::service) async fn refuse_superseded_checkpoint_with_node(
    nm: &NodeManagerConnector,
    sbx: &SandboxRow,
    root: &Path,
    segs: &[&str],
    opts: CheckpointSidecarOptions,
    enforce: bool,
) -> Result<(), Status> {
    if let Some(prod) = read_checked_checkpoint_under(sbx, root, segs, opts, enforce).await? {
        refuse_superseded_execution_with_node(nm, sbx, &prod).await?;
    }
    Ok(())
}

pub(in crate::service) async fn refuse_superseded_prospective_checkpoint_with_node(
    nm: &NodeManagerConnector,
    sbx: &SandboxRow,
    prosp_rt: SnapshotExecutionMetadata,
    root: &Path,
    segs: &[&str],
    mem_path: &Path,
) -> Result<(), Status> {
    let (root, mem) = (root.to_path_buf(), mem_path.to_path_buf());
    let segs: Vec<String> = segs.iter().map(|s| (*s).to_owned()).collect();
    let prod = read_sidecar_async(&sbx.id, move || {
        let refs: Vec<&str> = segs.iter().map(String::as_str).collect();
        let label = refs.iter().fold(root.clone(), |a, s| a.join(s));
        let merged = match open_pinned_sidecar_dir(&root, &refs, AbsentDir::Any)? {
            Some(fd) => match read_snapshot_json_at(&fd, &label)? {
                Some((_, _, s)) => reconcile_sidecar_pair(&label, prosp_rt, s)?,
                None => prosp_rt,
            },
            None => prosp_rt,
        };
        let fmib =
            crate::service::create::memory_file_mib(&mem).map_err(|e| e.message().to_owned())?;
        crate::service::create::restored_guest_memory_mib(merged.guest_memory(), fmib)
            .map_err(|e| e.message().to_owned())?;
        Ok(merged.into_execution())
    })
    .await?;
    check_sandbox_runtime_and_guest(sbx, &prod)?;
    if sbx.execution_metadata.is_some() {
        refuse_superseded_execution_with_node(nm, sbx, &prod).await?;
    }
    Ok(())
}

#[cfg(test)]
mod restore_retention_tests;

#[cfg(test)]
mod superseded_fence_tests;

#[cfg(test)]
pub(in crate::service::runtime_upgrade) mod tests;
