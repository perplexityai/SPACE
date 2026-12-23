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
    RuntimeArtifactReadError, connect_node, host_architecture, sandbox_execution_metadata_in,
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
pub(in crate::service) fn require_plaintext_rootfs(rootfs: &Path) -> Result<(), Refusal> {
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
        Ok(
            checkpoint_execution_metadata_for_sandbox(sandbox, self.service.cache_root())
                .await?
                .into_execution(),
        )
    }

    async fn require_pinned_checkpoint(&self, sandbox: &SandboxRow) -> Result<(), Status> {
        let checkpoint =
            canonical_suspend_snapshot_dir(&self.service.cache_root().join(&sandbox.id));
        super::staged_disk::require_pinned_suspend_checkpoint(sandbox, &checkpoint).map(drop)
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
                checkpoint_execution_metadata_for_sandbox(sandbox, cache_root)
                    .await?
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

use crate::snapshot_restore::MAX_SIDECAR_JSON_BYTES;
type Exec = ExecutionMetadata;
type SnapExec = SnapshotExecutionMetadata;
type EnvDef = EnvironmentDefinition;
type NmClient = NodeManagerGrpcClient;
const SUPERSESSION_NODE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

pub(in crate::service) fn unlink_pinned_snapshot_file(
    cache_root: &Path,
    id: &str,
    name: &str,
) -> std::io::Result<()> {
    use nix::{errno::Errno, unistd::*};
    let Some(fd) = open_pinned_dir(cache_root, &[id, "snapshot"], Some(true))
        .map_err(|e| std::io::Error::other(e.status("snapshot dir").message()))?
    else {
        return Ok(());
    };
    match unlinkat(&fd, name, UnlinkatFlags::NoRemoveDir) {
        Ok(()) | Err(Errno::ENOENT) => Ok(()),
        Err(e) => Err(std::io::Error::from_raw_os_error(e as i32)),
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(in crate::service) struct CheckpointSidecarOptions {
    pub(in crate::service) remote_staged: bool,
    allow_absent_dir: bool,
    pub(in crate::service) prefer_runtime_on_unbound: bool,
    pub(in crate::service) expected_sandbox_id: Option<String>,
    pub(in crate::service) expected_pin: Option<LocalArtifactId>,
    pub(in crate::service) expected_encrypted: Option<bool>,
    retry_pin: Option<(String, Option<LocalArtifactId>, Option<ArtifactOrigin>)>,
}
impl CheckpointSidecarOptions {
    pub(in crate::service) fn for_suspend_sandbox(s: &SandboxRow, remote: bool) -> Self {
        Self {
            remote_staged: remote,
            prefer_runtime_on_unbound: !s.execution_metadata_undecodable
                && s.execution_metadata
                    .as_ref()
                    .is_none_or(|m| m.environment().is_none()),
            expected_sandbox_id: Some(s.id.clone()),
            retry_pin: Some((
                s.id.clone(),
                s.current_local_artifact_id,
                s.current_local_artifact_origin,
            )),
            ..Default::default()
        }
    }
}

pub(super) fn execution_components_compatible(l: &Exec, r: &Exec) -> bool {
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
        let init = |e: &CompiledEnvironment| e.is_initial() && def_accepts(e.definition(), pop);
        return cat.is_empty()
            || (empty.runtime().kind == pop.runtime().kind
                && empty.guest() == pop.guest()
                && entry_for(cat, pop).is_some_and(init));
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

pub(super) fn normalize_unbound_legacy_execution(exec: &Exec) -> Option<Exec> {
    use pplx_space_execution_spec::{StateFormatIdentity as Sfi, StateFormatVersion as Sfv};
    if exec.environment().is_some() || exec.runtime().kind != RuntimeKind::Firecracker {
        return None;
    }
    let sf = exec.state_format()?;
    let version = Sfv::parse(sf.version.as_str().strip_prefix('v')?).ok()?;
    let id = Some(Sfi {
        format: sf.format.clone(),
        version,
    });
    Exec::new(
        exec.runtime().clone(),
        exec.guest(),
        id,
        exec.components().to_vec(),
    )
    .ok()
}

fn entry_for<'a>(cat: &'a [CompiledEnvironment], exec: &Exec) -> Option<&'a CompiledEnvironment> {
    let find = |e: &Exec| CompiledEnvironment::of_execution(cat, e);
    find(exec).or_else(|| {
        normalize_unbound_legacy_execution(exec)
            .as_ref()
            .and_then(find)
    })
}

fn def_accepts(def: &EnvDef, exec: &Exec) -> bool {
    let ok = |e: &Exec| match e.environment().is_none() && e.components().is_empty() {
        true => def.check_runtime(e).is_ok(),
        false => def.check_execution(e).is_ok(),
    };
    ok(exec) || normalize_unbound_legacy_execution(exec).is_some_and(|n| ok(&n))
}

fn fc_ver(v: &str) -> Option<semver::Version> {
    semver::Version::parse(fc_sf_strip(v)).ok()
}

fn def_fc_key(def: &EnvDef) -> Option<semver::Version> {
    let pplx_space_execution_spec::RuntimeBinding::ManagedRelease(r) =
        &def.descriptor().spec().runtime;
    (r.runtime.kind == RuntimeKind::Firecracker)
        .then(|| fc_ver(r.runtime.version.as_str()))
        .flatten()
}

/// Reject Firecracker producers/selections with a runtime ordering key lower
/// than the saved binding; equal keys pass only when all compat checks pass.
fn fc_key_ge(prod: &Exec, cons: &Exec) -> bool {
    cons.runtime().kind != RuntimeKind::Firecracker
        || (prod.runtime().kind == RuntimeKind::Firecracker
            && fc_ver(prod.runtime().version.as_str())
                .zip(fc_ver(cons.runtime().version.as_str()))
                .is_some_and(|(pk, ck)| pk >= ck))
}

fn defs_spec_compat(sdef: &EnvDef, prod: &Exec, cdef: &EnvDef, cons: &Exec) -> bool {
    let (s, c) = (sdef.descriptor().spec(), cdef.descriptor().spec());
    let same = s.host == c.host
        && s.guest == c.guest
        && s.backend == c.backend
        && s.isolation == c.isolation
        && s.boot == c.boot
        && s.compatibility == c.compatibility;
    let fc = cons.runtime().kind == RuntimeKind::Firecracker
        && prod.runtime().kind == RuntimeKind::Firecracker
        && s.compatibility.state_format().is_some()
        && c.compatibility.state_format().is_some();
    execution_components_compatible(prod, cons)
        && def_accepts(sdef, prod)
        && def_accepts(cdef, cons)
        && (sdef.reference() == cdef.reference() || (fc && same))
}

fn defs_compat(sdef: &EnvDef, prod: &Exec, cdef: &EnvDef, cons: &Exec) -> bool {
    // Reject Firecracker producers whose runtime ordering key is lower than the
    // saved binding; equal keys are admitted only when all compat checks pass.
    let key_ok = sdef.reference() == cdef.reference()
        || (def_fc_key(sdef)
            .zip(def_fc_key(cdef))
            .is_some_and(|(pk, ck)| pk >= ck)
            && fc_key_ge(prod, cons));
    key_ok && defs_spec_compat(sdef, prod, cdef, cons)
}

fn fc_sf_strip(s: &str) -> &str {
    s.strip_prefix('v').unwrap_or(s)
}

fn sf_compat(prod: &Exec, cons: &Exec) -> bool {
    if cons.runtime().kind != RuntimeKind::Firecracker {
        return prod.state_format() == cons.state_format();
    }
    prod.state_format()
        .zip(cons.state_format())
        .is_some_and(|(pf, cf)| {
            pf.format == cf.format
                && cf.format.as_str() == FIRECRACKER_STATE_FORMAT
                && fc_ver(pf.version.as_str())
                    .zip(fc_ver(cf.version.as_str()))
                    .is_some_and(|(p, c)| c.major == p.major && p.minor <= c.minor)
        })
}

fn entry_accepts(entry: &CompiledEnvironment, exec: &Exec) -> bool {
    entry.supports_memory_state()
        && (entry.definition().check_execution(exec).is_ok()
            || (entry.is_initial() && def_accepts(entry.definition(), exec)))
}

/// `Some(true)` = compatible, `Some(false)` = incompatible, `None` = unknown to local catalog.
fn local_compat(prod: &Exec, cons: &Exec) -> Option<bool> {
    if cons.runtime().kind != prod.runtime().kind || cons.guest() != prod.guest() {
        return Some(false);
    }
    if prod.environment().is_none()
        && cons.environment().is_none()
        && cons.runtime().kind == RuntimeKind::Firecracker
    {
        return Some(true);
    }
    if !sf_compat(prod, cons) || !execution_components_compatible(prod, cons) {
        return Some(false);
    }
    if prod.environment().is_none() && cons.environment().is_none() {
        return Some(true);
    }
    if !fc_key_ge(prod, cons) {
        // Bound producers delegate to ResolveExecutionEnvironment; unbound producer
        // against a bound saved environment with a higher key is rejected immediately.
        return prod.environment().is_none().then_some(false);
    }
    if prod.environment().is_none() {
        if prod.runtime() != cons.runtime() {
            return Some(false);
        }
        let cat = CompiledEnvironment::cached_for_architecture(prod.guest().architecture).ok()?;
        let cand = entry_for(cat, cons)?;
        return Some(entry_accepts(cand, cons) && def_accepts(cand.definition(), prod));
    }
    let cat = CompiledEnvironment::cached_for_architecture(prod.guest().architecture).ok()?;
    let cand = entry_for(cat, cons)?;
    if !entry_accepts(cand, cons) {
        return Some(false);
    }
    let src = entry_for(cat, prod)?;
    let (sd, cd) = (src.definition(), cand.definition());
    let fc = cand.release().release.kind == RuntimeKind::Firecracker;
    if fc && src.runtime_ordering_key() < cand.runtime_ordering_key() {
        return None;
    }
    Some(
        entry_accepts(src, prod)
            && (sd.reference() == cd.reference() || (fc && defs_compat(sd, prod, cd, cons))),
    )
}

#[derive(Debug)]
enum SidecarErr {
    Io(String),
    Invalid(String),
    WrongPin(String),
}
impl SidecarErr {
    fn refusal(self) -> Refusal {
        match self {
            Self::Io(m) | Self::WrongPin(m) => Refusal::Retry(Status::failed_precondition(m)),
            Self::Invalid(m) => Refusal::Final(Status::failed_precondition(m)),
        }
    }
    fn status(self, ctx: &str) -> Status {
        let (c, m) = match self {
            Self::Io(m) => (tonic::Code::Unavailable, m),
            Self::Invalid(m) | Self::WrongPin(m) => (tonic::Code::FailedPrecondition, m),
        };
        Status::new(c, format!("{ctx}: {m}"))
    }
}

fn open_pinned_dir(
    root: &Path,
    segs: &[&str],
    allow_absent: Option<bool>,
) -> Result<Option<std::fs::File>, SidecarErr> {
    use SidecarErr as E;
    use nix::{errno::Errno::*, fcntl::*, sys::stat::Mode};
    let base = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
    let fd0 = open(root, base, Mode::empty()).map_err(|e| E::Io(format!("open: {e}")))?;
    let mut cur = std::fs::File::from(fd0);
    for (idx, seg) in segs.iter().enumerate() {
        let mut c = Path::new(seg).components();
        if !matches!((c.next(), c.next()), (Some(std::path::Component::Normal(s)), None) if s == *seg)
        {
            return Err(E::Invalid(format!("invalid path segment {seg:?}")));
        }
        match openat(&cur, *seg, base | OFlag::O_NOFOLLOW, Mode::empty()) {
            Ok(fd) => cur = std::fs::File::from(fd),
            Err(ENOENT) if allow_absent.is_some_and(|a| a || idx + 1 == segs.len()) => {
                return Ok(None);
            }
            Err(e @ (ELOOP | ENOTDIR)) => return Err(E::Invalid(format!("open {seg}: {e}"))),
            Err(e) => return Err(E::Io(format!("open {seg}: {e}"))),
        }
    }
    Ok(Some(cur))
}

fn open_reg_at(
    dir_fd: &std::fs::File,
    name: &str,
) -> Result<Option<(std::fs::File, std::fs::Metadata)>, SidecarErr> {
    use SidecarErr as E;
    use nix::{errno::Errno::*, fcntl::*, sys::stat::*};
    let ff = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let not_reg = || E::Invalid(format!("{name} is not a regular file"));
    let file = match openat(dir_fd, name, ff, Mode::empty()) {
        Ok(fd) => std::fs::File::from(fd),
        Err(ENOENT) => return Ok(None),
        Err(ELOOP) => return Err(E::Invalid(format!("open {name}: ELOOP"))),
        Err(e) => {
            let st = fstatat(dir_fd, name, AtFlags::AT_SYMLINK_NOFOLLOW);
            let nr = st.is_ok_and(|s| {
                (SFlag::from_bits_truncate(s.st_mode) & SFlag::S_IFMT) != SFlag::S_IFREG
            });
            return Err(if nr {
                not_reg()
            } else {
                E::Io(format!("open {name}: {e}"))
            });
        }
    };
    let meta = file
        .metadata()
        .map_err(|e| E::Io(format!("stat {name}: {e}")))?;
    meta.is_file()
        .then_some(Some((file, meta)))
        .ok_or_else(not_reg)
}

pub(crate) fn read_bounded_sidecar_in_dir(dir: &Path, name: &str) -> Result<Vec<u8>, String> {
    let err = |e: SidecarErr| e.status(name).message().to_owned();
    let fd = open_pinned_dir(dir, &[], None)
        .map_err(err)?
        .ok_or_else(|| format!("missing {}", dir.display()))?;
    read_sidecar_at(&fd, name)
        .map_err(err)?
        .ok_or_else(|| format!("missing {name}"))
}

fn read_sidecar_at(dir_fd: &std::fs::File, name: &str) -> Result<Option<Vec<u8>>, SidecarErr> {
    use SidecarErr as E;
    use std::io::Read as _;
    let Some((file, meta)) = open_reg_at(dir_fd, name)? else {
        return Ok(None);
    };
    if meta.len() > MAX_SIDECAR_JSON_BYTES {
        return Err(E::Invalid(format!("{name} exceeds max sidecar size")));
    }
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(0));
    file.take(MAX_SIDECAR_JSON_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|e| E::Io(format!("read {name}: {e}")))?;
    (buf.len() as u64 <= MAX_SIDECAR_JSON_BYTES)
        .then_some(Some(buf))
        .ok_or_else(|| E::Invalid(format!("{name} grew past max sidecar size")))
}

fn merge_agreeing(a: SnapExec, b: SnapExec) -> SnapExec {
    let k = |m: &SnapExec| {
        let e = m.execution();
        (e.environment().is_some(), !e.components().is_empty())
    };
    let (p, fb) = if k(&a) >= k(&b) { (a, b) } else { (b, a) };
    let (c, m, h) = (
        p.cpu_budget().or(fb.cpu_budget()),
        p.guest_memory().or(fb.guest_memory()),
        p.host_cpu().or(fb.host_cpu()).cloned(),
    );
    p.with_cpu_budget(c).with_guest_memory(m).with_host_cpu(h)
}

fn reconcile_pair(dir: &Path, rt: SnapExec, snap: SnapExec) -> Result<SnapExec, String> {
    fn eq<T: PartialEq>(a: Option<T>, b: Option<T>) -> bool {
        a.zip(b).is_none_or(|(x, y)| x == y)
    }
    let ok = sidecar_executions_agree(rt.execution(), snap.execution())
        && eq(rt.cpu_budget(), snap.cpu_budget())
        && eq(rt.guest_memory(), snap.guest_memory())
        && eq(rt.host_cpu(), snap.host_cpu());
    ok.then(|| merge_agreeing(rt, snap))
        .ok_or_else(|| format!("sidecars disagree in {}", dir.display()))
}

fn resolve_snap_exec(
    meta: &SnapshotMeta,
    arch: pplx_space_cpu_arch::Arch,
) -> Result<SnapExec, String> {
    let kind: RuntimeKind = meta.source.runtime.parse().map_err(|e| format!("{e}"))?;
    let dec = meta.execution_metadata(arch).map_err(|e| e.to_string())?;
    if dec.execution().runtime().kind != kind {
        return Err("source.runtime disagrees with execution".into());
    }
    if meta.version == 1
        && let Some(exp) = meta.execution.as_ref()
    {
        if !sidecar_executions_agree(exp.execution(), dec.execution()) {
            return Err("v1 explicit execution contradicts legacy execution".into());
        }
        return Ok(merge_agreeing(exp.clone(), dec));
    }
    Ok(dec)
}

enum SnapshotJson {
    Absent,
    DiskOnly,
    Memory(Box<(SnapshotMeta, u64)>),
}

fn wrong_pin_val(
    v: &serde_json::Value,
    sid: Option<&str>,
    pin: Option<(LocalArtifactId, bool)>,
) -> bool {
    let Some(obj) = v.as_object() else {
        return false;
    };
    let s = |k| obj.get(k).and_then(serde_json::Value::as_str);
    sid.is_some_and(|e| s("sandbox_id").is_some_and(|f| f != e))
        || pin.is_some_and(|(p, req)| {
            s("local_artifact_id").map_or(req, |r| r.parse::<LocalArtifactId>().ok() != Some(p))
        })
}

fn read_snapshot_json_at(
    dir_fd: &std::fs::File,
    sid: Option<&str>,
    pin: Option<(LocalArtifactId, bool)>,
) -> Result<SnapshotJson, SidecarErr> {
    let Some(bytes) = read_sidecar_at(dir_fd, "snapshot.json")? else {
        return Ok(SnapshotJson::Absent);
    };
    let wrong = || {
        SidecarErr::WrongPin(match pin {
            Some((p, _)) => format!("snapshot.json does not match the checkpoint it pins ({p})"),
            None => "snapshot.json belongs to another sandbox".into(),
        })
    };
    match serde_json::from_slice::<SnapshotMeta>(&bytes) {
        Ok(m) => {
            if sid.is_some_and(|s| m.sandbox_id != s)
                || pin.is_some_and(|(p, req)| m.local_artifact_id.map_or(req, |a| a != p))
            {
                return Err(wrong());
            }
            let disk = Some(pplx_space_snapshot_model::ArtifactKind::Disk);
            Ok(if m.artifact_kind == disk {
                SnapshotJson::DiskOnly
            } else {
                SnapshotJson::Memory(Box::new((m, bytes.len() as u64)))
            })
        }
        Err(e) => {
            if e.is_data()
                && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&bytes)
            {
                if is_sched_sidecar(&v) {
                    return (!wrong_pin_val(&v, sid, None))
                        .then_some(SnapshotJson::Absent)
                        .ok_or_else(wrong);
                }
                if wrong_pin_val(&v, sid, pin) {
                    return Err(wrong());
                }
            }
            Err(SidecarErr::Invalid(format!("parse snapshot.json: {e}")))
        }
    }
}

fn regular_file_len_at(dir_fd: &std::fs::File, name: &str) -> Result<Option<u64>, SidecarErr> {
    use nix::{errno::Errno::ENOENT, fcntl::AtFlags, sys::stat::*};
    let st = match fstatat(dir_fd, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(st) => st,
        Err(ENOENT) => return Ok(None),
        Err(e) => return Err(SidecarErr::Io(format!("stat {name}: {e}"))),
    };
    Ok(
        ((SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT) == SFlag::S_IFREG)
            .then(|| u64::try_from(st.st_size).ok())
            .flatten(),
    )
}

fn verified_replica_source_at(
    fd: &std::fs::File,
    name: &str,
    art: pplx_space_artifact_model::SnapshotArtifact,
    sid: SandboxId,
    want_sz: Option<u64>,
) -> Result<Option<(pplx_space_artifact_model::ExactStorageUri, u64)>, SidecarErr> {
    use pplx_space_volmgr_client as vc;
    let pname = vc::verified_replica_provenance_path(name);
    let Some(fname) = pname.file_name().and_then(|n| n.to_str()) else {
        return Ok(None);
    };
    let Some(b) = (match read_sidecar_at(fd, fname) {
        Ok(b) => b,
        Err(SidecarErr::Io(msg)) => return Err(SidecarErr::Io(msg)),
        Err(SidecarErr::Invalid(_) | SidecarErr::WrongPin(_)) => return Ok(None),
    }) else {
        return Ok(None);
    };
    let Ok(p) = serde_json::from_slice::<vc::VerifiedReplicaProvenance>(&b) else {
        return Ok(None);
    };
    let ok = p.version == vc::VERIFIED_REPLICA_PROVENANCE_VERSION
        && !p.raw
        && p.snapshot_artifact.is_none_or(|a| a == art)
        && want_sz.is_none_or(|l| p.local_size == l)
        && p.subject_id.parse().ok() == Some(pplx_space_subject_model::SubjectId::Sandbox(sid));
    let Some(u) = ok
        .then(|| pplx_space_artifact_model::ExactStorageUri::parse(&p.s3_uri).ok())
        .flatten()
    else {
        return Ok(None);
    };
    Ok(
        crate::snapshot_restore::restore_source_from_artifact_location(&u, art)
            .ok()
            .map(|s| (s, p.local_size)),
    )
}

fn verified_remote_retry_source(
    fd: &std::fs::File,
    opts: &CheckpointSidecarOptions,
    m: &SnapshotMeta,
    slen: u64,
) -> Result<Option<pplx_space_artifact_model::ExactStorageUri>, SidecarErr> {
    use pplx_space_artifact_model::SnapshotArtifact as A;
    let Some((id, Some(pin), Some(ArtifactOrigin::Suspend))) = opts.retry_pin.as_ref() else {
        return Ok(None);
    };
    let Ok(sid) = id.parse::<SandboxId>() else {
        return Ok(None);
    };
    let ok_id = m.sandbox_id == *id && m.local_artifact_id.is_none_or(|a| a == *pin);
    let Some((base, plen)) = (if ok_id {
        verified_replica_source_at(fd, "snapshot.json", A::Metadata, sid, None)?
    } else {
        None
    }) else {
        return Ok(None);
    };
    let send_rewritten = || {
        let pj = |v: &SnapshotMeta| serde_json::to_vec_pretty(v).ok().map(|b| b.len() as u64);
        let cj = |v: &SnapshotMeta| serde_json::to_vec(v).ok().map(|b| b.len() as u64);
        if m.rootfs_diff_format.as_deref() != Some("btrfs-send-v1")
            || m.encrypted
            || m.rootfs_send_source_id.is_some()
            || pj(m) != Some(slen)
        {
            return false;
        }
        let mut orig = m.clone();
        orig.rootfs_send_source_id = Some(uuid::Uuid::nil());
        pj(&orig) == Some(plen) || cj(&orig) == Some(plen)
    };
    if plen != slen && !send_rewritten() {
        return Ok(None);
    }
    let sibs = if m.encrypted {
        [
            ("snapshot.luks", A::EncryptedSnapshotVolume),
            ("cow.luks", A::EncryptedRootfsCow),
        ]
    } else {
        [("vmstate", A::VmState), ("memory", A::Memory)]
    };
    for (n, a) in sibs {
        let Some(l) = regular_file_len_at(fd, n)? else {
            return Ok(None);
        };
        let Some((s, _)) = verified_replica_source_at(fd, n, a, sid, Some(l))? else {
            return Ok(None);
        };
        if s != base {
            return Ok(None);
        }
    }
    Ok(Some(base))
}

/// Result of inspecting the pinned local checkpoint directory with `O_NOFOLLOW`.
pub(in crate::service) struct VerifiedLocalCheckpointStatus {
    /// True when `snapshot.json` matches the sandbox id, pinned artifact id,
    /// `Full` + `Suspend` shape, row encryption mode, and (when encrypted)
    /// template content digest.
    pub(in crate::service) matches_row_shape: bool,
    /// True when verified replica provenance (or any `.volmgr-replica.json`
    /// provenance marker on `snapshot.json` or a plaintext/encrypted payload
    /// artifact) proves the checkpoint was staged from remote storage rather
    /// than produced locally on this source node.
    pub(in crate::service) has_remote_provenance: bool,
    /// Verified remote storage URI when every required sibling artifact has
    /// matching verified replica provenance pointing to the same storage URI.
    pub(in crate::service) verified_remote_source:
        Option<pplx_space_artifact_model::ExactStorageUri>,
}

fn replica_provenance_marker_exists_at(
    dir_fd: &std::fs::File,
    name: &str,
) -> Result<bool, SidecarErr> {
    use nix::{errno::Errno::ENOENT, fcntl::AtFlags, sys::stat::fstatat};
    let pname = pplx_space_volmgr_client::verified_replica_provenance_path(name);
    let Some(fname) = pname.file_name().and_then(|n| n.to_str()) else {
        return Ok(false);
    };
    match fstatat(dir_fd, fname, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(_) => Ok(true),
        Err(ENOENT) => Ok(false),
        Err(e) => Err(SidecarErr::Io(format!("stat {fname}: {e}"))),
    }
}

/// Inspect the pinned local checkpoint on disk with `O_NOFOLLOW` to verify its
/// manifest shape, encryption/template consistency, and whether it carries
/// remote replica provenance (and for which storage URI).
pub(in crate::service) async fn inspect_verified_local_checkpoint(
    cache_root: &Path,
    sbx: &SandboxRow,
    pin: LocalArtifactId,
) -> Result<VerifiedLocalCheckpointStatus, Status> {
    if sbx.current_local_artifact_id != Some(pin)
        || sbx.current_local_artifact_origin != Some(ArtifactOrigin::Suspend)
    {
        return Ok(VerifiedLocalCheckpointStatus {
            matches_row_shape: false,
            has_remote_provenance: false,
            verified_remote_source: None,
        });
    }
    let root = cache_root.to_path_buf();
    let id = sbx.id.clone();
    let encrypted = sbx.volume_encryption;
    let template_hash = sbx.template_hash.clone();
    let opts = CheckpointSidecarOptions::for_suspend_sandbox(sbx, false);
    tokio::task::spawn_blocking(
        move || -> Result<VerifiedLocalCheckpointStatus, SidecarErr> {
            let Some(dir_fd) = open_pinned_dir(&root, &[&id, "snapshot"], Some(false))? else {
                return Ok(VerifiedLocalCheckpointStatus {
                    matches_row_shape: false,
                    has_remote_provenance: false,
                    verified_remote_source: None,
                });
            };
            let mut has_marker = false;
            for name in [
                "snapshot.json",
                "vmstate",
                "memory",
                "snapshot.luks",
                "cow.luks",
            ] {
                if replica_provenance_marker_exists_at(&dir_fd, name)? {
                    has_marker = true;
                    break;
                }
            }
            let SnapshotJson::Memory(b) =
                read_snapshot_json_at(&dir_fd, Some(&id), Some((pin, true)))?
            else {
                return Ok(VerifiedLocalCheckpointStatus {
                    matches_row_shape: false,
                    has_remote_provenance: has_marker,
                    verified_remote_source: None,
                });
            };
            let verified_remote_source = verified_remote_retry_source(&dir_fd, &opts, &b.0, b.1)?;
            let has_remote_provenance = has_marker || verified_remote_source.is_some();
            let template_ok = !encrypted
                || crate::rootfs_encryption::same_template_digest(
                    b.0.source.content_hash.as_deref(),
                    template_hash.as_deref(),
                );
            let matches_row_shape = b.0.artifact_kind
                == Some(pplx_space_snapshot_model::ArtifactKind::Full)
                && b.0.artifact_origin == Some(ArtifactOrigin::Suspend)
                && b.0.encrypted == encrypted
                && template_ok;
            Ok(VerifiedLocalCheckpointStatus {
                matches_row_shape,
                has_remote_provenance,
                verified_remote_source,
            })
        },
    )
    .await
    .map_err(|e| Status::internal(format!("sidecar provenance check failed: {e}")))?
    .map_err(|e| match e {
        SidecarErr::Io(msg) => Status::unavailable(format!(
            "verify checkpoint provenance for {}: {msg}",
            sbx.id
        )),
        SidecarErr::Invalid(msg) | SidecarErr::WrongPin(msg) => Status::failed_precondition(
            format!("verify checkpoint provenance for {}: {msg}", sbx.id),
        ),
    })
}

pub(super) async fn checkpoint_execution_metadata_for_sandbox(
    sbx: &SandboxRow,
    cache_root: &Path,
) -> Result<SnapExec, Refusal> {
    if sbx.volume_encryption {
        let dir = canonical_suspend_snapshot_dir(&cache_root.join(&sbx.id));
        return crate::service::tail_support::checkpoint_execution_metadata(&dir.to_string_lossy())
            .map_err(artifact_read_refusal);
    }
    let mut o = CheckpointSidecarOptions::for_suspend_sandbox(sbx, false);
    (o.allow_absent_dir, o.expected_pin) = (true, sbx.current_local_artifact_id);
    let (root, sid) = (cache_root.to_path_buf(), sbx.id.clone());
    tokio::task::spawn_blocking(move || {
        read_ckpt_with_opts(&root, &[&sid, "snapshot"], &o, false)
            .map(|(m, _)| m)
            .map_err(SidecarErr::refusal)
    })
    .await
    .map_err(|e| Refusal::Retry(Status::internal(format!("read checkpoint sidecar: {e}"))))?
}

fn initial_fc_snapshot() -> Result<SnapExec, SidecarErr> {
    let arch = host_architecture().map_err(|e| SidecarErr::Invalid(e.to_string()))?;
    SnapExec::new(Exec::initial_firecracker(arch, vec![]))
        .map_err(|e| SidecarErr::Invalid(e.to_string()))
}

fn read_ckpt_with_opts(
    root: &Path,
    segs: &[&str],
    opts: &CheckpointSidecarOptions,
    verify_memory: bool,
) -> Result<(SnapExec, Option<LocalArtifactId>), SidecarErr> {
    use SidecarErr as E;
    let label = segs.iter().fold(root.to_path_buf(), |a, s| a.join(s));
    let Some(fd) = open_pinned_dir(root, segs, opts.allow_absent_dir.then_some(true))? else {
        return Ok((initial_fc_snapshot()?, None));
    };
    let pin = opts.expected_pin.map(|p| (p, true));
    let snap = read_snapshot_json_at(&fd, opts.expected_sandbox_id.as_deref(), pin)?;
    if let SnapshotJson::Memory(b) = &snap
        && let Some(expected_encrypted) = opts.expected_encrypted
        && b.0.encrypted != expected_encrypted
    {
        return Err(E::Invalid(format!(
            "checkpoint encryption {} does not match sandbox encryption {}",
            b.0.encrypted, expected_encrypted
        )));
    }
    let snap_pin = match &snap {
        SnapshotJson::Memory(b) => b.0.local_artifact_id,
        _ => None,
    };
    let rem = opts.remote_staged
        || match &snap {
            SnapshotJson::Memory(b) => {
                verified_remote_retry_source(&fd, opts, &b.0, b.1)?.is_some()
            }
            _ => false,
        };
    let rt: Option<SnapExec> = if !rem && let Some(b) = read_sidecar_at(&fd, "runtime.json")? {
        Some(serde_json::from_slice(&b).map_err(|e| E::Invalid(format!("runtime.json: {e}")))?)
    } else {
        None
    };
    let res_mem = |m: SnapshotMeta| {
        let arch = host_architecture().map_err(|e| E::Invalid(e.to_string()))?;
        resolve_snap_exec(&m, arch).map_err(E::Invalid)
    };
    let resolved = match (rt, snap) {
        (Some(rt), SnapshotJson::Memory(b)) => {
            if opts.prefer_runtime_on_unbound && rt.execution().environment().is_none() {
                rt
            } else {
                let snap = res_mem(b.0)?;
                reconcile_pair(&label, rt, snap).map_err(E::Invalid)?
            }
        }
        (Some(rt), SnapshotJson::Absent | SnapshotJson::DiskOnly) => rt,
        (None, SnapshotJson::Memory(b)) => res_mem(b.0)?,
        (None, SnapshotJson::DiskOnly) => return Err(E::Invalid("disk not checkpoint".into())),
        (None, SnapshotJson::Absent) if rem => {
            return Err(E::Invalid("remote missing snapshot.json".into()));
        }
        (None, SnapshotJson::Absent) => initial_fc_snapshot()?,
    };
    if verify_memory {
        let len_of = |name: &str| match open_reg_at(&fd, name)? {
            Some((_, m)) if m.len() > 0 => Ok(m.len()),
            Some(_) => Err(E::Invalid(format!("{name} is empty"))),
            None => Err(E::Invalid(format!("{name} is missing"))),
        };
        let _ = len_of("vmstate")?;
        let mib = Some(len_of("memory")?.div_ceil(1024 * 1024));
        crate::service::create::restored_guest_memory_mib(resolved.guest_memory(), mib)
            .map_err(|e| E::Invalid(e.message().to_owned()))?;
    }
    Ok((resolved, snap_pin))
}

fn is_sched_sidecar(value: &serde_json::Value) -> bool {
    const KEYS: &str = "name type timestamp sandbox_id retention_tier label created_at";
    let has = |keys: &str, k: &str| keys.split(' ').any(|x| x == k);
    let src_ok = |v: &serde_json::Value| {
        v.as_object().is_some_and(|s| {
            s.iter()
                .all(|(k, v)| v.is_string() && has("template_id content_hash", k))
        })
    };
    let ok_kv = |(k, v): (&String, &serde_json::Value)| {
        (v.is_string() && has(KEYS, k)) || (k == "source" && src_ok(v))
    };
    value.as_object().is_some_and(|o| {
        (o.len() == 1 && o.get("label").is_some_and(serde_json::Value::is_string))
            || (o.contains_key("name") && o.contains_key("timestamp") && o.iter().all(ok_kv))
    })
}

fn same_state_format(a: &Exec, b: &Exec) -> bool {
    let fc = a.runtime().kind == RuntimeKind::Firecracker
        && b.runtime().kind == RuntimeKind::Firecracker;
    match (a.state_format(), b.state_format()) {
        (Some(x), Some(y)) if fc => {
            x.format == y.format
                && fc_sf_strip(x.version.as_str()) == fc_sf_strip(y.version.as_str())
        }
        (x, y) => x == y,
    }
}

fn sidecar_executions_agree(rt: &Exec, snap: &Exec) -> bool {
    rt.runtime() == snap.runtime()
        && rt.guest() == snap.guest()
        && same_state_format(rt, snap)
        && execution_components_compatible(rt, snap)
        && match (rt.environment(), snap.environment()) {
            (a, b) if a == b => true,
            (Some(_), None) => local_compat(snap, rt) == Some(true),
            (None, Some(_)) => local_compat(rt, snap) == Some(true),
            _ => false,
        }
}

fn superseded_error(sbx: &SandboxRow, p: &Exec, s: &Exec, rollback_hint: bool) -> Status {
    let (pe, id, se) = (p.environment(), &sbx.id, s.environment());
    let next_step = if rollback_hint {
        "cold-start from disk, restore a checkpoint matching the current runtime environment, or \
         retry rollback with auto_restart=false to restore disk without loading memory state"
    } else {
        "cold-start from disk or restore a checkpoint matching the current runtime environment"
    };
    Status::failed_precondition(format!(
        "checkpoint ({pe:?}) superseded by {id} ({se:?}); {next_step}"
    ))
}

fn check_local_supersession(sbx: &SandboxRow, prod: &Exec) -> Result<bool, Status> {
    check_local_supersession_with_hint(sbx, prod, false)
}

fn check_local_supersession_with_hint(
    sbx: &SandboxRow,
    prod: &Exec,
    rollback_hint: bool,
) -> Result<bool, Status> {
    require_decodable_execution(sbx)?;
    let Some(saved) = sbx.execution_metadata.as_ref() else {
        return Ok(true);
    };
    match local_compat(prod, saved) {
        Some(true) => Ok(true),
        Some(false) => Err(superseded_error(sbx, prod, saved, rollback_hint)),
        None => Ok(false),
    }
}

fn sel_eq(sel: &Exec, saved: &Exec) -> bool {
    sel.environment() == saved.environment()
        && sel.guest() == saved.guest()
        && execution_components_compatible(sel, saved)
        && if sel.environment().is_some() {
            sel.runtime() == saved.runtime() && sel.state_format() == saved.state_format()
        } else {
            sel.runtime().kind == saved.runtime().kind && sf_compat(sel, saved)
        }
}

fn sel_matches(sel: &SelectedEnvironment, other: &Exec) -> bool {
    sel_eq(&sel.execution, other) && def_accepts(&sel.definition, other)
}

fn sel_ok(sel: &SelectedEnvironment, input: &Exec) -> bool {
    if sel.execution.environment() == input.environment() {
        sel_matches(sel, input)
    } else {
        sel.execution.guest() == input.guest()
            && execution_components_compatible(&sel.execution, input)
            && sf_compat(input, &sel.execution)
    }
}

fn is_perm_err(c: tonic::Code) -> bool {
    use tonic::Code as C;
    matches!(
        c,
        C::FailedPrecondition | C::NotFound | C::InvalidArgument | C::Unimplemented
    )
}

pub(in crate::service) async fn refuse_superseded_execution_with_client(
    client: &mut NmClient,
    sandbox: &SandboxRow,
    producer: &Exec,
    prior: Option<Option<&SelectedEnvironment>>,
) -> Result<(), Status> {
    check_superseded_execution_with_client(client, sandbox, producer, prior, false).await
}

async fn check_superseded_execution_with_client(
    client: &mut NmClient,
    sandbox: &SandboxRow,
    producer: &Exec,
    prior: Option<Option<&SelectedEnvironment>>,
    rollback_hint: bool,
) -> Result<(), Status> {
    let locally_ok = check_local_supersession_with_hint(sandbox, producer, rollback_hint)?;
    let Some(saved) = sandbox.execution_metadata.as_ref() else {
        return Ok(());
    };
    let err = || superseded_error(sandbox, producer, saved, rollback_hint);
    let local_def = |e: &Exec| {
        let c = CompiledEnvironment::cached_for_architecture(e.guest().architecture).ok()?;
        let entry = entry_for(c, e)?;
        entry_accepts(entry, e).then(|| entry.definition().clone())
    };
    if locally_ok {
        if let Some(Some(sel)) = prior {
            let ok = sel_matches(sel, saved)
                || match local_compat(&sel.execution, saved) {
                    Some(v) => v,
                    None => {
                        fc_key_ge(&sel.execution, saved)
                            && local_def(saved).is_some_and(|sd| {
                                defs_compat(&sel.definition, &sel.execution, &sd, saved)
                            })
                    }
                };
            if !ok {
                return Err(superseded_error(
                    sandbox,
                    &sel.execution,
                    saved,
                    rollback_hint,
                ));
            }
        } else if producer.environment().is_none() && saved.environment().is_some() {
            match select_restore_with_client(client, saved).await {
                Ok(None) => {}
                Ok(Some(sel)) if sel_matches(&sel, saved) => {}
                Err(s) if s.code() == tonic::Code::Unimplemented => {}
                Err(s) if !is_perm_err(s.code()) => return Err(s),
                _ => return Err(err()),
            }
        }
        return Ok(());
    }
    let owned_sel;
    let prod_sel = match prior {
        Some(Some(sel)) => Some(sel),
        Some(None) => return sel_eq(producer, saved).then_some(()).ok_or_else(err),
        None if producer.environment().is_some() => {
            let Some(sel) = select_restore_with_client(client, producer).await? else {
                return sel_eq(producer, saved).then_some(()).ok_or_else(err);
            };
            owned_sel = sel;
            Some(&owned_sel)
        }
        None => None,
    };
    // Contract: against a bound saved environment, unbound producers and the
    // node-selected consumer must stay at or above the saved ordering key
    // (`fc_key_ge`). Bound lower-key or revoked producers are admitted for
    // forward restore when the node selects a compatible consumer >= `saved`.
    if let Some(sel) = prod_sel {
        if !sel_ok(sel, producer) || !fc_key_ge(&sel.execution, saved) {
            return Err(err());
        }
        if sel_matches(sel, saved) {
            let ok = local_def(producer)
                .is_none_or(|pd| defs_spec_compat(&sel.definition, &sel.execution, &pd, producer));
            return ok.then_some(()).ok_or_else(err);
        }
        if sel_eq(producer, saved) {
            let ok = local_def(saved)
                .is_none_or(|sd| defs_compat(&sel.definition, &sel.execution, &sd, saved));
            return ok.then_some(()).ok_or_else(err);
        }
    }
    if saved.environment().is_none() {
        return Err(err());
    }
    // Fail closed if the saved binding itself is revoked or unresolvable:
    // never substitute a fallback environment returned for `saved`.
    let saved_sel = match select_restore_with_client(client, saved).await {
        Ok(Some(sel)) if sel_matches(&sel, saved) => sel,
        Err(s) if !is_perm_err(s.code()) => return Err(s),
        _ => return Err(err()),
    };
    let compat = if producer.environment().is_none() {
        def_accepts(&saved_sel.definition, producer)
    } else {
        let pe = prod_sel.map_or(producer, |s| &s.execution);
        let pdef = prod_sel
            .map(|s| s.definition.clone())
            .or_else(|| local_def(pe));
        sel_matches(&saved_sel, pe)
            || pdef
                .is_some_and(|d| defs_compat(&d, pe, &saved_sel.definition, &saved_sel.execution))
    };
    compat.then_some(()).ok_or_else(err)
}

pub(in crate::service) fn require_decodable_execution(sbx: &SandboxRow) -> Result<(), Status> {
    if sbx.execution_metadata_undecodable {
        crate::metrics::snapshot::restore_execution_metadata_undecodable();
        return Err(Status::failed_precondition(format!(
            "{} execution undecodable: saved execution metadata cannot be parsed; \
             repair or restore compatible metadata before resuming memory state \
             (for full rollback, retry with auto_restart=false; or cold-start from \
             an intact disk if memory loss is acceptable and guest-image policy permits)",
            sbx.id
        )));
    }
    Ok(())
}

pub(in crate::service) async fn read_local_sidecar_codec(root: &Path, id: &str) -> &'static str {
    let root = root.to_path_buf();
    let id = id.to_owned();
    tokio::task::spawn_blocking(move || {
        let Ok(Some(dir_fd)) = open_pinned_dir(&root, &[&id, "snapshot"], Some(true)) else {
            return crate::metrics::snapshot::CODEC_FULL;
        };
        let Ok(Some(bytes)) = read_sidecar_at(&dir_fd, "snapshot.json") else {
            return crate::metrics::snapshot::CODEC_FULL;
        };
        let Ok(meta) = serde_json::from_slice::<SnapshotMeta>(&bytes) else {
            return crate::metrics::snapshot::CODEC_FULL;
        };
        crate::metrics::snapshot::codec_tag_from_diff_format(meta.rootfs_diff_format.as_deref())
    })
    .await
    .unwrap_or(crate::metrics::snapshot::CODEC_FULL)
}

pub(in crate::service) fn check_sandbox_runtime_and_guest(
    sbx: &SandboxRow,
    prod: &Exec,
) -> Result<(), Status> {
    let rt: RuntimeKind = sbx
        .runtime
        .parse()
        .map_err(|e| Status::failed_precondition(format!("invalid runtime: {e}")))?;
    let clash = sbx
        .execution_metadata
        .as_ref()
        .is_some_and(|s| s.runtime().kind != prod.runtime().kind || s.guest() != prod.guest());
    (rt == prod.runtime().kind && !clash)
        .then_some(())
        .ok_or_else(|| Status::failed_precondition("checkpoint runtime or guest differs"))
}

pub(in crate::service) async fn read_checkpoint_snapshot_execution(
    id: &str,
    root: &Path,
    segs: &[&str],
    opts: CheckpointSidecarOptions,
    verify_memory: bool,
) -> Result<(SnapExec, Option<LocalArtifactId>), Status> {
    let (r, s): (_, Vec<String>) = (root.to_path_buf(), segs.iter().map(|&x| x.into()).collect());
    tokio::task::spawn_blocking(move || {
        let refs: Vec<&str> = s.iter().map(String::as_str).collect();
        read_ckpt_with_opts(&r, &refs, &opts, verify_memory)
    })
    .await
    .map_err(|e| Status::internal(format!("sidecar read task failed: {e}")))?
    .map_err(|e| e.status(&format!("unreadable checkpoint for {id}")))
}

pub(in crate::service) async fn refuse_superseded_checkpoint_with_node(
    nm: &NodeManagerConnector,
    sbx: &SandboxRow,
    (root, segs): (&Path, &[&str]),
    opts: CheckpointSidecarOptions,
    enforce: bool,
) -> Result<
    (
        Option<LocalArtifactId>,
        Option<CheckpointSupersessionAdmission>,
    ),
    Status,
> {
    require_decodable_execution(sbx)?;
    let (se, snap_pin) =
        read_checkpoint_snapshot_execution(&sbx.id, root, segs, opts, true).await?;
    let p = se.into_execution();
    check_sandbox_runtime_and_guest(sbx, &p)?;
    let mut admission = None;
    if enforce && sbx.execution_metadata.is_some() {
        let local_ok = check_local_supersession(sbx, &p)?;
        let saved_bound = sbx
            .execution_metadata
            .as_ref()
            .is_some_and(|s| s.environment().is_some());
        if !local_ok || p.environment().is_some() || saved_bound {
            let id = &sbx.id;
            let prior = tokio::time::timeout(SUPERSESSION_NODE_TIMEOUT, async {
                let mut c = connect_node(nm)
                    .await
                    .map_err(|e| Status::unavailable(format!("verify checkpoint for {id}: {e}")))?;
                let prior = if p.environment().is_some() {
                    Some(select_restore_with_client(&mut c, &p).await?)
                } else {
                    None
                };
                refuse_superseded_execution_with_client(
                    &mut c,
                    sbx,
                    &p,
                    prior.as_ref().map(Option::as_ref),
                )
                .await?;
                Ok::<_, Status>(prior)
            })
            .await
            .map_err(|_| {
                Status::deadline_exceeded(format!("checkpoint check timed out for {id}"))
            })??;
            admission = Some(CheckpointSupersessionAdmission::new(sbx, p, prior));
        }
    }
    Ok((snap_pin, admission))
}

pub(in crate::service) async fn check_rollback_destination_snapshot_dir_for_sandbox(
    root: &Path,
    id: &str,
) -> Result<(), Status> {
    let (r, sid) = (root.to_path_buf(), id.to_owned());
    tokio::task::spawn_blocking(move || {
        use SidecarErr as E;
        use nix::{errno::Errno::ENOENT, fcntl::AtFlags, sys::stat::*};
        let Some(fd) = open_pinned_dir(&r, &[&sid, "snapshot"], Some(true))? else {
            return Ok(());
        };
        let is_dir = |m| (SFlag::from_bits_truncate(m) & SFlag::S_IFMT) == SFlag::S_IFDIR;
        for n in ["vmstate", "memory", "runtime.json", "snapshot.json"] {
            match fstatat(&fd, n, AtFlags::AT_SYMLINK_NOFOLLOW) {
                Ok(s) if is_dir(s.st_mode) => {
                    return Err(E::Invalid(format!("destination snapshot/{n} is a dir")));
                }
                Ok(_) | Err(ENOENT) => {}
                Err(e) => return Err(E::Io(format!("stat snapshot/{n}: {e}"))),
            }
        }
        Ok(())
    })
    .await
    .map_err(|e| Status::internal(format!("destination check failed: {e}")))?
    .map_err(|e| e.status(&format!("unreadable rollback destination for {id}")))
}

#[derive(Clone, Debug)]
pub(in crate::service) struct CheckpointSupersessionAdmission {
    sandbox_id: String,
    uuid8: pplx_space_sandbox_model::SandboxRuntimeLabel,
    node_execution_id: Option<pplx_space_sandbox_model::SandboxActivationAttemptId>,
    producer: Exec,
    saved: Option<Exec>,
    requested_execution: Exec,
}

impl CheckpointSupersessionAdmission {
    fn new(sbx: &SandboxRow, producer: Exec, prior: Option<Option<SelectedEnvironment>>) -> Self {
        let requested_execution = prior
            .flatten()
            .map_or_else(|| producer.clone(), |s| s.execution);
        Self {
            sandbox_id: sbx.id.clone(),
            uuid8: sbx.uuid8.clone(),
            node_execution_id: sbx.node_execution_id,
            producer,
            saved: sbx.execution_metadata.clone(),
            requested_execution,
        }
    }

    pub(in crate::service) fn admitted_execution(
        &self,
        sbx: &SandboxRow,
        prod: &Exec,
    ) -> Option<Exec> {
        let same = self.sandbox_id == sbx.id
            && self.uuid8 == sbx.uuid8
            && self.node_execution_id == sbx.node_execution_id
            && &self.producer == prod
            && self.saved.as_ref() == sbx.execution_metadata.as_ref();
        same.then(|| self.requested_execution.clone())
    }
}

pub(in crate::service) async fn check_rollback_full_snapshot_restore_with_client(
    client: &mut NmClient,
    sbx: &SandboxRow,
    (root, segs): (&Path, &[&str]),
) -> Result<CheckpointSupersessionAdmission, Status> {
    use crate::service::start_support::{START_NODE_METADATA_TIMEOUT as T, start_stage_timeout};
    let opts = CheckpointSidecarOptions::for_suspend_sandbox(sbx, false);
    let (se, _) = read_checkpoint_snapshot_execution(&sbx.id, root, segs, opts, true).await?;
    let prod = se.into_execution();
    check_sandbox_runtime_and_guest(sbx, &prod)?;
    let prior = if prod.environment().is_some() {
        let f = select_restore_with_client(client, &prod);
        Some(start_stage_timeout("rollback.select_consumer", T, &sbx.id, f).await?)
    } else {
        None
    };
    if sbx.execution_metadata.is_some() || sbx.execution_metadata_undecodable {
        let p = prior.as_ref().map(Option::as_ref);
        let f = check_superseded_execution_with_client(client, sbx, &prod, p, true);
        start_stage_timeout("rollback.check_checkpoint_supersession", T, &sbx.id, f).await?;
    }
    Ok(CheckpointSupersessionAdmission::new(sbx, prod, prior))
}

#[cfg(test)]
mod restore_retention_tests;

#[cfg(test)]
mod superseded_fence_tests;

#[cfg(test)]
pub(in crate::service::runtime_upgrade) mod tests;
