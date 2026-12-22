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
        Ok(
            checkpoint_execution_metadata_for_sandbox(sandbox, self.service.cache_root())
                .await?
                .into_execution(),
        )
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

const MAX_SIDECAR_JSON_BYTES: u64 = 16 * 1024 * 1024;
const SUPERSESSION_NODE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(in crate::service) struct CheckpointSidecarOptions {
    pub(in crate::service) remote_staged: bool,
    allow_absent_dir: bool,
    retry_pin: Option<(String, Option<LocalArtifactId>, Option<ArtifactOrigin>)>,
}

impl CheckpointSidecarOptions {
    pub(in crate::service) fn for_suspend_sandbox(s: &SandboxRow, remote: bool) -> Self {
        let pin = (
            s.id.clone(),
            s.current_local_artifact_id,
            s.current_local_artifact_origin,
        );
        Self {
            remote_staged: remote,
            allow_absent_dir: false,
            retry_pin: Some(pin),
        }
    }
}

pub(super) fn execution_components_compatible(
    l: &ExecutionMetadata,
    r: &ExecutionMetadata,
) -> bool {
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
            || (empty.runtime().kind == pop.runtime().kind
                && empty.guest() == pop.guest()
                && compiled_entry_for_restore(cat, pop).is_some_and(|e| {
                    e.is_initial() && definition_accepts_execution(e.definition(), pop)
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

pub(super) fn normalize_unbound_legacy_execution(
    exec: &ExecutionMetadata,
) -> Option<ExecutionMetadata> {
    if exec.environment().is_some() || exec.runtime().kind != RuntimeKind::Firecracker {
        return None;
    }
    let sf = exec.state_format()?;
    let stripped = sf.version.as_str().strip_prefix('v')?;
    let version = pplx_space_execution_spec::StateFormatVersion::parse(stripped).ok()?;
    let state_format = pplx_space_execution_spec::StateFormatIdentity {
        format: sf.format.clone(),
        version,
    };
    ExecutionMetadata::new(
        exec.runtime().clone(),
        exec.guest(),
        Some(state_format),
        exec.components().to_vec(),
    )
    .ok()
}

fn compiled_entry_for_restore<'a>(
    cat: &'a [CompiledEnvironment],
    exec: &ExecutionMetadata,
) -> Option<&'a CompiledEnvironment> {
    CompiledEnvironment::of_execution(cat, exec).or_else(|| {
        normalize_unbound_legacy_execution(exec)
            .and_then(|norm| CompiledEnvironment::of_execution(cat, &norm))
    })
}

fn definition_accepts_execution(def: &EnvironmentDefinition, exec: &ExecutionMetadata) -> bool {
    let check = |e: &ExecutionMetadata| {
        if e.environment().is_none() && e.components().is_empty() {
            def.check_runtime(e).is_ok()
        } else {
            def.check_execution(e).is_ok()
        }
    };
    check(exec) || normalize_unbound_legacy_execution(exec).is_some_and(|norm| check(&norm))
}

fn definitions_restore_compatible(
    sdef: &EnvironmentDefinition,
    prod: &ExecutionMetadata,
    cdef: &EnvironmentDefinition,
    cons: &ExecutionMetadata,
) -> bool {
    let (s, c) = (sdef.descriptor().spec(), cdef.descriptor().spec());
    execution_components_compatible(prod, cons)
        && definition_accepts_execution(sdef, prod)
        && definition_accepts_execution(cdef, cons)
        && (sdef.reference() == cdef.reference()
            || (cons.runtime().kind == RuntimeKind::Firecracker
                && prod.runtime().kind == RuntimeKind::Firecracker
                && s.compatibility.state_format().is_some()
                && c.compatibility.state_format().is_some()
                && (&s.host, &s.guest, &s.backend) == (&c.host, &c.guest, &c.backend)
                && (&s.isolation, &s.boot, &s.compatibility)
                    == (&c.isolation, &c.boot, &c.compatibility)))
}

fn state_format_restore_compatible(prod: &ExecutionMetadata, cons: &ExecutionMetadata) -> bool {
    if cons.runtime().kind != RuntimeKind::Firecracker {
        return prod.state_format() == cons.state_format();
    }
    let parse = |raw: &str| semver::Version::parse(raw.strip_prefix('v').unwrap_or(raw)).ok();
    prod.state_format()
        .zip(cons.state_format())
        .is_some_and(|(pf, cf)| {
            pf.format == cf.format
                && cf.format.as_str() == FIRECRACKER_STATE_FORMAT
                && parse(pf.version.as_str())
                    .zip(parse(cf.version.as_str()))
                    .is_some_and(|(pv, cv)| cv.major == pv.major && pv.minor <= cv.minor)
        })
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
    let cand = compiled_entry_for_restore(cat, cons)?;
    if !compiled_entry_accepts_restore(cand, cons) {
        return Some(false);
    }
    if prod.environment().is_none() && !is_non_default_execution(prod) && cand.is_initial() {
        return Some(true);
    }
    let src = compiled_entry_for_restore(cat, prod)?;
    if !compiled_entry_accepts_restore(src, prod) {
        return Some(false);
    }
    let (sd, cd) = (src.definition(), cand.definition());
    Some(
        sd.reference() == cd.reference()
            || (cand.release().release.kind == RuntimeKind::Firecracker
                && definitions_restore_compatible(sd, prod, cd, cons)),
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
}

fn open_pinned_sidecar_dir(
    root: &Path,
    segs: &[&str],
    allow_absent: Option<bool>,
) -> Result<Option<std::fs::File>, SidecarErr> {
    use nix::{
        errno::Errno::{ELOOP, ENOENT, ENOTDIR},
        fcntl::*,
        sys::stat::Mode,
    };
    #[cfg(target_os = "linux")]
    let base = OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let base = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
    let mut cur = std::fs::File::from(
        open(root, base, Mode::empty())
            .map_err(|e| SidecarErr::Io(format!("open {}: {e}", root.display())))?,
    );
    for (idx, seg) in segs.iter().enumerate() {
        let mut c = Path::new(seg).components();
        if !matches!((c.next(), c.next()), (Some(std::path::Component::Normal(s)), None) if s == *seg)
        {
            return Err(SidecarErr::Invalid(format!("invalid path segment {seg:?}")));
        }
        match openat(&cur, *seg, base | OFlag::O_NOFOLLOW, Mode::empty()) {
            Ok(fd) => cur = std::fs::File::from(fd),
            Err(ENOENT) if allow_absent.is_some_and(|any| any || idx + 1 == segs.len()) => {
                return Ok(None);
            }
            Err(e @ (ELOOP | ENOTDIR)) => {
                return Err(SidecarErr::Invalid(format!("open {seg}: {e}")));
            }
            Err(e) => return Err(SidecarErr::Io(format!("open {seg}: {e}"))),
        }
    }
    Ok(Some(cur))
}

fn open_regular_file_at(
    dir_fd: &std::fs::File,
    name: &str,
) -> Result<Option<(std::fs::File, std::fs::Metadata)>, SidecarErr> {
    use nix::{
        errno::Errno::{ELOOP, ENOENT},
        fcntl::{AtFlags, OFlag, openat},
        sys::stat::{Mode, SFlag, fstatat},
    };
    let ff = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let file = match openat(dir_fd, name, ff, Mode::empty()) {
        Ok(fd) => std::fs::File::from(fd),
        Err(ENOENT) => return Ok(None),
        Err(ELOOP) => return Err(SidecarErr::Invalid(format!("open {name}: ELOOP"))),
        Err(e) => {
            if fstatat(dir_fd, name, AtFlags::AT_SYMLINK_NOFOLLOW).is_ok_and(|st| {
                (SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT) != SFlag::S_IFREG
            }) {
                return Err(SidecarErr::Invalid(format!("{name} is not a regular file")));
            }
            return Err(SidecarErr::Io(format!("open {name}: {e}")));
        }
    };
    let meta = file
        .metadata()
        .map_err(|e| SidecarErr::Io(format!("stat {name}: {e}")))?;
    meta.is_file()
        .then_some(Some((file, meta)))
        .ok_or_else(|| SidecarErr::Invalid(format!("{name} is not a regular file")))
}

fn read_optional_sidecar_at(
    dir_fd: &std::fs::File,
    name: &str,
) -> Result<Option<Vec<u8>>, SidecarErr> {
    use std::io::Read as _;
    let Some((file, meta)) = open_regular_file_at(dir_fd, name)? else {
        return Ok(None);
    };
    if meta.len() > MAX_SIDECAR_JSON_BYTES {
        return Err(SidecarErr::Invalid(format!(
            "{name} exceeds max sidecar size"
        )));
    }
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(0));
    file.take(MAX_SIDECAR_JSON_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|e| SidecarErr::Io(format!("read {name}: {e}")))?;
    (buf.len() as u64 <= MAX_SIDECAR_JSON_BYTES)
        .then_some(Some(buf))
        .ok_or_else(|| SidecarErr::Invalid(format!("{name} grew past max sidecar size")))
}

fn merge_agreeing(
    a: SnapshotExecutionMetadata,
    b: SnapshotExecutionMetadata,
) -> SnapshotExecutionMetadata {
    let k = |m: &SnapshotExecutionMetadata| {
        let e = m.execution();
        (e.environment().is_some(), !e.components().is_empty())
    };
    let (p, fb) = if k(&a) >= k(&b) { (a, b) } else { (b, a) };
    let cpu = p.cpu_budget().or_else(|| fb.cpu_budget());
    let mem = p.guest_memory().or_else(|| fb.guest_memory());
    let host = p.host_cpu().or_else(|| fb.host_cpu()).cloned();
    p.with_cpu_budget(cpu)
        .with_guest_memory(mem)
        .with_host_cpu(host)
}

fn reconcile_sidecar_pair(
    dir: &Path,
    rt: SnapshotExecutionMetadata,
    snap: SnapshotExecutionMetadata,
) -> Result<SnapshotExecutionMetadata, String> {
    fn ne<T: PartialEq>(a: Option<T>, b: Option<T>) -> bool {
        a.zip(b).is_some_and(|(x, y)| x != y)
    }
    if !sidecar_executions_agree(rt.execution(), snap.execution())
        || ne(rt.cpu_budget(), snap.cpu_budget())
        || ne(rt.guest_memory(), snap.guest_memory())
        || ne(rt.host_cpu(), snap.host_cpu())
    {
        return Err(format!("sidecars disagree in {}", dir.display()));
    }
    Ok(merge_agreeing(rt, snap))
}

fn resolve_snapshot_meta_execution(
    meta: &SnapshotMeta,
    arch: pplx_space_cpu_arch::Arch,
) -> Result<SnapshotExecutionMetadata, String> {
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

fn snapshot_json_wrong_pin_value(
    value: &serde_json::Value,
    expected_sid: &str,
    expected_pin: LocalArtifactId,
) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    if obj
        .get("sandbox_id")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|found| found != expected_sid)
    {
        return true;
    }
    let parsed_pin = obj
        .get("local_artifact_id")
        .and_then(serde_json::Value::as_str)
        .and_then(|s| s.parse::<LocalArtifactId>().ok());
    parsed_pin != Some(expected_pin)
}

fn read_snapshot_json_at(
    dir_fd: &std::fs::File,
    expected_pin: Option<(&str, LocalArtifactId)>,
) -> Result<SnapshotJson, SidecarErr> {
    let Some(bytes) = read_optional_sidecar_at(dir_fd, "snapshot.json")? else {
        return Ok(SnapshotJson::Absent);
    };
    match serde_json::from_slice::<SnapshotMeta>(&bytes) {
        Ok(m) => {
            if let Some((expected_sid, expected_pin)) = expected_pin
                && (m.sandbox_id != expected_sid || m.local_artifact_id != Some(expected_pin))
            {
                return Err(SidecarErr::WrongPin(format!(
                    "checkpoint snapshot.json does not match the checkpoint it pins ({expected_pin})"
                )));
            }
            if m.artifact_kind == Some(pplx_space_snapshot_model::ArtifactKind::Disk) {
                Ok(SnapshotJson::DiskOnly)
            } else {
                Ok(SnapshotJson::Memory(Box::new((m, bytes.len() as u64))))
            }
        }
        Err(e) if e.is_data() => {
            if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                if is_scheduled_snapshot_sidecar(&v) {
                    return Ok(SnapshotJson::Absent);
                }
                if let Some((expected_sid, expected_pin)) = expected_pin
                    && snapshot_json_wrong_pin_value(&v, expected_sid, expected_pin)
                {
                    return Err(SidecarErr::WrongPin(format!(
                        "checkpoint snapshot.json does not match the checkpoint it pins ({expected_pin})"
                    )));
                }
            }
            Err(SidecarErr::Invalid(format!("parse snapshot.json: {e}")))
        }
        Err(e) => Err(SidecarErr::Invalid(format!("parse snapshot.json: {e}"))),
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
    let Some(b) = (match read_optional_sidecar_at(fd, fname) {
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

fn has_verified_remote_retry_provenance(
    fd: &std::fs::File,
    opts: &CheckpointSidecarOptions,
    m: &SnapshotMeta,
    slen: u64,
) -> Result<bool, SidecarErr> {
    use pplx_space_artifact_model::SnapshotArtifact as A;
    let Some((id, Some(pin), Some(ArtifactOrigin::Suspend))) = opts.retry_pin.as_ref() else {
        return Ok(false);
    };
    let Ok(sid) = id.parse::<SandboxId>() else {
        return Ok(false);
    };
    let ok_id = m.sandbox_id == *id && m.local_artifact_id.is_none_or(|a| a == *pin);
    let Some((base, plen)) = (if ok_id {
        verified_replica_source_at(fd, "snapshot.json", A::Metadata, sid, None)?
    } else {
        None
    }) else {
        return Ok(false);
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
        return Ok(false);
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
            return Ok(false);
        };
        let Some((s, _)) = verified_replica_source_at(fd, n, a, sid, Some(l))? else {
            return Ok(false);
        };
        if s != base {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) async fn checkpoint_execution_metadata_for_sandbox(
    sbx: &SandboxRow,
    cache_root: &Path,
) -> Result<SnapshotExecutionMetadata, Refusal> {
    if sbx.volume_encryption {
        // Keep volume-encrypted upgrade inspection on the same runtime-first
        // reader as `start_from_checkpoint` (`create.rs`) so both select the
        // same producer for encrypted checkpoints.
        let checkpoint = canonical_suspend_snapshot_dir(&cache_root.join(&sbx.id));
        return crate::service::tail_support::checkpoint_execution_metadata(
            &checkpoint.to_string_lossy(),
        )
        .map_err(artifact_read_refusal);
    }
    let mut o = CheckpointSidecarOptions::for_suspend_sandbox(sbx, false);
    o.allow_absent_dir = true;
    let (root, sid) = (cache_root.to_path_buf(), sbx.id.clone());
    tokio::task::spawn_blocking(move || {
        read_checkpoint_execution_and_memory_with_options(&root, &[&sid, "snapshot"], &o, false)
            .map_err(SidecarErr::refusal)
    })
    .await
    .map_err(|e| Refusal::Retry(Status::internal(format!("read checkpoint sidecar: {e}"))))?
}

fn initial_fc_snapshot() -> Result<SnapshotExecutionMetadata, SidecarErr> {
    let arch = host_architecture().map_err(|e| SidecarErr::Invalid(e.to_string()))?;
    SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(arch, vec![]))
        .map_err(|e| SidecarErr::Invalid(e.to_string()))
}

fn read_checkpoint_execution_and_memory_with_options(
    root: &Path,
    segs: &[&str],
    opts: &CheckpointSidecarOptions,
    verify_memory: bool,
) -> Result<SnapshotExecutionMetadata, SidecarErr> {
    use SidecarErr as E;
    let label = segs.iter().fold(root.to_path_buf(), |a, s| a.join(s));
    let absent = opts.allow_absent_dir.then_some(true);
    let Some(dir_fd) = open_pinned_sidecar_dir(root, segs, absent)? else {
        return initial_fc_snapshot();
    };
    let expected_pin = opts
        .allow_absent_dir
        .then(|| {
            opts.retry_pin
                .as_ref()
                .and_then(|(sid, pin, _)| pin.map(|pin| (sid.as_str(), pin)))
        })
        .flatten();
    let snap = read_snapshot_json_at(&dir_fd, expected_pin)?;
    let snap_exec = match &snap {
        SnapshotJson::Memory(b) => {
            let arch = host_architecture().map_err(|e| E::Invalid(e.to_string()))?;
            Some(resolve_snapshot_meta_execution(&b.0, arch).map_err(E::Invalid)?)
        }
        SnapshotJson::Absent | SnapshotJson::DiskOnly => None,
    };
    let remote = opts.remote_staged
        || match &snap {
            SnapshotJson::Memory(b) => {
                has_verified_remote_retry_provenance(&dir_fd, opts, &b.0, b.1)?
            }
            _ => false,
        };
    let rt = if remote {
        None
    } else {
        read_optional_sidecar_at(&dir_fd, "runtime.json")?
            .map(|b| {
                serde_json::from_slice(&b).map_err(|e| E::Invalid(format!("runtime.json: {e}")))
            })
            .transpose()?
    };
    let resolved = match (rt, snap, snap_exec) {
        (Some(rt), SnapshotJson::Memory(_), Some(exec)) => {
            reconcile_sidecar_pair(&label, rt, exec).map_err(E::Invalid)?
        }
        (Some(rt), SnapshotJson::Absent | SnapshotJson::DiskOnly, _) => rt,
        (None, SnapshotJson::Memory(_), Some(exec)) => exec,
        (None, SnapshotJson::DiskOnly, _) => {
            return Err(E::Invalid("disk snapshot not checkpoint".into()));
        }
        (None, SnapshotJson::Absent, _) if remote => {
            return Err(E::Invalid("remote missing snapshot.json".into()));
        }
        (None, SnapshotJson::Absent, _) => initial_fc_snapshot()?,
        (_, SnapshotJson::Memory(_), None) => unreachable!("memory snapshot always resolves exec"),
    };
    if verify_memory {
        let mib = match open_regular_file_at(&dir_fd, "memory")? {
            Some((_, m)) if m.len() == 0 => return Err(E::Invalid("memory is empty".into())),
            Some((_, m)) => Some(m.len().div_ceil(1024 * 1024)),
            None => None,
        };
        crate::service::create::restored_guest_memory_mib(resolved.guest_memory(), mib)
            .map_err(|e| E::Invalid(e.message().to_owned()))?;
    }
    Ok(resolved)
}

fn is_scheduled_snapshot_sidecar(value: &serde_json::Value) -> bool {
    const KEYS: &str = "name type timestamp sandbox_id retention_tier label created_at";
    const SRC_KEYS: &str = "template_id content_hash";
    value.as_object().is_some_and(|o| {
        (o.len() == 1 && o.get("label").is_some_and(serde_json::Value::is_string))
            || (o.contains_key("name")
                && o.contains_key("timestamp")
                && o.iter().all(|(k, v)| {
                    (v.is_string() && KEYS.split(' ').any(|x| x == k))
                        || (k == "source"
                            && v.as_object().is_some_and(|s| {
                                s.iter().all(|(sk, sv)| {
                                    sv.is_string() && SRC_KEYS.split(' ').any(|x| x == sk)
                                })
                            }))
                }))
    })
}

fn same_state_format(a: &ExecutionMetadata, b: &ExecutionMetadata) -> bool {
    if a.runtime().kind != RuntimeKind::Firecracker || b.runtime().kind != RuntimeKind::Firecracker
    {
        return a.state_format() == b.state_format();
    }
    match (a.state_format(), b.state_format()) {
        (Some(x), Some(y)) => {
            let (xv, yv) = (x.version.as_str(), y.version.as_str());
            x.format == y.format
                && xv.strip_prefix('v').unwrap_or(xv) == yv.strip_prefix('v').unwrap_or(yv)
        }
        (None, None) => true,
        _ => false,
    }
}

fn sidecar_executions_agree(rt: &ExecutionMetadata, snap: &ExecutionMetadata) -> bool {
    rt.runtime() == snap.runtime()
        && rt.guest() == snap.guest()
        && same_state_format(rt, snap)
        && execution_components_compatible(rt, snap)
        && match (rt.environment(), snap.environment()) {
            (a, b) if a == b => true,
            (Some(_), None) => local_restore_compatibility(snap, rt) == Some(true),
            (None, Some(_)) => local_restore_compatibility(rt, snap) == Some(true),
            _ => false,
        }
}

fn superseded_error(sbx: &SandboxRow, p: &ExecutionMetadata, s: &ExecutionMetadata) -> Status {
    let (id, pe, se) = (&sbx.id, p.environment(), s.environment());
    Status::failed_precondition(format!("checkpoint ({pe:?}) superseded by {id} ({se:?})"))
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
    let locally_ok = check_local_supersession(sandbox, producer)?;
    let Some(saved) = sandbox.execution_metadata.as_ref() else {
        return Ok(());
    };
    if locally_ok {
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
    let is_incompatible = |c| {
        matches!(
            c,
            C::FailedPrecondition | C::NotFound | C::InvalidArgument | C::Unimplemented
        )
    };
    let saved_sel = match select_restore_with_client(client, saved).await {
        Ok(Some(sel)) if selection_accepts_input(&sel, saved) => sel,
        Err(s) if !is_incompatible(s.code()) => return Err(s),
        _ => return fail(),
    };
    let pe = prod_selected.map_or(producer, |s| &s.execution);
    let pdef = prod_selected.map(|s| s.definition.clone()).or_else(|| {
        let c = CompiledEnvironment::cached_for_architecture(pe.guest().architecture).ok()?;
        let e = CompiledEnvironment::of_execution(c, pe)?;
        compiled_entry_accepts_restore(e, pe).then(|| e.definition().clone())
    });
    if sel_matches(&saved_sel, pe)
        || pdef.is_some_and(|d| {
            definitions_restore_compatible(&d, pe, &saved_sel.definition, &saved_sel.execution)
        })
    {
        return Ok(());
    }
    fail()
}

pub(in crate::service) async fn refuse_superseded_execution_with_node(
    nm: &NodeManagerConnector,
    sbx: &SandboxRow,
    prod: &ExecutionMetadata,
) -> Result<(), Status> {
    if check_local_supersession(sbx, prod)? {
        return Ok(());
    }
    timeout_supersession(&sbx.id, async {
        let mut c = connect_node(nm)
            .await
            .map_err(|e| Status::unavailable(format!("verify checkpoint for {}: {e}", sbx.id)))?;
        refuse_superseded_execution_with_client(&mut c, sbx, prod, PriorRestoreSelection::Unchecked)
            .await
    })
    .await
}

pub(in crate::service) fn check_sandbox_runtime_and_guest(
    sbx: &SandboxRow,
    prod: &ExecutionMetadata,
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
) -> Result<SnapshotExecutionMetadata, Status> {
    let root = root.to_path_buf();
    let segs: Vec<String> = segs.iter().map(|&s| s.into()).collect();
    let id = id.to_owned();
    tokio::task::spawn_blocking(move || {
        let refs: Vec<&str> = segs.iter().map(String::as_str).collect();
        read_checkpoint_execution_and_memory_with_options(&root, &refs, &opts, verify_memory)
    })
    .await
    .map_err(|e| Status::internal(format!("sidecar read task failed: {e}")))?
    .map_err(|e| match e {
        SidecarErr::Io(msg) => {
            Status::unavailable(format!("unreadable checkpoint for {id}: {msg}"))
        }
        SidecarErr::Invalid(msg) | SidecarErr::WrongPin(msg) => {
            Status::failed_precondition(format!("unreadable checkpoint for {id}: {msg}"))
        }
    })
}

pub(in crate::service) async fn refuse_superseded_checkpoint_with_node(
    nm: &NodeManagerConnector,
    sbx: &SandboxRow,
    (root, segs): (&Path, &[&str]),
    opts: CheckpointSidecarOptions,
    enforce: bool,
) -> Result<(), Status> {
    let p = read_checkpoint_snapshot_execution(&sbx.id, root, segs, opts, true)
        .await?
        .into_execution();
    check_sandbox_runtime_and_guest(sbx, &p)?;
    if enforce {
        refuse_superseded_execution_with_node(nm, sbx, &p).await?;
    }
    Ok(())
}

pub(in crate::service) async fn read_local_sidecar_codec(root: &Path, id: &str) -> &'static str {
    let root = root.to_path_buf();
    let id = id.to_owned();
    tokio::task::spawn_blocking(move || {
        let Ok(Some(dir_fd)) = open_pinned_sidecar_dir(&root, &[&id, "snapshot"], Some(true))
        else {
            return crate::metrics::snapshot::CODEC_FULL;
        };
        let Ok(Some(bytes)) = read_optional_sidecar_at(&dir_fd, "snapshot.json") else {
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

pub(in crate::service) async fn refuse_superseded_snapshot_meta_with_node(
    nm: &NodeManagerConnector,
    sbx: &SandboxRow,
    meta: &SnapshotMeta,
) -> Result<(), Status> {
    if meta.artifact_kind == Some(pplx_space_snapshot_model::ArtifactKind::Disk) {
        return Err(Status::failed_precondition(format!(
            "unreadable checkpoint for {}: disk snapshot not checkpoint",
            sbx.id
        )));
    }
    let arch = host_architecture().map_err(|e| Status::failed_precondition(e.to_string()))?;
    let prod = resolve_snapshot_meta_execution(meta, arch)
        .map_err(|e| {
            Status::failed_precondition(format!("unreadable checkpoint for {}: {e}", sbx.id))
        })?
        .into_execution();
    check_sandbox_runtime_and_guest(sbx, &prod)?;
    refuse_superseded_execution_with_node(nm, sbx, &prod).await
}

fn check_rollback_destination_snapshot_dir(root: &Path, id: &str) -> Result<(), SidecarErr> {
    use nix::{
        errno::Errno::ENOENT,
        fcntl::AtFlags,
        sys::stat::{SFlag, fstatat},
    };
    let Some(dest_fd) = open_pinned_sidecar_dir(root, &[id, "snapshot"], Some(false))? else {
        return Ok(());
    };
    for name in ["vmstate", "memory", "runtime.json", "snapshot.json"] {
        match fstatat(&dest_fd, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(st) if (SFlag::from_bits_truncate(st.st_mode) & SFlag::S_IFMT) == SFlag::S_IFDIR => {
                return Err(SidecarErr::Invalid(format!(
                    "rollback destination snapshot/{name} is a directory"
                )));
            }
            Ok(_) | Err(ENOENT) => {}
            Err(e) => {
                return Err(SidecarErr::Io(format!(
                    "stat rollback destination snapshot/{name}: {e}"
                )));
            }
        }
    }
    Ok(())
}

pub(in crate::service) async fn check_rollback_destination_snapshot_dir_for_sandbox(
    root: &Path,
    sandbox_id: &str,
) -> Result<(), Status> {
    let dest_root = root.to_path_buf();
    let dest_id = sandbox_id.to_owned();
    tokio::task::spawn_blocking(move || {
        check_rollback_destination_snapshot_dir(&dest_root, &dest_id)
    })
    .await
    .map_err(|e| Status::internal(format!("destination check task failed: {e}")))?
    .map_err(|e| match e {
        SidecarErr::Io(msg) => Status::unavailable(format!(
            "unreadable rollback destination for {sandbox_id}: {msg}"
        )),
        SidecarErr::Invalid(msg) | SidecarErr::WrongPin(msg) => Status::failed_precondition(
            format!("unreadable rollback destination for {sandbox_id}: {msg}"),
        ),
    })
}

pub(in crate::service) async fn check_rollback_full_snapshot_restore_with_client(
    client: &mut NodeManagerGrpcClient,
    sbx: &SandboxRow,
    (root, segs): (&Path, &[&str]),
) -> Result<(), Status> {
    use crate::service::start_support::{START_NODE_METADATA_TIMEOUT, start_stage_timeout};
    check_rollback_destination_snapshot_dir_for_sandbox(root, &sbx.id).await?;
    let prod = read_checkpoint_snapshot_execution(
        &sbx.id,
        root,
        segs,
        CheckpointSidecarOptions::default(),
        true,
    )
    .await?
    .into_execution();
    check_sandbox_runtime_and_guest(sbx, &prod)?;
    let sel = if prod.environment().is_some() {
        start_stage_timeout(
            "rollback.select_consumer",
            START_NODE_METADATA_TIMEOUT,
            &sbx.id,
            select_restore_with_client(client, &prod),
        )
        .await?
    } else {
        None
    };
    if sbx.execution_metadata.is_some() {
        let prior = match sel.as_ref() {
            Some(s) => PriorRestoreSelection::Selected(s),
            None if prod.environment().is_some() => PriorRestoreSelection::Unsupported,
            None => PriorRestoreSelection::Unchecked,
        };
        start_stage_timeout(
            "rollback.check_checkpoint_supersession",
            START_NODE_METADATA_TIMEOUT,
            &sbx.id,
            refuse_superseded_execution_with_client(client, sbx, &prod, prior),
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod restore_retention_tests;

#[cfg(test)]
mod superseded_fence_tests;

#[cfg(test)]
pub(in crate::service::runtime_upgrade) mod tests;
