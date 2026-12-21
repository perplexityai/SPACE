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

const MAX_SIDECAR_JSON_BYTES: u64 = 1024 * 1024;

/// Which sidecars in a checkpoint directory belong to the active checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::service) enum CheckpointSidecarSource {
    /// Local checkpoint directory where `runtime.json` and `snapshot.json`
    /// describe the same capture.
    Local,
    /// Directory populated by remote snapshot staging, which pulls
    /// `snapshot.json` from remote backup metadata and never transfers
    /// `runtime.json`. Any pre-existing `runtime.json` is stale from an earlier
    /// local checkpoint and must be ignored.
    RemoteStaged,
}

/// Compare boot components for restore compatibility.
///
/// When both sides record components, every component must match by kind, role,
/// digest (or version when digest is absent), and compatible format. An empty
/// component list on one side is accepted only when that side is legacy unbound
/// default metadata (pre-component snapshots) and the other side is also default.
fn execution_components_compatible(left: &ExecutionMetadata, right: &ExecutionMetadata) -> bool {
    let (l_empty, r_empty) = (left.components().is_empty(), right.components().is_empty());
    if l_empty && r_empty {
        return true;
    }
    if l_empty || r_empty {
        let (empty, populated) = if l_empty {
            (left, right)
        } else {
            (right, left)
        };
        return empty.environment().is_none()
            && !crate::service::validation::is_non_default_execution(empty)
            && !crate::service::validation::is_non_default_execution(populated);
    }
    left.components().len() == right.components().len()
        && left.components().iter().all(|expected| {
            right
                .component(expected.kind, expected.role.as_ref())
                .is_some_and(|actual| {
                    let fmt_ok = expected
                        .format
                        .as_ref()
                        .zip(actual.format.as_ref())
                        .is_none_or(|(l, r)| l == r);
                    match expected.digest {
                        Some(digest) => actual.digest == Some(digest) && fmt_ok,
                        None => {
                            actual.digest.is_none() && actual.version == expected.version && fmt_ok
                        }
                    }
                })
        })
}

/// Restore compatibility matching `selection::select(Restore)`, including
/// pinned custom guest-kernel component verification.
fn definitions_restore_compatible(
    source_def: &pplx_space_execution_common::environment::EnvironmentDefinition,
    producer: &ExecutionMetadata,
    consumer_def: &pplx_space_execution_common::environment::EnvironmentDefinition,
    consumer: &ExecutionMetadata,
) -> bool {
    use pplx_space_execution_spec::RuntimeKind;
    if !execution_components_compatible(producer, consumer)
        || source_def.check_execution(producer).is_err()
        || consumer_def.check_execution(consumer).is_err()
    {
        return false;
    }
    if source_def.reference() == consumer_def.reference() {
        return true;
    }
    if consumer.runtime().kind != RuntimeKind::Firecracker
        || producer.runtime().kind != RuntimeKind::Firecracker
    {
        return false;
    }
    let (src, cand) = (
        source_def.descriptor().spec(),
        consumer_def.descriptor().spec(),
    );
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

fn parse_state_version(raw: &str) -> Option<semver::Version> {
    semver::Version::parse(raw.strip_prefix('v').unwrap_or(raw)).ok()
}

fn state_format_restore_compatible(
    producer: &ExecutionMetadata,
    consumer: &ExecutionMetadata,
) -> bool {
    use pplx_space_execution_spec::{FIRECRACKER_STATE_FORMAT, RuntimeKind};
    if consumer.runtime().kind == RuntimeKind::Firecracker {
        let (Some(prod_fmt), Some(cons_fmt)) = (producer.state_format(), consumer.state_format())
        else {
            return false;
        };
        if prod_fmt.format != cons_fmt.format
            || cons_fmt.format.as_str() != FIRECRACKER_STATE_FORMAT
        {
            return false;
        }
        let (Some(prod_ver), Some(cons_ver)) = (
            parse_state_version(prod_fmt.version.as_str()),
            parse_state_version(cons_fmt.version.as_str()),
        ) else {
            return false;
        };
        cons_ver.major == prod_ver.major && prod_ver.minor <= cons_ver.minor
    } else {
        producer.state_format() == consumer.state_format()
    }
}

fn local_restore_compatibility(
    producer: &ExecutionMetadata,
    consumer: &ExecutionMetadata,
) -> LocalRestoreCompatibility {
    use pplx_space_execution_spec::RuntimeKind;
    use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
    if consumer.runtime().kind != producer.runtime().kind
        || consumer.guest() != producer.guest()
        || !state_format_restore_compatible(producer, consumer)
        || !execution_components_compatible(producer, consumer)
    {
        return LocalRestoreCompatibility::Incompatible;
    }
    if consumer.environment().is_some() && consumer.environment() == producer.environment() {
        return LocalRestoreCompatibility::Compatible;
    }
    if !crate::service::validation::is_non_default_execution(consumer)
        && !crate::service::validation::is_non_default_execution(producer)
    {
        return LocalRestoreCompatibility::Compatible;
    }
    let Ok(catalog) = CompiledEnvironment::cached_for_architecture(producer.guest().architecture)
    else {
        return LocalRestoreCompatibility::UnknownToLocalCatalog;
    };
    let (Some(src), Some(cand)) = (
        CompiledEnvironment::of_execution(catalog, producer),
        CompiledEnvironment::of_execution(catalog, consumer),
    ) else {
        return LocalRestoreCompatibility::UnknownToLocalCatalog;
    };
    if src.definition().reference() == cand.definition().reference() {
        return LocalRestoreCompatibility::Compatible;
    }
    if cand.release().release.kind == RuntimeKind::Firecracker
        && src.supports_memory_state()
        && cand.supports_memory_state()
        && definitions_restore_compatible(src.definition(), producer, cand.definition(), consumer)
    {
        LocalRestoreCompatibility::Compatible
    } else {
        LocalRestoreCompatibility::Incompatible
    }
}

/// Read an optional sidecar file safely without following symlinks, blocking on
/// non-regular files, or loading unbounded payloads into memory.
fn read_optional_sidecar_file(
    snapshot_dir: &Path,
    filename: &str,
) -> Result<Option<Vec<u8>>, String> {
    use std::io::Read as _;

    use nix::fcntl::{OFlag, open, openat};
    use nix::sys::stat::Mode;

    let path = snapshot_dir.join(filename);
    let dir_fd = match open(
        snapshot_dir,
        OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => fd,
        Err(nix::errno::Errno::ENOENT) => return Ok(None),
        Err(e) => return Err(format!("open {}: {e}", snapshot_dir.display())),
    };
    let file = match openat(
        &dir_fd,
        filename,
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => std::fs::File::from(fd),
        Err(nix::errno::Errno::ENOENT) => return Ok(None),
        Err(e) => return Err(format!("read {}: {e}", path.display())),
    };
    let meta = file
        .metadata()
        .map_err(|e| format!("stat {}: {e}", path.display()))?;
    if !meta.file_type().is_file() {
        return Err(format!("{} is not a regular file", path.display()));
    }
    if meta.len() > MAX_SIDECAR_JSON_BYTES {
        return Err(format!(
            "{} exceeds maximum sidecar size ({} > {MAX_SIDECAR_JSON_BYTES} bytes)",
            path.display(),
            meta.len(),
        ));
    }
    let mut buf = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(0));
    file.take(MAX_SIDECAR_JSON_BYTES + 1)
        .read_to_end(&mut buf)
        .map_err(|e| format!("read {}: {e}", path.display()))?;
    if buf.len() as u64 > MAX_SIDECAR_JSON_BYTES {
        return Err(format!(
            "{} grew beyond maximum sidecar size ({MAX_SIDECAR_JSON_BYTES} bytes)",
            path.display(),
        ));
    }
    Ok(Some(buf))
}

/// Decode `SnapshotMeta`'s producer execution consistently across local and
/// remote restore paths. Rejects contradictory `v1` metadata whose explicit
/// `execution` disagrees with its legacy `source` execution, while accepting
/// historical normalized `v1` payloads whose explicit `execution` agrees with
/// legacy E0 and preserving their allocation fields.
fn resolve_snapshot_meta_execution(
    meta: &crate::snapshot_upload::SnapshotMeta,
    arch: pplx_space_cpu_arch::Arch,
) -> Result<pplx_space_execution_spec::SnapshotExecutionMetadata, String> {
    let decoded = meta.execution_metadata(arch).map_err(|e| e.to_string())?;
    if meta.version == 1
        && let Some(explicit) = meta.execution.as_ref()
    {
        if !sidecar_executions_agree(explicit.execution(), decoded.execution()) {
            return Err(format!(
                "v1 snapshot metadata has contradictory explicit execution {:?} vs legacy {:?}",
                explicit.execution().environment(),
                decoded.execution().environment(),
            ));
        }
        return Ok(explicit.clone());
    }
    Ok(decoded)
}

/// Read the checkpoint's reconciled producer `SnapshotExecutionMetadata` across
/// `runtime.json` and `snapshot.json`, preserving and validating allocation
/// fields (`cpu_budget`, `guest_memory`, `host_cpu`) and failing closed on
/// corrupt or conflicting sidecars.
pub(in crate::service) fn checkpoint_producer_snapshot_execution(
    snapshot_dir: &Path,
    source: CheckpointSidecarSource,
) -> Result<pplx_space_execution_spec::SnapshotExecutionMetadata, String> {
    use pplx_space_execution_spec::SnapshotExecutionMetadata;

    let runtime_exec = match source {
        CheckpointSidecarSource::RemoteStaged => None,
        CheckpointSidecarSource::Local => {
            let runtime_path = snapshot_dir.join("runtime.json");
            match read_optional_sidecar_file(snapshot_dir, "runtime.json")? {
                Some(bytes) => Some(
                    serde_json::from_slice::<SnapshotExecutionMetadata>(&bytes)
                        .map_err(|e| format!("parse {}: {e}", runtime_path.display()))?,
                ),
                None => None,
            }
        }
    };

    let snapshot_path = snapshot_dir.join("snapshot.json");
    let snapshot_exec = match read_optional_sidecar_file(snapshot_dir, "snapshot.json")? {
        Some(bytes) => match serde_json::from_slice::<crate::snapshot_upload::SnapshotMeta>(&bytes)
        {
            Ok(meta) => {
                let arch =
                    crate::service::tail_support::host_architecture().map_err(|e| e.to_string())?;
                Some(
                    resolve_snapshot_meta_execution(&meta, arch)
                        .map_err(|e| format!("decode {}: {e}", snapshot_path.display()))?,
                )
            }
            // Scheduled sidecars carry `{name, type, timestamp}` and never `version`/`execution`/`source`.
            Err(e)
                if e.is_data()
                    && serde_json::from_slice::<serde_json::Value>(&bytes)
                        .is_ok_and(|v| is_scheduled_snapshot_sidecar(&v)) =>
            {
                None
            }
            Err(e) => return Err(format!("parse {}: {e}", snapshot_path.display())),
        },
        None => None,
    };

    match (runtime_exec, snapshot_exec) {
        (Some(rt), Some(snap)) => {
            if !sidecar_executions_agree(rt.execution(), snap.execution()) {
                return Err(format!(
                    "checkpoint sidecars disagree in {}: runtime.json={:?} vs snapshot.json={:?}",
                    snapshot_dir.display(),
                    rt.execution().environment(),
                    snap.execution().environment(),
                ));
            }
            if let (Some(rt_cpu), Some(snap_cpu)) = (rt.cpu_budget(), snap.cpu_budget())
                && rt_cpu != snap_cpu
            {
                return Err(format!(
                    "checkpoint sidecars disagree on cpu_budget in {}: runtime.json={rt_cpu:?} vs snapshot.json={snap_cpu:?}",
                    snapshot_dir.display(),
                ));
            }
            if let (Some(rt_mem), Some(snap_mem)) = (rt.guest_memory(), snap.guest_memory())
                && rt_mem != snap_mem
            {
                return Err(format!(
                    "checkpoint sidecars disagree on guest_memory in {}: runtime.json={rt_mem:?} vs snapshot.json={snap_mem:?}",
                    snapshot_dir.display(),
                ));
            }
            if let (Some(rt_host_cpu), Some(snap_host_cpu)) = (rt.host_cpu(), snap.host_cpu())
                && rt_host_cpu != snap_host_cpu
            {
                return Err(format!(
                    "checkpoint sidecars disagree on host_cpu in {}: runtime.json={rt_host_cpu:?} vs snapshot.json={snap_host_cpu:?}",
                    snapshot_dir.display(),
                ));
            }
            let (mut primary, fallback) = if rt.execution().environment().is_some() {
                (rt, snap)
            } else {
                (snap, rt)
            };
            if primary.cpu_budget().is_none()
                && let Some(cpu_budget) = fallback.cpu_budget()
            {
                primary = primary.with_cpu_budget(Some(cpu_budget));
            }
            if primary.guest_memory().is_none()
                && let Some(guest_memory) = fallback.guest_memory()
            {
                primary = primary.with_guest_memory(Some(guest_memory));
            }
            if primary.host_cpu().is_none()
                && let Some(host_cpu) = fallback.host_cpu().cloned()
            {
                primary = primary.with_host_cpu(Some(host_cpu));
            }
            Ok(primary)
        }
        (Some(rt), None) => Ok(rt),
        (None, Some(snap)) => Ok(snap),
        (None, None) => {
            let arch =
                crate::service::tail_support::host_architecture().map_err(|e| e.to_string())?;
            SnapshotExecutionMetadata::new(ExecutionMetadata::initial_firecracker(arch, vec![]))
                .map_err(|e| e.to_string())
        }
    }
}

pub(in crate::service) fn checkpoint_producer_execution(
    snapshot_dir: &Path,
    source: CheckpointSidecarSource,
) -> Result<ExecutionMetadata, String> {
    checkpoint_producer_snapshot_execution(snapshot_dir, source)
        .map(pplx_space_execution_spec::SnapshotExecutionMetadata::into_execution)
}

fn is_scheduled_snapshot_sidecar(value: &serde_json::Value) -> bool {
    let Some(obj) = value.as_object() else {
        return false;
    };
    ["name", "type", "timestamp"]
        .iter()
        .all(|k| obj.get(*k).and_then(serde_json::Value::as_str).is_some())
        && ["version", "execution", "source"]
            .iter()
            .all(|k| !obj.contains_key(*k))
}

fn sidecar_executions_agree(rt: &ExecutionMetadata, snap: &ExecutionMetadata) -> bool {
    if rt.runtime() != snap.runtime()
        || rt.guest() != snap.guest()
        || rt.state_format() != snap.state_format()
        || !execution_components_compatible(rt, snap)
    {
        return false;
    }
    if rt.environment() == snap.environment() {
        return true;
    }
    match (rt.environment(), snap.environment()) {
        (Some(_), None) => {
            local_restore_compatibility(rt, snap) == LocalRestoreCompatibility::Compatible
        }
        (None, Some(_)) => {
            local_restore_compatibility(snap, rt) == LocalRestoreCompatibility::Compatible
        }
        _ => false,
    }
}

fn superseded_error(
    sandbox: &SandboxRow,
    producer: &ExecutionMetadata,
    saved: &ExecutionMetadata,
) -> Status {
    Status::failed_precondition(format!(
        "checkpoint execution ({:?}) was superseded by sandbox {} binding ({:?})",
        producer.environment(),
        sandbox.id,
        saved.environment(),
    ))
}

const SUPERSESSION_NODE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

fn is_transient_node_status(status: &Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Aborted
            | tonic::Code::ResourceExhausted
            | tonic::Code::Cancelled
            | tonic::Code::Unknown
            | tonic::Code::Internal
    )
}

async fn resolve_environment_definition(
    client: &mut pplx_space_node_mgr_client::NodeManagerGrpcClient,
    local_catalog: Option<&[pplx_space_node_runtime_core::catalog::CompiledEnvironment]>,
    exec: &ExecutionMetadata,
) -> Result<Option<pplx_space_execution_common::environment::EnvironmentDefinition>, Status> {
    if let Some(catalog) = local_catalog
        && let Some(entry) =
            pplx_space_node_runtime_core::catalog::CompiledEnvironment::of_execution(catalog, exec)
    {
        return Ok(Some(entry.definition().clone()));
    }
    let Some(reference) = exec.environment() else {
        return Ok(None);
    };
    let boot = match exec.components() {
        [c] if c.kind == pplx_space_execution_spec::ArtifactComponentKind::Kernel => Some(c),
        _ => None,
    };
    match crate::service::environment_selection::resolve_exact(client, reference, boot).await {
        Ok(selected) => Ok(Some(selected.definition)),
        Err(status) if is_transient_node_status(&status) => Err(status),
        Err(_) => Ok(None),
    }
}

/// Check local catalog first; returns `Ok(true)` if decided compatible,
/// `Ok(false)` if unknown locally, or `Err(FailedPrecondition)` if superseded.
fn check_local_supersession(
    sandbox: &SandboxRow,
    producer: &ExecutionMetadata,
) -> Result<bool, Status> {
    let Some(saved) = sandbox.execution_metadata.as_ref() else {
        return Ok(true);
    };
    match local_restore_compatibility(producer, saved) {
        LocalRestoreCompatibility::Compatible => Ok(true),
        LocalRestoreCompatibility::Incompatible => Err(superseded_error(sandbox, producer, saved)),
        LocalRestoreCompatibility::UnknownToLocalCatalog => Ok(false),
    }
}

fn selected_consumer_matches_saved(sel: &ExecutionMetadata, saved: &ExecutionMetadata) -> bool {
    sel.environment() == saved.environment()
        && sel.runtime().kind == saved.runtime().kind
        && sel.guest() == saved.guest()
        && state_format_restore_compatible(sel, saved)
        && execution_components_compatible(sel, saved)
}

/// Refuse a checkpoint whose `producer` execution is restore-incompatible with
/// `sandbox.execution_metadata`, consulting node-manager via `client` only when
/// an environment is unknown to this binary's compiled catalog. Callers that
/// already resolved a `Restore` consumer can pass `selected_consumer` to avoid
/// a duplicate RPC. Transient node failures surface as retryable statuses
/// rather than permanent refusals.
pub(in crate::service) async fn refuse_superseded_execution_with_client(
    client: &mut pplx_space_node_mgr_client::NodeManagerGrpcClient,
    sandbox: &SandboxRow,
    producer: &ExecutionMetadata,
    selected_consumer: Option<&ExecutionMetadata>,
) -> Result<(), Status> {
    let Some(saved) = sandbox.execution_metadata.as_ref() else {
        return Ok(());
    };
    if check_local_supersession(sandbox, producer)? {
        if let Some(sel) = selected_consumer
            && !selected_consumer_matches_saved(sel, saved)
            && local_restore_compatibility(sel, saved) == LocalRestoreCompatibility::Incompatible
        {
            return Err(superseded_error(sandbox, sel, saved));
        }
        return Ok(());
    }
    if let Some(sel) = selected_consumer {
        if selected_consumer_matches_saved(sel, saved) {
            return Ok(());
        }
    } else {
        match crate::service::environment_selection::select_with_client(
            client,
            producer,
            pplx_space_node_mgr_client::proto::ExecutionEnvironmentSelection::Restore,
        )
        .await
        {
            Ok(sel) if selected_consumer_matches_saved(&sel, saved) => return Ok(()),
            Err(status) if is_transient_node_status(&status) => return Err(status),
            _ => {}
        }
    }
    let local_catalog =
        pplx_space_node_runtime_core::catalog::CompiledEnvironment::cached_for_architecture(
            producer.guest().architecture,
        )
        .ok();
    let src_def = resolve_environment_definition(client, local_catalog, producer).await?;
    let cand_def = resolve_environment_definition(client, local_catalog, saved).await?;
    if let (Some(src), Some(cand)) = (src_def, cand_def)
        && definitions_restore_compatible(&src, producer, &cand, saved)
    {
        return Ok(());
    }
    Err(superseded_error(sandbox, producer, saved))
}

pub(in crate::service) async fn refuse_superseded_execution_with_node(
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    sandbox: &SandboxRow,
    producer: &ExecutionMetadata,
) -> Result<(), Status> {
    if check_local_supersession(sandbox, producer)? {
        return Ok(());
    }
    let lookup = async {
        let mut client = crate::service::tail_support::connect_node(node_manager)
            .await
            .map_err(|e| {
                Status::unavailable(format!(
                    "cannot verify checkpoint compatibility for sandbox {}: {e}",
                    sandbox.id
                ))
            })?;
        refuse_superseded_execution_with_client(&mut client, sandbox, producer, None).await
    };
    tokio::time::timeout(SUPERSESSION_NODE_TIMEOUT, lookup)
        .await
        .map_err(|_| {
            Status::deadline_exceeded(format!(
                "timed out verifying checkpoint compatibility for sandbox {}",
                sandbox.id
            ))
        })?
}

async fn read_checkpoint_producer_async(
    sandbox_id: &str,
    snapshot_dir: &Path,
    source: CheckpointSidecarSource,
) -> Result<ExecutionMetadata, Status> {
    let dir = snapshot_dir.to_path_buf();
    tokio::task::spawn_blocking(move || checkpoint_producer_execution(&dir, source))
        .await
        .map_err(|e| Status::internal(format!("checkpoint sidecar read task failed: {e}")))?
        .map_err(|e| {
            Status::failed_precondition(format!(
                "refusing superseded or unreadable checkpoint for sandbox {sandbox_id}: {e}",
            ))
        })
}

/// Always reads and validates checkpoint sidecars off the async executor so
/// corrupt or conflicting sidecars fail closed even when the row has no
/// execution binding yet; when `enforce_binding` is true and the row carries an
/// execution binding, also refuses superseded checkpoints via `client`.
pub(in crate::service) async fn refuse_superseded_checkpoint_with_client(
    client: &mut pplx_space_node_mgr_client::NodeManagerGrpcClient,
    sandbox: &SandboxRow,
    snapshot_dir: &Path,
    source: CheckpointSidecarSource,
    enforce_binding: bool,
) -> Result<(), Status> {
    let producer = read_checkpoint_producer_async(&sandbox.id, snapshot_dir, source).await?;
    if !enforce_binding || sandbox.execution_metadata.is_none() {
        return Ok(());
    }
    refuse_superseded_execution_with_client(client, sandbox, &producer, None).await
}

pub(in crate::service) async fn refuse_superseded_checkpoint_with_node(
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    sandbox: &SandboxRow,
    snapshot_dir: &Path,
    source: CheckpointSidecarSource,
    enforce_binding: bool,
) -> Result<(), Status> {
    let producer = read_checkpoint_producer_async(&sandbox.id, snapshot_dir, source).await?;
    if !enforce_binding || sandbox.execution_metadata.is_none() {
        return Ok(());
    }
    refuse_superseded_execution_with_node(node_manager, sandbox, &producer).await
}

#[cfg(test)]
mod restore_retention_tests;

#[cfg(test)]
mod superseded_fence_tests;

#[cfg(test)]
pub(in crate::service::runtime_upgrade) mod tests;
