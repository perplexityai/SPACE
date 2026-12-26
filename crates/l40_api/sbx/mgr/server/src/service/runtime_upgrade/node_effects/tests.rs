//! The production effects against a test-served node-manager and a temporary
//! cache root.

use super::*;
use std::path::PathBuf;

use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::service::SandboxManagerServiceOptions;
use crate::state::SandboxStatus;
use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_execution_spec::SnapshotExecutionMetadata;
use pplx_space_node_mgr_client::proto::{
    CreateBtrfsSnapshotResponse, DeleteBtrfsSnapshotResponse, RestoreInstanceSnapshotResponse,
};
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use std::sync::{Arc, Mutex};

pub(in crate::service::runtime_upgrade) struct Fixture {
    _directory: tempfile::TempDir,
    cache: PathBuf,
    pub(in crate::service::runtime_upgrade) _node: ServedNodeManager,
    pub(in crate::service::runtime_upgrade) service: SandboxManagerService,
    pub(in crate::service::runtime_upgrade) sandbox_id: String,
    pub(in crate::service::runtime_upgrade) source: ExecutionMetadata,
    pub(in crate::service::runtime_upgrade) target: ExecutionMetadata,
}

pub(in crate::service::runtime_upgrade) fn environments() -> (ExecutionMetadata, ExecutionMetadata)
{
    let compiled = pplx_space_node_runtime_core::catalog::CompiledEnvironment::for_architecture(
        pplx_space_cpu_arch::Arch::X86_64,
    )
    .unwrap();
    (
        compiled[0].definition().execution_requirements().unwrap(),
        compiled[1].definition().execution_requirements().unwrap(),
    )
}

/// A sandbox in `state` as `insert_test_sandbox` writes it, on an encrypted
/// volume created from a template build named `template_hash`.
fn insert_encrypted_sandbox(
    conn: &crate::db::Connection,
    id: &str,
    state: SandboxStatus,
    template_hash: Option<&str>,
) {
    let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(id.parse().unwrap());
    let user = pplx_space_accounts::SandboxOwner::parse("user").unwrap();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id,
            uuid8: &uuid8,
            state: crate::db::InsertedStatus::try_from(state).unwrap(),
            template: "seed",
            template_hash,
            user: &user,
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: true,
            process_env: &std::collections::BTreeMap::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
}

pub(in crate::service::runtime_upgrade) fn fixture(
    state: impl Into<SandboxStatus>,
    encrypted: bool,
    node: FakeNodeManager,
) -> Fixture {
    fixture_with_template_hash(state, encrypted, node, Some("hash"))
}

/// [`fixture`] for an encrypted sandbox created from the template build
/// `template_hash`, which its create records as the origin of its COW. An
/// unencrypted sandbox keeps `insert_test_sandbox`'s.
pub(in crate::service::runtime_upgrade) fn fixture_with_template_hash(
    state: impl Into<SandboxStatus>,
    encrypted: bool,
    node: FakeNodeManager,
    template_hash: Option<&str>,
) -> Fixture {
    let state = state.into();
    let (source, target) = environments();
    let directory = tempfile::tempdir().unwrap();
    let cache = directory.path().join("cache");
    let conn = crate::db::test_conn();
    let id = SandboxId::new();
    if encrypted {
        insert_encrypted_sandbox(&conn, &id.to_string(), state, template_hash);
    } else {
        crate::db::fixture::insert_test_sandbox(&conn, &id.to_string(), state);
    }
    crate::db::upsert_sandbox_execution_metadata(&conn, &id.to_string(), &source).unwrap();
    let sandbox_dir = cache.join(id.to_string());
    std::fs::create_dir_all(sandbox_dir.join("instance")).unwrap();
    std::fs::write(sandbox_dir.join("instance/rootfs.ext4"), b"disk").unwrap();
    if encrypted {
        std::fs::write(sandbox_dir.join("instance/cow.luks"), b"cow").unwrap();
    }
    std::fs::write(
        sandbox_dir.join("metadata.json"),
        serde_json::to_vec(&SandboxArtifactMetadata::new(
            id,
            source.clone(),
            "seed".parse().unwrap(),
            None,
        ))
        .unwrap(),
    )
    .unwrap();
    if state.is_unowned(SandboxState::Suspended) {
        let checkpoint = sandbox_dir.join("snapshot");
        std::fs::create_dir_all(&checkpoint).unwrap();
        std::fs::write(
            checkpoint.join("runtime.json"),
            serde_json::to_vec(&SnapshotExecutionMetadata::new(source.clone()).unwrap()).unwrap(),
        )
        .unwrap();
        std::fs::write(checkpoint.join("vmstate"), b"vmstate").unwrap();
    }
    let node = node.serve();
    let mut service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager: node.connector(),
            create_cache_dir: Some(cache.clone()),
            ..SandboxManagerServiceOptions::for_test()
        },
    );
    // The fixture exercises attempt finality; the switch-off tests turn it
    // off.
    service.runtime_upgrade_attempt_finality = true;
    Fixture {
        _directory: directory,
        cache,
        _node: node,
        service,
        sandbox_id: id.to_string(),
        source,
        target,
    }
}

impl Fixture {
    fn effects(&self) -> NodeRuntimeUpgradeEffects {
        NodeRuntimeUpgradeEffects::for_recovery(self.service.clone())
    }

    pub(in crate::service::runtime_upgrade) fn row(&self) -> SandboxRow {
        self.service.lookup_sandbox(&self.sandbox_id).unwrap()
    }

    /// The sandbox's cache directory.
    pub(in crate::service::runtime_upgrade) fn dir(&self) -> PathBuf {
        self.cache.join(&self.sandbox_id)
    }

    pub(in crate::service::runtime_upgrade) fn write_sidecar(
        &self,
        meta: crate::snapshot_upload::SnapshotMeta,
    ) {
        std::fs::write(
            self.checkpoint().join("snapshot.json"),
            serde_json::to_vec(&meta).unwrap(),
        )
        .unwrap();
    }

    pub(in crate::service::runtime_upgrade) fn checkpoint(&self) -> PathBuf {
        self.cache.join(&self.sandbox_id).join("snapshot")
    }

    /// Fence an upgrade of the sandbox and return its record, as recorded
    /// with `identity` for the checkpoint directory.
    fn record(&self, identity: Option<&str>) -> RuntimeUpgradeRecord {
        crate::db::test_fixtures::fence_runtime_upgrade(
            &self.service.db.lock().unwrap(),
            &self.sandbox_id,
            self.target.environment().unwrap(),
            crate::db::RuntimeUpgradeTargetState::Started,
            identity,
        )
    }

    /// Leave the suspended sandbox unpinned while the catalog keeps the
    /// checkpoint's row: the auto-lifecycle Stop drops the pin, and a warm
    /// start's restage returns the row to `suspended` without one. These stand
    /// in for the verified boot that unpins the checkpoint; production refuses
    /// the restage while an upgrade fences the sandbox.
    fn clear_pin(&self) {
        let db = self.service.db.lock().unwrap();
        let stopped = crate::db::stop_suspended_for_auto_lifecycle(&db, &self.sandbox_id).unwrap();
        let crate::db::StateWriteOutcome::Applied { .. } = stopped else {
            panic!("the suspended sandbox must stop: {stopped:?}");
        };
        let restaged = crate::db::restage_for_warm_start(&db, &self.sandbox_id).unwrap();
        let crate::db::StateWriteOutcome::Applied { .. } = restaged else {
            panic!("the stopped sandbox must restage: {restaged:?}");
        };
    }

    pub(in crate::service::runtime_upgrade) fn adopt_checkpoint(&self) -> LocalArtifactId {
        let artifact = LocalArtifactId::new();
        self.adopt_checkpoint_as(artifact);
        artifact
    }

    /// Pin `artifact` as the suspended sandbox's checkpoint.
    pub(in crate::service::runtime_upgrade) fn adopt_checkpoint_as(
        &self,
        artifact: LocalArtifactId,
    ) {
        assert!(
            crate::db::adopt_suspended_local_artifact(
                &self.service.db.lock().unwrap(),
                &self.sandbox_id,
                artifact,
                &self.checkpoint().to_string_lossy(),
            )
            .unwrap()
        );
    }

    fn staged(&self, id: impl std::fmt::Display) -> PathBuf {
        PathBuf::from(crate::local_artifacts::gc_pending_staging_path(
            &self.checkpoint().to_string_lossy(),
            id,
        ))
    }

    /// Wait for the immediate reclaim to remove what retirement handed it.
    async fn reclaimed(&self, path: &Path) {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while path.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} was never reclaimed", path.display()));
    }

    /// Entries in the suspend-garbage lane.
    fn lane_garbage(&self) -> Vec<PathBuf> {
        std::fs::read_dir(self.cache.join(&self.sandbox_id).join("snapshots"))
            .map(|entries| {
                entries
                    .map(|entry| entry.unwrap().path())
                    .filter(|path| {
                        path.file_name()
                            .unwrap()
                            .to_string_lossy()
                            .starts_with(".suspend-gc-pending-")
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

pub(in crate::service::runtime_upgrade) fn recording(
    calls: &Arc<Mutex<Vec<String>>>,
    entry: String,
) {
    calls.lock().unwrap().push(entry);
}

#[tokio::test]
async fn inspection_reads_the_disk_and_the_checkpoint() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let disk = f.effects().inspect_local_disk(&f.row()).await.unwrap();
    assert_eq!(disk.execution, f.source);
    assert_eq!(disk.checkpoint_execution, Some(f.source.clone()));
    let identity = disk.checkpoint_dir_identity.unwrap();
    let metadata = std::fs::metadata(f.checkpoint()).unwrap();
    assert!(
        identity.starts_with(&format!("{}:{}:", metadata.dev(), metadata.ino())),
        "{identity}"
    );

    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let disk = f.effects().inspect_local_disk(&f.row()).await.unwrap();
    assert_eq!(disk.checkpoint_execution, None);
    assert_eq!(disk.checkpoint_dir_identity, None);
}

#[tokio::test]
async fn inspection_refuses_a_sandbox_without_its_local_disk() {
    // A cold start without the rootfs would boot a fresh template clone.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    std::fs::remove_file(f.cache.join(&f.sandbox_id).join("instance/rootfs.ext4")).unwrap();
    let Refusal::Final(error) = f.effects().inspect_local_disk(&f.row()).await.unwrap_err() else {
        panic!("a missing rootfs is final for the pod");
    };
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("rootfs"), "{error}");
    // And one the rollback of its preserved copy restores: a non-empty
    // regular file, not followed through a link.
    let rootfs = f.cache.join(&f.sandbox_id).join("instance/rootfs.ext4");
    let elsewhere = f.cache.join("plaintext-elsewhere.ext4");
    std::fs::write(&elsewhere, b"disk").unwrap();
    for unrestorable in ["empty", "directory", "link"] {
        match unrestorable {
            "empty" => std::fs::write(&rootfs, b"").unwrap(),
            "directory" => std::fs::create_dir(&rootfs).unwrap(),
            _ => std::os::unix::fs::symlink(&elsewhere, &rootfs).unwrap(),
        }
        let error = f
            .effects()
            .inspect_local_disk(&f.row())
            .await
            .unwrap_err()
            .into_status();
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{unrestorable}: {error}"
        );
        assert!(
            error
                .message()
                .contains("rootfs.ext4 is empty or not a regular file"),
            "{unrestorable}: {error}"
        );
        if rootfs.is_dir() && !rootfs.is_symlink() {
            std::fs::remove_dir(&rootfs).unwrap();
        } else {
            std::fs::remove_file(&rootfs).unwrap();
        }
    }
    std::fs::write(&rootfs, b"disk").unwrap();
    f.effects().inspect_local_disk(&f.row()).await.unwrap();

    // An encrypted sandbox needs its COW too.
    let f = fixture(SandboxState::Suspended, true, FakeNodeManager::default());
    f.effects().inspect_local_disk(&f.row()).await.unwrap();
    std::fs::remove_file(f.cache.join(&f.sandbox_id).join("instance/cow.luks")).unwrap();
    // Retryable: finishing a checkpoint staged here lays the COW down once
    // the staged-checkpoint switch is on, so a retry may find it.
    let Refusal::Retry(error) = f.effects().inspect_local_disk(&f.row()).await.unwrap_err() else {
        panic!("a missing COW may be laid down for a retry");
    };
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("COW"), "{error}");
}

/// The sidecar of a suspend checkpoint of `f`'s sandbox, naming `artifact`.
pub(in crate::service::runtime_upgrade) fn checkpoint_sidecar(
    f: &Fixture,
    encrypted: bool,
    artifact: Option<LocalArtifactId>,
) -> crate::snapshot_upload::SnapshotMeta {
    crate::snapshot_upload::SnapshotMeta {
        version: crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
        execution: Some(SnapshotExecutionMetadata::new(f.source.clone()).unwrap()),
        sandbox_id: f.sandbox_id.clone(),
        size_bytes: 900,
        rootfs_size_bytes: None,
        created_at: "2026-11-09T00:00:00Z".to_string(),
        source: crate::snapshot_upload::SnapshotSource {
            runtime: "fc".to_string(),
            runtime_version: None,
            state_format_version: None,
            template_id: "seed".to_string(),
            content_hash: Some(DIGEST.to_string()),
            rootfs_size_mib: None,
            rootfs_version: None,
            kernel_version: None,
            kernel_digest: None,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
        },
        sandbox: None,
        rootfs_diff_format: None,
        rootfs_send_source_id: None,
        encrypted,
        rootfs_encryption_source: None,
        local_artifact_id: artifact,
        artifact_kind: Some(pplx_space_snapshot_model::ArtifactKind::Full),
        artifact_origin: Some(pplx_space_snapshot_model::ArtifactOrigin::Suspend),
        artifact_snapshot_name: None,
    }
}

/// A template digest that parses, naming the bytes an encrypted COW was
/// written over.
pub(in crate::service::runtime_upgrade) const DIGEST: &str =
    "sha256:5e0f1d2c3b4a59687766554433221100ffeeddccbbaa99887766554433221100";

/// A node-manager answering `GetCloneCapabilities` with or without
/// `staged_checkpoint_disk`.
pub(in crate::service::runtime_upgrade) fn node_restoring_cow_only_copies(
    supported: bool,
) -> FakeNodeManager {
    FakeNodeManager::default().unary(
        "GetCloneCapabilities",
        move |_: pplx_space_node_mgr_client::proto::CloneCapabilitiesRequest| {
            Ok(
                pplx_space_node_mgr_client::proto::CloneCapabilitiesResponse {
                    prepared_clone_disposal: false,
                    staged_checkpoint_disk: supported,
                    attempt_disk_launch: false,
                    attempt_disk_launch_enabled: false,
                },
            )
        },
    )
}

/// In a mixed-version rollout, an encrypted copy without its rootfs is
/// refused before the fence by a node-manager that can't restore one, as it
/// is by one older than `GetCloneCapabilities`. A copy with its rootfs needs
/// no such node-manager and asks nothing.
#[tokio::test]
async fn a_cow_only_copy_needs_a_node_manager_that_restores_one() {
    for node in [
        node_restoring_cow_only_copies(false),
        FakeNodeManager::default(),
    ] {
        let mut f = fixture_with_template_hash(SandboxState::Suspended, true, node, Some(DIGEST));
        f.service.staged_checkpoint_disk = true;
        f.effects().inspect_local_disk(&f.row()).await.unwrap();
        assert!(f._node.calls().is_empty(), "{:?}", f._node.calls());

        std::fs::remove_file(f.cache.join(&f.sandbox_id).join("instance/rootfs.ext4")).unwrap();
        let error = f
            .effects()
            .inspect_local_disk(&f.row())
            .await
            .unwrap_err()
            .into_status();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(
            error.message().contains("roll node-manager out first"),
            "{error}"
        );
        assert_eq!(f._node.calls(), ["GetCloneCapabilities"]);
    }
}

/// With the switch off, an encrypted copy without its rootfs is refused as
/// it was before the switch existed, even by a node-manager that restores
/// one, so a copy an earlier upgrade finished starts no new upgrade once the
/// switch is turned off ahead of a node-manager downgrade.
#[tokio::test]
async fn the_switch_off_refuses_a_cow_only_copy() {
    let f = fixture_with_template_hash(
        SandboxState::Suspended,
        true,
        node_restoring_cow_only_copies(true),
        Some(DIGEST),
    );
    assert!(!f.service.staged_checkpoint_disk);
    std::fs::remove_file(f.cache.join(&f.sandbox_id).join("instance/rootfs.ext4")).unwrap();
    let error = f
        .effects()
        .inspect_local_disk(&f.row())
        .await
        .unwrap_err()
        .into_status();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        error
            .message()
            .contains(crate::service::STAGED_CHECKPOINT_DISK_ENV),
        "{error}"
    );
    assert!(f._node.calls().is_empty(), "{:?}", f._node.calls());
}

#[tokio::test]
async fn an_encrypted_sandbox_needs_its_cow_and_a_template_digest_for_its_origin() {
    // Its writes are all in the COW, over the template's rootfs, which the
    // cold start clones when the instance has none, as a staged checkpoint's
    // instance doesn't.
    let mut f = fixture_with_template_hash(
        SandboxState::Suspended,
        true,
        node_restoring_cow_only_copies(true),
        Some(DIGEST),
    );
    f.service.staged_checkpoint_disk = true;
    // The sandbox's row as a create from the template build `digest` records
    // it; the inspection reads the digest only from the row it is handed.
    let row = |digest: Option<&str>| SandboxRow {
        template_hash: digest.map(str::to_owned),
        ..f.row()
    };
    std::fs::remove_file(f.cache.join(&f.sandbox_id).join("instance/rootfs.ext4")).unwrap();
    f.effects().inspect_local_disk(&f.row()).await.unwrap();

    // One that doesn't parse names nothing either.
    let error = f
        .effects()
        .inspect_local_disk(&row(Some("not a digest")))
        .await
        .unwrap_err()
        .into_status();
    assert!(error.message().contains("template digest"), "{error}");

    // Without a digest, nothing names the bytes the COW was written over.
    let error = f
        .effects()
        .inspect_local_disk(&row(None))
        .await
        .unwrap_err()
        .into_status();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("template digest"), "{error}");

    // An origin on disk needs no digest, but must be one the rollback of the
    // preserved copy restores: not empty, and not a link to a file.
    let rootfs = f.cache.join(&f.sandbox_id).join("instance/rootfs.ext4");
    for digest in [None, Some(DIGEST)] {
        std::fs::write(&rootfs, b"").unwrap();
        let error = f
            .effects()
            .inspect_local_disk(&row(digest))
            .await
            .unwrap_err()
            .into_status();
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(error.message().contains("rootfs.ext4"), "{error}");
        assert!(
            error.message().contains("empty or not a regular file"),
            "{error}"
        );
    }
    let elsewhere = f.cache.join("elsewhere.ext4");
    std::fs::write(&elsewhere, b"disk").unwrap();
    std::fs::remove_file(&rootfs).unwrap();
    std::os::unix::fs::symlink(&elsewhere, &rootfs).unwrap();
    let error = f
        .effects()
        .inspect_local_disk(&f.row())
        .await
        .unwrap_err()
        .into_status();
    assert!(
        error.message().contains("empty or not a regular file"),
        "{error}"
    );
    std::fs::remove_file(&rootfs).unwrap();
    std::fs::write(&rootfs, b"disk").unwrap();
    f.effects().inspect_local_disk(&row(None)).await.unwrap();

    // The COW must be a non-empty regular file, as the rollback of a
    // preserved copy without the rootfs requires: not empty, and not a link
    // to one that isn't.
    let cow = f.cache.join(&f.sandbox_id).join("instance/cow.luks");
    std::fs::write(&cow, b"").unwrap();
    let error = f
        .effects()
        .inspect_local_disk(&row(None))
        .await
        .unwrap_err()
        .into_status();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        error.message().contains("empty or not a regular file"),
        "{error}"
    );
    let target = f.cache.join("elsewhere.luks");
    std::fs::write(&target, b"cow").unwrap();
    std::fs::remove_file(&cow).unwrap();
    std::os::unix::fs::symlink(&target, &cow).unwrap();
    let error = f
        .effects()
        .inspect_local_disk(&row(None))
        .await
        .unwrap_err()
        .into_status();
    assert!(
        error.message().contains("empty or not a regular file"),
        "{error}"
    );
}

/// A required file whose path can't be checked, here because a file sits
/// where its parent directory belongs, may be checkable on a retry, so the
/// refusal is a retry; one that's absent is final.
#[test]
fn a_required_file_that_cant_be_checked_is_a_retry() {
    let directory = tempfile::tempdir().unwrap();
    let not_a_directory = directory.path().join("instance");
    std::fs::write(&not_a_directory, b"").unwrap();
    let Refusal::Retry(error) =
        required_file(&not_a_directory.join("rootfs.ext4"), "rootfs").unwrap_err()
    else {
        panic!("a path that can't be checked is not final for the pod");
    };
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");

    let Refusal::Final(_) =
        required_file(&directory.path().join("rootfs.ext4"), "rootfs").unwrap_err()
    else {
        panic!("an absent file is final for the pod");
    };
}

/// Runtime metadata that can't be read, here a directory where the file
/// belongs, may be readable on a retry, so its refusal is a retry; metadata
/// that reads but doesn't parse answers every retry the same way and is
/// final. Both answer `FAILED_PRECONDITION`.
#[tokio::test]
async fn inspection_retries_metadata_it_cant_read_and_refuses_metadata_it_cant_parse() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let metadata = f.cache.join(&f.sandbox_id).join("metadata.json");
    let _ = std::fs::remove_file(&metadata);
    std::fs::create_dir(&metadata).unwrap();
    let Refusal::Retry(error) = f.effects().inspect_local_disk(&f.row()).await.unwrap_err() else {
        panic!("unreadable metadata is not final for the pod");
    };
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");

    std::fs::remove_dir(&metadata).unwrap();
    std::fs::write(&metadata, b"not json").unwrap();
    let Refusal::Final(error) = f.effects().inspect_local_disk(&f.row()).await.unwrap_err() else {
        panic!("unparseable metadata is final for the pod");
    };
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
}

#[tokio::test]
async fn the_preserved_copy_is_read_only_and_replaces_a_stale_one() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (deleted, created, restored) = (calls.clone(), calls.clone(), calls.clone());
    let node = FakeNodeManager::default()
        .unary(
            "DeleteBtrfsSnapshot",
            move |request: DeleteBtrfsSnapshotRequest| {
                recording(&deleted, format!("delete {}", request.snapshot_name));
                Err::<DeleteBtrfsSnapshotResponse, _>(Status::not_found("absent"))
            },
        )
        .unary(
            "CreateBtrfsSnapshot",
            move |request: CreateBtrfsSnapshotRequest| {
                assert!(!request.writable);
                recording(&created, format!("create {}", request.snapshot_name));
                Ok(CreateBtrfsSnapshotResponse {})
            },
        )
        .unary(
            "RestoreInstanceSnapshot",
            move |request: RestoreInstanceSnapshotRequest| {
                recording(&restored, format!("restore {}", request.snapshot_name));
                Ok(RestoreInstanceSnapshotResponse {})
            },
        );
    let f = fixture(SandboxState::Stopped, false, node);
    let effects = f.effects();
    let metadata = f.cache.join(&f.sandbox_id).join("metadata.json");
    let original = std::fs::read(&metadata).unwrap();

    effects
        .preserve_disk(&f.sandbox_id, "d-operation-runtime-upgrade-x")
        .await
        .unwrap();
    // The boot rewrites the disk's record of its execution, outside the
    // instance the copy holds.
    std::fs::write(&metadata, b"{\"written\": \"by the new boot\"}").unwrap();
    effects
        .restore_disk(&f.sandbox_id, "d-operation-runtime-upgrade-x")
        .await
        .unwrap();
    assert_eq!(std::fs::read(&metadata).unwrap(), original);
    // An absent copy is already discarded.
    effects
        .discard_disk(&f.sandbox_id, "d-operation-runtime-upgrade-x")
        .await
        .unwrap();

    assert_eq!(
        *calls.lock().unwrap(),
        [
            "delete d-operation-runtime-upgrade-x",
            "create d-operation-runtime-upgrade-x",
            "restore d-operation-runtime-upgrade-x",
            "delete d-operation-runtime-upgrade-x",
        ]
    );
    // Nothing of the preserved copy is left beside the sandbox.
    let left: Vec<_> = std::fs::read_dir(f.cache.join(&f.sandbox_id))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().contains("runtime-upgrade"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test]
async fn a_failed_discard_is_reported() {
    let node =
        FakeNodeManager::default().unary("DeleteBtrfsSnapshot", |_: DeleteBtrfsSnapshotRequest| {
            Err::<DeleteBtrfsSnapshotResponse, _>(Status::internal("btrfs is unhappy"))
        });
    let f = fixture(SandboxState::Stopped, false, node);
    let error = f
        .effects()
        .discard_disk(&f.sandbox_id, "d-operation-runtime-upgrade-x")
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
}

#[tokio::test]
async fn recovery_never_starts_or_stops_a_sandbox() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let effects = f.effects();
    let operation_id = RuntimeUpgradeOperationId::from_uuid(uuid::Uuid::now_v7());
    assert_eq!(
        effects
            .cold_boot(operation_id, StartRequest::default())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(
        effects
            .stop(&f.sandbox_id, SandboxActivationAttemptId::new())
            .await
            .unwrap_err()
            .code(),
        tonic::Code::FailedPrecondition
    );
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Stopped));
}

/// Suspend, then stop: the stop drops the pin but leaves the checkpoint, which
/// a warm start would load over the disk the upgrade's boot writes.
fn stop_after_suspend(f: &Fixture) {
    let stopped =
        crate::db::stop_suspended_for_auto_lifecycle(&f.service.db.lock().unwrap(), &f.sandbox_id)
            .unwrap();
    let crate::db::StateWriteOutcome::Applied { .. } = stopped else {
        panic!("the suspended sandbox must stop: {stopped:?}");
    };
}

#[tokio::test]
async fn a_stopped_sandbox_that_kept_its_checkpoint_has_it_retired() {
    // Catalogued, as suspend publishes it, and a legacy uncatalogued one.
    for catalogued in [true, false] {
        let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
        let artifact = catalogued.then(|| f.adopt_checkpoint());
        stop_after_suspend(&f);
        let disk = f.effects().inspect_local_disk(&f.row()).await.unwrap();
        assert!(
            disk.checkpoint_dir_identity.is_some(),
            "catalogued {catalogued}"
        );
        assert_eq!(disk.checkpoint_execution, None);
        let record = f.record(disk.checkpoint_dir_identity.as_deref());
        assert_eq!(record.source_state, SandboxState::Stopped);

        f.effects().retire_checkpoint(&record).await.unwrap();

        assert!(!f.checkpoint().exists(), "catalogued {catalogued}");
        match artifact {
            Some(artifact) => f.reclaimed(&f.staged(artifact)).await,
            None => assert_eq!(f.lane_garbage().len(), 1),
        }
    }
}

#[tokio::test]
async fn retirement_moves_the_pinned_checkpoint_to_gc_staging_and_drops_its_row() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let artifact = f.adopt_checkpoint();
    let record = f.record(None);
    assert_eq!(record.checkpoint_artifact_id, Some(artifact));

    // While the sandbox still pins it, the checkpoint stays.
    let error = f.effects().retire_checkpoint(&record).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(f.checkpoint().join("vmstate").exists());

    f.clear_pin();
    f.effects().retire_checkpoint(&record).await.unwrap();

    assert!(!f.checkpoint().exists());
    assert!(
        crate::db::read::local_artifact(
            &f.service.db.lock().unwrap(),
            crate::db::read::LocalArtifactKey::Id(artifact)
        )
        .unwrap()
        .is_none()
    );
    f.reclaimed(&f.staged(artifact)).await;
    // Retiring again finds nothing left to retire.
    f.effects().retire_checkpoint(&record).await.unwrap();
}

#[tokio::test]
async fn retirement_never_takes_a_newer_checkpoint() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let old = f.adopt_checkpoint();
    let record = f.record(None);
    // The upgraded sandbox suspended again before the retirement ran: its
    // publication replaces the old row with a new artifact at the same path.
    let newer = LocalArtifactId::new();
    {
        let db = f.service.db.lock().unwrap();
        // Suspended again with a newer checkpoint. The generic writer's restore
        // and suspend edges stand in for the verified boot and the later suspend;
        // production refuses them while the upgrade fences the sandbox, but the
        // row they leave is the one the retirement reads.
        for edge in [
            &crate::db::edges::RESTORE_BEGIN,
            &crate::db::edges::RESTORE_COMPLETE_PAUSED,
            &crate::db::edges::SUSPEND_BEGIN,
        ] {
            crate::db::test_fixtures::state_write_fixtures::apply_edge(&db, &f.sandbox_id, edge);
        }
        crate::db::pin_suspended_artifact_for_cleanup(
            &db,
            &f.sandbox_id,
            newer,
            &f.checkpoint().to_string_lossy(),
        )
        .unwrap();
    }
    assert_ne!(newer, old);

    f.effects().retire_checkpoint(&record).await.unwrap();

    assert!(f.checkpoint().join("vmstate").exists());
    assert!(!f.staged(old).exists());
    assert!(
        crate::db::read::local_artifact(
            &f.service.db.lock().unwrap(),
            crate::db::read::LocalArtifactKey::Id(newer)
        )
        .unwrap()
        .is_some()
    );
}

#[tokio::test]
async fn retirement_refuses_bytes_another_row_also_claims() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    f.adopt_checkpoint();
    let record = f.record(None);
    f.clear_pin();
    // Adoption records a second row at the same path without removing the
    // first: the bytes are no longer identifiably the old checkpoint's.
    f.adopt_checkpoint();
    f.clear_pin();

    let error = f.effects().retire_checkpoint(&record).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(f.checkpoint().join("vmstate").exists());
}

#[tokio::test]
async fn retirement_of_an_uncatalogued_checkpoint_matches_its_directory() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let identity = f
        .effects()
        .inspect_local_disk(&f.row())
        .await
        .unwrap()
        .checkpoint_dir_identity;
    let record = f.record(identity.as_deref());
    assert_eq!(record.checkpoint_artifact_id, None);

    // A different directory now holds the path: leave it.
    let replaced = f.cache.join(&f.sandbox_id).join("snapshot.replaced");
    std::fs::rename(f.checkpoint(), &replaced).unwrap();
    std::fs::create_dir(f.checkpoint()).unwrap();
    f.effects().retire_checkpoint(&record).await.unwrap();
    assert!(f.checkpoint().exists());
    assert!(f.lane_garbage().is_empty());

    // The directory the upgrade saw is retired through the suspend-garbage
    // lane, whose sweep owns whatever the immediate reclaim leaves.
    std::fs::remove_dir(f.checkpoint()).unwrap();
    std::fs::rename(&replaced, f.checkpoint()).unwrap();
    f.effects().retire_checkpoint(&record).await.unwrap();
    assert!(!f.checkpoint().exists());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !f.lane_garbage().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_checkpoint_catalogued_after_the_fence_is_retired_through_its_row() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let identity = f
        .effects()
        .inspect_local_disk(&f.row())
        .await
        .unwrap()
        .checkpoint_dir_identity;
    let record = f.record(identity.as_deref());
    assert_eq!(record.checkpoint_artifact_id, None);
    // The directory the upgrade saw was catalogued after the fence.
    let artifact = f.adopt_checkpoint();
    f.clear_pin();

    f.effects().retire_checkpoint(&record).await.unwrap();

    assert!(!f.checkpoint().exists());
    assert!(f.lane_garbage().is_empty());
    assert!(
        crate::db::read::local_artifact(
            &f.service.db.lock().unwrap(),
            crate::db::read::LocalArtifactKey::Id(artifact)
        )
        .unwrap()
        .is_none()
    );
    f.reclaimed(&f.staged(artifact)).await;
}

#[tokio::test]
async fn an_uncatalogued_checkpoint_two_rows_now_claim_is_refused() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let identity = f
        .effects()
        .inspect_local_disk(&f.row())
        .await
        .unwrap()
        .checkpoint_dir_identity;
    let record = f.record(identity.as_deref());
    f.adopt_checkpoint();
    f.clear_pin();
    f.adopt_checkpoint();
    f.clear_pin();

    let error = f.effects().retire_checkpoint(&record).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(f.checkpoint().join("vmstate").exists());
}

#[tokio::test(start_paused = true)]
async fn retirement_gives_up_on_busy_artifacts_rather_than_waiting() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    f.adopt_checkpoint();
    let record = f.record(None);
    f.clear_pin();
    let _busy = f
        .service
        .write_gate
        .lock_for_read(&f.sandbox_id, crate::service::write_gate::Reader::Test)
        .await;

    let error = f.effects().retire_checkpoint(&record).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert!(f.checkpoint().join("vmstate").exists());
}

/// A failed upgrade's restore of a suspended sandbox's disk gives up on its
/// busy artifacts as retirement does, so one busy sandbox can't stall the
/// recovery pass, which retries it.
#[tokio::test(start_paused = true)]
async fn a_rollbacks_restore_gives_up_on_busy_artifacts_rather_than_waiting() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let busy = f
        .service
        .write_gate
        .lock_for_read(&f.sandbox_id, crate::service::write_gate::Reader::Test)
        .await;

    let error = match f
        .effects()
        .exclude_disk_mutations_to_restore(&f.sandbox_id)
        .await
    {
        Ok(_) => panic!("the restore took busy artifacts"),
        Err(error) => error,
    };
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");

    drop(busy);
    f.effects()
        .exclude_disk_mutations_to_restore(&f.sandbox_id)
        .await
        .map_err(|error| error.to_string())
        .expect("free artifacts are taken");
}

#[tokio::test]
async fn a_stopped_sandbox_has_no_checkpoint_to_retire() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let record = f.record(None);
    f.effects().retire_checkpoint(&record).await.unwrap();
    assert!(f.lane_garbage().is_empty());
}

/// The node execution the fixture's sandbox row carries: the request
/// identity its insert recorded.
pub(in crate::service::runtime_upgrade) fn node_execution(
    f: &Fixture,
) -> SandboxActivationAttemptId {
    f.row()
        .node_execution_id
        .expect("an inserted row carries a node execution")
}

/// The user's Stop and Start of the started fixture sandbox, which replace its
/// node execution. Returns the new one.
fn stop_and_start(f: &Fixture) -> SandboxActivationAttemptId {
    {
        let db = f.service.db.lock().unwrap();
        crate::db::test_fixtures::state_write_fixtures::stop(&db, &f.sandbox_id);
        let episode = crate::db::test_fixtures::begin_activation(
            &db,
            &f.sandbox_id,
            SandboxState::Stopped,
            crate::db::ActivationKind::ColdStart,
            None,
            None,
        )
        .unwrap()
        .expect("the stopped sandbox must admit a start");
        crate::db::mark_start_succeeded(&db, &f.sandbox_id, Some(episode.id))
            .unwrap()
            .then_some(())
            .expect("the start must complete");
    }
    node_execution(f)
}

/// The race the stop guard closes: the upgrade sees its boot's execution
/// running and decides to stop it, then the user stops the sandbox and starts
/// it again before the stop is admitted. The stop must leave the user's new
/// execution alone.
#[tokio::test]
async fn the_upgrade_never_stops_an_execution_started_after_its_check() {
    let f = fixture(SandboxState::Started, false, FakeNodeManager::default());
    let boot = node_execution(&f);
    let effects = NodeRuntimeUpgradeEffects::for_caller(
        f.service.clone(),
        tonic::metadata::MetadataMap::new(),
        tonic::Extensions::new(),
    );
    // The orchestrator's check passed against the boot's execution; then the
    // user's stop and start replace it.
    let replacement = stop_and_start(&f);

    effects.stop(&f.sandbox_id, boot).await.unwrap();

    let row = f.row();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Started));
    assert_eq!(row.node_execution_id, Some(replacement));
    assert!(
        !crate::db::read::sandbox_view(&f.service.db.lock().unwrap(), &f.sandbox_id)
            .cleanup_episode()
            .present()
            .unwrap()
    );
}

/// The guard admits the stop of the boot's own execution, running or paused,
/// and nothing else.
#[tokio::test]
async fn the_stop_is_admitted_only_for_the_boots_execution() {
    for state in [SandboxState::Started, SandboxState::Paused] {
        let f = fixture(state, false, FakeNodeManager::default());
        let boot = node_execution(&f);
        let sandbox_id: pplx_space_sandbox_model::SandboxId = f.sandbox_id.parse().unwrap();

        let refused = f
            .service
            .admit_stop_for_activation(sandbox_id, state, SandboxActivationAttemptId::new())
            .await
            .err()
            .expect("another execution's stop must be refused")
            .into_status();
        assert_eq!(refused.code(), tonic::Code::Aborted, "{state}: {refused}");
        assert_eq!(f.row().state, SandboxStatus::from(state));

        let admitted = f
            .service
            .admit_stop_for_activation(sandbox_id, state, boot)
            .await;
        assert!(admitted.is_ok(), "{state}");
        assert_eq!(
            f.row().state,
            SandboxStatus::from(SandboxState::Stopping),
            "{state}"
        );
    }
}

/// The user suspended the boot's execution between the upgrade's check and
/// its stop: the execution is the same, but it is at rest, so the stop leaves
/// it alone.
#[tokio::test]
async fn the_stop_leaves_the_boots_execution_alone_once_it_is_at_rest() {
    for state in [SandboxState::Suspended, SandboxState::Stopped] {
        let f = fixture(state, false, FakeNodeManager::default());
        let boot = node_execution(&f);
        let sandbox_id: pplx_space_sandbox_model::SandboxId = f.sandbox_id.parse().unwrap();

        let refused = f
            .service
            .admit_stop_for_activation(sandbox_id, state, boot)
            .await
            .err()
            .expect("an execution at rest must not be stopped")
            .into_status();
        assert_eq!(refused.code(), tonic::Code::Aborted, "{state}: {refused}");

        assert!(
            !f.service
                .stop_activation(&f.sandbox_id, boot)
                .await
                .unwrap(),
            "{state}"
        );
        assert_eq!(f.row().state, SandboxStatus::from(state));
    }
}

/// The execution check runs only in a persisted cleanup claim, so a stop
/// whose claim can't open its transaction refuses rather than fall back to
/// unpersisted cleanup.
#[tokio::test]
async fn a_stop_that_cant_open_its_claim_is_refused() {
    let f = fixture(SandboxState::Started, false, FakeNodeManager::default());
    let boot = node_execution(&f);
    let sandbox_id: pplx_space_sandbox_model::SandboxId = f.sandbox_id.parse().unwrap();
    // A transaction left open makes the claim's own BEGIN fail.
    f.service.db.lock().unwrap().execute_batch("BEGIN").unwrap();

    let refused = f
        .service
        .admit_stop_for_activation(sandbox_id, SandboxState::Started, boot)
        .await
        .err()
        .expect("a stop that can't check its execution must be refused")
        .into_status();

    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    f.service
        .db
        .lock()
        .unwrap()
        .execute_batch("ROLLBACK")
        .unwrap();
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Started));
}

/// A Wake that carries `upgrade`, shaped as the control plane sends one.
fn upgrade_wake(
    sandbox_id: &str,
    upgrade: Option<crate::proto::WakeRuntimeUpgrade>,
) -> crate::proto::WakeRequest {
    crate::proto::WakeRequest {
        sandbox_id: sandbox_id.to_string(),
        blocking: true,
        start_context: Some(crate::proto::WakeStartContext {
            route_identity: Some(crate::proto::SpaceApiRouteIdentity {
                sandbox_id: Some(sandbox_id.to_string()),
                route_generation: Some(1),
                current_node_id: Some(uuid::Uuid::now_v7().to_string()),
                substrate_kind: crate::proto::SandboxSubstrateKind::Direct as i32,
                ..Default::default()
            }),
            ..Default::default()
        }),
        runtime_upgrade: upgrade,
        ..Default::default()
    }
}

/// The environment the compiled catalog certifies an upgrade edge to from
/// `source`.
pub(in crate::service::runtime_upgrade) fn certified_target(
    source: &ExecutionMetadata,
) -> ExecutionMetadata {
    use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
    let compiled =
        CompiledEnvironment::for_architecture(pplx_space_cpu_arch::Arch::X86_64).unwrap();
    let target = CompiledEnvironment::of_execution(&compiled, source)
        .unwrap()
        .upgrade_targets()[0];
    compiled
        .iter()
        .find(|environment| environment.definition().reference() == target)
        .unwrap()
        .definition()
        .execution_requirements()
        .unwrap()
}

/// What node-manager answers when asked to resolve `target`, so the upgrade
/// gets past selecting its consumer to the cold boot.
pub(in crate::service::runtime_upgrade) fn resolution_of(
    target: &ExecutionMetadata,
) -> pplx_space_node_mgr_client::proto::ResolveExecutionEnvironmentResponse {
    use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
    let compiled =
        CompiledEnvironment::for_architecture(pplx_space_cpu_arch::Arch::X86_64).unwrap();
    let definition = compiled
        .iter()
        .find(|environment| Some(environment.definition().reference()) == target.environment())
        .unwrap()
        .definition()
        .clone();
    let execution = definition
        .bind_execution(definition.execution_requirements().unwrap())
        .unwrap();
    pplx_space_node_mgr_client::proto::ResolveExecutionEnvironmentResponse {
        accepted_selection: 0,
        definition: Some((&definition).into()),
        execution: Some((&execution).into()),
    }
}

fn wake_upgrade_to(
    target: &ExecutionMetadata,
    operation_id: &str,
) -> crate::proto::WakeRuntimeUpgrade {
    crate::proto::WakeRuntimeUpgrade {
        operation_id: operation_id.to_string(),
        target_environment: target.environment().unwrap().to_string(),
        authorization: Some(crate::proto::RuntimeUpgradeAuthorization {
            authorization_id: "environment-block".into(),
            reason: "the source environment is blocked".into(),
            memory_loss: true,
        }),
        checkpoint_local_artifact_id: None,
    }
}

#[tokio::test]
async fn a_wake_carrying_an_upgrade_runs_the_upgrade_instead_of_a_start() {
    // The fake answers the upgrade's disk copy but not its target
    // resolution, so the upgrade fences, preserves the disk under the Wake's
    // operation id and rolls back before booting. That shows the Wake ran
    // the upgrade rather than a plain start, and left the old pair.
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (deleted, created) = (calls.clone(), calls.clone());
    let node = FakeNodeManager::default()
        .unary(
            "DeleteBtrfsSnapshot",
            move |request: DeleteBtrfsSnapshotRequest| {
                recording(&deleted, format!("delete {}", request.snapshot_name));
                Err::<DeleteBtrfsSnapshotResponse, _>(Status::not_found("absent"))
            },
        )
        .unary(
            "CreateBtrfsSnapshot",
            move |request: CreateBtrfsSnapshotRequest| {
                recording(&created, format!("create {}", request.snapshot_name));
                Ok(CreateBtrfsSnapshotResponse {})
            },
        );
    let f = fixture(SandboxState::Stopped, false, node);
    let target = certified_target(&f.source);
    let operation_id = uuid::Uuid::now_v7().to_string();
    let preserved = format!("d-operation-runtime-upgrade-{operation_id}");

    let error = f
        .service
        .wake(crate::service::activation_support::internal_request(
            upgrade_wake(&f.sandbox_id, Some(wake_upgrade_to(&target, &operation_id))),
        ))
        .await
        .expect_err("the harness can't boot a sandbox");

    assert!(error.message().contains("rolled back"), "{error}");
    assert_eq!(
        *calls.lock().unwrap(),
        [
            format!("delete {preserved}"),
            format!("create {preserved}"),
            format!("delete {preserved}"),
        ],
        "{error}"
    );
    // The failed boot left the old pair: stopped, unfenced and bound to the
    // environment it ran under.
    let row = f.row();
    assert_eq!(
        row.state,
        SandboxStatus::from(SandboxState::Stopped),
        "{error}"
    );
    assert_eq!(
        row.execution_metadata
            .as_ref()
            .and_then(ExecutionMetadata::environment),
        f.source.environment()
    );
    assert_eq!(
        crate::db::read::runtime_upgrade_fence(&f.service.db.lock().unwrap(), &f.sandbox_id)
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn a_wake_upgrade_of_a_sandbox_already_on_its_target_wakes_it_as_usual() {
    // Nothing answers the upgrade's node work, so reaching any of it fails
    // the test; a sandbox already on the target goes straight to its start.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    crate::db::upsert_sandbox_execution_metadata(
        &f.service.db.lock().unwrap(),
        &f.sandbox_id,
        &f.target,
    )
    .unwrap();
    let plain = f
        .service
        .wake(crate::service::activation_support::internal_request(
            upgrade_wake(&f.sandbox_id, None),
        ))
        .await
        .expect_err("the harness can't boot a sandbox");
    let upgraded = f
        .service
        .wake(crate::service::activation_support::internal_request(
            upgrade_wake(
                &f.sandbox_id,
                Some(wake_upgrade_to(
                    &f.target,
                    &uuid::Uuid::now_v7().to_string(),
                )),
            ),
        ))
        .await
        .expect_err("the harness can't boot a sandbox");
    assert_eq!(upgraded.code(), plain.code(), "{upgraded} / {plain}");
    assert_eq!(upgraded.message(), plain.message());
    assert!(
        !f._node
            .calls()
            .iter()
            .any(|call| call.contains("BtrfsSnapshot") || call.contains("InstanceSnapshot")),
        "{:?}",
        f._node.calls()
    );
}

/// Record `operation_id` abandoned for `sandbox_id`, as the control plane's
/// `AbandonRuntimeUpgrade` does.
fn abandon(service: &crate::service::SandboxManagerService, sandbox_id: &str, operation_id: &str) {
    assert_eq!(
        crate::db::abandon_runtime_upgrade(
            &service.db.lock().unwrap(),
            sandbox_id,
            operation_id.parse().unwrap(),
        )
        .unwrap(),
        crate::db::AbandonRuntimeUpgrade::Abandoned
    );
}

/// A Wake carrying an upgrade the control plane abandoned on this node is
/// refused, even for a sandbox already on its target, which the Wake would
/// otherwise go on to start.
#[tokio::test]
async fn a_wake_carrying_an_abandoned_upgrade_never_wakes_the_sandbox() {
    // Abandoned for this sandbox, or for another one, which the operation id
    // then doesn't name.
    for (for_this_sandbox, code) in [
        (true, tonic::Code::FailedPrecondition),
        (false, tonic::Code::InvalidArgument),
    ] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        crate::db::upsert_sandbox_execution_metadata(
            &f.service.db.lock().unwrap(),
            &f.sandbox_id,
            &f.target,
        )
        .unwrap();
        let operation_id = uuid::Uuid::now_v7().to_string();
        let abandoned_for = if for_this_sandbox {
            f.sandbox_id.clone()
        } else {
            SandboxId::new().to_string()
        };
        abandon(&f.service, &abandoned_for, &operation_id);

        let error = f
            .service
            .wake(crate::service::activation_support::internal_request(
                upgrade_wake(
                    &f.sandbox_id,
                    Some(wake_upgrade_to(&f.target, &operation_id)),
                ),
            ))
            .await
            .expect_err("an abandoned upgrade is refused");

        assert_eq!(error.code(), code, "{error}");
        assert!(error.message().contains("abandoned"), "{error}");
        assert_eq!(
            f.row().state,
            crate::state::SandboxStatus::from(SandboxState::Stopped)
        );
        assert!(f._node.calls().is_empty(), "{:?}", f._node.calls());
    }
}

/// A Wake carrying an abandoned operation that already retired is refused
/// under the upgrade lock, before the upgrade answers it as a replay: a
/// replay would have the Wake go on to start the sandbox. As in the RPC, one
/// whose identity differs from the operation's is refused as naming another,
/// and one matching it as abandoned.
#[tokio::test]
async fn a_wake_carrying_an_abandoned_retired_upgrade_never_wakes_the_sandbox() {
    use crate::db::RuntimeUpgradePhase as Phase;
    for (authorization_id, code, answered_by) in [
        (
            "environment-block",
            tonic::Code::FailedPrecondition,
            "abandoned",
        ),
        (
            "another-authorization",
            tonic::Code::InvalidArgument,
            "names a different",
        ),
    ] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let operation_id = uuid::Uuid::now_v7().to_string();
        let parsed: crate::db::RuntimeUpgradeOperationId = operation_id.parse().unwrap();
        {
            let db = f.service.db.lock().unwrap();
            // `ObservedSandbox` borrows the row, so the row outlives it here.
            let row = crate::db::get_sandbox(&db, &f.sandbox_id).unwrap().unwrap();
            // The Wake's own upgrade names "environment-block", so only the
            // first case is this operation's replay.
            let begun = crate::db::begin_runtime_upgrade(
                &db,
                crate::db::NewRuntimeUpgrade {
                    operation_id: parsed,
                    sandbox_id: &f.sandbox_id,
                    observed: crate::db::ObservedSandbox::of(&row),
                    target_environment: f.target.environment().unwrap(),
                    target_state: crate::db::RuntimeUpgradeTargetState::Started,
                    authorization: &crate::db::RuntimeUpgradeAuthorization {
                        id: authorization_id.to_string(),
                        reason: "the source environment is blocked".to_string(),
                        memory_loss: true,
                    },
                    checkpoint_dir_identity: None,
                    previous_execution: &f.source,
                    attempt_id: Some("attempt-a"),
                },
            )
            .unwrap();
            assert!(matches!(begun, crate::db::BeginRuntimeUpgrade::Fenced(_)));
            for (from, to) in [
                (Phase::Fenced, Phase::Preserved),
                (Phase::Preserved, Phase::Booting),
                (Phase::Booting, Phase::Verified),
                (Phase::Verified, Phase::Retired),
            ] {
                assert!(crate::db::advance_runtime_upgrade(&db, parsed, from, to).unwrap());
            }
        }
        abandon(&f.service, &f.sandbox_id, &operation_id);

        let error = f
            .service
            .wake(crate::service::activation_support::internal_request(
                upgrade_wake(
                    &f.sandbox_id,
                    Some(wake_upgrade_to(&f.target, &operation_id)),
                ),
            ))
            .await
            .expect_err("an abandoned upgrade is refused");

        assert_eq!(error.code(), code, "{authorization_id}: {error}");
        assert!(
            error.message().contains(answered_by),
            "{authorization_id}: {error}"
        );
        assert_eq!(
            f.row().state,
            crate::state::SandboxStatus::from(SandboxState::Stopped)
        );
        assert!(f._node.calls().is_empty(), "{:?}", f._node.calls());
    }
}

/// A Wake carrying an abandoned upgrade for a sandbox the node doesn't hold
/// is refused before it stages the sandbox from its checkpoint.
#[tokio::test]
async fn a_wake_carrying_an_abandoned_upgrade_stages_nothing() {
    let service = crate::service::SandboxManagerService::for_test(crate::db::test_conn());
    let sandbox_id = SandboxId::new().to_string();
    let source = environments().0;
    let target = certified_target(&source);
    let operation_id = uuid::Uuid::now_v7().to_string();
    abandon(&service, &sandbox_id, &operation_id);
    let mut upgrade = wake_upgrade_to(&target, &operation_id);
    upgrade.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
    let mut request = upgrade_wake(&sandbox_id, Some(upgrade));
    request
        .start_context
        .as_mut()
        .unwrap()
        .suspend_restore_storage_uri = Some(format!(
        "s3://space-test/suspend/{sandbox_id}/{}?region=us-east-1",
        uuid::Uuid::now_v7()
    ));

    let error = service
        .wake(crate::service::activation_support::internal_request(
            request,
        ))
        .await
        .expect_err("an abandoned upgrade is refused");

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("abandoned"), "{error}");
    assert!(
        crate::db::get_sandbox(&service.db.lock().unwrap(), &sandbox_id)
            .unwrap()
            .is_none(),
        "nothing was staged"
    );
}

#[tokio::test]
async fn a_wake_upgrade_must_be_an_internal_blocking_started_wake() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let upgrade = || {
        Some(wake_upgrade_to(
            &f.target,
            &uuid::Uuid::now_v7().to_string(),
        ))
    };
    let mut without_context = upgrade_wake(&f.sandbox_id, upgrade());
    without_context.start_context = None;
    let mut nonblocking = upgrade_wake(&f.sandbox_id, upgrade());
    nonblocking.blocking = false;
    let mut paused = upgrade_wake(&f.sandbox_id, upgrade());
    paused.target_state = crate::proto::WakeTargetState::Paused as i32;
    let mut stopped = upgrade_wake(&f.sandbox_id, upgrade());
    stopped.target_state = crate::proto::WakeTargetState::Stopped as i32;
    let mut unparsable = upgrade_wake(&f.sandbox_id, upgrade());
    unparsable
        .runtime_upgrade
        .as_mut()
        .unwrap()
        .target_environment = "not-a-reference".into();
    let mut unauthorized = upgrade_wake(&f.sandbox_id, upgrade());
    unauthorized.runtime_upgrade.as_mut().unwrap().authorization = None;
    for (case, request) in [
        ("without start_context", without_context),
        ("nonblocking", nonblocking),
        ("paused", paused),
        ("stopped", stopped),
        ("unparsable target", unparsable),
        ("no authorization", unauthorized),
    ] {
        let error = f
            .service
            .wake(crate::service::activation_support::internal_request(
                request,
            ))
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "{case}: {error}"
        );
    }
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Stopped));
    assert!(f._node.calls().is_empty(), "{:?}", f._node.calls());
}

#[tokio::test]
async fn staging_for_an_upgrade_leaves_a_present_sandbox_alone() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    f.service
        .stage_missing_checkpoint(crate::proto::StartRequest {
            sandbox_id: f.sandbox_id.clone(),
            checkpoint: Some("suspend".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Suspended));
    assert!(f._node.calls().is_empty(), "{:?}", f._node.calls());
}

#[test]
fn every_caller_allowed_a_wake_start_context_may_also_upgrade() {
    // A Wake's upgrade runs as its caller, so the Wake checks the upgrade's
    // authority too; today it never refuses a caller the start context
    // admitted, and this pins that the two lists stay in step.
    for principal in crate::service::ALLOW_SANDBOX_START_CONTEXT {
        assert!(
            crate::service::ALLOW_SANDBOX_RUNTIME_UPGRADE
                .iter()
                .any(|allowed| principal.satisfies(*allowed)),
            "{principal:?}"
        );
    }
}

/// A suspended Wake upgrade naming another node as the checkpoint's source
/// and a backup to stage, as the control plane sends for a pod placed away
/// from the checkpoint.
pub(in crate::service::runtime_upgrade) fn remote_upgrade_wake(
    f: &Fixture,
    checkpoint: Option<LocalArtifactId>,
) -> crate::proto::WakeRequest {
    let target = certified_target(&f.source);
    let mut upgrade = wake_upgrade_to(&target, &uuid::Uuid::now_v7().to_string());
    upgrade.checkpoint_local_artifact_id = checkpoint.map(|id| id.to_string());
    let mut request = upgrade_wake(&f.sandbox_id, Some(upgrade));
    let context = request.start_context.as_mut().unwrap();
    context.suspend_restore_source_node = Some("another-node".into());
    context.suspend_restore_storage_uri = Some("s3://bucket/newer-checkpoint".into());
    request
}

#[tokio::test]
async fn a_wake_upgrade_never_boots_a_checkpoint_other_than_the_one_decided_on() {
    // A stale copy: the row pins another artifact than the checkpoint the
    // upgrade was decided from. An upgrade naming no checkpoint has nothing
    // to check the copy against, whatever placement says.
    // (named checkpoint, whether the row pins a checkpoint of its own)
    for (decided, pinned) in [
        (Some(LocalArtifactId::new()), true),
        (None, true),
        (None, false),
    ] {
        let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
        if pinned {
            f.adopt_checkpoint();
        }
        let error = f
            .service
            .wake(crate::service::activation_support::internal_request(
                remote_upgrade_wake(&f, decided),
            ))
            .await
            .unwrap_err();

        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(error.message().contains("decided from"), "{error}");
        assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Suspended));
        assert!(f._node.calls().is_empty(), "{:?}", f._node.calls());
        assert_eq!(
            crate::db::read::runtime_upgrade_fence(&f.service.db.lock().unwrap(), &f.sandbox_id)
                .unwrap(),
            None
        );
    }
}

#[tokio::test]
async fn a_wake_upgrade_boots_the_checkpoint_it_was_decided_from_wherever_it_was_staged() {
    // The row pins the decided checkpoint, as staging it here leaves it, so
    // the upgrade proceeds although the restore names another source node.
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let checkpoint = f.adopt_checkpoint();
    let error = f
        .service
        .wake(crate::service::activation_support::internal_request(
            remote_upgrade_wake(&f, Some(checkpoint)),
        ))
        .await
        .unwrap_err();
    // It reached the upgrade's node work, which this fake doesn't answer.
    assert!(
        f._node
            .calls()
            .iter()
            .any(|call| call.contains("BtrfsSnapshot")),
        "{error}: {:?}",
        f._node.calls()
    );
}
