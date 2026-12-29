//! Btrfs-send restore staging and local parent-template lookup.

use std::path::Path;

use futures_util::future::{BoxFuture, join_all};
use pplx_space_artifact_model::{ExactStorageUri, SnapshotArtifact};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, TransferScopeId};
use pplx_space_template_model::{TemplateCachePartition, deterministic_template_received_uuid};
use sha2::{Digest, Sha256};
use tracing::Instrument;

use super::{
    RestoreCodec, RestoreError, RestoreTransferIdentity, hash_file_identity, pull_artifact,
    restore_artifact_uri,
};
use crate::snapshot_upload::SnapshotUploadConfig;

const STREAMED_ROOTFS_VERSION: u32 = 1;

/// What a completed streamed receive reconstructed, and from which source.
///
/// Volume-manager streams the rootfs straight to node-manager, so there is no
/// `rootfs.btrfs-send` and no replica record beside it. This takes their place
/// when a restore is sealed or recovered. Every field must equal what the
/// verifier expects, and the rootfs must not have changed since.
#[derive(PartialEq, serde::Deserialize, serde::Serialize)]
struct StreamedRootfs {
    version: u32,
    sandbox_id: String,
    subject_id: String,
    s3_uri: String,
    transfer_scope_id: String,
    rootfs: [u8; 32],
}

pub(super) fn streamed_rootfs_path(root: &Path) -> std::path::PathBuf {
    root.join("snapshot/.streamed-rootfs.json")
}

impl StreamedRootfs {
    /// Describe the rootfs now under `root`, or `None` if it isn't a file
    /// with contents.
    fn observe(
        root: &Path,
        identity: RestoreTransferIdentity<'_>,
        config: &SnapshotUploadConfig,
        transfer_scope_id: String,
    ) -> Option<Self> {
        let mut rootfs = Sha256::new();
        hash_file_identity(&mut rootfs, &root.join("instance/rootfs.ext4"))?;
        Some(Self {
            version: STREAMED_ROOTFS_VERSION,
            sandbox_id: identity.sandbox_id.to_owned(),
            subject_id: format!("sandbox:{}", identity.credential_subject_id),
            s3_uri: restore_artifact_uri(
                config,
                crate::snapshot_upload::ROOTFS_BTRFS_SEND_FILENAME,
            ),
            transfer_scope_id,
            rootfs: rootfs.finalize().into(),
        })
    }
}

/// Whether a streamed receive of `source`, made as the sandbox itself, produced
/// the rootfs now under `root`. Without `transfer_scope_id`, any scope's
/// receive counts.
pub(crate) fn streamed_rootfs_verified(
    root: &Path,
    sandbox_id: SandboxId,
    source: &ExactStorageUri,
    transfer_scope_id: Option<TransferScopeId>,
) -> bool {
    let Some(recorded) = std::fs::read(streamed_rootfs_path(root))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<StreamedRootfs>(&bytes).ok())
    else {
        return false;
    };
    let Ok(config) = SnapshotUploadConfig::from_uri(source.as_wire()) else {
        return false;
    };
    let sandbox_id = sandbox_id.to_string();
    StreamedRootfs::observe(
        root,
        RestoreTransferIdentity {
            sandbox_id: &sandbox_id,
            credential_subject_id: &sandbox_id,
        },
        &config,
        transfer_scope_id.map_or_else(
            || recorded.transfer_scope_id.clone(),
            |scope| scope.to_string(),
        ),
    )
    .is_some_and(|expected| recorded == expected)
}

/// Record a streamed receive that node-manager has acknowledged.
async fn record_streamed_rootfs(
    snapshot_dir: &Path,
    identity: RestoreTransferIdentity<'_>,
    config: &SnapshotUploadConfig,
    transfer_scope_id: TransferScopeId,
) -> Result<(), RestoreError> {
    let failed = |reason: String| {
        RestoreError::Other(format!(
            "record streamed btrfs receive beside {}: {reason}",
            snapshot_dir.display()
        ))
    };
    let root = snapshot_dir
        .parent()
        .ok_or_else(|| failed("no parent directory".to_owned()))?;
    let record = StreamedRootfs::observe(root, identity, config, transfer_scope_id.to_string())
        .ok_or_else(|| failed("cannot inspect the reconstructed rootfs".to_owned()))?;
    let path = streamed_rootfs_path(root);
    tokio::task::spawn_blocking(move || {
        crate::snapshot_scheduler::write_file_atomic(&path, &serde_json::to_vec(&record)?)
    })
    .await
    .map_err(|error| failed(error.to_string()))?
    .map_err(|error| failed(error.to_string()))
}

/// Restore-side staging for the `btrfs-send-v1` codec.
///
/// Reconstructs the sandbox `instance/` subvolume by piping a
/// `rootfs.btrfs-send` stream pulled from S3 through `btrfs receive`
/// against the local template subvolume — the same template
/// `(name, content_hash)` the source-node suspend handler ran
/// `btrfs send -p` against. Cross-node portability rides on the
/// deterministic `received_uuid` stamped on every node's local
/// template subvolume by the tmplmgr install path.
///
/// Preconditions: the snapshot sidecar names a template with a
/// `content_hash`; that template can be on-demand-pulled by the local
/// and the local copy is a btrfs subvolume with the expected
/// deterministic `received_uuid`. Failure on any of these surfaces as
/// `RestoreError::Other` with a precise diagnostic — the caller is
/// responsible for cleanup of the partial staging directory.
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is an independent restore input; the node-manager and template-manager clients are injected"
)]
pub(super) async fn stage_btrfs_send_restore(
    identity: RestoreTransferIdentity<'_>,
    owner: &pplx_space_accounts::SandboxOwner,
    config: &SnapshotUploadConfig,
    sidecar_path: &Path,
    snapshot_dir: &Path,
    artifact_kind: ArtifactKind,
    transfer_scope_id: Option<pplx_space_snapshot_model::TransferScopeId>,
    target: pplx_space_node_mgr_client::execution_fence::InstanceTarget,
    node_manager: &crate::node_manager_transport::NodeManagerConnector,
    templates: &dyn crate::template_resolver::TemplateResolver,
) -> Result<(), RestoreError> {
    let sandbox_id = identity.sandbox_id;
    let sidecar_bytes = std::fs::read(sidecar_path).map_err(|e| {
        RestoreError::Other(format!("read sidecar {}: {e}", sidecar_path.display()))
    })?;
    let sidecar: crate::snapshot_upload::SnapshotMeta = serde_json::from_slice(&sidecar_bytes)
        .map_err(|e| {
            RestoreError::Other(format!("parse sidecar {}: {e}", sidecar_path.display()))
        })?;

    let template_name = &sidecar.source.template_id;
    let content_hash = sidecar.source.content_hash.as_deref().ok_or_else(|| {
        RestoreError::Other(format!(
            "btrfs-send snapshot for sandbox {sandbox_id} has no source.content_hash; \
             cannot identify the parent template subvolume"
        ))
    })?;
    // The initial lookup prefers the snapshot binding's partition while the
    // stream downloads; once `rootfs.btrfs-send` lands on disk, we inspect its
    // actual parent UUID and strictly fetch the exact missing partition if the
    // first answer landed elsewhere.
    let environment = sidecar
        .execution
        .as_ref()
        .and_then(|execution| execution.execution().environment());
    let stream_path = snapshot_dir.join(crate::snapshot_upload::ROOTFS_BTRFS_SEND_FILENAME);

    // Template and rootfs availability gate receive; runtime-state downloads
    // are independent. Keep them running while node-manager reconstructs the
    // filesystem, then join all work before publishing or cleaning staging.
    //
    // tmplmgr's `GetTemplate` transparently triggers an on-demand S3
    // pull when the template isn't cached, so this works the first time
    // a node sees the template just as well as on the cache-warm path.
    // tmplmgr's pull path goes through node-manager for the privileged
    // subvolume + received_uuid stamping; on completion the template is
    // a btrfs subvolume with the deterministic UUIDv5 stamped.
    //
    // The btrfs-send codec always carries rootfs.btrfs-send. Full artifacts
    // additionally carry binfile + memfile; disk artifacts cold-boot and must
    // not require runtime-state blobs. metadata.json was pulled by the
    // dispatcher.
    let mut runtime_pulls = Vec::with_capacity(2);
    for (artifact, local_name) in btrfs_restore_artifacts(artifact_kind) {
        if artifact != SnapshotArtifact::RootfsBtrfsSend {
            runtime_pulls.push(Box::pin(pull_artifact(
                identity,
                config,
                snapshot_dir.join(local_name),
                artifact,
                transfer_scope_id,
            )) as BoxFuture<'_, _>);
        }
    }

    let template = Box::pin(lookup_local_template(
        templates,
        sandbox_id,
        owner,
        template_name,
        content_hash,
        environment,
        false,
    )) as BoxFuture<'_, _>;

    // Streamed volmgr -> node-manager receive is strictly scoped to
    // RestoreScope staging targets (cross-node restores and forks). Canonical
    // Execution targets fall directly into the staged sbx-mgr -> node-manager
    // path so template lookup and rootfs download continue overlapping.
    let stream_attempt = match target {
        pplx_space_node_mgr_client::execution_fence::InstanceTarget::RestoreScope(scope) => {
            Some(Box::pin(async move {
                let stream_result = try_stream_btrfs_receive(
                    identity,
                    config,
                    template_name,
                    content_hash,
                    environment,
                    scope,
                )
                .instrument(tracing::info_span!(
                    "sbxmgr.start.stage",
                    sandbox_id,
                    stage = "restore.snapshot.btrfs_receive_stream",
                    otel.name = "restore.snapshot.btrfs_receive_stream",
                    codec = RestoreCodec::BtrfsSendV1.as_str(),
                ))
                .await;

                match stream_result {
                    Ok((wire_bytes, stream_bytes)) => {
                        // The rootfs is complete either way. Without its record,
                        // sealing and recovery refuse it. Neither accepts a
                        // receive made as another sandbox, so a fork needs none.
                        if identity.credential_subject_id == sandbox_id
                            && let Err(error) =
                                record_streamed_rootfs(snapshot_dir, identity, config, scope).await
                        {
                            tracing::warn!(
                                sandbox_id,
                                %error,
                                "btrfs-send codec: streamed receive could not be recorded",
                            );
                        }
                        tracing::info!(
                            sandbox_id,
                            template = %template_name,
                            content_hash,
                            wire_bytes,
                            stream_bytes,
                            "btrfs-send codec: instance subvolume reconstructed (streamed via volmgr->nodemgr)",
                        );
                        Ok(StreamReceiveOutcome::Completed)
                    }
                    Err(status) if should_fallback_to_staged(&status) => {
                        tracing::info!(
                            sandbox_id,
                            template = %template_name,
                            content_hash,
                            code = ?status.code(),
                            error = status.message(),
                            "btrfs-send codec: falling back from streamed receive to file-staged restore",
                        );
                        Ok(StreamReceiveOutcome::Fallback)
                    }
                    Err(status) => Err(RestoreError::BtrfsReceive {
                        source: crate::btrfs_via_nodemgr::BtrfsViaNodemgrError::Rpc {
                            rpc: "PullBtrfsReceive",
                            status,
                        },
                    }),
                }
            })
                as BoxFuture<'_, Result<StreamReceiveOutcome, RestoreError>>)
        }
        pplx_space_node_mgr_client::execution_fence::InstanceTarget::Execution(_) => None,
    };

    let rootfs_pulls = vec![Box::pin(pull_artifact(
        identity,
        config,
        stream_path.clone(),
        SnapshotArtifact::RootfsBtrfsSend,
        transfer_scope_id,
    )) as BoxFuture<'_, _>];

    let receive = Box::pin(async move {
        crate::btrfs_via_nodemgr::receive_instance(
            sandbox_id,
            template_name,
            content_hash,
            environment,
            target,
            node_manager,
        )
        .instrument(tracing::info_span!(
            "sbxmgr.start.stage",
            sandbox_id,
            stage = "restore.snapshot.btrfs_receive",
            otel.name = "restore.snapshot.btrfs_receive",
            codec = RestoreCodec::BtrfsSendV1.as_str(),
        ))
        .await
        .map_err(|source| RestoreError::BtrfsReceive { source })?;
        tracing::info!(
            sandbox_id,
            template = %template_name,
            content_hash,
            "btrfs-send codec: instance subvolume reconstructed (via nodemgr)",
        );
        Ok(())
    }) as BoxFuture<'_, _>;

    run_btrfs_staging(
        template,
        stream_attempt,
        rootfs_pulls,
        runtime_pulls,
        |initial_template_dir| {
            Box::pin(async {
                ensure_stream_parent_template(
                    templates,
                    sandbox_id,
                    owner,
                    template_name,
                    content_hash,
                    environment,
                    initial_template_dir,
                    &stream_path,
                )
                .await
                .map(|_| ())
            })
        },
        receive,
    )
    .await
}

pub(super) enum StreamReceiveOutcome {
    Completed,
    Fallback,
}

pub(super) fn should_fallback_to_staged(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unimplemented
            | tonic::Code::FailedPrecondition
            | tonic::Code::InvalidArgument
            | tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
    )
}

async fn try_stream_btrfs_receive(
    identity: RestoreTransferIdentity<'_>,
    config: &SnapshotUploadConfig,
    template_name: &str,
    content_hash: &str,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    restore_scope_id: pplx_space_snapshot_model::TransferScopeId,
) -> Result<(u64, u64), tonic::Status> {
    #[cfg(test)]
    if super::tests::STREAMED_RECEIVE
        .try_with(|root| {
            std::fs::write(root.join("instance/rootfs.ext4"), b"streamed disk").unwrap();
        })
        .is_ok()
    {
        return Ok((1, 1));
    }
    let s3_uri =
        super::restore_artifact_uri(config, crate::snapshot_upload::ROOTFS_BTRFS_SEND_FILENAME);
    let mut client = pplx_space_volmgr_client::lazy(std::path::Path::new(
        pplx_space_volmgr_client::VOLMGR_SOCKET,
    ));
    let response = client
        .pull_btrfs_receive(pplx_space_volmgr_client::proto::PullBtrfsReceiveRequest {
            subject_id: format!("sandbox:{}", identity.credential_subject_id),
            s3_uri,
            sandbox_id: identity.sandbox_id.to_owned(),
            template_name: template_name.to_owned(),
            content_hash: content_hash.to_owned(),
            restore_scope_id: restore_scope_id.to_string(),
            environment: environment.map(|env| env.to_string()).unwrap_or_default(),
            priority: pplx_space_volmgr_client::RESTORE_PRIORITY,
        })
        .await?
        .into_inner();
    Ok((response.wire_bytes, response.stream_bytes))
}

pub(super) fn btrfs_restore_artifacts(
    artifact_kind: ArtifactKind,
) -> Vec<(SnapshotArtifact, &'static str)> {
    let mut artifacts = Vec::with_capacity(if artifact_kind == ArtifactKind::Full {
        3
    } else {
        1
    });
    if artifact_kind == ArtifactKind::Full {
        artifacts.extend([
            (SnapshotArtifact::VmState, "vmstate"),
            (SnapshotArtifact::Memory, "memory"),
        ]);
    }
    artifacts.push((
        SnapshotArtifact::RootfsBtrfsSend,
        crate::snapshot_upload::ROOTFS_BTRFS_SEND_FILENAME,
    ));
    artifacts
}

pub(super) async fn run_btrfs_staging<'a, T>(
    template: BoxFuture<'a, Result<T, RestoreError>>,
    stream_attempt: Option<BoxFuture<'a, Result<StreamReceiveOutcome, RestoreError>>>,
    rootfs_pulls: Vec<BoxFuture<'a, Result<(), RestoreError>>>,
    runtime_pulls: Vec<BoxFuture<'a, Result<(), RestoreError>>>,
    ensure_parent: impl FnOnce(T) -> BoxFuture<'a, Result<(), RestoreError>>,
    receive: BoxFuture<'a, Result<(), RestoreError>>,
) -> Result<(), RestoreError> {
    let rootfs = async {
        match stream_attempt {
            Some(stream) => match template.await {
                Err(error) => (Err(error), Ok(()), Ok(())),
                Ok(template_value) => match stream.await {
                    Ok(StreamReceiveOutcome::Completed) => (Ok(()), Ok(()), Ok(())),
                    Ok(StreamReceiveOutcome::Fallback) => {
                        let rootfs_result: Result<(), RestoreError> =
                            join_all(rootfs_pulls).await.into_iter().collect();
                        if rootfs_result.is_ok() {
                            let ensure_result = ensure_parent(template_value).await;
                            let receive_result = if ensure_result.is_ok() {
                                receive.await
                            } else {
                                Ok(())
                            };
                            (ensure_result, rootfs_result, receive_result)
                        } else {
                            (Ok(()), rootfs_result, Ok(()))
                        }
                    }
                    Err(error) => (Ok(()), Ok(()), Err(error)),
                },
            },
            None => {
                let (template_result, pulls) = tokio::join!(template, join_all(rootfs_pulls));
                let rootfs_result: Result<(), RestoreError> = pulls.into_iter().collect();
                let (template_result, receive_result) = match (template_result, &rootfs_result) {
                    (Ok(template_value), Ok(())) => {
                        let ensure_result = ensure_parent(template_value).await;
                        let receive_result = if ensure_result.is_ok() {
                            receive.await
                        } else {
                            Ok(())
                        };
                        (ensure_result, receive_result)
                    }
                    (Ok(_), Err(_)) => (Ok(()), Ok(())),
                    (Err(error), _) => (Err(error), Ok(())),
                };
                (template_result, rootfs_result, receive_result)
            }
        }
    };
    // Do not cancel sibling downloads or receive on failure: cleanup must only
    // run after all staging work finishes. Preserve the previous error order,
    // including which failure decides whether completed files survive retry.
    let ((template, rootfs, receive), runtime) = tokio::join!(rootfs, join_all(runtime_pulls));
    template?;
    runtime.into_iter().collect::<Result<(), RestoreError>>()?;
    rootfs?;
    receive
}

/// Ensure the exact cache partition a `btrfs-send-v1` stream's parent lives in
/// is locally cached before `btrfs receive` runs.
///
/// Each cache partition's copy of `(template_name, content_hash)` carries its
/// own deterministic `received_uuid`. A plain `GetTemplate` lookup accepts any
/// cached partition of the digest, so a legacy hit can satisfy an environment
/// preference (or vice versa) even though `btrfs receive` requires the exact
/// partition whose `received_uuid` matches the stream's parent.
///
/// Inspects the downloaded stream's parent UUID against the deterministic build
/// UUIDs for `(template_name, content_hash, environment)` — never assuming an
/// environment-bound sandbox must descend from that environment's partition,
/// since it can legitimately carry legacy stream ancestry. When the initial
/// lookup landed outside the proven required partition, issues a strict
/// `environment_required = true` lookup for that exact partition and verifies
/// the returned directory. Rejects unknown incremental parent UUIDs safely
/// without issuing a strict lookup or invoking node-manager.
#[expect(
    clippy::too_many_arguments,
    reason = "each argument is an independent restore input for exact stream-parent resolution"
)]
pub(super) async fn ensure_stream_parent_template(
    templates: &dyn crate::template_resolver::TemplateResolver,
    sandbox_id: &str,
    owner: &pplx_space_accounts::SandboxOwner,
    template_name: &str,
    content_hash: &str,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    initial_template_dir: String,
    stream_path: &Path,
) -> Result<String, RestoreError> {
    let stream_parent = read_stream_parent_uuid(sandbox_id, stream_path).await;
    let required = match required_parent_partition(
        template_name,
        content_hash,
        environment,
        &initial_template_dir,
        stream_parent,
    )? {
        ParentResolution::AcceptInitial => return Ok(initial_template_dir),
        ParentResolution::CachedSibling(dir) => return Ok(dir),
        ParentResolution::Require(required) => required,
    };
    if is_partition_build_dir(&initial_template_dir, content_hash, required) {
        return Ok(initial_template_dir);
    }
    tracing::warn!(
        sandbox_id,
        template = template_name,
        content_hash,
        template_dir = %initial_template_dir,
        required_partition = %required,
        "template lookup answered outside the partition the btrfs-send stream's parent lives in; \
         requiring the exact parent build"
    );
    let strict_environment = strict_lookup_environment(required);
    let template_dir = lookup_local_template(
        templates,
        sandbox_id,
        owner,
        template_name,
        content_hash,
        Some(strict_environment),
        true,
    )
    .await?;
    if !is_partition_build_dir(&template_dir, content_hash, required) {
        return Err(RestoreError::Other(format!(
            "tmplmgr answered a lookup requiring partition {required} of \
             {template_name}@{content_hash} with {template_dir}, outside that partition"
        )));
    }
    Ok(template_dir)
}

#[cfg(test)]
pub(super) async fn ensure_local_template(
    templates: &dyn crate::template_resolver::TemplateResolver,
    sandbox_id: &str,
    owner: &pplx_space_accounts::SandboxOwner,
    template_name: &str,
    content_hash: &str,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    stream_path: &Path,
) -> Result<String, RestoreError> {
    let initial_template_dir = lookup_local_template(
        templates,
        sandbox_id,
        owner,
        template_name,
        content_hash,
        environment,
        false,
    )
    .await?;
    ensure_stream_parent_template(
        templates,
        sandbox_id,
        owner,
        template_name,
        content_hash,
        environment,
        initial_template_dir,
        stream_path,
    )
    .await
}

enum ParentResolution {
    AcceptInitial,
    CachedSibling(String),
    Require(TemplateCachePartition),
}

/// Resolve which cache partition a `btrfs-send-v1` stream requires on this
/// node from its actual parent UUID and the deterministic build UUIDs for
/// `(template_name, content_hash, environment)`.
fn required_parent_partition(
    template_name: &str,
    content_hash: &str,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    initial_template_dir: &str,
    stream_parent: Option<uuid::Uuid>,
) -> Result<ParentResolution, RestoreError> {
    let bound_partition =
        pplx_space_node_runtime_core::catalog::template_cache_partition(environment);
    let Some(stream_parent) = stream_parent else {
        return Ok(if bound_partition == TemplateCachePartition::Legacy {
            ParentResolution::Require(TemplateCachePartition::Legacy)
        } else {
            ParentResolution::AcceptInitial
        });
    };
    let legacy_uuid = deterministic_template_received_uuid(
        template_name,
        &TemplateCachePartition::Legacy.build_dir_name(content_hash),
    );
    if stream_parent == legacy_uuid {
        return Ok(ParentResolution::Require(TemplateCachePartition::Legacy));
    }
    if let TemplateCachePartition::Environment(bound_env) = bound_partition {
        let env_partition = TemplateCachePartition::Environment(bound_env);
        let env_uuid = deterministic_template_received_uuid(
            template_name,
            &env_partition.build_dir_name(content_hash),
        );
        if stream_parent == env_uuid {
            return Ok(ParentResolution::Require(env_partition));
        }
        // Preserve mixed-version compatibility for older cross-partition
        // streams whose parent partition is already cached locally (either
        // returned directly by tmplmgr or present as a sibling build dir).
        if let Some(matched_dir) = find_matching_cached_partition_dir(
            template_name,
            content_hash,
            initial_template_dir,
            stream_parent,
        ) {
            return Ok(ParentResolution::CachedSibling(matched_dir));
        }
    }
    Err(RestoreError::Other(format!(
        "btrfs-send stream parent received_uuid={stream_parent} does not match any \
         expected template build for {template_name}@{content_hash}"
    )))
}

fn find_matching_cached_partition_dir(
    template_name: &str,
    content_hash: &str,
    initial_template_dir: &str,
    stream_parent: uuid::Uuid,
) -> Option<String> {
    let matches_partition = |partition: TemplateCachePartition| {
        stream_parent
            == deterministic_template_received_uuid(
                template_name,
                &partition.build_dir_name(content_hash),
            )
    };
    if parse_partition_build_dir(initial_template_dir, content_hash).is_some_and(matches_partition)
    {
        return Some(initial_template_dir.to_string());
    }
    let parent = Path::new(initial_template_dir).parent()?;
    let entries = std::fs::read_dir(parent).ok()?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some((hash, partition)) = TemplateCachePartition::parse_build_dir_name(name_str) else {
            continue;
        };
        if hash == content_hash && matches_partition(partition) {
            return Some(entry.path().to_string_lossy().into_owned());
        }
    }
    None
}

/// Longest search for the parent of a staged stream whose first command is
/// unreadable; past it the lookup falls back to the binding-based one.
const STREAM_PARENT_SEARCH_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);

async fn read_stream_parent_uuid(sandbox_id: &str, stream_path: &Path) -> Option<uuid::Uuid> {
    read_stream_parent_uuid_within(sandbox_id, stream_path, STREAM_PARENT_SEARCH_BUDGET).await
}

pub(super) async fn read_stream_parent_uuid_within(
    sandbox_id: &str,
    stream_path: &Path,
    budget: std::time::Duration,
) -> Option<uuid::Uuid> {
    read_stream_parent_uuid_with_worker(sandbox_id, stream_path, budget, stream_parent_within).await
}

pub(super) async fn read_stream_parent_uuid_with_worker<F>(
    sandbox_id: &str,
    stream_path: &Path,
    budget: std::time::Duration,
    worker: F,
) -> Option<uuid::Uuid>
where
    F: FnOnce(&Path, &dyn Fn() -> bool) -> std::io::Result<Option<uuid::Uuid>> + Send + 'static,
{
    // The budget counts from here, queueing included, and bounds the await
    // itself. On timeout or drop, `stop` is cancelled so a queued worker skips
    // opening the file and a running worker stops before its next read.
    // Staging cleanup remains safe if a worker detaches after timeout: the
    // worker only opens read-only and never writes or creates entries, so
    // unlinking the file and removing its directory succeed on Linux.
    let deadline = std::time::Instant::now() + budget;
    let stop = tokio_util::sync::CancellationToken::new();
    let _stop_on_drop = stop.clone().drop_guard();
    let worker_stop = stop.clone();
    let path = stream_path.to_path_buf();
    let handle = tokio::task::spawn_blocking(move || {
        worker(&path, &|| {
            worker_stop.is_cancelled() || std::time::Instant::now() >= deadline
        })
    });
    let parent = match tokio::time::timeout(budget, handle).await {
        Ok(joined) => joined
            .map_err(std::io::Error::other)
            .and_then(std::convert::identity),
        Err(_) => {
            stop.cancel();
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "timed out inspecting btrfs-send stream parent UUID",
            ))
        }
    };
    match parent {
        Ok(parent) => parent,
        Err(error) => {
            tracing::warn!(
                sandbox_id,
                stream_path = %stream_path.display(),
                error = %error,
                "failed to inspect btrfs-send stream header for parent UUID; \
                 falling back to binding-based parent lookup"
            );
            None
        }
    }
}

/// The parent the staged stream at `path` names, for a blocking thread: the
/// file is opened without following a link or blocking and must be regular;
/// `stopped` is checked before opening and before every read.
pub(super) fn stream_parent_within(
    path: &Path,
    stopped: &dyn Fn() -> bool,
) -> std::io::Result<Option<uuid::Uuid>> {
    if stopped() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Interrupted,
            "parent lookup stopped",
        ));
    }
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("staged stream is not a regular file"));
    }
    pplx_space_btrfs::send_stream::received_stream_parent_uuid(&file, stopped)
}

fn strict_lookup_environment(
    partition: TemplateCachePartition,
) -> pplx_space_execution_spec::EnvironmentReference {
    match partition {
        TemplateCachePartition::Legacy => {
            pplx_space_node_runtime_core::catalog::initial_environment_reference()
        }
        TemplateCachePartition::Environment(environment) => environment,
    }
}

fn parse_partition_build_dir(
    template_dir: &str,
    content_hash: &str,
) -> Option<TemplateCachePartition> {
    Path::new(template_dir)
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(TemplateCachePartition::parse_build_dir_name)
        .filter(|(hash, _)| *hash == content_hash)
        .map(|(_, partition)| partition)
}

/// Whether `template_dir` is `content_hash`'s build in `required`'s cache
/// partition.
fn is_partition_build_dir(
    template_dir: &str,
    content_hash: &str,
    required: TemplateCachePartition,
) -> bool {
    parse_partition_build_dir(template_dir, content_hash) == Some(required)
}

/// One tmplmgr `GetTemplate` for a restore's parent build. With
/// `environment_required`, only a build bound to `environment`'s partition
/// answers, and a miss pulls it.
async fn lookup_local_template(
    templates: &dyn crate::template_resolver::TemplateResolver,
    sandbox_id: &str,
    owner: &pplx_space_accounts::SandboxOwner,
    template_name: &str,
    content_hash: &str,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    environment_required: bool,
) -> Result<String, RestoreError> {
    use crate::template_resolver::TemplateLookupError;
    async {
        let mut request =
            tonic::Request::new(pplx_space_template_mgr_client::proto::GetTemplateRequest {
                caller_org_id: None,
                cached_only: false,
                template: Some(pplx_space_template_mgr_client::proto::TemplateRef {
                    name: template_name.to_string(),
                    content_hash: Some(content_hash.to_string()),
                    tag: None,
                    environment: environment.map(|environment| environment.to_string()),
                }),
                vcpu: None,
                memory_mib: None,
                environment_required,
            });
        let scope = crate::service::template_lookup_scope(owner, Some(sandbox_id))
            .map_err(|error| RestoreError::Other(error.to_string()))?;
        scope.attach(&mut request);
        let resp = templates
            .get_template(request)
            .await
            .map_err(|error| match error {
                TemplateLookupError::Connect(e) => RestoreError::Other(format!(
                    "tmplmgr connect for GetTemplate({template_name}): {e}"
                )),
                TemplateLookupError::Rpc(error) => {
                    template_pull_error(template_name, content_hash, error)
                }
            })?;
        scope
            .observe_response(&resp)
            .map_err(|error| template_pull_error(template_name, content_hash, error))?;
        let resp = resp.into_inner();
        if resp.template_dir.is_empty() {
            return Err(RestoreError::Other(format!(
                "tmplmgr returned no local template dir for {template_name}@{content_hash}"
            )));
        }
        Ok(resp.template_dir)
    }
    .instrument(tracing::info_span!(
        "sbxmgr.start.stage",
        sandbox_id,
        stage = "restore.snapshot.ensure_template",
        otel.name = "restore.snapshot.ensure_template",
        template = template_name,
        environment_required,
        codec = RestoreCodec::BtrfsSendV1.as_str(),
    ))
    .await
}

pub(super) fn template_pull_error(
    template_name: &str,
    content_hash: &str,
    error: tonic::Status,
) -> RestoreError {
    if error.code() == tonic::Code::ResourceExhausted {
        let message =
            format!("tmplmgr GetTemplate({template_name}@{content_hash}) failed: {error}");
        RestoreError::AdmissionRejected(tonic::Status::resource_exhausted(message))
    } else {
        RestoreError::ParentTemplateLookup {
            template: template_name.to_string(),
            content_hash: content_hash.to_string(),
            source: error,
        }
    }
}

#[cfg(test)]
mod stream_fallback_tests {
    use super::should_fallback_to_staged;
    use tonic::{Code, Status};

    #[test]
    fn mixed_version_and_parent_mismatch_codes_fall_back_to_file_staging() {
        for code in [
            Code::Unimplemented,
            Code::FailedPrecondition,
            Code::InvalidArgument,
            Code::Unavailable,
        ] {
            assert!(
                should_fallback_to_staged(&Status::new(code, "test")),
                "{code:?} should fall back"
            );
        }
    }

    #[test]
    fn terminal_storage_and_admission_errors_do_not_double_fetch() {
        for code in [
            Code::NotFound,
            Code::PermissionDenied,
            Code::ResourceExhausted,
            Code::Cancelled,
            Code::Internal,
        ] {
            assert!(
                !should_fallback_to_staged(&Status::new(code, "test")),
                "{code:?} should not fall back"
            );
        }
    }
}
