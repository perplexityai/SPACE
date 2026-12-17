//! Btrfs-send restore staging and local parent-template lookup.

use std::path::Path;

use futures_util::future::{BoxFuture, join_all};
use pplx_space_artifact_model::SnapshotArtifact;
use pplx_space_snapshot_model::ArtifactKind;
use tracing::Instrument;

use super::{RestoreCodec, RestoreError, RestoreTransferIdentity, pull_artifact};
use crate::snapshot_upload::SnapshotUploadConfig;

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
    // The stream's parent is the build the snapshot's binding names: the
    // lookup prefers its partition, and receive resolves the parent there.
    let environment = sidecar
        .execution
        .as_ref()
        .and_then(|execution| execution.execution().environment());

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
    let mut rootfs_pulls = Vec::with_capacity(1);
    let mut runtime_pulls = Vec::with_capacity(2);
    for (artifact, local_name) in btrfs_restore_artifacts(artifact_kind) {
        let pull: BoxFuture<'_, _> = Box::pin(pull_artifact(
            identity,
            config,
            snapshot_dir.join(local_name),
            artifact,
            transfer_scope_id,
        ));
        if artifact == SnapshotArtifact::RootfsBtrfsSend {
            rootfs_pulls.push(pull);
        } else {
            runtime_pulls.push(pull);
        }
    }
    run_btrfs_staging(
        Box::pin(async {
            ensure_local_template(
                templates,
                sandbox_id,
                owner,
                template_name,
                content_hash,
                environment,
            )
            .await
            .map(drop)
        }),
        rootfs_pulls,
        runtime_pulls,
        Box::pin(async {
            // Node-manager retains privileged receive and execution fencing.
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
            .map_err(|source| RestoreError::BtrfsReceive { source })
        }),
    )
    .await?;

    tracing::info!(
        sandbox_id,
        template = %template_name,
        content_hash,
        "btrfs-send codec: instance subvolume reconstructed (via nodemgr)",
    );
    Ok(())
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

pub(super) async fn run_btrfs_staging<'a>(
    template: BoxFuture<'a, Result<(), RestoreError>>,
    rootfs_pulls: Vec<BoxFuture<'a, Result<(), RestoreError>>>,
    runtime_pulls: Vec<BoxFuture<'a, Result<(), RestoreError>>>,
    receive: BoxFuture<'a, Result<(), RestoreError>>,
) -> Result<(), RestoreError> {
    let rootfs = async {
        let (template_result, pulls) = tokio::join!(template, join_all(rootfs_pulls));
        let rootfs_result: Result<(), RestoreError> = pulls.into_iter().collect();
        let receive_result = if template_result.is_ok() && rootfs_result.is_ok() {
            receive.await
        } else {
            Ok(())
        };
        (template_result, rootfs_result, receive_result)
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

/// Ensure the build a `btrfs-send-v1` stream's parent lives in is locally
/// cached by asking tmplmgr — same RPC the sandbox-create path uses. Returns
/// the local directory the build lives at.
///
/// Receive needs the build in the exact cache partition the stream was
/// encoded against. For a sandbox in the legacy layout (no environment, or
/// the initial one), node-manager only looks in the legacy build directory,
/// because each partition's copy has its own deterministic `received_uuid`.
/// A plain lookup accepts any partition's build of the digest, so a node that
/// holds only another environment's twin answers with the twin and pulls
/// nothing, and receive then fails on every retry. When that happens, ask
/// again requiring the initial environment's build, which pulls it into the
/// legacy partition. The first lookup stays plain so a legacy-directory build
/// bound to another environment, which receive accepts, keeps working.
pub(super) async fn ensure_local_template(
    templates: &dyn crate::template_resolver::TemplateResolver,
    sandbox_id: &str,
    owner: &pplx_space_accounts::SandboxOwner,
    template_name: &str,
    content_hash: &str,
    environment: Option<pplx_space_execution_spec::EnvironmentReference>,
) -> Result<String, RestoreError> {
    let template_dir = lookup_local_template(
        templates,
        sandbox_id,
        owner,
        template_name,
        content_hash,
        environment,
        false,
    )
    .await?;
    let partition = pplx_space_node_runtime_core::catalog::template_cache_partition(environment);
    if partition != pplx_space_template_model::TemplateCachePartition::Legacy
        || is_legacy_build_dir(&template_dir, content_hash)
    {
        return Ok(template_dir);
    }
    tracing::warn!(
        sandbox_id,
        template = template_name,
        content_hash,
        template_dir = %template_dir,
        "template lookup answered with another partition's build; requiring the legacy build \
         the btrfs-send stream's parent lives in"
    );
    let initial = pplx_space_node_runtime_core::catalog::initial_environment_reference();
    let template_dir = lookup_local_template(
        templates,
        sandbox_id,
        owner,
        template_name,
        content_hash,
        Some(initial),
        true,
    )
    .await?;
    if !is_legacy_build_dir(&template_dir, content_hash) {
        return Err(RestoreError::Other(format!(
            "tmplmgr answered a lookup requiring the legacy build of \
             {template_name}@{content_hash} with {template_dir}, outside the legacy partition"
        )));
    }
    Ok(template_dir)
}

/// Whether `template_dir` is `content_hash`'s build in the legacy cache
/// partition: the directory node-manager resolves a legacy-layout receive
/// against.
fn is_legacy_build_dir(template_dir: &str, content_hash: &str) -> bool {
    Path::new(template_dir)
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(pplx_space_template_model::TemplateCachePartition::parse_build_dir_name)
        .is_some_and(|(hash, partition)| {
            hash == content_hash
                && partition == pplx_space_template_model::TemplateCachePartition::Legacy
        })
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
