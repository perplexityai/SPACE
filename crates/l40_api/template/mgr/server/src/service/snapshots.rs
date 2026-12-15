use super::*;
mod retry_backoff;
use pplx_space_accounts::TEMPLATE_MANAGER_SANDBOX_OWNER;
use pplx_space_sbx_mgr_client::lazy_dedicated;
pub(super) use retry_backoff::RetryBackoff;
use std::time::Duration;

pub(super) struct BuildBaseSnapshotArgs<'a> {
    pub(super) sandbox_id: &'a str,
    pub(super) checkpoint_sent: &'a mut bool,
    pub(super) template_name: &'a str,
    pub(super) content_hash: &'a str,
    pub(super) partition: crate::db::TemplateCachePartition,
    pub(super) vcpu: u32,
    pub(super) memory_mib: u32,
    pub(super) ready_timeout: u32,
}

/// Outcome of a completed template base-snapshot build.
pub(super) struct BuiltBaseSnapshot {
    /// Guest RAM in MiB captured in `snapshot.base`; sbx-manager may report a
    /// value different from the requested size.
    pub(super) memory_mib: u32,
}

#[derive(Debug, thiserror::Error)]
pub(super) enum CaptureError {
    #[error(transparent)]
    Failed(#[from] Status),
    #[error("create template base snapshot: {0}")]
    CheckpointUnconfirmed(#[source] Status),
}

impl CaptureError {
    pub(super) fn checkpoint(error: Status) -> Self {
        if unconfirmed(&error) {
            Self::CheckpointUnconfirmed(error)
        } else {
            Self::Failed(error)
        }
    }
}

/// A peer reset proves reachability for routing, not handler completion
/// for cleanup. These calls pass through the original unary status.
/// Even a source-less Cancelled can be the server's outer request timeout.
fn unconfirmed(error: &Status) -> bool {
    let mut sources = std::iter::successors(std::error::Error::source(error), |&e| e.source());
    matches!(error.code(), tonic::Code::Cancelled | tonic::Code::Unknown)
        || pplx_space_common_grpc::is_client_transport_failure(error)
        || sources.any(|cause| {
            cause.is::<h2::Error>()
                || cause.is::<hyper::Error>()
                || cause.is::<tonic::transport::Error>()
                || cause.is::<tonic::TimeoutExpired>()
        })
}

/// A failed dial sent no request. Only a remote REFUSED_STREAM reset
/// promises the peer did not process this stream.
fn create_not_dispatched(error: &Status) -> bool {
    pplx_space_common_grpc::is_client_connect_failure(error)
        || std::iter::successors(std::error::Error::source(error), |&e| e.source()).any(|cause| {
            cause.downcast_ref::<h2::Error>().is_some_and(|reset| {
                reset.is_remote()
                    && reset.is_reset()
                    && reset.reason() == Some(h2::Reason::REFUSED_STREAM)
            })
        })
}

fn base_snapshot_start_request(
    sandbox_id: String,
    vcpu: u32,
    memory_mib: u32,
    ready_timeout: u32,
) -> pplx_space_sbx_mgr_client::proto::StartRequest {
    pplx_space_sbx_mgr_client::proto::StartRequest {
        activation_auto_lifecycle: None,
        operation_activation_attempt_id: None,
        restore_artifact_as_new: None,
        expected_local_artifact_id: None,
        sandbox_id,
        vcpu: Some(vcpu),
        memory_mib: Some(memory_mib),
        checkpoint: None,
        from_warm: false,
        blocking: true,
        netns_path: None,
        ready_timeout_secs: Some(ready_timeout),
        target_state: 0,
        suspend_restore_storage_uri: None,
        suspend_restore_source_node: None,
        route_identity: None,
    }
}

/// Cold-boot request for a base-snapshot capture. A build outside the legacy
/// partition is created through the environment input, so sandbox-manager
/// resolves that partition's build and boots it under its own environment;
/// a node that doesn't admit the environment refuses the capture.
pub(super) fn base_snapshot_create_request(
    template_name: &str,
    content_hash: &str,
    partition: crate::db::TemplateCachePartition,
    snapshot_rootfs_size_mb: Option<u32>,
    runtime: pplx_space_execution_spec::RuntimeKind,
) -> pplx_space_sbx_mgr_client::proto::CreateRequest {
    // An explicit Firecracker environment already fixes the consumer. A
    // legacy lookup can resolve a bound build (even in the legacy partition),
    // where a supplied ID disables local selection. Cloud Hypervisor rejects
    // caller IDs altogether, including on an explicitly selected environment.
    let sandbox_id = (partition.environment().is_some()
        && runtime == pplx_space_execution_spec::RuntimeKind::Firecracker)
        .then(|| pplx_space_sandbox_model::SandboxId::new().to_string());
    let (environment, template, runtime) = match partition.environment() {
        None => (None, template_name.to_string(), runtime.alias().to_string()),
        Some(environment) => (
            Some(pplx_space_sbx_mgr_client::proto::EnvironmentCreateInput {
                reference: environment.to_string(),
                template: template_name.to_string(),
            }),
            String::new(),
            String::new(),
        ),
    };
    pplx_space_sbx_mgr_client::proto::CreateRequest {
        environment,
        template,
        owner: TEMPLATE_MANAGER_SANDBOX_OWNER.to_string(),
        runtime,
        snapshots_enabled: false,
        autostart: false,
        pool_template: None,
        volume_encryption: false,
        boot_mode: pplx_space_sbx_mgr_client::proto::BootMode::Cold.into(),
        blocking: false,
        sandbox_id,
        content_hash: Some(content_hash.to_string()),
        env: Default::default(),
        auto_lifecycle: None,
        rootfs_size_mb: snapshot_rootfs_size_mb,
        disk_io_max_operations_per_sec: None,
        disk_io_max_bandwidth_mib_per_sec: None,
        required_environment: None,
        network_policy: None,
        network_policy_generation: 0,
        network_policy_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        template_network_policy: None,
        template_network_policy_generation: 0,
        template_network_policy_authority: crate::db::PolicyAuthority::Cluster.as_proto_i32(),
        route_identity: None,
    }
}

impl TemplateManagerService {
    /// Resolve a template name and optional content hash to its ready build,
    /// preferring `preferred`'s cache partition, then the legacy partition,
    /// then any other. Returns NOT_FOUND if unresolvable.
    ///
    /// Every successful resolution advances `last_used_at` on the
    /// matched build, under the same DB lock, so the on-node LRU
    /// eviction loop sees real usage. The touch is also what keeps a
    /// build just handed to a sandbox create from being evicted before
    /// sandbox-manager records that sandbox: the GC's grace period and
    /// `DeleteIdleTemplate`'s idle bound both read it. Touch failures are
    /// logged but do **not** fail the resolution, so a failed touch can
    /// leave the build open to either eviction.
    ///
    /// Builds in `state='deleting'` (mid-eviction; see
    /// `eviction::execute_precheck`) are treated as not-resolvable
    /// — sandbox-create against a doomed build would race the
    /// disk delete and fail with a missing rootfs. Returning
    /// `NotFound` instead lets the caller fail fast with a clean
    /// error.
    pub(super) fn resolve_template_build(
        conn: &crate::db::Connection,
        name: &str,
        content_hash: &str,
        preferred: Option<crate::db::TemplateCachePartition>,
    ) -> Result<crate::db::BuildRow, Status> {
        // Exact hash takes precedence
        let build = if content_hash.is_empty() {
            // Find the newest build for this template name.
            // `get_latest_build` already filters `state='ready'`, so a
            // mid-eviction build is invisible to the latest-build path.
            crate::db::get_latest_build(conn, name, preferred)
                .map_err(|e| Status::internal(format!("db get_latest_build: {e}")))?
                .ok_or_else(|| Status::not_found(format!("no builds found for '{name}'")))?
        } else {
            crate::db::find_ready_build(conn, name, content_hash, preferred)
                .map_err(|e| Status::internal(format!("db find_ready_build: {e}")))?
                .ok_or_else(|| {
                    Status::not_found(format!("build not found: {name}@{content_hash}"))
                })?
        };
        Self::serve_resolved_build(conn, build)
    }

    /// [`Self::resolve_template_build`] for the partition a request chooses
    /// ([`super::support::PartitionChoice`]). A required partition is
    /// answered only by a ready build bound to it
    /// ([`crate::db::find_ready_build_bound_to`]), never by another
    /// environment's build of the digest.
    pub(super) fn resolve_selected_build(
        conn: &crate::db::Connection,
        name: &str,
        content_hash: &str,
        choice: super::support::PartitionChoice,
    ) -> Result<crate::db::BuildRow, Status> {
        use super::support::PartitionChoice;
        let partition = match choice {
            PartitionChoice::Any => None,
            PartitionChoice::Prefer(partition) => Some(partition),
            PartitionChoice::Require(partition) => {
                let build =
                    crate::db::find_ready_build_bound_to(conn, name, content_hash, partition)
                        .map_err(|e| {
                            Status::internal(format!("db find_ready_build_bound_to: {e}"))
                        })?
                        .ok_or_else(|| {
                            Status::not_found(format!(
                                "build not found: {name}@{content_hash} bound to cache partition \
                                 {partition}"
                            ))
                        })?;
                return Self::serve_resolved_build(conn, build);
            }
        };
        Self::resolve_template_build(conn, name, content_hash, partition)
    }

    /// The step every resolution ends with: the build's digest is checked,
    /// and its LRU recency touched (see [`Self::resolve_template_build`]).
    fn serve_resolved_build(
        conn: &crate::db::Connection,
        build: crate::db::BuildRow,
    ) -> Result<crate::db::BuildRow, Status> {
        validate_content_hash(&build.content_hash)?;
        touch_lru(
            conn,
            &build.name,
            &build.content_hash,
            build.cache_partition,
        );
        Ok(build)
    }

    /// Inner build logic used by desired base-snapshot reconciliation.
    /// Writes snapshot to the versioned snapshot dir.
    pub(super) async fn do_build_base_snapshot(
        &self,
        sbx_client: &mut pplx_space_sbx_mgr_client::SandboxManagerGrpcClient,
        args: BuildBaseSnapshotArgs<'_>,
    ) -> Result<BuiltBaseSnapshot, CaptureError> {
        let BuildBaseSnapshotArgs {
            sandbox_id,
            checkpoint_sent,
            template_name,
            content_hash,
            partition,
            vcpu,
            memory_mib,
            ready_timeout,
        } = args;

        // 2. Start the sandbox and block until the guest reports ready.
        sbx_client
            .start(base_snapshot_start_request(
                sandbox_id.to_string(),
                vcpu,
                memory_mib,
                ready_timeout,
            ))
            .await
            .map_err(|e| Status::internal(format!("sbx start: {e}")))?;

        let app_check = sbx_client
            .wait_template_apps(pplx_space_sbx_mgr_client::proto::WaitTemplateAppsRequest {
                sandbox_id: sandbox_id.to_string(),
            })
            .await
            .map_err(|e| Status::internal(format!("snapshot app check: {e}")))?
            .into_inner();
        let app_warning = app_check.warnings.join("; ");
        if !app_warning.is_empty() {
            tracing::warn!(template = template_name, content_hash, warning = %app_warning,
                "capturing base snapshot with best-effort app warning");
        }

        // 3. Pause the VM
        sbx_client
            .pause(pplx_space_sbx_mgr_client::proto::PauseRequest {
                sandbox_id: sandbox_id.to_string(),
            })
            .await
            .map_err(|e| Status::internal(format!("sbx pause: {e}")))?;

        // 4. Ask sbx-manager to authorize and create the template base snapshot.
        *checkpoint_sent = true;
        let snapshot_resp = sbx_client
            .create_template_base_snapshot(
                pplx_space_sbx_mgr_client::proto::CreateTemplateBaseSnapshotRequest {
                    sandbox_id: sandbox_id.to_string(),
                    vcpu,
                    memory_mib,
                    cache_partition: Some(partition.key()),
                },
            )
            .await
            .map_err(CaptureError::checkpoint)?;
        let snapshot_resp = snapshot_resp.into_inner();
        let snap_hash = snapshot_resp.snapshot_hash;
        let snapshot_memory_mib = if snapshot_resp.memory_mib == 0 {
            memory_mib
        } else {
            snapshot_resp.memory_mib
        };
        if snapshot_memory_mib != memory_mib {
            tracing::info!(
                template = %template_name,
                content_hash,
                requested_snapshot_memory_mib = memory_mib,
                actual_snapshot_memory_mib = snapshot_memory_mib,
                "template base snapshot memory differed from request"
            );
        }

        // 5. Verify sbx-manager created the canonical memory artifact.
        let snap_dir = snapshot_dir(
            template_name,
            content_hash,
            partition,
            vcpu,
            snapshot_memory_mib,
        );
        let snapshot_base = format!("{snap_dir}/snapshot.base");
        std::fs::metadata(&snapshot_base)
            .map_err(|e| Status::internal(format!("stat snapshot.base {snapshot_base}: {e}")))?;

        // 6. Publish only after required apps passed. Best-effort failures are
        // logged above. User lifecycle readiness stays agent-only.
        let published = self
            .publish_captured_base_snapshot(
                crate::db::SnapshotKey {
                    name: template_name,
                    content_hash,
                    cache_partition: partition,
                    vcpu,
                    memory_mib: snapshot_memory_mib,
                },
                &snap_hash,
                std::path::Path::new(&snap_dir),
            )
            .await?;
        if !published {
            return Err(Status::not_found(format!(
                "template build {template_name}@{} was deleted during its base snapshot \
                 capture; the snapshot was discarded",
                partition.build_dir_name(content_hash)
            ))
            .into());
        }
        crate::node_state_sync::mark_template_dirty(&self.db, template_name);

        // 7. Invalidate existing pool sandboxes for this template, when they
        // boot this partition's build.
        {
            let sbx_connect = pplx_space_sbx_mgr_client::connect()
                .await
                .map_err(|e| e.to_string());
            if let Ok(mut pool_sbx_client) = sbx_connect
                && let Ok(sandboxes) =
                    pplx_space_sbx_mgr_client::list_all_sandboxes(&mut pool_sbx_client).await
            {
                let members: Vec<String> = sandboxes
                    .into_iter()
                    .filter(|sbx| sbx.pool_template.as_deref() == Some(template_name))
                    .map(|sbx| sbx.sandbox_id)
                    .collect();
                // The build each member booted, from its own execution. A
                // legacy rebuild invalidates them all, so it needs none.
                let booted: std::collections::HashMap<String, crate::db::TemplateCachePartition> =
                    if partition == crate::db::TemplateCachePartition::Legacy || members.is_empty()
                    {
                        std::collections::HashMap::new()
                    } else {
                        pool_sbx_client
                            .state(pplx_space_sbx_mgr_client::proto::StateRequest {
                                sandbox_ids: members.clone(),
                            })
                            .await
                            .map(|response| {
                                response
                                    .into_inner()
                                    .sandboxes
                                    .into_iter()
                                    .filter_map(|info| {
                                        let booted =
                                            pool_sandbox_partition(info.execution.as_ref())?;
                                        Some((info.sandbox_id, booted))
                                    })
                                    .collect()
                            })
                            .unwrap_or_default()
                    };
                for sandbox_id in members {
                    if !snapshot_invalidates_pool_sandbox(
                        partition,
                        booted.get(&sandbox_id).copied(),
                    ) {
                        continue;
                    }
                    let _ = pool_sbx_client
                        .stop(pplx_space_sbx_mgr_client::proto::StopRequest {
                            sandbox_id: sandbox_id.clone(),
                            template_filter: None,
                            blocking: true,
                            immediate_kill: false,
                        })
                        .await;
                    let _ = pool_sbx_client
                        .delete(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                            sandbox_id,
                            template_filter: None,
                            blocking: true,
                            discard_retained_filesystem_reason: None,
                        })
                        .await;
                }
            }
            tracing::debug!(
                template = %template_name,
                "invalidated pool sandboxes after base snapshot rebuild"
            );
        }

        Ok(BuiltBaseSnapshot {
            memory_mib: snapshot_memory_mib,
        })
    }

    /// Record a captured base snapshot, whose files sandbox-manager wrote to
    /// `snapshot_dir`, while its build still has a row in its partition.
    /// Returns whether it did.
    ///
    /// Runs under the digest's claim, waiting for it: the capture takes
    /// minutes without it, so `DeleteTemplateBuild`, `DeleteTemplate` or an
    /// eviction can remove the build meanwhile. Under the claim none of them
    /// is mid-way, so the row is either there and ready, or gone. A build
    /// that's gone, or still `deleting` after an interrupted eviction, gets
    /// no snapshot row, and the captured files are removed instead of being
    /// left for nothing to own.
    ///
    /// The capture has written its files by now, so the publish runs in its
    /// own task: a caller whose build timeout fires while the claim is held
    /// elsewhere, such as by a GC check of another partition's dir, stops
    /// waiting, but the publish still records the snapshot or removes its
    /// files. Its errors are logged there, since that caller may be gone.
    pub(super) async fn publish_captured_base_snapshot(
        &self,
        key: crate::db::SnapshotKey<'_>,
        snapshot_hash: &str,
        snapshot_dir: &std::path::Path,
    ) -> Result<bool, Status> {
        let service = self.clone();
        let (name, hash, snapshot_hash, snapshot_dir) = (
            key.name.to_string(),
            key.content_hash.to_string(),
            snapshot_hash.to_string(),
            snapshot_dir.to_path_buf(),
        );
        let (partition, vcpu, memory_mib) = (key.cache_partition, key.vcpu, key.memory_mib);
        let publish = tokio::spawn(async move {
            let key = crate::db::SnapshotKey {
                name: &name,
                content_hash: &hash,
                cache_partition: partition,
                vcpu,
                memory_mib,
            };
            let published = service
                .publish_captured_base_snapshot_now(key, &snapshot_hash, &snapshot_dir)
                .await;
            if let Err(error) = &published {
                tracing::warn!(
                    template = %name,
                    content_hash = %hash,
                    cache_partition = %partition,
                    vcpu,
                    memory_mib,
                    dir = %snapshot_dir.display(),
                    %error,
                    "could not publish a captured base snapshot"
                );
            }
            published
        });
        publish.await.unwrap_or_else(|error| {
            tracing::warn!(
                template = %key.name,
                content_hash = %key.content_hash,
                cache_partition = %key.cache_partition,
                %error,
                "base snapshot publish task failed"
            );
            Err(Status::internal(format!(
                "base snapshot publish task: {error}"
            )))
        })
    }

    /// [`Self::publish_captured_base_snapshot`]'s work, in the caller's task.
    async fn publish_captured_base_snapshot_now(
        &self,
        key: crate::db::SnapshotKey<'_>,
        snapshot_hash: &str,
        snapshot_dir: &std::path::Path,
    ) -> Result<bool, Status> {
        let _claim = self
            .volume_puller
            .claim_digest(key.name, key.content_hash)
            .await;
        let published = {
            let db = self.db.clone();
            let (name, hash, snapshot_hash) = (
                key.name.to_string(),
                key.content_hash.to_string(),
                snapshot_hash.to_string(),
            );
            let (partition, vcpu, memory_mib) = (key.cache_partition, key.vcpu, key.memory_mib);
            tokio::task::spawn_blocking(move || {
                let conn = db
                    .lock()
                    .map_err(|_| crate::db::mutex_poison_error("base snapshot upsert"))?;
                let live = crate::db::get_build(&conn, &name, &hash, partition)?
                    .is_some_and(|build| build.state != "deleting");
                if !live {
                    return Ok(false);
                }
                crate::db::upsert_snapshot(
                    &conn,
                    crate::db::SnapshotKey {
                        name: &name,
                        content_hash: &hash,
                        cache_partition: partition,
                        vcpu,
                        memory_mib,
                    },
                    &snapshot_hash,
                )
                .map(|()| true)
            })
            .await
            .map_err(|e| Status::internal(format!("spawn_blocking: {e}")))?
            .map_err(|e| Status::internal(format!("db upsert_snapshot: {e}")))?
        };
        if !published {
            tracing::warn!(
                template = %key.name,
                content_hash = %key.content_hash,
                cache_partition = %key.cache_partition,
                vcpu = key.vcpu,
                memory_mib = key.memory_mib,
                dir = %snapshot_dir.display(),
                "template build was deleted during its base snapshot capture; discarding the snapshot"
            );
            match std::fs::remove_dir_all(snapshot_dir) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(Status::internal(format!(
                        "remove discarded base snapshot dir {}: {error}",
                        snapshot_dir.display()
                    )));
                }
            }
            // The build's snapshot dir, if this was its only snapshot.
            if let Some(build_snapshots) = snapshot_dir.parent() {
                let _ = std::fs::remove_dir(build_snapshots);
            }
        }
        Ok(published)
    }

    pub(super) async fn build_base_snapshot_for_resolved(
        &self,
        template_name: &str,
        content_hash: &str,
        partition: crate::db::TemplateCachePartition,
        vcpu: u32,
        memory_mib: u32,
        ready_timeout: u32,
    ) -> Result<BuiltBaseSnapshot, Status> {
        // Before any socket or host access: in production the artifact root
        // is the host template dir, and a test service's temp root has no
        // rootfs, so its capture stops here.
        let rootfs = build_artifacts_dir(
            &self.artifact_store.root,
            template_name,
            content_hash,
            partition,
        )
        .join("rootfs.ext4");
        if !rootfs.exists() {
            return Err(Status::not_found(format!(
                "template rootfs not found: {}",
                rootfs.display()
            )));
        }
        let requested_memory_mib = memory_mib;
        let resolved_memory =
            resolve_sandbox_memory(memory_mib, self.sbx_connect_retry_policy).await?;
        let memory_mib = resolved_memory.effective_memory_mib;
        if memory_mib < requested_memory_mib {
            tracing::info!(
                template = %template_name,
                content_hash,
                requested_snapshot_memory_mib = resolved_memory.requested_memory_mib,
                effective_snapshot_memory_mib = memory_mib,
                sandbox_guest_memory_max_mib = resolved_memory.guest_memory_max_mib,
                sandbox_cgroup_memory_mib = resolved_memory.cgroup_memory_mib,
                sandbox_cgroup_memory_max_mib = resolved_memory.cgroup_memory_max_mib,
                sandbox_memory_headroom_mib = resolved_memory.memory_headroom_mib,
                "clamped template base snapshot build memory to sandbox policy"
            );
        }
        let bdir = build_dir(template_name, content_hash, partition);

        // Read the template's runtime disk size from metadata. The base
        // snapshot's cold-boot sandbox needs to be CoW-cloned and resized to
        // this size before it boots — otherwise the snapshot bakes in
        // whatever shape the digest_dir rootfs has on disk (compact post-
        // register, expanded post-pull), and pool sandboxes restored from a
        // compact-shaped snapshot are too small for runtime workloads.
        let snapshot_rootfs_size_mb =
            crate::rootfs_cache::rootfs_size_mb_from_metadata(std::path::Path::new(&bdir))
                .map_err(|error| {
                    Status::failed_precondition(format!(
                        "read disk_size_mb for {template_name}@{content_hash}: {error}"
                    ))
                })?;

        let runtime = {
            let db = self.db.clone();
            let name = template_name.to_owned();
            let hash = content_hash.to_owned();
            tokio::task::spawn_blocking(move || {
                let conn = db
                    .lock()
                    .map_err(|_| Status::internal("template DB mutex poisoned"))?;
                let build = crate::db::get_build(&conn, &name, &hash, partition)
                    .map_err(|error| Status::internal(error.to_string()))?
                    .ok_or_else(|| Status::not_found("base snapshot template build disappeared"))?;
                build
                    .runtime
                    .parse::<pplx_space_execution_spec::RuntimeKind>()
                    .map_err(|error| Status::failed_precondition(error.to_string()))
            })
            .await
            .map_err(|error| Status::internal(error.to_string()))??
        };

        let mut sbx_client = pplx_space_sbx_mgr_client::connect()
            .await
            .map_err(|e| Status::internal(format!("cannot connect to sbx-manager: {e}")))?;

        // Build the base snapshot from a cold boot of the template rootfs.
        // Pool sandboxes can still start from this snapshot; the snapshot
        // builder itself must not snapshot a guest restored from an older
        // snapshot, or stale guest/sidecar state can get baked back in.
        let mut creator = sbx_client.clone();
        self.capture_in_temporary_sandbox(
            base_snapshot_create_request(
                template_name,
                content_hash,
                partition,
                snapshot_rootfs_size_mb,
                runtime,
            ),
            ready_timeout,
            async |request| creator.create(request).await,
            async |sandbox_id, checkpoint_sent| {
                self.do_build_base_snapshot(
                    &mut sbx_client,
                    BuildBaseSnapshotArgs {
                        sandbox_id,
                        checkpoint_sent,
                        template_name,
                        content_hash,
                        partition,
                        vcpu,
                        memory_mib,
                        ready_timeout,
                    },
                )
                .await
            },
            // The capture channel can still point at a draining predecessor.
            // Dial the current socket on each cleanup attempt.
            |request| async move { lazy_dedicated().stop(request).await },
            |request| async move { lazy_dedicated().delete(request).await },
        )
        .await
    }

    pub(super) async fn capture_in_temporary_sandbox<Stop, Delete>(
        &self,
        request: sbx_proto::CreateRequest,
        ready_timeout: u32,
        create: impl AsyncFnOnce(
            sbx_proto::CreateRequest,
        ) -> Result<Response<sbx_proto::CreateResponse>, Status>,
        build: impl AsyncFnOnce(&str, &mut bool) -> Result<BuiltBaseSnapshot, CaptureError>,
        mut stop: impl FnMut(sbx_proto::StopRequest) -> Stop,
        mut delete: impl FnMut(sbx_proto::DeleteRequest) -> Delete,
    ) -> Result<BuiltBaseSnapshot, Status>
    where
        Stop: Future<Output = Result<Response<sbx_proto::StopResponse>, Status>>,
        Delete: Future<Output = Result<Response<sbx_proto::DeleteResponse>, Status>>,
    {
        let (mut claim, template) = self.begin_capture(&request).await?;
        let assigned_hash = if request.sandbox_id.is_none() {
            Some(
                request
                    .content_hash
                    .clone()
                    .ok_or_else(|| Status::internal("missing capture digest"))?,
            )
        } else {
            None
        };
        let create_resp = match create(request).await {
            Ok(response) => response,
            Err(error) if assigned_hash.is_some() => {
                // There is no unique recovery key if the reply never arrives.
                return Err(Status::internal(format!("sbx create: {error}")));
            }
            Err(error) => {
                let sandbox_id = &claim.key;
                if create_not_dispatched(&error) {
                    self.forget_capture(sandbox_id, &template).await;
                } else if !unconfirmed(&error) {
                    // Cold, non-autostart Create rejects these before insertion.
                    // A conflicting row does not belong to this request.
                    if matches!(
                        error.code(),
                        tonic::Code::AlreadyExists
                            | tonic::Code::InvalidArgument
                            | tonic::Code::PermissionDenied
                            | tonic::Code::FailedPrecondition
                            | tonic::Code::NotFound
                            | tonic::Code::Unimplemented
                    ) || pplx_space_sbx_mgr_client::is_restart_retry_on_successor(&error)
                    {
                        self.forget_capture(sandbox_id, &template).await;
                    } else {
                        // Create inserts inline. Once it returns, no later insert
                        // can invalidate a complete inventory that omits this ID.
                        self.observe_capture(sandbox_id, &template).await;
                    }
                }
                return Err(Status::internal(format!("sbx create: {error}")));
            }
        };
        let response = create_resp.into_inner();
        let returned_id = response.sandbox_id;
        if assigned_hash.is_some() {
            if response.reused_existing
                || !returned_id
                    .parse::<pplx_space_sandbox_model::SandboxId>()
                    .is_ok_and(|id| id.to_string() == returned_id)
            {
                return Err(Status::internal(
                    "invalid assigned capture sandbox identity",
                ));
            }
            // Acquire the ID claim before releasing the provisional claim.
            claim = self.claim_capture(returned_id)?;
        } else {
            let sandbox_id = &claim.key;
            if returned_id != *sandbox_id {
                tracing::warn!(%sandbox_id, %returned_id, %template, "Create returned a different capture sandbox");
                return Err(Status::internal("unexpected capture sandbox identity"));
            }
            self.observe_capture(sandbox_id, &template).await;
        }
        let sandbox_id = &claim.key;

        let build_timeout = Duration::from_secs(
            u64::from(ready_timeout).saturating_add(BASE_SNAPSHOT_BUILD_TIMEOUT_GRACE_SECS),
        );
        // Avoid inline teardown after an ambiguous checkpoint. Recovery skips
        // Checkpointing in List, but Delete can interrupt a checkpoint admitted
        // after the listed state was read.
        let mut checkpoint_sent = false;
        let result = match tokio::time::timeout(build_timeout, async {
            // A crash before this commit can strand a server-assigned
            // sandbox. Do not start it until recorded; a write failure
            // still takes the bounded inline cleanup path.
            if let Some(hash) = assigned_hash {
                self.record_assigned_capture(sandbox_id, &template, hash)
                    .await?;
            }
            build(sandbox_id, &mut checkpoint_sent).await
        })
        .await
        {
            Ok(Ok(built)) => Ok(built),
            Ok(Err(CaptureError::Failed(error))) => Err(error),
            Ok(Err(error @ CaptureError::CheckpointUnconfirmed(_))) => {
                tracing::warn!(%sandbox_id, %template, %error, "checkpoint unconfirmed; deferring capture cleanup");
                return Err(Status::internal(error.to_string()));
            }
            Err(_) => {
                let error = Status::deadline_exceeded(format!(
                    "template base snapshot build timed out after {}s",
                    build_timeout.as_secs()
                ));
                if checkpoint_sent {
                    tracing::warn!(%sandbox_id, %template, %error, "build timed out after checkpoint dispatch; deferring capture cleanup");
                    return Err(error);
                }
                Err(error)
            }
        };

        // Stop must not spend Delete's budget or run again after Delete
        // may have been admitted, even if its reply was lost.
        if let Err(error) = retry_capture_cleanup("Stop", || {
            stop(sbx_proto::StopRequest {
                sandbox_id: sandbox_id.clone(),
                template_filter: None,
                blocking: true,
                immediate_kill: false,
            })
        })
        .await
        {
            tracing::warn!(
                %sandbox_id, %template, %error,
                "could not confirm that the temporary base snapshot sandbox stopped; attempting delete"
            );
        }
        match retry_capture_cleanup("Delete", || {
            delete(sbx_proto::DeleteRequest {
                sandbox_id: sandbox_id.clone(),
                template_filter: None,
                // Admission persists the delete; sandbox-manager owns completion.
                blocking: false,
                discard_retained_filesystem_reason: None,
            })
        })
        .await
        {
            Ok(Some(reply)) if reply.deleted_ids.contains(sandbox_id) => {
                self.forget_capture(sandbox_id, &template).await;
            }
            Ok(_) => {
                tracing::warn!(%sandbox_id, %template, "capture delete admission not acknowledged")
            }
            Err(error) => tracing::warn!(
                %sandbox_id, %template, %error,
                "temporary base snapshot sandbox cleanup deferred to recovery"
            ),
        }

        result
    }

    pub(super) fn snapshot_files_exist_in_dir(dir: &str) -> bool {
        std::path::Path::new(&format!("{dir}/snapshot.base")).exists()
            && std::path::Path::new(&format!("{dir}/vmstate.base")).exists()
    }

    pub(super) fn snapshot_files_exist(
        template_name: &str,
        content_hash: &str,
        partition: crate::db::TemplateCachePartition,
        vcpu: u32,
        memory_mib: u32,
    ) -> bool {
        let dir = snapshot_dir(template_name, content_hash, partition, vcpu, memory_mib);
        Self::snapshot_files_exist_in_dir(&dir)
    }

    pub(super) async fn delete_base_snapshots_for_template(
        &self,
        template: &str,
    ) -> Result<bool, Status> {
        validate_template_name(template)?;

        let db = self.db.clone();
        let template_for_db = template.to_string();
        let db_had_snapshots = tokio::task::spawn_blocking(move || {
            let conn = db
                .lock()
                .map_err(|_| Status::internal("db mutex poisoned while deleting base snapshots"))?;
            let builds = crate::db::list_builds_by_name(&conn, &template_for_db)
                .map_err(|e| Status::internal(format!("db list_builds_by_name: {e}")))?;
            let mut had_snapshots = false;
            for build in builds {
                let snapshots = crate::db::list_snapshots(
                    &conn,
                    &build.name,
                    &build.content_hash,
                    build.cache_partition,
                )
                .map_err(|e| Status::internal(format!("db list_snapshots: {e}")))?;
                had_snapshots |= !snapshots.is_empty();
                crate::db::delete_snapshots_for_build(
                    &conn,
                    &build.name,
                    &build.content_hash,
                    build.cache_partition,
                )
                .map_err(|e| Status::internal(format!("db delete_snapshots_for_build: {e}")))?;
            }
            Ok::<_, Status>(had_snapshots)
        })
        .await
        .map_err(|e| Status::internal(format!("spawn_blocking: {e}")))??;

        let snapshots_base = format!("{TEMPLATE_DIR}/{template}/snapshots");
        let disk_had_snapshots = std::path::Path::new(&snapshots_base).exists();
        if disk_had_snapshots {
            std::fs::remove_dir_all(&snapshots_base)
                .map_err(|e| Status::internal(format!("remove snapshot dir: {e}")))?;
        }

        let changed = db_had_snapshots || disk_had_snapshots;
        if changed {
            crate::node_state_sync::mark_template_dirty(&self.db, template);
        }
        Ok(changed)
    }

    pub(super) async fn prune_base_snapshots_except(
        &self,
        template: &str,
        keep_name: &str,
        keep_content_hash: &str,
        keep_partition: crate::db::TemplateCachePartition,
        keep_vcpu: u32,
        keep_memory_mib: u32,
    ) -> Result<bool, Status> {
        validate_template_name(template)?;

        let db = self.db.clone();
        let keep_name = keep_name.to_string();
        let keep_content_hash = keep_content_hash.to_string();
        let stale_snapshots = tokio::task::spawn_blocking(move || {
            let conn = db
                .lock()
                .map_err(|_| Status::internal("db mutex poisoned while listing stale snapshots"))?;
            let mut stale_snapshots = Vec::new();
            let snapshots =
                crate::db::list_snapshots(&conn, &keep_name, &keep_content_hash, keep_partition)
                    .map_err(|e| Status::internal(format!("db list_snapshots: {e}")))?;
            for snapshot in snapshots {
                if snapshot.vcpu == keep_vcpu && snapshot.memory_mib == keep_memory_mib {
                    continue;
                }
                stale_snapshots.push((
                    snapshot.name,
                    snapshot.content_hash,
                    snapshot.vcpu,
                    snapshot.memory_mib,
                ));
            }
            Ok::<_, Status>(stale_snapshots)
        })
        .await
        .map_err(|e| Status::internal(format!("spawn_blocking: {e}")))??;

        let mut pruned = false;
        for (name, content_hash, vcpu, memory_mib) in stale_snapshots {
            let dir = snapshot_dir(&name, &content_hash, keep_partition, vcpu, memory_mib);
            match std::fs::remove_dir_all(&dir) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(Status::internal(format!(
                        "remove stale snapshot dir {dir}: {err}"
                    )));
                }
            }

            let db = self.db.clone();
            tokio::task::spawn_blocking(move || {
                let conn = db.lock().map_err(|_| {
                    Status::internal("db mutex poisoned while deleting stale snapshot")
                })?;
                crate::db::delete_snapshot(
                    &conn,
                    crate::db::SnapshotKey {
                        name: &name,
                        content_hash: &content_hash,
                        cache_partition: keep_partition,
                        vcpu,
                        memory_mib,
                    },
                )
                .map_err(|e| Status::internal(format!("db delete_snapshot: {e}")))
            })
            .await
            .map_err(|e| Status::internal(format!("spawn_blocking: {e}")))??;
            pruned = true;
        }

        if pruned {
            crate::node_state_sync::mark_template_dirty(&self.db, template);
        }
        Ok(pruned)
    }

    pub(super) async fn reconcile_desired_base_snapshot(
        &self,
        template: &str,
    ) -> SnapshotReconcileOutcome {
        let template = template.to_string();
        let reconcile_lock = {
            let mut locks = match self.snapshot_reconcile_locks.lock() {
                Ok(locks) => locks,
                Err(_error) => {
                    return SnapshotReconcileOutcome {
                        error: Some(
                            "snapshot reconcile lock map mutex poisoned while starting reconcile"
                                .to_string(),
                        ),
                        ..Default::default()
                    };
                }
            };
            // Map-only Arcs are idle; active reconciles hold their own clone.
            locks.retain(|_, lock| Arc::strong_count(lock) > 1);
            Arc::clone(
                locks
                    .entry(template.clone())
                    .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
            )
        };
        let reconcile_guard = match reconcile_lock.try_lock_owned() {
            Ok(guard) => guard,
            Err(_) => {
                tracing::debug!(
                    template = %template,
                    "desired base snapshot reconcile already in progress"
                );
                return SnapshotReconcileOutcome {
                    in_progress: true,
                    ..Default::default()
                };
            }
        };

        let settings = {
            let db = self.db.clone();
            let template = template.clone();
            match tokio::task::spawn_blocking(move || {
                let conn = db
                    .lock()
                    .map_err(|_| crate::db::mutex_poison_error("load snapshot settings"))?;
                crate::db::get_template_settings(&conn, &template)
            })
            .await
            {
                Ok(Ok(settings)) => settings,
                Ok(Err(err)) => {
                    return SnapshotReconcileOutcome {
                        error: Some(format!("db get_template_settings: {err}")),
                        ..Default::default()
                    };
                }
                Err(err) => {
                    return SnapshotReconcileOutcome {
                        error: Some(format!("spawn_blocking: {err}")),
                        ..Default::default()
                    };
                }
            }
        };

        let Some(settings) = settings else {
            return SnapshotReconcileOutcome::default();
        };

        if settings.base_snapshot_policy_set_at.is_none() {
            return SnapshotReconcileOutcome::default();
        }

        if !settings.ensure_base_snapshot {
            match self.delete_base_snapshots_for_template(&template).await {
                Ok(snapshot_deleted) => {
                    self.record_snapshot_reconcile_result(&template, None).await;
                    return SnapshotReconcileOutcome {
                        reconciled: true,
                        snapshot_deleted,
                        ..Default::default()
                    };
                }
                Err(err) => {
                    let message = err.message().to_string();
                    self.record_snapshot_reconcile_result(&template, Some(&message))
                        .await;
                    return SnapshotReconcileOutcome {
                        reconciled: true,
                        error: Some(message),
                        ..Default::default()
                    };
                }
            }
        }

        let resolved_memory = match resolve_sandbox_memory(
            settings.snapshot_memory_mib,
            self.sbx_connect_retry_policy,
        )
        .await
        {
            Ok(memory) => memory,
            Err(err) => {
                let message = err.message().to_string();
                self.record_snapshot_reconcile_result(&template, Some(&message))
                    .await;
                return SnapshotReconcileOutcome {
                    reconciled: true,
                    error: Some(message),
                    ..Default::default()
                };
            }
        };
        let snapshot_vcpu = settings.snapshot_vcpu;
        let snapshot_memory_mib = resolved_memory.effective_memory_mib;
        if snapshot_memory_mib < settings.snapshot_memory_mib {
            tracing::info!(
                template = %template,
                requested_snapshot_memory_mib = resolved_memory.requested_memory_mib,
                effective_snapshot_memory_mib = snapshot_memory_mib,
                sandbox_guest_memory_max_mib = resolved_memory.guest_memory_max_mib,
                sandbox_cgroup_memory_mib = resolved_memory.cgroup_memory_mib,
                sandbox_cgroup_memory_max_mib = resolved_memory.cgroup_memory_max_mib,
                sandbox_memory_headroom_mib = resolved_memory.memory_headroom_mib,
                "clamped template base snapshot memory to sandbox policy"
            );
        }

        // Every cache partition of the template keeps its own base snapshot:
        // an environment's twin of a release cold-boots and is captured under
        // that environment, so its memory state never comes from another one.
        let partitions = {
            let db = self.db.clone();
            let template = template.clone();
            tokio::task::spawn_blocking(move || {
                let conn = db.lock().map_err(|_| {
                    Status::internal("db mutex poisoned while listing build partitions")
                })?;
                crate::db::list_build_partitions(&conn, &template)
                    .map_err(|e| Status::internal(format!("db list_build_partitions: {e}")))
            })
            .await
        };
        let partitions = match partitions {
            // No builds: resolving the legacy partition reports NotFound.
            Ok(Ok(partitions)) if partitions.is_empty() => {
                vec![crate::db::TemplateCachePartition::Legacy]
            }
            Ok(Ok(partitions)) => partitions,
            Ok(Err(err)) => {
                let message = err.message().to_string();
                self.record_snapshot_reconcile_result(&template, Some(&message))
                    .await;
                return SnapshotReconcileOutcome {
                    reconciled: true,
                    error: Some(message),
                    ..Default::default()
                };
            }
            Err(err) => {
                let message = format!("spawn_blocking: {err}");
                self.record_snapshot_reconcile_result(&template, Some(&message))
                    .await;
                return SnapshotReconcileOutcome {
                    reconciled: true,
                    error: Some(message),
                    ..Default::default()
                };
            }
        };

        // The reconcile lock stays held until every partition settles, and
        // the result is recorded, even if the caller stops waiting.
        let service = self.clone_for_snapshot_reconcile();
        let task_template = template.clone();
        let reconcile_task = tokio::spawn(async move {
            let _reconcile_guard = reconcile_guard;
            let mut combined = PartitionReconcile::default();
            for partition in partitions {
                let reconciled = service
                    .reconcile_partition_base_snapshot(
                        &task_template,
                        partition,
                        snapshot_vcpu,
                        snapshot_memory_mib,
                    )
                    .await;
                combined.merge(partition, reconciled);
            }
            if let Some(error) = combined.recorded_result() {
                service
                    .record_snapshot_reconcile_result(&task_template, error)
                    .await;
            }
            combined
        });

        match reconcile_task.await {
            Ok(combined) => combined.outcome,
            Err(err) => {
                let message = format!("base snapshot reconcile task failed: {err}");
                self.record_snapshot_reconcile_result(&template, Some(&message))
                    .await;
                SnapshotReconcileOutcome {
                    reconciled: true,
                    error: Some(message),
                    ..Default::default()
                }
            }
        }
    }

    /// Ensure the newest build of one cache partition has the desired base
    /// snapshot, capturing it when missing.
    pub(super) async fn reconcile_partition_base_snapshot(
        &self,
        template: &str,
        partition: crate::db::TemplateCachePartition,
        snapshot_vcpu: u32,
        snapshot_memory_mib: u32,
    ) -> PartitionReconcile {
        let resolved = {
            let db = self.db.clone();
            let template = template.to_string();
            tokio::task::spawn_blocking(move || {
                let conn = db.lock().map_err(|_| {
                    Status::internal("db mutex poisoned while resolving desired snapshot")
                })?;
                // Transitional M3a behavior: desired snapshot policy follows
                // this node's local latest build until cluster-pinned template
                // hashes/aliases land and the caller can pass an exact hash.
                // Exactly this partition: a sibling's build isn't this
                // partition's to capture.
                let build = crate::db::get_latest_build_in_partition(&conn, &template, partition)
                    .map_err(|e| Status::internal(format!("db get_latest_build: {e}")))?
                    .ok_or_else(|| {
                        Status::not_found(format!("no builds found for '{template}'"))
                    })?;
                validate_content_hash(&build.content_hash)?;
                let snapshot = crate::db::get_snapshot(
                    &conn,
                    crate::db::SnapshotKey {
                        name: &build.name,
                        content_hash: &build.content_hash,
                        cache_partition: partition,
                        vcpu: snapshot_vcpu,
                        memory_mib: snapshot_memory_mib,
                    },
                )
                .map_err(|e| Status::internal(format!("db get_snapshot: {e}")))?;
                Ok::<_, Status>((build.name, build.content_hash, snapshot))
            })
            .await
        };

        let (name, content_hash, snapshot) = match resolved {
            Ok(Ok(resolved)) => resolved,
            Ok(Err(err)) => return PartitionReconcile::failed(None, err.message().to_string()),
            Err(err) => return PartitionReconcile::failed(None, format!("spawn_blocking: {err}")),
        };

        let snapshot_ok = snapshot.is_some()
            && Self::snapshot_files_exist(
                &name,
                &content_hash,
                partition,
                snapshot_vcpu,
                snapshot_memory_mib,
            );
        if snapshot_ok {
            return match self
                .prune_base_snapshots_except(
                    template,
                    &name,
                    &content_hash,
                    partition,
                    snapshot_vcpu,
                    snapshot_memory_mib,
                )
                .await
            {
                Ok(snapshot_deleted) => PartitionReconcile::recorded(SnapshotReconcileOutcome {
                    reconciled: true,
                    snapshot_deleted,
                    content_hash: Some(content_hash),
                    ..Default::default()
                }),
                Err(err) => {
                    PartitionReconcile::failed(Some(content_hash), err.message().to_string())
                }
            };
        }

        // Backoff is per build dir, so a failed twin doesn't hold back its
        // sibling partitions.
        let backoff_key = partition.build_dir_name(&content_hash);
        let retry_allowed = match self.snapshot_retry_backoff.lock() {
            Ok(mut backoff) => backoff.allows(&name, &backoff_key, std::time::Instant::now()),
            Err(_) => {
                return PartitionReconcile::unrecorded(SnapshotReconcileOutcome {
                    error: Some("snapshot backoff mutex poisoned".into()),
                    ..Default::default()
                });
            }
        };
        if !retry_allowed {
            return PartitionReconcile::unrecorded(SnapshotReconcileOutcome {
                content_hash: Some(content_hash),
                error: Some("snapshot preparation retry deferred after failure (five-minute per-build backoff)".into()),
                ..Default::default()
            });
        }
        {
            let db = self.db.clone();
            let template_to_record = template.to_string();
            let (build_name, build_hash) = (name.clone(), content_hash.clone());
            let recorded = tokio::task::spawn_blocking(move || {
                let conn = db.lock().map_err(|_| {
                    crate::db::mutex_poison_error("record snapshot reconcile started")
                })?;
                // Only a starting capture touches its build, to keep it from
                // eviction while it runs. A reconcile that finds the snapshot,
                // or that backoff defers, serves no request: touching there
                // would keep every partition's build warm on any sibling's
                // snapshot miss.
                touch_lru(&conn, &build_name, &build_hash, partition);
                crate::db::record_snapshot_reconcile_started(&conn, &template_to_record)
            })
            .await;
            if !matches!(recorded, Ok(Ok(()))) {
                tracing::warn!(template, "could not record snapshot reconcile start");
            }
        }

        // Its own task, so a panicking capture defers this partition's retry
        // like any other failure.
        let service = self.clone_for_snapshot_reconcile();
        let (task_name, task_content_hash) = (name.clone(), content_hash.clone());
        let result = tokio::spawn(async move {
            service
                .build_base_snapshot_for_resolved(
                    &task_name,
                    &task_content_hash,
                    partition,
                    snapshot_vcpu,
                    snapshot_memory_mib,
                    BASE_SNAPSHOT_BUILD_READY_TIMEOUT_SECS,
                )
                .await
        })
        .await
        .unwrap_or_else(|err| {
            Err(Status::internal(format!(
                "base snapshot reconcile task failed: {err}"
            )))
        });
        match result {
            Ok(built) => {
                match self
                    .prune_base_snapshots_except(
                        template,
                        &name,
                        &content_hash,
                        partition,
                        snapshot_vcpu,
                        built.memory_mib,
                    )
                    .await
                {
                    Ok(snapshot_deleted) => {
                        PartitionReconcile::recorded(SnapshotReconcileOutcome {
                            reconciled: true,
                            snapshot_built: true,
                            snapshot_deleted,
                            content_hash: Some(content_hash),
                            ..Default::default()
                        })
                    }
                    Err(err) => {
                        let mut failed = PartitionReconcile::failed(
                            Some(content_hash),
                            err.message().to_string(),
                        );
                        failed.outcome.snapshot_built = true;
                        failed
                    }
                }
            }
            Err(err) => {
                let message = err.message().to_string();
                self.defer_failed_snapshot(&name, &backoff_key);
                tracing::warn!(template, content_hash, cache_partition = %partition, error = %message,
                    "base snapshot preparation failed; cold boot remains available");
                PartitionReconcile::failed(Some(content_hash), message)
            }
        }
    }

    fn defer_failed_snapshot(&self, name: &str, hash: &str) {
        match self.snapshot_retry_backoff.lock() {
            Ok(mut backoff) => backoff.failed(name, hash, std::time::Instant::now()),
            Err(_) => tracing::error!(
                "snapshot backoff mutex poisoned; further preparations will be refused"
            ),
        }
    }

    pub(super) async fn record_snapshot_reconcile_result(
        &self,
        template: &str,
        error: Option<&str>,
    ) {
        let db = self.db.clone();
        let template = template.to_string();
        let error = error.map(str::to_string);
        let _ = tokio::task::spawn_blocking(move || {
            let conn = db.lock().map_err(|_| {
                crate::db::mutex_poison_error("record snapshot reconcile completed")
            })?;
            crate::db::record_snapshot_reconcile_completed(&conn, &template, error.as_deref())
        })
        .await;
    }
}

/// Allow one minute per operation for a peer drain and startup recovery,
/// including dials, backoff and any attempt still waiting for a reply.
/// In addition to the shared retry policy, exact-ID Stop and Delete can
/// safely retry client transport failures, `DeadlineExceeded` and
/// `ResourceExhausted` even without a retry hint.
async fn retry_capture_cleanup<T, F>(
    command: &'static str,
    mut call: impl FnMut() -> F,
) -> Result<Option<T>, Status>
where
    F: Future<Output = Result<Response<T>, Status>>,
{
    use pplx_space_common_grpc::{
        DEFAULT_GRPC_CONNECT_RETRY_POLICY, GrpcRetryContext, GrpcRetryPolicy,
        is_client_transport_failure, retry_grpc_status_with_context_if,
    };

    const POLICY: GrpcRetryPolicy = GrpcRetryPolicy {
        max_retries: 128,
        max_elapsed: Duration::from_secs(60),
        ..DEFAULT_GRPC_CONNECT_RETRY_POLICY
    };
    retry_grpc_status_with_context_if(
        "sandbox-manager",
        command,
        POLICY,
        GrpcRetryContext::with_timeout(POLICY.max_elapsed),
        |error| {
            matches!(
                error.code(),
                tonic::Code::DeadlineExceeded | tonic::Code::ResourceExhausted
            ) || is_client_transport_failure(error)
        },
        || {
            let rpc = call();
            async move {
                let timeout = Duration::from_secs(BASE_SNAPSHOT_BUILD_CLEANUP_TIMEOUT_SECS);
                match tokio::time::timeout(timeout, rpc).await {
                    Ok(Ok(reply)) => Ok(Some(reply.into_inner())),
                    Ok(Err(error)) if error.code() == tonic::Code::NotFound => Ok(None),
                    Ok(Err(error)) => Err(error),
                    Err(_) => Err(Status::deadline_exceeded("cleanup attempt timed out")),
                }
            }
        },
    )
    .await
}

/// Whether a rebuilt base snapshot in `partition` invalidates a pool sandbox
/// of the template that booted a build in `sandbox_partition`. A legacy
/// snapshot invalidates every one, as before partitions; another partition's
/// only one that booted that partition's build, so a twin's capture leaves
/// its sibling's donors alone. A sandbox whose partition can't be read is
/// invalidated: a needless refill costs a boot, a stale donor a wrong clone.
pub(super) fn snapshot_invalidates_pool_sandbox(
    partition: crate::db::TemplateCachePartition,
    sandbox_partition: Option<crate::db::TemplateCachePartition>,
) -> bool {
    partition == crate::db::TemplateCachePartition::Legacy
        || sandbox_partition.is_none_or(|booted| booted == partition)
}

/// The cache partition of the build a pool sandbox booted, from the execution
/// sandbox-manager reports for it; `None` when that's absent or unreadable.
pub(super) fn pool_sandbox_partition(
    execution: Option<&pplx_space_execution_common::proto::ExecutionMetadata>,
) -> Option<crate::db::TemplateCachePartition> {
    let execution = pplx_space_execution_spec::ExecutionMetadata::try_from(execution?).ok()?;
    Some(pplx_space_execution_catalog::catalog::template_cache_partition(execution.environment()))
}

/// One partition's base-snapshot reconcile, folded into the template's.
#[derive(Default)]
pub(super) struct PartitionReconcile {
    pub(super) outcome: SnapshotReconcileOutcome,
    /// Whether the result belongs in `template_settings`; deferred retries
    /// and poisoned locks leave the last recorded result in place.
    record: bool,
    /// Errors of the merged partitions that recorded.
    recorded_error: Option<String>,
}

impl PartitionReconcile {
    pub(super) fn recorded(outcome: SnapshotReconcileOutcome) -> Self {
        Self {
            outcome,
            record: true,
            recorded_error: None,
        }
    }

    pub(super) fn failed(content_hash: Option<String>, message: String) -> Self {
        Self::recorded(SnapshotReconcileOutcome {
            reconciled: true,
            content_hash,
            error: Some(message),
            ..Default::default()
        })
    }

    /// The template reports the first resolved hash, the legacy partition's
    /// when it resolved one, and every partition's error, labelled outside
    /// the legacy partition.
    pub(super) fn merge(&mut self, partition: crate::db::TemplateCachePartition, other: Self) {
        let label = |error: String| match partition {
            crate::db::TemplateCachePartition::Legacy => error,
            crate::db::TemplateCachePartition::Environment(_) => format!("{partition}: {error}"),
        };
        let append = |into: &mut Option<String>, error: String| {
            *into = Some(match into.take() {
                Some(existing) => format!("{existing}; {error}"),
                None => error,
            });
        };
        if other.record {
            self.record = true;
            if let Some(error) = other.outcome.error.clone() {
                append(&mut self.recorded_error, label(error));
            }
        }
        let outcome = &mut self.outcome;
        outcome.reconciled |= other.outcome.reconciled;
        outcome.snapshot_built |= other.outcome.snapshot_built;
        outcome.snapshot_deleted |= other.outcome.snapshot_deleted;
        if outcome.content_hash.is_none() {
            outcome.content_hash = other.outcome.content_hash;
        }
        if let Some(error) = other.outcome.error {
            append(&mut outcome.error, label(error));
        }
    }

    /// What a merged result records in `template_settings`, if anything: it
    /// records when any partition's result did, with only those partitions'
    /// errors, so a deferred twin neither hides nor overwrites the others.
    pub(super) fn recorded_result(&self) -> Option<Option<&str>> {
        self.record.then_some(self.recorded_error.as_deref())
    }

    /// A per-partition result that leaves the recorded result in place.
    pub(super) fn unrecorded(outcome: SnapshotReconcileOutcome) -> Self {
        Self {
            outcome,
            record: false,
            recorded_error: None,
        }
    }
}

/// Advance the LRU clock on a resolved build. Logged on failure but
/// never surfaced to the caller: the resolution succeeded. Eviction's
/// recency guards read this column (see `resolve_template`), so a failed
/// touch can let them evict the build.
fn touch_lru(
    conn: &crate::db::Connection,
    name: &str,
    content_hash: &str,
    partition: crate::db::TemplateCachePartition,
) {
    if let Err(err) = crate::db::touch_build(conn, name, content_hash, partition) {
        tracing::warn!(
            template = %name,
            content_hash = %content_hash,
            %err,
            "failed to advance template LRU clock; eviction may pick this build sooner than expected"
        );
    }
}

#[cfg(test)]
mod route_identity_tests;
