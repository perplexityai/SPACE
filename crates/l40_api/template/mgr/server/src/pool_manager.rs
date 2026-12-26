// Pool manager — maintains sandbox pools using clone-based filling.
//
// If a paused pool sandbox exists, new sandboxes are cloned from it (fast).
// If none exist, one is created from the base snapshot (slow), then the
// rest are cloned from it.
// Exponential backoff on failures (5s → 160s max).

use std::time::Duration;

use pplx_space_accounts::TEMPLATE_MANAGER_SANDBOX_OWNER;
use pplx_space_sandbox_model::ids::sandbox_label_or_id;

const BASE_TICK: u64 = 5;
const MAX_TICK: u64 = 160;

#[derive(Debug, thiserror::Error)]
pub(crate) enum PoolError {
    #[error("sandbox-manager client: {0}")]
    SandboxClient(String),
    #[error("pool sandbox {sandbox_id} is failed")]
    FailedSandbox { sandbox_id: String },
    #[error("sandbox-manager RPC failed: {0}")]
    SandboxRpc(#[from] tonic::Status),
    #[error("template-manager DB failed: {0}")]
    Db(#[from] crate::db::Error),
    #[error("pool clone task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("template has no build that supports memory pools")]
    NoPoolBuild,
}

type PoolResult<T> = Result<T, PoolError>;

/// The build a pool refill names: [`pool_base_build`], so the runtime it boots
/// and the rootfs sandbox-manager resolves come from the same row. `None` when
/// no ready build is cached: sandbox-manager's lookup then pulls the latest
/// release. A refill uses the build, as the lookup it replaces recorded, so it
/// advances the build's LRU in its own partition; a failed touch only costs
/// LRU accuracy.
pub(crate) fn pool_refill_build(
    conn: &crate::db::Connection,
    template: &str,
) -> PoolResult<Option<crate::db::BuildRow>> {
    if let Some(build) = pool_build(conn, template)? {
        if let Err(error) = crate::db::touch_build(
            conn,
            &build.name,
            &build.content_hash,
            build.cache_partition,
        ) {
            eprintln!("[pool-manager] {template}: could not touch pool build LRU: {error}");
        }
        return Ok(Some(build));
    }
    Ok(None)
}

/// Admission and refill share eligibility, including the distinction between
/// absent builds (intent may precede publication) and present but unusable builds.
pub(crate) fn pool_build(
    conn: &crate::db::Connection,
    template: &str,
) -> PoolResult<Option<crate::db::BuildRow>> {
    if let Some(build) = pool_base_build(conn, template)? {
        return Ok(Some(build));
    }
    if crate::db::list_build_partitions(conn, template)?.is_empty() {
        return Ok(None);
    }
    // Cached builds must support memory pools. An unavailable
    // eligible build must not turn into an unpinned Firecracker lookup.
    Err(PoolError::NoPoolBuild)
}

/// The build a template's pool boots, over every cache partition: a
/// Firecracker build first, then a legacy-partition build, then the newest.
/// Defaults, snapshot checks, and refills must all select the same immutable
/// build and runtime.
///
/// Pool creates and clones reach sandbox-manager without an environment, and
/// its lookup of a digest (`find_ready_build` with no preference) returns the
/// row with the lowest partition key, legacy first. So of each digest's rows
/// only that one is a candidate, and every lookup resolves exactly the build
/// chosen here. A legacy row is one whatever its binding, since startup
/// recovery adopts legacy-layout builds bound to another environment in
/// place; an environment partition's row bound to something else is never one.
pub(crate) fn pool_base_build(
    conn: &crate::db::Connection,
    template: &str,
) -> crate::db::Result<Option<crate::db::BuildRow>> {
    use crate::db::TemplateCachePartition;
    let builds = crate::db::list_builds_by_name(conn, template)?;
    let mut resolved: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for build in &builds {
        let key = build.cache_partition.key();
        resolved
            .entry(build.content_hash.clone())
            .and_modify(|lowest| {
                if key < *lowest {
                    lowest.clone_from(&key);
                }
            })
            .or_insert(key);
    }
    Ok(builds
        .into_iter()
        .filter(|build| {
            (build.cache_partition == TemplateCachePartition::Legacy
                || pplx_space_execution_catalog::catalog::template_cache_partition(
                    build.environment(),
                ) == build.cache_partition)
                && resolved.get(&build.content_hash) == Some(&build.cache_partition.key())
        })
        .filter_map(|build| {
            use pplx_space_execution_spec::RuntimeKind;
            let runtime = build.runtime.parse::<RuntimeKind>().ok()?;
            let manifest: pplx_space_template_manifest::TemplateManifest =
                serde_json::from_str(&build.manifest_json).ok()?;
            let execution = manifest.execution_metadata().ok()?;
            if let Some(execution) = execution {
                if execution.runtime().kind != runtime {
                    return None;
                }
                if runtime != RuntimeKind::Firecracker && execution.environment().is_none() {
                    return None;
                }
                use pplx_space_execution_catalog::catalog::CompiledEnvironment;
                let catalog =
                    CompiledEnvironment::cached_for_architecture(execution.guest().architecture)
                        .ok()?;
                let environment = CompiledEnvironment::of_execution(catalog, execution)?;
                if !environment.supports_memory_state() {
                    return None;
                }
            } else if runtime != RuntimeKind::Firecracker {
                return None;
            }
            let profile = pplx_space_execution_catalog::guest::GuestProfile::resolve_optional(
                execution,
                manifest.guest_image.unwrap_or_default(),
            )
            .ok()?;
            (runtime.baseline_capabilities().prewarmed_pool && profile.supports_memory_lifecycle())
                .then_some((runtime == RuntimeKind::Firecracker, build))
        })
        .max_by(|left, right| {
            let key = |(firecracker, build): &(bool, crate::db::BuildRow)| {
                (
                    *firecracker,
                    build.cache_partition == TemplateCachePartition::Legacy,
                    build.build_date.clone(),
                    build.content_hash.clone(),
                )
            };
            key(left).cmp(&key(right))
        })
        .map(|(_, build)| build))
}

#[derive(Default)]
struct PoolTickOutcome {
    failures: Vec<PoolError>,
}

impl PoolTickOutcome {
    fn record_failure(&mut self, error: PoolError) {
        self.failures.push(error);
    }

    fn has_failures(&self) -> bool {
        !self.failures.is_empty()
    }
}

/// Main loop: runs forever with adaptive tick interval.
pub async fn pool_loop(db: crate::db::SharedConnection) {
    let mut consecutive_failures: u32 = 0;

    loop {
        let tick_secs;
        match pool_tick(&db).await {
            Ok(outcome) => {
                if outcome.has_failures() {
                    for error in &outcome.failures {
                        eprintln!("[pool-manager] pool fill failure: {error}");
                    }
                    consecutive_failures += 1;
                    tick_secs = (BASE_TICK << consecutive_failures.min(5)).min(MAX_TICK);
                    eprintln!(
                        "[pool-manager] failures detected, backing off to {}s ticks",
                        tick_secs
                    );
                } else {
                    if consecutive_failures > 0 {
                        eprintln!(
                            "[pool-manager] tick succeeded, resetting to {}s ticks",
                            BASE_TICK
                        );
                    }
                    consecutive_failures = 0;
                    tick_secs = BASE_TICK;
                }
            }
            Err(e) => {
                eprintln!("[pool-manager] tick error: {e}");
                consecutive_failures += 1;
                tick_secs = (BASE_TICK << consecutive_failures.min(5)).min(MAX_TICK);
            }
        }
        tokio::time::sleep(Duration::from_secs(tick_secs)).await;
    }
}

/// Returns the tick outcome, including any pool sandboxes that failed this tick.
async fn pool_tick(db: &crate::db::SharedConnection) -> PoolResult<PoolTickOutcome> {
    let mut outcome = PoolTickOutcome::default();
    let pools = {
        let conn = db
            .lock()
            .map_err(|_| crate::db::mutex_poison_error("pool manager tick"))?;
        crate::db::get_all_pools(&conn)?
    };

    if pools.is_empty() {
        return Ok(outcome);
    }

    let mut sbx_client = pplx_space_sbx_mgr_client::connect()
        .await
        .map_err(|e| PoolError::SandboxClient(e.to_string()))?;

    let all_sandboxes = pplx_space_sbx_mgr_client::list_all_sandboxes(&mut sbx_client).await?;

    // Unknown inventory cannot prove pool capacity or authorize its cleanup.
    for sandbox in &all_sandboxes {
        sandbox
            .observed_status()
            .map_err(|error| PoolError::SandboxClient(error.to_string()))?;
    }

    // Clean up failed pool sandboxes
    for sbx in &all_sandboxes {
        if sbx.pool_template.is_some()
            && sbx.observed_status().is_ok_and(|state| {
                state.is_unowned(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Failed)
            })
        {
            outcome.record_failure(PoolError::FailedSandbox {
                sandbox_id: sbx.sandbox_id.clone(),
            });
            let short = sandbox_label_or_id(&sbx.sandbox_id);
            eprintln!("[pool-manager] cleaning up failed pool sandbox {short}");
            if let Err(error) = sbx_client
                .stop(pplx_space_sbx_mgr_client::proto::StopRequest {
                    activation_attempt_id: None,
                    forced: false,
                    sandbox_id: sbx.sandbox_id.clone(),
                    template_filter: None,
                    blocking: true,
                    immediate_kill: false,
                })
                .await
            {
                eprintln!("[pool-manager] failed to stop failed pool sandbox {short}: {error}");
            }
            if let Err(error) = sbx_client
                .delete(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                    sandbox_id: sbx.sandbox_id.clone(),
                    template_filter: None,
                    blocking: true,
                    discard_retained_filesystem_reason: None,
                })
                .await
            {
                eprintln!("[pool-manager] failed to delete failed pool sandbox {short}: {error}");
            }
            if let Some(template) = sbx.pool_template.as_deref() {
                crate::node_state_sync::mark_template_dirty(db, template);
            }
        }
    }

    let mut handles = Vec::new();

    for pool in pools {
        let available = all_sandboxes
            .iter()
            .filter(|s| {
                s.pool_template.as_deref() == Some(pool.template.as_str())
                    && s.observed_status().is_ok_and(|state| {
                        state.is_unowned(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Paused,
                        )
                    })
            })
            .count();
        let available = count_to_u32(available);
        let pending = all_sandboxes
            .iter()
            .filter(|s| {
                s.pool_template.as_deref() == Some(pool.template.as_str())
                    && (s.observed_status().is_ok_and(|state| {
                        state.is_unowned(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Creating,
                        )
                    }) || s.observed_status().is_ok_and(|state| {
                        state.is_unowned(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Created,
                        )
                    }) || s.observed_status().is_ok_and(|state| {
                        state.is_unowned(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Starting,
                        )
                    }) || s.observed_status().is_ok_and(|state| {
                        state.is_unowned(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Started,
                        )
                    }) || s.observed_status().is_ok_and(|state| {
                        state.is_unowned(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Pausing,
                        )
                    }))
            })
            .count();
        let pending = count_to_u32(pending);

        let deficit = pool.target_count.saturating_sub(available + pending);
        if deficit == 0 {
            continue;
        }

        // Find any paused pool sandbox to clone from
        let clone_source = all_sandboxes
            .iter()
            .find(|s| {
                s.pool_template.as_deref() == Some(pool.template.as_str())
                    && s.observed_status().is_ok_and(|state| {
                        state.is_unowned(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Paused,
                        )
                    })
            })
            .map(|s| s.sandbox_id.clone());

        if let Some(source_id) = clone_source {
            // Fast path: clone from existing paused sandbox
            let short = sandbox_label_or_id(&source_id);
            let clones_this_tick = deficit;
            eprintln!(
                "[pool-manager] {}: available={available}, pending={pending}, target={}, cloning {clones_this_tick} from {short}",
                pool.template, pool.target_count
            );
            for _ in 0..clones_this_tick {
                handles.push(tokio::spawn(clone_and_start(
                    db.clone(),
                    source_id.clone(),
                    pool.template.clone(),
                    pool.vcpu,
                    pool.memory_mib,
                )));
            }
        } else {
            // Slow path: no paused sandbox to clone from — create one from base snapshot
            eprintln!(
                "[pool-manager] {}: no paused sandbox to clone from, creating from base snapshot",
                pool.template
            );
            match create_from_base(
                db.clone(),
                pool.template.clone(),
                pool.from_snapshot(),
                pool.vcpu,
                pool.memory_mib,
            )
            .await
            {
                Ok(new_id) => {
                    let short = sandbox_label_or_id(&new_id);
                    eprintln!(
                        "[pool-manager] {}: base sandbox ready: {short}",
                        pool.template
                    );
                    // Clone the rest from the newly created sandbox
                    let remaining = deficit.saturating_sub(1);
                    for _ in 0..remaining {
                        handles.push(tokio::spawn(clone_and_start(
                            db.clone(),
                            new_id.clone(),
                            pool.template.clone(),
                            pool.vcpu,
                            pool.memory_mib,
                        )));
                    }
                }
                Err(e) => {
                    outcome.record_failure(e);
                }
            }
        }
    }

    for handle in handles {
        match handle.await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => outcome.record_failure(e),
            Err(e) => outcome.record_failure(e.into()),
        }
    }

    Ok(outcome)
}

/// Create a pool sandbox from base snapshot (slow path). Returns sandbox_id on success.
pub(crate) async fn create_from_base(
    db: crate::db::SharedConnection,
    template: String,
    from_snapshot: bool,
    vcpu: u32,
    memory_mib: u32,
) -> PoolResult<String> {
    let build = {
        let db = db.clone();
        let template = template.clone();
        tokio::task::spawn_blocking(move || {
            let conn = db
                .lock()
                .map_err(|_| crate::db::mutex_poison_error("pool base build lookup"))?;
            pool_refill_build(&conn, &template)
        })
        .await??
    };
    let (content_hash, runtime) = match build {
        Some(build) => {
            let runtime = build
                .runtime
                .parse::<pplx_space_execution_spec::RuntimeKind>()
                .map_err(|error| tonic::Status::failed_precondition(error.to_string()))?;
            (Some(build.content_hash), runtime)
        }
        None => (None, pplx_space_execution_spec::RuntimeKind::Firecracker),
    };
    match do_create_from_base(
        &template,
        content_hash,
        runtime,
        from_snapshot,
        vcpu,
        memory_mib,
    )
    .await
    {
        Ok(id) => {
            crate::node_state_sync::mark_template_dirty(&db, &template);
            Ok(id)
        }
        Err(e) => {
            eprintln!("[pool-manager] failed to create pool sandbox for '{template}': {e}");
            Err(e)
        }
    }
}

async fn do_create_from_base(
    template: &str,
    content_hash: Option<String>,
    runtime: pplx_space_execution_spec::RuntimeKind,
    from_snapshot: bool,
    vcpu: u32,
    memory_mib: u32,
) -> PoolResult<String> {
    let mut sbx_client = pplx_space_sbx_mgr_client::connect()
        .await
        .map_err(|e| PoolError::SandboxClient(e.to_string()))?;

    let create_resp = sbx_client
        .create(pplx_space_sbx_mgr_client::proto::CreateRequest {
            has_volumes: None,
            minimum_disk_slots: None,
            expected_policy_ref: String::new(),
            environment: None,
            template: template.to_string(),
            owner: TEMPLATE_MANAGER_SANDBOX_OWNER.to_string(),
            runtime: runtime.alias().into(),
            snapshots_enabled: false,
            autostart: false,
            pool_template: Some(template.to_string()),
            volume_encryption: false,
            // Prefer a prepared snapshot; resolve_boot_mode falls through to cold
            // when required apps prevented this digest's snapshot publication.
            boot_mode: if from_snapshot {
                pplx_space_sbx_mgr_client::proto::BootMode::BaseSnapshot.into()
            } else {
                pplx_space_sbx_mgr_client::proto::BootMode::Cold.into()
            },
            blocking: false,
            sandbox_id: None,
            content_hash,
            env: Default::default(),
            auto_lifecycle: None,
            rootfs_size_mb: None,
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
            guest_config_json: None,
            guest_config_generation: 0,
            warm_pool_slot: false,
        })
        .await?;
    let created = create_resp.into_inner();
    let from_warm =
        created.boot_mode_used == pplx_space_sbx_mgr_client::proto::BootMode::BaseSnapshot as i32;
    let sandbox_id = created.sandbox_id;

    let result = async {
        sbx_client
            .start(pplx_space_sbx_mgr_client::proto::StartRequest {
                expected_volumes: Vec::new(),
                has_volumes: None,
                minimum_disk_slots: None,
                activation_auto_lifecycle: None,
                operation_activation_attempt_id: None,
                restore_artifact_as_new: None,
                expected_local_artifact_id: None,
                cold_boot_target_environment: None,
                sandbox_id: sandbox_id.clone(),
                vcpu: Some(vcpu),
                memory_mib: Some(memory_mib),
                checkpoint: None,
                from_warm,
                blocking: true,
                netns_path: None,
                ready_timeout_secs: None,
                target_state: 0,
                suspend_restore_storage_uri: None,
                suspend_restore_source_node: None,
                route_identity: None,
                memory_declared: false,
            })
            .await?;

        sbx_client
            .pause(pplx_space_sbx_mgr_client::proto::PauseRequest {
                sandbox_id: sandbox_id.clone(),
            })
            .await?;

        Ok::<(), tonic::Status>(())
    }
    .await;

    if let Err(e) = result {
        let short = sandbox_label_or_id(&sandbox_id);
        eprintln!("[pool-manager] cleaning up sandbox {short} after error: {e}");
        if let Err(stop_error) = sbx_client
            .stop(pplx_space_sbx_mgr_client::proto::StopRequest {
                activation_attempt_id: None,
                forced: false,
                sandbox_id: sandbox_id.clone(),
                template_filter: None,
                blocking: true,
                immediate_kill: false,
            })
            .await
        {
            eprintln!("[pool-manager] failed to stop sandbox {short} after error: {stop_error}");
        }
        if let Err(delete_error) = sbx_client
            .delete(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                sandbox_id: sandbox_id.clone(),
                template_filter: None,
                blocking: true,
                discard_retained_filesystem_reason: None,
            })
            .await
        {
            eprintln!(
                "[pool-manager] failed to delete sandbox {short} after error: {delete_error}"
            );
        }
        return Err(e.into());
    }

    Ok(sandbox_id)
}

/// Clone from a paused sandbox, start, and pause. Returns sandbox_id on success.
async fn clone_and_start(
    db: crate::db::SharedConnection,
    source_id: String,
    template: String,
    vcpu: u32,
    memory_mib: u32,
) -> PoolResult<String> {
    match do_clone_and_start(&source_id, &template, vcpu, memory_mib).await {
        Ok(id) => {
            let short = sandbox_label_or_id(&id);
            eprintln!("[pool-manager] pool sandbox ready (cloned): {short} (template={template})");
            crate::node_state_sync::mark_template_dirty(&db, &template);
            Ok(id)
        }
        Err(e) => {
            eprintln!("[pool-manager] failed to clone pool sandbox for '{template}': {e}");
            Err(e)
        }
    }
}

async fn do_clone_and_start(
    source_id: &str,
    template: &str,
    vcpu: u32,
    memory_mib: u32,
) -> PoolResult<String> {
    // Connect before allocating a child: a dial failure after clone publication
    // would leave no caller to start it or request its disposal.
    let mut sbx_client = pplx_space_sbx_mgr_client::connect()
        .await
        .map_err(|e| PoolError::SandboxClient(e.to_string()))?;
    let mut clone_client = pplx_space_sbx_mgr_client::connect_for_memory_clone(
        pplx_space_node_mgr_client::MEMORY_CAPTURE_WAIT_TIMEOUT,
    )
    .await
    .map_err(|e| PoolError::SandboxClient(e.to_string()))?;

    let clone_resp = clone_client
        .clone_from_donor(pplx_space_sbx_mgr_client::proto::CloneFromDonorRequest {
            donor_sandbox_id: source_id.to_string(),
            template: template.to_string(),
            owner: TEMPLATE_MANAGER_SANDBOX_OWNER.to_string(),
            pool_template: Some(template.to_string()),
        })
        .await?;
    let sandbox_id = clone_resp.into_inner().sandbox_id;

    let result = async {
        sbx_client
            .start(pplx_space_sbx_mgr_client::proto::StartRequest {
                expected_volumes: Vec::new(),
                has_volumes: None,
                minimum_disk_slots: None,
                activation_auto_lifecycle: None,
                operation_activation_attempt_id: None,
                restore_artifact_as_new: None,
                expected_local_artifact_id: None,
                cold_boot_target_environment: None,
                sandbox_id: sandbox_id.clone(),
                vcpu: Some(vcpu),
                memory_mib: Some(memory_mib),
                checkpoint: None,
                from_warm: true,
                blocking: true,
                netns_path: None,
                ready_timeout_secs: None,
                target_state: 0,
                suspend_restore_storage_uri: None,
                suspend_restore_source_node: None,
                route_identity: None,
                memory_declared: false,
            })
            .await?;

        sbx_client
            .pause(pplx_space_sbx_mgr_client::proto::PauseRequest {
                sandbox_id: sandbox_id.clone(),
            })
            .await?;

        Ok::<(), tonic::Status>(())
    }
    .await;

    if let Err(e) = result {
        let short = sandbox_label_or_id(&sandbox_id);
        eprintln!("[pool-manager] cleaning up cloned sandbox {short} after error: {e}");
        if let Err(stop_error) = sbx_client
            .stop(pplx_space_sbx_mgr_client::proto::StopRequest {
                activation_attempt_id: None,
                forced: false,
                sandbox_id: sandbox_id.clone(),
                template_filter: None,
                blocking: true,
                immediate_kill: false,
            })
            .await
        {
            eprintln!(
                "[pool-manager] failed to stop cloned sandbox {short} after error: {stop_error}"
            );
        }
        if let Err(delete_error) = sbx_client
            .delete(pplx_space_sbx_mgr_client::proto::DeleteRequest {
                sandbox_id: sandbox_id.clone(),
                template_filter: None,
                blocking: true,
                discard_retained_filesystem_reason: None,
            })
            .await
        {
            eprintln!(
                "[pool-manager] failed to delete cloned sandbox {short} after error: {delete_error}"
            );
        }
        return Err(e.into());
    }

    Ok(sandbox_id)
}

fn count_to_u32(count: usize) -> u32 {
    u32::try_from(count).unwrap_or(u32::MAX)
}
