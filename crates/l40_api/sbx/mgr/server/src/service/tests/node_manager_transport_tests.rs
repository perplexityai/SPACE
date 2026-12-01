//! Lifecycle handlers driven against an in-process node-manager.
//!
//! The service is built from [`SandboxManagerServiceOptions::for_test`], with
//! every host dependency redirected:
//!
//! - the node-manager connector reaches a [`FakeNodeManager`];
//! - every template lookup goes to a template-manager fake whose socket is
//!   unbound, so a lookup fails to connect (`TemplateLookupError::Connect`,
//!   which create reports as `Internal` "cannot connect to template-manager");
//! - the credential-manager socket is a test-owned path nothing binds;
//! - the host-control socket, which sandbox-manager only passes through to
//!   node-manager's `Launch`, names no live host service;
//! - no runtime is ever live.

use super::service_tests::{insert_test_sandbox, runtime_fields};
use super::*;
use crate::node_manager_transport::fake::{FakeNodeManager, StalledNodeManager};
use crate::service::activation_support::internal_request;
use pplx_space_node_mgr_client::proto::{
    CleanupSandboxRequest, CleanupSandboxResponse, StopProcessRequest, StopProcessResponse,
};
use pplx_space_sandbox_model::ExecutionGeneration;
use pplx_space_snapshot_model::LocalArtifactId;

/// A test service whose node-manager clients all come from `node_manager`.
pub(crate) fn service_with_node_manager(
    conn: crate::db::Connection,
    node_manager: NodeManagerConnector,
) -> SandboxManagerService {
    SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions {
            node_manager,
            ..SandboxManagerServiceOptions::for_test()
        },
    )
}

#[tokio::test]
async fn fatal_kill_signal_failure_still_schedules_admitted_cleanup() {
    let stops = Arc::new(Mutex::new(Vec::new()));
    let cleanups = Arc::new(Mutex::new(Vec::new()));
    let node_manager = FakeNodeManager::default()
        .unary("StopProcess", {
            let stops = Arc::clone(&stops);
            move |request: StopProcessRequest| {
                stops.lock().unwrap().push(request);
                Err::<StopProcessResponse, _>(Status::unavailable("injected StopProcess refusal"))
            }
        })
        .unary("CleanupSandbox", {
            let cleanups = Arc::clone(&cleanups);
            move |request: CleanupSandboxRequest| {
                cleanups.lock().unwrap().push(request);
                Ok(CleanupSandboxResponse::default())
            }
        })
        .serve();
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    insert_test_sandbox(&conn, &sandbox_id_string, SandboxState::Started);
    let service = service_with_node_manager(conn, node_manager.connector());
    service
        .update_runtime_fields(
            sandbox_id,
            runtime_fields(ExecutionGeneration::new(1).unwrap(), 7),
        )
        .unwrap();
    let execution_fence = service
        .lookup_sandbox(&sandbox_id_string)
        .unwrap()
        .node_execution_fence();
    assert!(execution_fence.is_some());

    let error = service
        .kill(internal_request(KillRequest {
            sandbox_id: sandbox_id_string.clone(),
            signal: 9,
            blocking: false,
        }))
        .await
        .expect_err("node-manager's refusal must fail fatal signal dispatch");
    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(
        error.message().contains("send fatal signal failed")
            && error.message().contains("injected StopProcess refusal"),
        "the caller must see node-manager's refusal: {}",
        error.message()
    );
    // The signal reached node-manager once, fenced to the observed execution.
    assert_eq!(
        *stops.lock().unwrap(),
        [StopProcessRequest {
            execution_fence: execution_fence.clone(),
            sandbox_id: sandbox_id_string.clone(),
            signal: 9,
            pid: None,
        }]
    );

    // The cleanup admitted before the signal still runs: node-manager stops
    // the same execution, keeping its filesystem, and the row ends stopped.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !service
            .lookup_sandbox(&sandbox_id_string)
            .unwrap()
            .state
            .is_unowned(SandboxState::Stopped)
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("fatal signal failure must still run the admitted cleanup to completion");
    assert_eq!(
        *cleanups.lock().unwrap(),
        [CleanupSandboxRequest {
            execution_fence,
            sandbox_id: sandbox_id_string,
            force: true,
            keep_filesystem: true,
            return_after_slot_release: true,
            immediate_kill: true,
        }]
    );
    assert_eq!(node_manager.calls(), ["StopProcess", "CleanupSandbox"]);
}

/// A suspending encrypted row whose capture was recorded `age` ago and never
/// sealed: its staging holds only the record, built from real metadata.
fn record_encrypted_capture(
    conn: &crate::db::Connection,
    cache: &Path,
    id: &str,
    age: std::time::Duration,
    committed: bool,
) -> (LocalArtifactId, std::path::PathBuf) {
    insert_encrypted_sandbox(conn, id, SandboxState::Paused);
    let result = record_encrypted_capture_in(cache, id, age, committed);
    crate::db::begin_suspend(conn, id, result.0)
        .unwrap()
        .then_some(())
        .expect("the paused row begins its suspend");
    if !age.is_zero() {
        // The attempt was admitted `age` ago.
        conn.execute(
            "UPDATE sandboxes SET suspend_attempt_started_at = ?1 WHERE id = ?2",
            crate::db::fixture::params![
                jiff::Timestamp::now().as_second() - age.as_secs() as i64,
                id
            ],
        )
        .unwrap();
    }
    result
}

/// Insert a row with `state` as the fixture's `insert_test_sandbox` does, on
/// an encrypted volume.
pub(crate) fn insert_encrypted_sandbox(
    conn: &crate::db::Connection,
    id: &str,
    state: SandboxState,
) {
    let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(id.parse().unwrap());
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id,
            uuid8: &uuid8,
            state: state.into(),
            template: "seed",
            template_hash: Some("hash"),
            user: &pplx_space_accounts::SandboxOwner::parse("user").unwrap(),
            runtime: "fc",
            snapshots_enabled: false,
            rootfs_size_mb: None,
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: true,
            process_env: &std::collections::BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
}

/// The staging of an encrypted capture of `id` recorded `age` ago and never
/// sealed, under `cache`.
pub(crate) fn record_encrypted_capture_in(
    cache: &Path,
    id: &str,
    age: std::time::Duration,
    committed: bool,
) -> (LocalArtifactId, std::path::PathBuf) {
    use crate::service::suspend_snapshot_publication as publication;
    let capture = LocalArtifactId::new();
    let staging = publication::suspend_snapshot_staging_dir(&cache.join(id), capture);
    publication::write_full_suspend_artifact(&staging, id, capture, b"captured");
    let mut metadata: crate::snapshot_upload::SnapshotMeta = serde_json::from_slice(
        &std::fs::read(staging.join(crate::snapshot_upload::SNAPSHOT_METADATA_FILENAME)).unwrap(),
    )
    .unwrap();
    metadata.encrypted = true;
    std::fs::remove_dir_all(&staging).unwrap();
    std::fs::create_dir_all(&staging).unwrap();
    publication::prepare_encrypted_capture_record(&staging, &metadata).unwrap();
    if !committed {
        return (capture, staging);
    }
    publication::commit_encrypted_capture_record(&staging).unwrap();
    std::fs::File::options()
        .write(true)
        .open(staging.join(publication::ENCRYPTED_CAPTURE_RECORD))
        .unwrap()
        .set_modified(std::time::SystemTime::now() - age)
        .unwrap();
    (capture, staging)
}

/// A node-manager whose release refuses `refusals` times, then seals by
/// staging both ciphertext artifacts.
fn sealing_node_manager(refusals: usize) -> crate::node_manager_transport::fake::ServedNodeManager {
    sealing_node_manager_builder(refusals).serve()
}

pub(crate) fn sealing_node_manager_builder(refusals: usize) -> FakeNodeManager {
    use pplx_space_node_mgr_client::proto::{
        ReleaseEncryptedVolumeRequest, ReleaseEncryptedVolumeResponse,
    };
    let remaining = Arc::new(Mutex::new(refusals));
    FakeNodeManager::default().unary(
        "ReleaseEncryptedVolume",
        move |request: ReleaseEncryptedVolumeRequest| {
            let mut remaining = remaining.lock().unwrap();
            if *remaining > 0 {
                *remaining -= 1;
                return Err(Status::internal("device or resource busy"));
            }
            for name in ["snapshot.luks", "cow.luks"] {
                std::fs::write(Path::new(&request.stage_dir).join(name), b"ciphertext").unwrap();
            }
            Ok(ReleaseEncryptedVolumeResponse::default())
        },
    )
}

/// One periodic publication-recovery pass over the row, including the seal
/// task it spawns, which finishes before the next tick in these tests.
async fn recover_batch(service: &SandboxManagerService, cache: &Path, id: &str) {
    service
        .recover_deferred_suspend_publication_batch(
            cache,
            vec![service.lookup_sandbox(id).unwrap()],
            &CancellationToken::new(),
            &mut Default::default(),
            (),
        )
        .await;
    // The seal task holds the row's wake lock until it finishes.
    let wake = service.auto_lifecycle.wake_lock(id);
    tokio::time::timeout(std::time::Duration::from_secs(10), wake.lock())
        .await
        .expect("the seal task finishes");
}

#[tokio::test]
async fn unsealed_encrypted_capture_survives_restart_and_publishes_once_sealed() {
    use crate::service::suspend_snapshot_publication as publication;
    let node_manager = sealing_node_manager(1);
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    let cache = tempfile::tempdir().unwrap();
    let (capture, staging) = record_encrypted_capture(
        &conn,
        cache.path(),
        &id,
        publication::SUSPEND_CAPTURE_OWNERSHIP_ESCALATION_AFTER
            + std::time::Duration::from_secs(60),
        false,
    );
    let admitted = crate::db::read::suspend_attempt(&conn, &id)
        .unwrap()
        .unwrap();
    let service = service_with_node_manager(conn, node_manager.connector());
    // Startup and periodic recovery keep the escalated attempt eligible for a
    // late receipt, without renewing its persisted admission clock.
    service
        .recover_prelaunch_startup_states_in(cache.path(), &Default::default())
        .unwrap();
    recover_batch(&service, cache.path(), &id).await;
    assert!(
        service
            .lookup_sandbox(&id)
            .unwrap()
            .state
            .is_unowned(SandboxState::Suspending)
    );
    assert!(node_manager.calls().is_empty());
    assert_eq!(
        crate::db::read::suspend_attempt(&service.db.lock().unwrap(), &id)
            .unwrap()
            .unwrap()
            .started_at,
        admitted.started_at,
    );
    publication::commit_encrypted_capture_record(&staging).unwrap();

    // The live seal failure, a restart and a refused retry all keep it.
    let disposition = service.record_suspend_snapshot_publication_failure_after_staging(
        &id,
        &cache.path().join(&id),
        &staging,
        "seal/stage encrypted snapshot volume failed: device busy",
        &Default::default(),
    );
    assert_eq!(
        disposition,
        crate::service::grpc_lifecycle::SuspendSnapshotStagingDisposition::Preserve
    );
    let startup = service
        .recover_prelaunch_startup_states_in(cache.path(), &Default::default())
        .unwrap();
    assert_eq!(
        startup[0].outcome,
        crate::db::StartupRecoveryOutcome::Deferred
    );
    recover_batch(&service, cache.path(), &id).await;
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Suspending));
    assert!(staging.join(publication::ENCRYPTED_CAPTURE_RECORD).exists());

    // Once the holder exits, the next pass seals it. The following pass
    // publishes the capture before dispatching another seal attempt.
    recover_batch(&service, cache.path(), &id).await;
    assert_eq!(
        node_manager.calls(),
        ["ReleaseEncryptedVolume", "ReleaseEncryptedVolume"]
    );
    assert!(!staging.join(publication::ENCRYPTED_CAPTURE_RECORD).exists());
    recover_batch(&service, cache.path(), &id).await;
    assert_eq!(
        node_manager.calls(),
        ["ReleaseEncryptedVolume", "ReleaseEncryptedVolume"]
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.state,
        SandboxStatus::owned(crate::state::Teardown::Suspending, CleanupState::Required)
    );
    assert_eq!(row.current_local_artifact_id, Some(capture));
    let published = publication::canonical_suspend_snapshot_dir(&cache.path().join(&id));
    assert!(
        !published
            .join(publication::ENCRYPTED_CAPTURE_RECORD)
            .exists()
    );
    let sidecar: crate::snapshot_upload::SnapshotMeta = serde_json::from_slice(
        &std::fs::read(published.join(crate::snapshot_upload::SNAPSHOT_METADATA_FILENAME)).unwrap(),
    )
    .unwrap();
    assert_eq!(sidecar.local_artifact_id, Some(capture));
    assert!(sidecar.encrypted);
}

#[tokio::test]
async fn expired_encrypted_capture_is_quarantined_without_a_seal_attempt() {
    use crate::service::suspend_snapshot_publication as publication;
    // The holder is gone: a seal attempted now would succeed.
    let node_manager = sealing_node_manager(0);
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    let cache = tempfile::tempdir().unwrap();
    let (_, staging) = record_encrypted_capture(
        &conn,
        cache.path(),
        &id,
        publication::SUSPEND_ATTEMPT_RECOVERY_WINDOW + std::time::Duration::from_secs(60),
        true,
    );
    let service = service_with_node_manager(conn, node_manager.connector());

    recover_batch(&service, cache.path(), &id).await;

    assert!(
        node_manager.calls().is_empty(),
        "an expired capture must not be sealed"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Quarantined));
    // This reason is what makes deletion keep the only copy.
    assert_eq!(
        row.failure_reason.as_deref(),
        Some(crate::db::SUSPEND_CAPTURE_UNRESOLVED)
    );
    assert!(staging.exists(), "the unsealed capture must be retained");
}

// The current-thread runtime keeps spawned seal tasks unpolled while the
// blocking classifier runs; a multi-thread runtime would remove this guard.
#[tokio::test(flavor = "current_thread")]
async fn complete_staged_capture_publishes_past_an_older_unsealed_record() {
    let node_manager = sealing_node_manager(0);
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    let cache = tempfile::tempdir().unwrap();
    insert_encrypted_sandbox(&conn, &id, SandboxState::Paused);
    // An older, unowned staging record must not influence the new admission.
    record_encrypted_capture_in(cache.path(), &id, std::time::Duration::ZERO, true);
    let (newer, _) =
        record_encrypted_capture_in(cache.path(), &id, std::time::Duration::ZERO, true);
    assert!(crate::db::begin_suspend(&conn, &id, newer).unwrap());
    let service = service_with_node_manager(conn, node_manager.connector());

    assert_eq!(
        service
            .seal_recorded_encrypted_capture(&service.lookup_sandbox(&id).unwrap(), cache.path())
            .await
            .unwrap(),
        Some(newer),
    );
    // Keep spawned Tokio seal tasks unpolled while blocking classification
    // runs. An already sealed capture must publish without a redundant seal
    // task first releasing the row's lifecycle fences.
    let runtime = tokio::runtime::Handle::current();
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                runtime.block_on(service.recover_deferred_suspend_publication_batch(
                    cache.path(),
                    vec![service.lookup_sandbox(&id).unwrap()],
                    &CancellationToken::new(),
                    &mut Default::default(),
                    (),
                ))
            })
            .join()
            .unwrap();
    });

    assert_eq!(
        node_manager.calls().len(),
        1,
        "only the admitted capture is sealed once"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.state,
        SandboxStatus::owned(crate::state::Teardown::Suspending, CleanupState::Required)
    );
    assert_eq!(row.current_local_artifact_id, Some(newer));
}

/// A node-manager from before capture receipts answers a finished encrypted
/// capture `Ok` and leaves the staging as sandbox-manager wrote it: the intent
/// alone, no claim. When the seal after it fails, as it does if that
/// node-manager restarts for its own upgrade, recovery must still seal and
/// publish the capture instead of holding the row until it quarantines.
#[tokio::test]
async fn capture_answered_by_a_receiptless_node_manager_publishes_after_a_failed_seal() {
    use crate::service::suspend_snapshot_publication as publication;
    let node_manager = sealing_node_manager(0);
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    let cache = tempfile::tempdir().unwrap();
    let (capture, staging) =
        record_encrypted_capture(&conn, cache.path(), &id, std::time::Duration::ZERO, false);
    let service = service_with_node_manager(conn, node_manager.connector());

    assert!(publication::commit_capture_for_receiptless_producer(&staging).unwrap());
    assert_eq!(
        service.record_suspend_snapshot_publication_failure_after_staging(
            &id,
            &cache.path().join(&id),
            &staging,
            "seal/stage encrypted snapshot volume failed: node-manager unavailable",
            &Default::default(),
        ),
        crate::service::grpc_lifecycle::SuspendSnapshotStagingDisposition::Preserve
    );
    recover_batch(&service, cache.path(), &id).await;
    recover_batch(&service, cache.path(), &id).await;

    assert_eq!(node_manager.calls(), ["ReleaseEncryptedVolume"]);
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(
        row.state,
        SandboxStatus::owned(crate::state::Teardown::Suspending, CleanupState::Required)
    );
    assert_eq!(row.current_local_artifact_id, Some(capture));
}

/// A node-manager that claimed the attempt owns its outcome: sandbox-manager
/// never commits an intent it claimed, nor replaces a receipt it committed.
#[test]
fn a_claimed_capture_is_never_committed_by_sandbox_manager() {
    use crate::service::suspend_snapshot_publication as publication;
    use pplx_space_node_mgr_client::capture_receipt::{CLAIMED, INTENT};
    for committed in [false, true] {
        let cache = tempfile::tempdir().unwrap();
        let id = SandboxId::new().to_string();
        let (_, staging) =
            record_encrypted_capture_in(cache.path(), &id, std::time::Duration::ZERO, committed);
        std::fs::write(staging.join(CLAIMED), b"").unwrap();
        let before = std::fs::read_dir(&staging)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>();

        assert!(!publication::commit_capture_for_receiptless_producer(&staging).unwrap());

        let after = std::fs::read_dir(&staging)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(after, before, "committed: {committed}");
        assert_eq!(staging.join(INTENT).exists(), !committed);
    }
}

#[tokio::test]
async fn uncommitted_encrypted_capture_record_is_never_sealed() {
    // The capture never finished: only the record written before it exists.
    let node_manager = sealing_node_manager(0);
    let conn = crate::db::test_conn();
    let id = SandboxId::new().to_string();
    let cache = tempfile::tempdir().unwrap();
    let (_, staging) =
        record_encrypted_capture(&conn, cache.path(), &id, std::time::Duration::ZERO, false);
    let service = service_with_node_manager(conn, node_manager.connector());

    recover_batch(&service, cache.path(), &id).await;

    assert!(
        node_manager.calls().is_empty(),
        "an unfinished capture must not be sealed"
    );
    let row = service.lookup_sandbox(&id).unwrap();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Suspending));
    assert_eq!(row.failure_reason.as_deref(), None);
    assert!(staging.exists());
}

/// Template-manager falls back to an unclamped memory size when this read
/// fails, so a node-manager that is restarting must be waited out within the
/// connect budget the read always had, not failed after a short local retry.
#[tokio::test]
async fn memory_policy_read_waits_out_a_restarting_node_manager() {
    use pplx_space_node_mgr_client::proto::{NetworkPoolStatusRequest, NetworkPoolStatusResponse};
    let restarted_at = std::time::Instant::now() + std::time::Duration::from_secs(1);
    let node_manager = FakeNodeManager::default()
        .unary(
            "GetNetworkPoolStatus",
            move |_: NetworkPoolStatusRequest| {
                if std::time::Instant::now() < restarted_at {
                    return Err(Status::unavailable("node-manager is restarting"));
                }
                Ok(NetworkPoolStatusResponse {
                    sandbox_cgroup_memory_mib: 4096,
                    sandbox_guest_memory_max_mib: 3584,
                    sandbox_memory_headroom_mib: 512,
                    ..Default::default()
                })
            },
        )
        .serve();
    let service = service_with_node_manager(crate::db::test_conn(), node_manager.connector());

    let resolved = service
        .resolve_sandbox_memory(internal_request(ResolveSandboxMemoryRequest {
            requested_memory_mib: 8192,
        }))
        .await
        .expect("the read outlasts the restart")
        .into_inner();
    assert_eq!(resolved.effective_memory_mib, 3584);
}

/// The connect budget never outlasts the caller: once its `grpc-timeout` has
/// passed, the read stops retrying a node-manager that is still down.
#[tokio::test]
async fn memory_policy_read_stops_retrying_at_the_caller_deadline() {
    use pplx_space_node_mgr_client::proto::{NetworkPoolStatusRequest, NetworkPoolStatusResponse};
    let node_manager = FakeNodeManager::default()
        .unary(
            "GetNetworkPoolStatus",
            |_: NetworkPoolStatusRequest| -> Result<NetworkPoolStatusResponse, Status> {
                Err(Status::unavailable("node-manager is restarting"))
            },
        )
        .serve();
    let service = service_with_node_manager(crate::db::test_conn(), node_manager.connector());
    let mut request = internal_request(ResolveSandboxMemoryRequest {
        requested_memory_mib: 8192,
    });
    request
        .metadata_mut()
        .insert("grpc-timeout", "500m".parse().unwrap());

    let started = std::time::Instant::now();
    service
        .resolve_sandbox_memory(request)
        .await
        .expect_err("node-manager never came back");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "retried for {:?} past a 500 ms caller deadline",
        started.elapsed()
    );
}

/// With node-manager down, as through its restart, `Stats` still answers:
/// without the cgroup figures only node-manager's inspect supplies, but with
/// the network figures sandbox-manager holds itself.
#[tokio::test(start_paused = true)]
async fn stats_answers_without_cgroup_figures_while_node_manager_is_down() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &sandbox_id, SandboxState::Started);
    // No net-gateway answers its probe, so the byte counters come from the
    // persisted row.
    crate::db::update_runtime_fields(
        &conn,
        sandbox_id.parse().unwrap(),
        runtime_fields(ExecutionGeneration::new(1).unwrap(), 7),
    )
    .unwrap();
    crate::db::update_network_counters(&conn, &sandbox_id, 1234, 5678).unwrap();
    let service = service_with_node_manager(
        conn,
        crate::node_manager_transport::fake::unbound_in_absent_dir(),
    );

    let stats = service
        .stats(internal_request(StatsRequest {
            sandbox_id: sandbox_id.clone(),
        }))
        .await
        .expect("Stats must answer while node-manager is down")
        .into_inner();
    assert_eq!(
        stats,
        StatsResponse {
            sandbox_id,
            network_tx_bytes: 1234,
            network_rx_bytes: 5678,
            bytes_forwarded: 1234 + 5678,
            ..Default::default()
        }
    );
}

/// `Stats` asks node-manager for the cgroup files alone and reports them.
#[tokio::test]
async fn stats_reads_cgroup_figures_through_a_cgroup_only_inspect() {
    use pplx_space_node_mgr_client::proto::{InspectSandboxRequest, InspectSandboxResponse};
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &sandbox_id, SandboxState::Started);
    crate::db::update_runtime_fields(
        &conn,
        sandbox_id.parse().unwrap(),
        runtime_fields(ExecutionGeneration::new(1).unwrap(), 7),
    )
    .unwrap();
    let node_manager = FakeNodeManager::default()
        .unary("InspectSandbox", |request: InspectSandboxRequest| {
            if !request.cgroup_only {
                return Err(Status::failed_precondition("Stats needs only the cgroup"));
            }
            // An older node-manager answers the full inspection from this identity.
            if request.uuid8.is_empty()
                || request.uid != Some(10_000)
                || request.slot != Some(7)
                || request.template.is_none()
            {
                return Err(Status::invalid_argument("Stats sends the sandbox identity"));
            }
            Ok(InspectSandboxResponse {
                sandbox_id: request.sandbox_id,
                cgroup_exists: true,
                cgroup_cpu_max: "200000 100000".to_string(),
                cgroup_memory_max: "1073741824".to_string(),
                cgroup_memory_current: "524288".to_string(),
                cgroup_pids_max: "max".to_string(),
                cgroup_pids_current: "3".to_string(),
                cgroup_cpu_stat: "usage_usec 4200\nuser_usec 4000\n".to_string(),
                ..Default::default()
            })
        })
        .serve();
    let service = service_with_node_manager(conn, node_manager.connector());

    let stats = service
        .stats(internal_request(StatsRequest {
            sandbox_id: sandbox_id.clone(),
        }))
        .await
        .expect("Stats answers from the cgroup inspect")
        .into_inner();
    assert_eq!(
        (
            stats.cpu_max.as_str(),
            stats.memory_max,
            stats.memory_current,
            stats.pids_current,
            stats.cpu_usage_usec,
        ),
        ("200000 100000", 1_073_741_824, 524_288, 3, 4200)
    );
}

/// The read's budget bounds the whole read, not only its retries. The kept
/// channel dials inside an attempt, so with no caller deadline a node-manager
/// that accepts but never answers would hold the read until the server's own
/// timeout; it must instead fail at the budget.
#[tokio::test(start_paused = true)]
async fn memory_policy_read_gives_up_on_a_stalled_node_manager_at_its_budget() {
    let budget = pplx_space_common_grpc::DEFAULT_GRPC_CONNECT_RETRY_POLICY.max_elapsed;
    let node_manager = StalledNodeManager::bind();
    let service = service_with_node_manager(crate::db::test_conn(), node_manager.connector());

    let started = tokio::time::Instant::now();
    let error = tokio::time::timeout(
        budget + std::time::Duration::from_secs(1),
        service.resolve_sandbox_memory(internal_request(ResolveSandboxMemoryRequest {
            requested_memory_mib: 8192,
        })),
    )
    .await
    .expect("the read outlived its budget")
    .expect_err("node-manager never answers");
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded, "{error}");
    assert!(
        started.elapsed() >= budget,
        "gave up after {:?}",
        started.elapsed()
    );
}

/// `Stats` bounds its inspect the same way: a node-manager that accepts but
/// never answers costs it `STATS_INSPECT_TIMEOUT`, after which it answers
/// without the cgroup figures. The seeded runtime records a net-gateway PID,
/// so `Stats` then also waits out its probe of the absent gateway.
#[tokio::test(start_paused = true)]
async fn stats_answers_without_cgroup_figures_when_node_manager_stalls() {
    let budget = STATS_INSPECT_TIMEOUT;
    let gateway_probe = NET_GATEWAY_FOREGROUND_STATS_TIMEOUT;
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &sandbox_id, SandboxState::Started);
    crate::db::update_runtime_fields(
        &conn,
        sandbox_id.parse().unwrap(),
        runtime_fields(ExecutionGeneration::new(1).unwrap(), 7),
    )
    .unwrap();
    let node_manager = StalledNodeManager::bind();
    let service = service_with_node_manager(conn, node_manager.connector());

    let started = tokio::time::Instant::now();
    let stats = tokio::time::timeout(
        budget + gateway_probe + std::time::Duration::from_secs(1),
        service.stats(internal_request(StatsRequest {
            sandbox_id: sandbox_id.clone(),
        })),
    )
    .await
    .expect("Stats outlived its inspect budget")
    .expect("Stats must answer while node-manager stalls")
    .into_inner();
    assert!(
        started.elapsed() >= budget + gateway_probe,
        "gave up after {:?}",
        started.elapsed()
    );
    assert_eq!(
        stats,
        StatsResponse {
            sandbox_id,
            ..Default::default()
        }
    );
}

/// Stats takes no state-writer slot, so it bounds itself: with every Stats
/// slot held by a call stalled on node-manager, the next poll is rejected at
/// once rather than queued, and the stalled calls still answer.
#[tokio::test(start_paused = true)]
async fn stats_rejects_polls_beyond_its_cap_without_queueing() {
    let conn = crate::db::test_conn();
    let sandbox_id = SandboxId::new().to_string();
    insert_test_sandbox(&conn, &sandbox_id, SandboxState::Started);
    crate::db::update_runtime_fields(
        &conn,
        sandbox_id.parse().unwrap(),
        runtime_fields(ExecutionGeneration::new(1).unwrap(), 7),
    )
    .unwrap();
    let node_manager = StalledNodeManager::bind();
    let service = service_with_node_manager(conn, node_manager.connector());
    let stalled = (0..super::super::grpc_spaced_files::STATS_CONCURRENCY_CAP)
        .map(|_| {
            let service = service.clone();
            let sandbox_id = sandbox_id.clone();
            tokio::spawn(async move {
                service
                    .stats(internal_request(StatsRequest { sandbox_id }))
                    .await
            })
        })
        .collect::<Vec<_>>();
    // Each spawned call takes its permit on its first poll; a bounded number
    // of yields lets them all run that far.
    for _ in 0..1_000 {
        if service.stats_admission.available_permits() == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        service.stats_admission.available_permits(),
        0,
        "the stalled Stats calls did not hold every slot"
    );

    let started = tokio::time::Instant::now();
    let error = service
        .stats(internal_request(StatsRequest {
            sandbox_id: sandbox_id.clone(),
        }))
        .await
        .expect_err("a poll beyond the cap must be rejected");
    assert_eq!(error.code(), tonic::Code::ResourceExhausted, "{error}");
    assert_eq!(started.elapsed(), std::time::Duration::ZERO);
    for call in stalled {
        call.await
            .unwrap()
            .expect("a stalled Stats call still answers");
    }
}

#[tokio::test]
async fn both_seal_entry_points_reject_a_live_runtime_and_ignore_other_attempts() {
    for case in ["gone", "live", "unknown", "contradiction", "failed"] {
        let live = case == "live";
        let may_seal = case == "gone";
        let node_manager = sealing_node_manager(0);
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        let cache = tempfile::tempdir().unwrap();
        let (_, stale) = record_encrypted_capture(&conn, cache.path(), &id, Duration::ZERO, true);
        let (current, staging) =
            record_encrypted_capture_in(cache.path(), &id, Duration::ZERO, true);
        // The stale attempt rolled back to paused and a new one began.
        crate::db::rollback_suspending_to_paused(&conn, &id)
            .unwrap()
            .then_some(())
            .expect("the stale attempt rolls back");
        crate::db::begin_suspend(&conn, &id, current)
            .unwrap()
            .then_some(())
            .expect("the new attempt begins");
        if matches!(case, "contradiction" | "failed") {
            std::fs::copy(
                staging.join(pplx_space_node_mgr_client::capture_receipt::COMMITTED),
                staging.join(if case == "failed" {
                    pplx_space_node_mgr_client::capture_receipt::FAILED
                } else {
                    pplx_space_node_mgr_client::capture_receipt::REFUSED
                }),
            )
            .unwrap();
        }
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                node_manager: node_manager.connector(),
                sandbox_runtime_live: Arc::new(move |_| live),
                capture_runtime_probe: (case == "unknown").then(|| {
                    Arc::new(|_: &str| {
                        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
                    }) as crate::service::RuntimeLivenessProbe
                }),
                ..SandboxManagerServiceOptions::for_test_in(cache.path())
            },
        );
        // Periodic and teardown recovery share this guarded entry point.
        let result = service
            .seal_recorded_encrypted_capture(&service.lookup_sandbox(&id).unwrap(), cache.path())
            .await
            .unwrap();
        assert_eq!(result, may_seal.then_some(current));
        assert_eq!(node_manager.calls().len(), usize::from(may_seal));
        assert!(
            stale
                .join(pplx_space_node_mgr_client::capture_receipt::COMMITTED)
                .exists()
        );
        assert_eq!(
            staging
                .join(pplx_space_node_mgr_client::capture_receipt::COMMITTED)
                .exists(),
            !may_seal
        );
    }
}

#[tokio::test]
async fn producer_outcomes_settle_without_waiting_for_the_uncertainty_window() {
    use pplx_space_node_mgr_client::capture_receipt::{COMMITTED, INTENT, REFUSED};
    for case in [
        "live",
        "resuspend",
        "shutdown",
        "gone",
        "unknown",
        "contradiction",
        "stale",
        "missing",
        "failed_live",
        "failed_gone",
        "failed_unknown",
        "failed_contradiction",
    ] {
        let conn = crate::db::test_conn();
        let id = SandboxId::new().to_string();
        let cache = tempfile::tempdir().unwrap();
        let (_, staging) =
            record_encrypted_capture(&conn, cache.path(), &id, Duration::ZERO, false);
        if case != "missing" {
            std::fs::rename(
                staging.join(INTENT),
                staging.join(if case.starts_with("failed_") {
                    pplx_space_node_mgr_client::capture_receipt::FAILED
                } else {
                    REFUSED
                }),
            )
            .unwrap();
        }
        if case == "contradiction" {
            std::fs::copy(staging.join(REFUSED), staging.join(COMMITTED)).unwrap();
        }
        if case == "failed_contradiction" {
            std::fs::copy(
                staging.join(pplx_space_node_mgr_client::capture_receipt::FAILED),
                staging.join(COMMITTED),
            )
            .unwrap();
        }
        if case == "stale" {
            let mut metadata: serde_json::Value =
                serde_json::from_slice(&std::fs::read(staging.join(REFUSED)).unwrap()).unwrap();
            metadata["local_artifact_id"] = serde_json::json!(LocalArtifactId::new());
            std::fs::write(
                staging.join(REFUSED),
                serde_json::to_vec(&metadata).unwrap(),
            )
            .unwrap();
        }
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions {
                sandbox_runtime_live: Arc::new(move |_| !matches!(case, "gone" | "failed_gone")),
                capture_runtime_probe: (matches!(case, "unknown" | "failed_unknown")).then(|| {
                    Arc::new(|_: &str| {
                        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
                    }) as crate::service::RuntimeLivenessProbe
                }),
                ..SandboxManagerServiceOptions::for_test_in(cache.path())
            },
        );
        service
            .recover_prelaunch_startup_states_in(cache.path(), &Default::default())
            .unwrap();
        let expected = match case {
            "live" | "resuspend" | "shutdown" => SandboxState::Paused,
            "unknown" | "missing" => SandboxState::Suspending,
            _ => SandboxState::Quarantined,
        };
        assert!(
            service
                .lookup_sandbox(&id)
                .unwrap()
                .state
                .is_unowned(expected),
            "{case}"
        );
        if case == "resuspend" {
            let db = service.db.lock().unwrap();
            assert!(crate::db::begin_suspend(&db, &id, LocalArtifactId::new()).unwrap());
        }
        if case == "shutdown" {
            service.shutdown_token.cancel();
        }
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            service.watchdog.get_health(&id).await.is_some(),
            case == "live",
            "{case}"
        );
        assert!(
            staging.exists(),
            "retirement remains the existing reclaimer's job"
        );
    }
}
