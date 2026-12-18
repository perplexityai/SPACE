use super::*;
use crate::service::tests::service_tests::LogFieldCapture;
use tracing_subscriber::prelude::*;

const PEER_PAYLOAD: &str = "untrusted-clock-status-content";
#[derive(Clone, Copy, PartialEq)]
enum ClockOutcome {
    Synced,
    Timeout,
    Rejected,
}

struct Peer {
    calls: Arc<Mutex<Vec<&'static str>>>,
    env_fails: bool,
    clock: ClockOutcome,
}

impl ResidentRecoveryPeer for Peer {
    async fn configure(&mut self, env: &BTreeMap<String, String>) -> Result<(), Status> {
        assert_eq!(env.get("SECRET").map(String::as_str), Some("test-only"));
        self.calls.lock().unwrap().push("env");
        if self.env_fails {
            Err(Status::unavailable("env rejected"))
        } else {
            Ok(())
        }
    }
    async fn synchronize_clock(&mut self) -> Result<(), Status> {
        self.calls.lock().unwrap().push("clock");
        match self.clock {
            ClockOutcome::Synced => Ok(()),
            ClockOutcome::Timeout => std::future::pending().await,
            ClockOutcome::Rejected => Err(Status::unavailable(PEER_PAYLOAD)),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn recovered_peer_setup_authenticates_before_secrets_and_replays_every_thaw() {
    for (source, target, authenticated, env_fails, clock, expected, succeeds) in [
        (
            SandboxState::Resuming,
            SandboxState::Started,
            true,
            false,
            ClockOutcome::Synced,
            vec!["env", "clock"],
            true,
        ),
        (
            SandboxState::Resuming,
            SandboxState::Started,
            false,
            false,
            ClockOutcome::Synced,
            vec![],
            false,
        ),
        (
            SandboxState::Resuming,
            SandboxState::Started,
            true,
            true,
            ClockOutcome::Synced,
            vec!["env"],
            false,
        ),
        (
            SandboxState::Resuming,
            SandboxState::Started,
            true,
            false,
            ClockOutcome::Timeout,
            vec!["env", "clock"],
            true,
        ),
        (
            SandboxState::Resuming,
            SandboxState::Paused,
            true,
            false,
            ClockOutcome::Synced,
            vec![],
            true,
        ),
        (
            SandboxState::Checkpointing,
            SandboxState::Started,
            true,
            false,
            ClockOutcome::Synced,
            vec!["clock"],
            true,
        ),
        (
            SandboxState::Checkpointing,
            SandboxState::Paused,
            false,
            false,
            ClockOutcome::Synced,
            vec![],
            false,
        ),
        (
            SandboxState::Resuming,
            SandboxState::Started,
            true,
            false,
            ClockOutcome::Rejected,
            vec!["env", "clock"],
            true,
        ),
    ] {
        let raw_log = LogFieldCapture::new("result");
        let codes = LogFieldCapture::new("status_code");
        let _subscriber = tracing::subscriber::set_default(
            tracing_subscriber::registry()
                .with(raw_log.clone())
                .with(codes.clone()),
        );
        let calls = Arc::new(Mutex::new(Vec::new()));
        let connect = async {
            if !authenticated {
                return Err(Status::permission_denied("replaced endpoint"));
            }
            Ok(Peer {
                calls: calls.clone(),
                env_fails,
                clock,
            })
        };
        let result = prepare_resident_peer(
            "fixture",
            source,
            target,
            &BTreeMap::from([("SECRET".into(), "test-only".into())]),
            connect,
        )
        .await;
        assert_eq!(result.is_ok(), succeeds);
        assert_eq!(*calls.lock().unwrap(), expected);
        assert!(
            raw_log
                .values
                .lock()
                .unwrap()
                .iter()
                .all(|v| !v.contains(PEER_PAYLOAD))
        );
        if clock == ClockOutcome::Rejected {
            assert!(
                codes
                    .values
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|v| v.contains("Unavailable"))
            );
        }
    }
}

fn seed_resident_resume_quarantined_row(
    conn: &crate::db::Connection,
    with_generation: bool,
    reason_code: SandboxQuarantineReasonCode,
) -> SandboxId {
    use pplx_space_k8s_ids::PodUid;
    use pplx_space_sandbox_model::{
        ExecutionGeneration, SandboxActivationAttemptId, SpaceApiRouteIdentity,
    };

    let sandbox_id = SandboxId::new();
    let id = sandbox_id.to_string();
    let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::parse("resumebx").unwrap();
    let user = pplx_space_accounts::SandboxOwner::new_static("test-owner");
    let process_env = BTreeMap::new();
    crate::db::insert_sandbox(
        conn,
        crate::db::InsertSandboxParams {
            guest_image: Default::default(),
            id: &id,
            uuid8: &uuid8,
            state: SandboxState::Resuming.into(),
            template: "default",
            template_hash: Some("hash-1"),
            user: &user,
            runtime: RuntimeKind::Firecracker.alias(),
            snapshots_enabled: false,
            rootfs_size_mb: Some(2048),
            disk_io_limits: Default::default(),
            pool_template: None,
            volume_encryption: false,
            process_env: &process_env,
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override: None,
            network_policy_generation: 0,
            network_policy_authority: crate::db::PolicyAuthority::Cluster,
            auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
        },
    )
    .unwrap();
    let route_identity = SpaceApiRouteIdentity {
        sandbox_id: Some(sandbox_id),
        execution_generation: with_generation.then(|| ExecutionGeneration::new(7).unwrap()),
        activation_attempt_id: with_generation.then(SandboxActivationAttemptId::new),
        pod_uid: with_generation.then(|| PodUid::parse("pod-uid-7").unwrap()),
        ..Default::default()
    };
    crate::db::update_runtime_fields(
        conn,
        sandbox_id,
        crate::db::RuntimeFields {
            uid: 1000,
            slot: 7,
            guest_cid: 37,
            pid: 4242,
            spaced_host_pid: Some(4243),
            netgtw_pid: 4244,
            api_socket_path: "/tmp/fc-api.sock",
            vsock_uds_path: "/tmp/vsock.sock",
            spaced_endpoint_proof: None,
            space_api_route_identity: route_identity,
            route_identity_provenance:
                crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::ClusterFenced,
        },
    )
    .unwrap();
    assert!(
        crate::db::mark_quarantined_from_state(
            conn,
            &id,
            SandboxState::Resuming,
            pplx_space_sandbox_model::SandboxQuarantineSource::SbxManager,
            reason_code,
            "resume failed: DeadlineExceeded; runtime state probe failed",
            pplx_space_sandbox_model::SandboxQuarantineNextAction::RequiresOperatorAttention,
        )
        .unwrap()
    );
    sandbox_id
}

#[tokio::test(start_paused = true)]
async fn resident_resume_failed_quarantine_reconciles_only_for_attested_running_owner() {
    use pplx_space_node_runtime_core::vm_state::VmState;

    // Refusal cases: none may mutate the quarantined row, roll back to Paused, or clear quarantine.
    let refusal_probes: [(&str, Vec<VmStateObservation>, bool); 6] = [
        (
            "paused VM must not roll back to Paused",
            vec![
                VmStateObservation::Observed(VmState::Paused),
                VmStateObservation::Observed(VmState::Paused),
            ],
            true,
        ),
        (
            "not started VM refuses",
            vec![VmStateObservation::Observed(VmState::NotStarted)],
            true,
        ),
        (
            "shutdown VM refuses",
            vec![VmStateObservation::Observed(VmState::Shutdown)],
            true,
        ),
        (
            "unobservable VM refuses even if guest would pong",
            vec![
                VmStateObservation::Unobservable("probe timeout".into()),
                VmStateObservation::Unobservable("probe timeout".into()),
                VmStateObservation::Unobservable("probe timeout".into()),
            ],
            true,
        ),
        (
            "unstable Running/Paused/Running refuses",
            vec![
                VmStateObservation::Observed(VmState::Running),
                VmStateObservation::Observed(VmState::Paused),
                VmStateObservation::Observed(VmState::Running),
            ],
            true,
        ),
        (
            "Running VM without attested endpoint proof refuses",
            vec![
                VmStateObservation::Observed(VmState::Running),
                VmStateObservation::Observed(VmState::Running),
            ],
            false,
        ),
    ];

    for (label, script, prepare_ok) in refusal_probes {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let sandbox_id = seed_resident_resume_quarantined_row(
            &conn,
            true,
            SandboxQuarantineReasonCode::ResidentResumeFailed,
        );
        let id = sandbox_id.to_string();
        let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions::for_test_in(scratch.path()),
        );
        let mut iter = script.into_iter();
        let record = service
            .recover_resident_resume_failed_quarantine_with_probe(
                row,
                |_| {
                    let next = iter
                        .next()
                        .unwrap_or_else(|| VmStateObservation::Unobservable("exhausted".into()));
                    async move { next }
                },
                || async move {
                    if prepare_ok {
                        Ok(())
                    } else {
                        Err(Status::permission_denied("endpoint proof mismatch"))
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(record.outcome, StartupRecoveryOutcome::Deferred, "{label}");
        let db = service.db_conn().unwrap();
        let after = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
        assert_eq!(
            after.state,
            SandboxStatus::from(SandboxState::Quarantined),
            "{label}"
        );
        assert_eq!(
            crate::db::current_quarantine_reason_wire_value(&db, &id)
                .unwrap()
                .as_deref(),
            Some(SandboxQuarantineReasonCode::ResidentResumeFailed.as_str()),
            "{label}"
        );
    }

    // Missing execution generation and unrelated quarantine reason both refuse before probing.
    for (label, with_generation, reason_code) in [
        (
            "missing execution generation",
            false,
            SandboxQuarantineReasonCode::ResidentResumeFailed,
        ),
        (
            "unrelated pause_failed quarantine",
            true,
            SandboxQuarantineReasonCode::PauseFailed,
        ),
    ] {
        let scratch = tempfile::tempdir().unwrap();
        let conn = crate::db::test_conn();
        let sandbox_id = seed_resident_resume_quarantined_row(&conn, with_generation, reason_code);
        let id = sandbox_id.to_string();
        let row = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
        let service = SandboxManagerService::new_with_options(
            conn,
            SandboxManagerServiceOptions::for_test_in(scratch.path()),
        );
        let probed = Arc::new(AtomicBool::new(false));
        let probed_clone = probed.clone();
        let record = service
            .recover_resident_resume_failed_quarantine_with_probe(
                row,
                |_| {
                    probed_clone.store(true, Ordering::SeqCst);
                    async { VmStateObservation::Observed(VmState::Running) }
                },
                || async { Ok(()) },
            )
            .await
            .unwrap();
        assert_eq!(record.outcome, StartupRecoveryOutcome::Deferred, "{label}");
        assert!(!probed.load(Ordering::SeqCst), "{label} must not probe");
    }

    // Confirmed running owner with attested setup converges to Started preserving identity.
    let scratch = tempfile::tempdir().unwrap();
    let conn = crate::db::test_conn();
    let sandbox_id = seed_resident_resume_quarantined_row(
        &conn,
        true,
        SandboxQuarantineReasonCode::ResidentResumeFailed,
    );
    let id = sandbox_id.to_string();
    let before = crate::db::get_sandbox(&conn, &id).unwrap().unwrap();
    let service = SandboxManagerService::new_with_options(
        conn,
        SandboxManagerServiceOptions::for_test_in(scratch.path()),
    );
    assert!(
        !service.resident_resume_quarantine_recovery_enabled,
        "resident resume quarantine recovery must default off"
    );
    // While disabled, periodic inventory reconciliation must leave the quarantined row untouched.
    let shutdown = CancellationToken::new();
    service
        .recover_periodic_resident_operations(vec![before.clone()], &shutdown)
        .await;
    {
        let db = service.db_conn().unwrap();
        let untouched = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
        assert_eq!(
            untouched.state,
            SandboxStatus::from(SandboxState::Quarantined)
        );
        assert!(
            crate::db::read::sandbox_view(&db, &id)
                .quarantine()
                .is_resident_resume_failed()
                .unwrap()
        );
    }

    let record = service
        .recover_resident_resume_failed_quarantine_with_probe(
            before.clone(),
            |_| async { VmStateObservation::Observed(VmState::Running) },
            || async { Ok(()) },
        )
        .await
        .unwrap();
    assert_eq!(
        record.outcome,
        StartupRecoveryOutcome::State(SandboxState::Started)
    );
    let db = service.db_conn().unwrap();
    let after = crate::db::get_sandbox(&db, &id).unwrap().unwrap();
    assert_eq!(after.state, SandboxStatus::from(SandboxState::Started));
    assert_eq!(after.failure_reason, None);
    assert_eq!(after.uuid8, before.uuid8);
    assert_eq!(
        after.space_api_route_identity,
        before.space_api_route_identity
    );
    assert_eq!(
        crate::db::current_quarantine_reason_wire_value(&db, &id).unwrap(),
        None
    );
}
