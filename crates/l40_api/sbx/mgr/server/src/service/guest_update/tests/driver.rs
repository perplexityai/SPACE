//! The guest-update driver against a guest that answers.
//!
//! Each test enters through the guest-update RPCs or the recovery loop, and
//! the driver reaches a [`FakeGuest`] through the sandbox's spaced-host socket
//! after node-manager, a test-served fake, validates its endpoint proof. The
//! authority the driver checks is a node catalog and bundle at their fixed
//! root-owned paths.

use super::fake_guest::{FakeGuest, Reply, gate, in_private_root};
use super::*;
use crate::node_manager_transport::fake::{FakeNodeManager, ServedNodeManager};
use crate::service::activation_support::internal_request;
use pplx_space_node_mgr_client::proto::{
    ValidateSandboxEndpointProofRequest, ValidateSandboxEndpointProofResponse,
};
use std::path::Path;
use tokio_util::task::AbortOnDropHandle;

const PRIVILEGE: &str = "mount a private root over the node's fixed guest-update paths";
const CANDIDATE: semver::Version = semver::Version::new(0, 8, 3);

/// Install the node's authority to update a Linux guest to [`CANDIDATE`],
/// and return the promotion an operator requests it with.
fn install_authority() -> wire::Promotion {
    use std::os::unix::fs::PermissionsExt as _;
    let payloads = [b"candidate service".as_slice(), b"candidate cli".as_slice()];
    let binary = |bytes: &[u8]| model::BinaryIdentity {
        length: bytes.len() as u64,
        digest: model::ArtifactDigest::of_bytes(bytes),
    };
    let descriptor = model::BundleDescriptor {
        schema: 1,
        source_revision: "0".repeat(40),
        built_at: "2026-01-01T00:00:00Z".into(),
        version: CANDIDATE,
        guest_update_required_since: CANDIDATE,
        compatibility_family: pplx_space_spaced_guest_protocol::compatibility_family(&CANDIDATE),
        architecture: std::env::consts::ARCH.parse().unwrap(),
        seed_contracts: vec![model::SEED_CONTRACT.into()],
        service: binary(payloads[0]),
        cli: binary(payloads[1]),
    };
    let promotion = model::policy::Promotion {
        channel: "stable".into(),
        target: descriptor.digest().unwrap(),
        target_version: CANDIDATE,
        guest_update_required_since: CANDIDATE,
        intent: model::policy::SelectionIntent::Upgrade,
        minimum_host: model::MANAGED_GUEST_UPDATE_MINIMUM,
        maximum_guest: CANDIDATE,
    };
    let catalog = model::catalog::Catalog {
        targets: [(
            model::RecoveryPlatform::Linux,
            [(
                descriptor.architecture,
                policy::Policy {
                    authorization: Uuid::now_v7(),
                    promotion: promotion.clone(),
                },
            )]
            .into(),
        )]
        .into(),
    };
    let bundle = Path::new("/opt/space/guest-update").join(promotion.target.to_string());
    for directory in [Path::new("/etc/space/guest-update"), &bundle] {
        std::fs::create_dir_all(directory).unwrap();
        for directory in directory.ancestors() {
            std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }
    for (path, bytes) in [
        (
            Path::new("/etc/space/guest-update/policy.json").to_path_buf(),
            serde_json::to_vec(&catalog).unwrap(),
        ),
        (
            bundle.join("artifact.json"),
            descriptor.canonical_bytes().unwrap(),
        ),
        (bundle.join("spaced-svc"), payloads[0].to_vec()),
        (bundle.join("spaced"), payloads[1].to_vec()),
    ] {
        std::fs::write(&path, bytes).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    wire::Promotion {
        channel: promotion.channel,
        target_version: CANDIDATE.to_string(),
        guest_update_required_since: CANDIDATE.to_string(),
        intent: wire::SelectionIntent::Upgrade as i32,
        target_digest: promotion.target.to_string(),
        minimum_host: promotion.minimum_host.to_string(),
        maximum_guest: CANDIDATE.to_string(),
    }
}

/// A stable guest at the maintenance baseline.
fn stable_guest() -> wire::Status {
    let committed: wire::Selection = model::Selection {
        slot: model::Slot::A,
        digest: model::ArtifactDigest::of_bytes(b"committed service"),
    }
    .into();
    wire::Status {
        seed_contract: model::SEED_CONTRACT.into(),
        boot_id: Uuid::now_v7().to_string(),
        incarnation: Uuid::now_v7().to_string(),
        phase: wire::Phase::Stable as i32,
        committed: Some(committed.clone()),
        running: Some(committed),
        committed_version: model::MANAGED_GUEST_UPDATE_MINIMUM.to_string(),
        boot_time_ms: 1_000,
        ..Default::default()
    }
}

/// Record a started sandbox whose spaced-host is this process, with the
/// endpoint proof node-manager validates.
fn started_sandbox(conn: &crate::db::Connection) -> SandboxId {
    use crate::endpoint_proof::{
        ProcessActivationIdentity, SpacedEndpointProof, VsockActivationIdentity,
    };
    use pplx_space_linux_ids::{LinuxPid, LinuxUid, VsockCid};
    const VSOCK: &str = "/space/run/firecracker/sandboxes/test/root/v.sock";
    let sandbox = SandboxId::new();
    let id = sandbox.to_string();
    crate::db::fixture::insert_test_sandbox(conn, &id, SandboxState::Stopped);
    let episode = crate::db::test_fixtures::state_write_fixtures::begin_cold_start(conn, &id);
    assert!(crate::db::mark_start_succeeded(conn, &id, Some(episode.id)).unwrap());
    let route = pplx_space_sandbox_model::SpaceApiRouteIdentity {
        execution_generation: Some(pplx_space_sandbox_model::ExecutionGeneration::new(1).unwrap()),
        activation_attempt_id: Some(SandboxActivationAttemptId::new()),
        ..Default::default()
    };
    let pid = std::process::id();
    let uid = nix::unistd::getuid().as_raw();
    let process = ProcessActivationIdentity {
        pid: LinuxPid::try_from_u32(pid).unwrap(),
        start_time_ticks: 1,
        executable_device: 1,
        executable_inode: 1,
    };
    let proof = SpacedEndpointProof {
        sandbox_id: sandbox,
        execution_generation: route.execution_generation.unwrap(),
        activation_attempt_id: route.activation_attempt_id.unwrap(),
        spaced_host: process.clone(),
        runtime_process: process,
        vsock: VsockActivationIdentity {
            path: VSOCK.into(),
            device: 1,
            inode: 1,
            owner_uid: LinuxUid::new(uid),
            owner_gid: 0,
            guest_cid: VsockCid::try_from_u32(37).unwrap(),
            runtime_fd: 3,
            runtime_socket_inode: 1,
        },
    };
    crate::db::update_runtime_fields(
        conn,
        sandbox,
        crate::db::RuntimeFields {
            uid,
            slot: 7,
            guest_cid: 37,
            pid,
            spaced_host_pid: Some(pid),
            netgtw_pid: pid,
            vsock_uds_path: VSOCK,
            api_socket_path: "/space/run/firecracker/sandboxes/test/api.sock",
            space_api_route_identity: route,
            route_identity_provenance:
                crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
            spaced_endpoint_proof: Some(&proof),
        },
    )
    .unwrap();
    sandbox
}

/// A manager, one started sandbox it owns, and the guest the sandbox's
/// spaced-host serves.
struct Node {
    service: SandboxManagerService,
    id: String,
    execution: SandboxActivationAttemptId,
    operation: Uuid,
    guest: FakeGuest,
    _spaced_host: AbortOnDropHandle<()>,
    node_manager: ServedNodeManager,
}

impl Node {
    fn start(conn: crate::db::Connection, guest: wire::Status) -> Self {
        let id = started_sandbox(&conn).to_string();
        let execution = crate::db::read::sandbox(&conn, &id)
            .unwrap()
            .unwrap()
            .node_execution_id
            .unwrap();
        let node_manager = FakeNodeManager::default()
            .unary(
                "ValidateSandboxEndpointProof",
                |_: ValidateSandboxEndpointProofRequest| {
                    Ok(ValidateSandboxEndpointProofResponse {})
                },
            )
            .serve();
        Self::on(conn, id, execution, Uuid::now_v7(), guest, node_manager)
    }

    fn on(
        conn: crate::db::Connection,
        id: String,
        execution: SandboxActivationAttemptId,
        operation: Uuid,
        guest: wire::Status,
        node_manager: ServedNodeManager,
    ) -> Self {
        let service =
            crate::service::tests::node_manager_transport_tests::service_with_node_manager(
                conn,
                node_manager.connector(),
            );
        let guest = FakeGuest::new(guest, {
            let service = service.clone();
            move || {
                crate::db::read::guest_update(&service.db_conn().unwrap(), operation)
                    .unwrap()
                    .map(|record| record.phase)
            }
        });
        Self {
            _spaced_host: guest.serve(&id),
            service,
            id,
            execution,
            operation,
            guest,
            node_manager,
        }
    }

    /// The manager restarted over `conn`, the same database, and a new
    /// spaced-host, which lost its hold, in front of the same guest.
    fn restart(self, conn: crate::db::Connection) -> Self {
        let mut guest = self.guest.status();
        guest.customer_admission_held = false;
        drop(self._spaced_host);
        Self::on(
            conn,
            self.id,
            self.execution,
            self.operation,
            guest,
            self.node_manager,
        )
    }

    async fn apply(
        &self,
        promotion: &wire::Promotion,
        force: bool,
    ) -> Result<crate::proto::GuestUpdateOperation, Status> {
        self.service
            .apply_guest_update_rpc(internal_request(crate::proto::ApplyGuestUpdateRequest {
                sandbox_id: self.id.clone(),
                operation_id: self.operation.to_string(),
                expected_execution_id: self.execution.to_string(),
                force,
                promotion: Some(promotion.clone()),
            }))
            .await
            .map(Response::into_inner)
    }

    async fn restart_guest(&self) -> Result<crate::proto::GuestUpdateOperation, Status> {
        self.service
            .restart_guest_rpc(internal_request(crate::proto::RestartGuestRequest {
                sandbox_id: self.id.clone(),
                operation_id: self.operation.to_string(),
                expected_execution_id: self.execution.to_string(),
                force: false,
            }))
            .await
            .map(Response::into_inner)
    }

    /// The operation's record once the driver the request started returns:
    /// it holds the node's guest-update permit until then.
    async fn driven(&self) -> Record {
        drop(self.service.guest_update_sem.acquire().await.unwrap());
        self.service.update_record(self.operation).unwrap()
    }

    /// Waits for the call gated on `arrived`. A driver that returns without
    /// making it fails the test here.
    async fn gated(&self, method: &str, arrived: tokio::sync::oneshot::Receiver<()>) {
        tokio::select! {
            biased;
            arrival = arrived => arrival.unwrap(),
            record = self.driven() => panic!(
                "the driver returned before {method}: {:?} {:?} after {}",
                record.phase,
                record.outcome,
                self.mutations()
            ),
        }
    }

    /// The guest's calls other than status reads, by method, in order.
    fn mutations(&self) -> String {
        let methods: Vec<_> = self.guest.mutations().into_iter().map(|(m, _)| m).collect();
        methods.join(" ")
    }
}

#[test]
fn an_update_stages_holds_arms_and_commits_through_each_stored_phase() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
        return;
    }
    in_private_root(|| async {
        let promotion = install_authority();
        let node = Node::start(crate::db::test_conn(), stable_guest());
        let receipt = node.apply(&promotion, false).await.unwrap();
        assert_eq!(
            receipt.phase,
            crate::proto::GuestUpdateOperationPhase::Pending as i32
        );
        let record = node.driven().await;
        assert_eq!(record.phase, Phase::Complete);
        assert_eq!(record.outcome, Some(Outcome::Committed));
        // Each guest mutation follows the durable phase that authorizes it.
        use Phase::{Activating, Pending, Settling, Staged};
        assert_eq!(
            node.guest.mutations(),
            [
                ("Stage", Some(Pending)),
                ("Hold", Some(Staged)),
                ("Arm", Some(Activating)),
                ("Configure", Some(Activating)),
                ("Commit", Some(Activating)),
                ("Commit", Some(Activating)),
                ("Configure", Some(Activating)),
                ("Release", Some(Settling)),
            ]
        );
        let guest = node.guest.status();
        assert_eq!(
            guest.committed.unwrap().digest,
            promotion.target_digest,
            "the guest commits the authorized candidate"
        );
        assert!(!guest.customer_admission_held);
        let settled = node.guest.calls();

        // A repeated request answers from its receipt without calling the
        // guest; the same operation with another intent is refused.
        let replay = node.apply(&promotion, false).await.unwrap();
        assert_eq!(
            replay.phase,
            crate::proto::GuestUpdateOperationPhase::Complete as i32
        );
        assert_eq!(replay.outcome.as_deref(), Some("committed"));
        assert_eq!(
            node.apply(&promotion, true).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            node.guest.calls(),
            settled,
            "a repeated request makes no call to the guest"
        );
    });
}

#[test]
fn each_arm_reply_commits_settles_or_rearms() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
        return;
    }
    in_private_root(|| async {
        let promotion = install_authority();
        for (reply, outcome, mutations) in [
            (
                None,
                Outcome::Committed,
                "Stage Hold Arm Configure Commit Commit Configure Release",
            ),
            // A refusal settles without repeating Arm, and aborts the staged
            // candidate before releasing the guest.
            (
                Some(tonic::Code::FailedPrecondition),
                Outcome::Deferred,
                "Stage Hold Arm Abort Configure Release",
            ),
            // Any other failure leaves the decision to the guest's status,
            // which still asks for Arm.
            (
                Some(tonic::Code::Unavailable),
                Outcome::Committed,
                "Stage Hold Arm Arm Configure Commit Commit Configure Release",
            ),
        ] {
            let node = Node::start(crate::db::test_conn(), stable_guest());
            if let Some(code) = reply {
                node.guest.script("Arm", Reply::Fail(code));
            }
            node.apply(&promotion, false).await.unwrap();
            let record = node.driven().await;
            assert_eq!(record.phase, Phase::Complete, "{reply:?}");
            assert_eq!(record.outcome, Some(outcome), "{reply:?}");
            assert_eq!(node.mutations(), mutations, "{reply:?}");
            assert!(!node.guest.status().customer_admission_held, "{reply:?}");
        }
    });
}

#[test]
fn each_restart_reply_settles_or_restarts_again() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
        return;
    }
    in_private_root(|| async {
        let busy = wire::Status {
            defer_reasons: vec![wire::DeferReason::Operations as i32],
            ..stable_guest()
        };
        for (guest, reply, outcome, mutations) in [
            (
                stable_guest(),
                None,
                Outcome::Restarted,
                "Hold Restart Configure Release",
            ),
            // A refusal settles without repeating Restart.
            (
                stable_guest(),
                Some(tonic::Code::FailedPrecondition),
                Outcome::Deferred,
                "Hold Restart Configure Release",
            ),
            // Any other failure leaves the decision to the guest's status,
            // which still asks for Restart.
            (
                stable_guest(),
                Some(tonic::Code::Unavailable),
                Outcome::Restarted,
                "Hold Restart Restart Configure Release",
            ),
            // A guest whose hold reports work in progress is not restarted.
            (busy, None, Outcome::Deferred, "Hold Configure Release"),
        ] {
            let node = Node::start(crate::db::test_conn(), guest);
            if let Some(code) = reply {
                node.guest.script("Restart", Reply::Fail(code));
            }
            node.restart_guest().await.unwrap();
            let record = node.driven().await;
            assert_eq!(record.phase, Phase::Complete, "{reply:?}");
            assert_eq!(record.outcome, Some(outcome), "{reply:?}");
            assert_eq!(node.mutations(), mutations, "{reply:?}");
            assert!(!node.guest.status().customer_admission_held, "{reply:?}");
        }
    });
}

#[test]
fn a_lifecycle_capture_during_an_update_aborts_the_candidate() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
        return;
    }
    in_private_root(|| async {
        let promotion = install_authority();
        for (arrives_during, outcome, mutations) in [
            // Before activation: the staged candidate is never armed.
            (
                "Hold",
                Outcome::Deferred,
                "Stage Hold Abort Configure Release",
            ),
            // While the candidate arms: its trial is aborted, never committed.
            (
                "Arm",
                Outcome::Cancelled,
                "Stage Hold Arm Abort Configure Release",
            ),
        ] {
            let node = Node::start(crate::db::test_conn(), stable_guest());
            let (reply, arrived, resume) = gate();
            node.guest.script(arrives_during, reply);
            node.apply(&promotion, false).await.unwrap();
            node.gated(arrives_during, arrived).await;
            // Pause and suspend take the capture lock, then settle pending
            // maintenance under it.
            let mut capture = Box::pin(
                node.service
                    .write_gate
                    .lock_for_capture(&node.id, DrainCompatible::Pause),
            );
            assert!(
                futures_util::poll!(&mut capture).is_pending(),
                "{arrives_during}: the driver holds the artifact lock"
            );
            resume.send(()).unwrap();
            let _capture = capture.await;
            node.service
                .settle_guest_update_for_lifecycle(&node.id)
                .await
                .unwrap();
            let record = node.driven().await;
            assert_eq!(record.phase, Phase::Complete, "{arrives_during}");
            assert_eq!(record.outcome, Some(outcome), "{arrives_during}");
            assert_eq!(node.mutations(), mutations, "{arrives_during}");
            assert!(!node.guest.status().customer_admission_held);
        }
    });
}

#[test]
fn an_update_a_silent_guest_interrupts_completes_after_a_restart() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
        return;
    }
    in_private_root(|| async {
        let promotion = install_authority();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("sandbox.sqlite");
        crate::db::create_test_schema_on_disk(&path);
        let node = Node::start(
            crate::db::Connection::open_at(&path).unwrap(),
            stable_guest(),
        );
        let (reply, arrived, resume) = gate();
        node.guest.script("Arm", reply);
        node.apply(&promotion, false).await.unwrap();
        node.gated("Arm", arrived).await;
        node.guest.fall_silent();
        resume.send(()).unwrap();
        // Each later call ends at its deadline. The driver returns with the
        // operation activating and the guest still held for it.
        let record = node.driven().await;
        assert_eq!(record.phase, Phase::Activating);
        assert_eq!(record.outcome, None);
        assert!(node.guest.status().customer_admission_held);
        assert_eq!(node.mutations(), "Stage Hold Arm Hold");

        let node = node.restart(crate::db::Connection::open_at(&path).unwrap());
        let shutdown = CancellationToken::new();
        let tracker = TaskTracker::new();
        node.service
            .start_guest_update_recovery(shutdown.clone(), &tracker);
        let released = tokio::time::timeout(OPERATION_BUDGET, node.guest.received("Release")).await;
        assert!(
            released.is_ok(),
            "recovery did not release the guest within the operation budget: {:?} after {}",
            node.service
                .update_record(node.operation)
                .map(|record| (record.phase, record.outcome)),
            node.mutations()
        );
        let record = node.driven().await;
        shutdown.cancel();
        tracker.close();
        tracker.wait().await;
        assert_eq!(record.phase, Phase::Complete);
        assert_eq!(record.outcome, Some(Outcome::Committed));
        // Recovery holds the guest again before configuring its trial, and
        // neither restages nor rearms the candidate.
        assert_eq!(
            node.mutations(),
            "Hold Configure Commit Commit Configure Release"
        );
    });
}

#[test]
fn an_observer_keeps_its_subscription_while_the_guest_is_unreachable() {
    if !pplx_space_test_env::root_or_skip(PRIVILEGE) {
        return;
    }
    in_private_root(|| async {
        let node = Node::start(crate::db::test_conn(), stable_guest());
        for _ in 0..8 {
            node.guest
                .script("GetStatus", Reply::Fail(tonic::Code::Unavailable));
        }
        let observer = AbortOnDropHandle::new(tokio::spawn({
            let service = node.service.clone();
            let (id, execution) = (node.id.clone(), node.execution);
            async move { service.observe_guest_configuration(&id, execution).await }
        }));
        node.guest.received("Subscribe").await;
        tokio::time::sleep(Duration::from_secs(120)).await;
        let count = |method| {
            let calls = node.guest.calls();
            calls.iter().filter(|(called, _)| *called == method).count()
        };
        assert_eq!(
            count("Subscribe"),
            1,
            "failed status reads keep the subscription"
        );
        assert_eq!(count("GetStatus"), 4, "reads at 5, 15, 35 and 75 s");
        // The guest restarted; spaced-host latches the new incarnation's hold
        // and relays its first status.
        node.guest.update(|status| {
            status.incarnation = Uuid::now_v7().to_string();
            status.customer_admission_held = true;
        });
        node.guest.publish().await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while node.mutations() != "Hold Configure Release" {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the returning guest was not configured: {}",
                node.mutations()
            )
        });
        assert!(!node.guest.status().customer_admission_held);
        assert_eq!(count("Subscribe"), 1);
        drop(observer);
    });
}
