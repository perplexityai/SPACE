//! `UpgradeRuntime` and `GetRuntimeUpgrade` as a Kubernetes pod's shim calls
//! them: with the pod's network namespace and its Kubernetes route identity,
//! never a Direct one, against a test-served node-manager.

use std::sync::{Arc, Mutex};

use pplx_space_execution_spec::ExecutionMetadata;
use pplx_space_node_mgr_client::proto::{
    CreateBtrfsSnapshotRequest, CreateBtrfsSnapshotResponse, DeleteBtrfsSnapshotRequest,
    DeleteBtrfsSnapshotResponse, ResolveExecutionEnvironmentRequest,
    RestoreInstanceSnapshotRequest, RestoreInstanceSnapshotResponse,
};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use tonic::Status;

use super::super::Refusal;
use super::super::node_effects::tests::{
    Fixture, certified_target, checkpoint_sidecar, environments, fixture, recording, resolution_of,
};
use crate::db::{RuntimeUpgradeOperationId, RuntimeUpgradePhase};
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::proto::{
    AbandonRuntimeUpgradeRequest, GetRuntimeUpgradeRequest, RuntimeUpgradeAuthorization,
    RuntimeUpgradeOutcome, RuntimeUpgradeStatus, SandboxSubstrateKind, SpaceApiRouteIdentity,
    StartRequest, UpgradeRuntimeRequest, WakeTargetState,
};
use crate::service::SandboxManagerService;
use crate::service::activation_support::internal_request;
use crate::state::{SandboxState, SandboxStatus};

const POD_NETNS: &str = "/var/run/netns/cni-runtime-upgrade";
pub(in crate::service::runtime_upgrade) const POD_UID: &str =
    "4f6b0d4e-6a59-4b5c-9e43-3a1d0d6f2a10";
const OTHER_POD_UID: &str = "9d2c6f1b-0c1e-4a57-8b0e-5f7a3c2d1e40";

/// The route identity a pod's shim sends: Kubernetes, with the pod's UID.
pub(in crate::service::runtime_upgrade) fn pod_identity(
    sandbox_id: &str,
    pod_uid: &str,
    generation: i64,
) -> SpaceApiRouteIdentity {
    SpaceApiRouteIdentity {
        sandbox_id: Some(sandbox_id.to_string()),
        route_generation: Some(generation.cast_unsigned()),
        current_node_id: Some(crate::service::test_options::test_node_id().to_string()),
        substrate_kind: SandboxSubstrateKind::Kubernetes as i32,
        execution_generation: Some(generation),
        pod_uid: Some(pod_uid.to_string()),
        activation_attempt_id: None,
    }
}

/// The `UpgradeRuntime` a runtime upgrade pod's shim sends: the pod's own
/// cold start, with its namespace and route identity.
pub(in crate::service::runtime_upgrade) fn pod_upgrade(
    sandbox_id: &str,
    target: &ExecutionMetadata,
    operation_id: RuntimeUpgradeOperationId,
    target_state: WakeTargetState,
) -> UpgradeRuntimeRequest {
    UpgradeRuntimeRequest {
        sandbox_id: sandbox_id.to_string(),
        operation_id: operation_id.to_string(),
        target_environment: target.environment().unwrap().to_string(),
        authorization: Some(authorization()),
        start: Some(StartRequest {
            sandbox_id: sandbox_id.to_string(),
            blocking: true,
            netns_path: Some(POD_NETNS.to_string()),
            route_identity: Some(pod_identity(sandbox_id, POD_UID, 4)),
            ..Default::default()
        }),
        target_state: target_state as i32,
        stage_from: None,
        checkpoint_local_artifact_id: None,
        attempt_id: None,
    }
}

pub(in crate::service::runtime_upgrade) fn operation() -> RuntimeUpgradeOperationId {
    RuntimeUpgradeOperationId::from_uuid(uuid::Uuid::now_v7())
}

pub(in crate::service::runtime_upgrade) fn authorization() -> RuntimeUpgradeAuthorization {
    RuntimeUpgradeAuthorization {
        authorization_id: "environment-block-e0".into(),
        reason: "e0 runs a blocked runtime".into(),
        memory_loss: true,
    }
}

impl Fixture {
    /// Write a complete local suspend snapshot, so a restore uses it rather
    /// than staging one from object storage, which this harness can't.
    fn materialize_local_snapshot(&self) {
        for artifact in crate::snapshot_upload::COMMON_VM_ARTIFACTS {
            std::fs::write(self.checkpoint().join(artifact.local_name), b"snapshot").unwrap();
        }
    }

    pub(in crate::service::runtime_upgrade) fn assert_no_node_calls(&self) {
        assert!(self._node.calls().is_empty(), "{:?}", self._node.calls());
    }

    /// Save `target` as the sandbox's consumer, as a sandbox already on it.
    pub(in crate::service::runtime_upgrade) fn put_on(&self, target: &ExecutionMetadata) {
        crate::db::upsert_sandbox_execution_metadata(
            &self.service.db.lock().unwrap(),
            &self.sandbox_id,
            target,
        )
        .unwrap();
    }

    /// The fixture's service, seeing every runtime as live.
    fn live_service(&self) -> SandboxManagerService {
        SandboxManagerService {
            sandbox_runtime_live: Arc::new(|_| true),
            ..self.service.clone()
        }
    }
}

/// Send `request` as a pod's shim does: a Kubernetes substrate derives the
/// attempt id from the pod UID, so a request that names none runs as the
/// attempt of the pod its start names. A test of a request that names no
/// attempt calls the service directly.
pub(in crate::service::runtime_upgrade) async fn upgrade(
    service: &SandboxManagerService,
    mut request: UpgradeRuntimeRequest,
) -> Result<crate::proto::UpgradeRuntimeResponse, Status> {
    if request.attempt_id.is_none() {
        request.attempt_id = request
            .start
            .as_ref()
            .and_then(|start| start.route_identity.as_ref())
            .and_then(|identity| identity.pod_uid.clone());
    }
    service
        .upgrade_runtime(internal_request(request))
        .await
        .map(tonic::Response::into_inner)
}

pub(in crate::service::runtime_upgrade) fn report(
    service: &SandboxManagerService,
    sandbox_id: &str,
    operation_id: RuntimeUpgradeOperationId,
) -> crate::proto::GetRuntimeUpgradeResponse {
    service
        .get_runtime_upgrade(&internal_request(GetRuntimeUpgradeRequest {
            sandbox_id: sandbox_id.to_string(),
            operation_id: operation_id.to_string(),
            attempt_id: None,
        }))
        .unwrap()
}

/// A node-manager that answers the upgrade's disk copy and the target's
/// resolution, so the upgrade reaches its cold boot, and records the disk
/// restore a rollback from the boot phase performs.
fn node_reaching_the_boot(
    target: &ExecutionMetadata,
    calls: &Arc<Mutex<Vec<String>>>,
) -> FakeNodeManager {
    let resolved = resolution_of(target);
    let (deleted, created, restored) = (calls.clone(), calls.clone(), calls.clone());
    FakeNodeManager::default()
        .unary(
            "DeleteBtrfsSnapshot",
            move |request: DeleteBtrfsSnapshotRequest| {
                recording(
                    &deleted,
                    format!("delete {}/{}", request.sandbox_id, request.snapshot_name),
                );
                Err::<DeleteBtrfsSnapshotResponse, _>(Status::not_found("absent"))
            },
        )
        .unary(
            "CreateBtrfsSnapshot",
            move |request: CreateBtrfsSnapshotRequest| {
                recording(&created, format!("create {}", request.snapshot_name));
                Ok(CreateBtrfsSnapshotResponse {})
            },
        )
        .unary(
            "ResolveExecutionEnvironment",
            move |_: ResolveExecutionEnvironmentRequest| Ok(resolved.clone()),
        )
        .unary(
            "RestoreInstanceSnapshot",
            move |request: RestoreInstanceSnapshotRequest| {
                recording(&restored, format!("restore {}", request.snapshot_name));
                Ok(RestoreInstanceSnapshotResponse {})
            },
        )
}

/// The upgrade's boot runs with the pod's namespace: a pod's cold start gets
/// past the runtime-context check a namespace-less Kubernetes Wake fails, and
/// the upgrade reaches its boot. This harness can't launch a microVM, so the
/// boot fails and the upgrade rolls back from its boot phase (restoring the
/// preserved disk), leaving the old pair and the rollback as the operation's
/// recorded outcome, for the pod that ran it. The pod's create failed, so
/// kubelet retries it under the same pod UID: that retry gets the rollback
/// back and never fences or touches the disk again.
#[tokio::test]
async fn a_pods_upgrade_boots_in_the_pods_namespace_under_the_target() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (source, _) = environments();
    let target = certified_target(&source);
    let f = fixture(
        SandboxState::Stopped,
        false,
        node_reaching_the_boot(&target, &calls),
    );
    let operation_id = operation();

    let error = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .expect_err("the harness can't boot a sandbox");

    assert!(
        !error
            .message()
            .contains(pplx_space_rpc_contracts::wake_signals::MISSING_RUNTIME_CONTEXT_MARKER),
        "{error}"
    );
    assert!(error.message().contains("rolled back"), "{error}");
    assert!(error.message().contains("cold boot failed"), "{error}");
    let preserved = super::super::preserved_disk_name(operation_id);
    assert!(
        calls
            .lock()
            .unwrap()
            .contains(&format!("restore {preserved}")),
        "the rollback must restore the disk the boot may have written: {:?}",
        calls.lock().unwrap()
    );
    let row = f.row();
    assert_eq!(row.state, SandboxStatus::from(SandboxState::Stopped));
    assert_eq!(
        row.execution_metadata
            .as_ref()
            .and_then(ExecutionMetadata::environment),
        f.source.environment()
    );
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(reported.status, RuntimeUpgradeStatus::RolledBack as i32);
    assert!(
        reported
            .failure
            .as_deref()
            .is_some_and(|failure| failure.contains("cold boot failed")),
        "{reported:?}"
    );
    assert_eq!(reported.attempt_id.as_deref(), Some(POD_UID));

    let disk_calls = calls.lock().unwrap().len();
    let retry = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .expect_err("a retry from the same pod gets its rollback back");
    assert_eq!(retry.code(), tonic::Code::FailedPrecondition, "{retry}");
    assert!(retry.message().contains("cold boot failed"), "{retry}");
    assert_eq!(calls.lock().unwrap().len(), disk_calls, "{:?}", calls);
    assert_eq!(report(&f.service, &f.sandbox_id, operation_id), reported);
}

/// A rollback stays final for its attempt after the sandbox's row is
/// deleted, as a local-copy eviction deletes it. The pod's boot rolls back,
/// the row goes, and kubelet's delayed retry of the same pod arrives with
/// `stage_from`: it gets the rollback back before anything is staged, fenced
/// or asked of node-manager, and a caller waiting on the attempt still reads
/// its rollback, as the operation's report, which outlives the row, does.
#[tokio::test]
async fn a_rolled_back_attempts_staged_retry_stays_rolled_back_after_its_row_is_deleted() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (source, _) = environments();
    let target = certified_target(&source);
    let f = fixture(
        SandboxState::Suspended,
        false,
        node_reaching_the_boot(&target, &calls),
    );
    let checkpoint = f.adopt_checkpoint();
    let operation_id = operation();
    let request = || {
        let mut request = pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        );
        request.checkpoint_local_artifact_id = Some(checkpoint.to_string());
        request
    };

    let error = upgrade(&f.service, request())
        .await
        .expect_err("the harness can't boot a sandbox");
    assert!(error.message().contains("rolled back"), "{error}");
    assert!(error.message().contains("cold boot failed"), "{error}");
    let rolled_back = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(rolled_back.status, RuntimeUpgradeStatus::RolledBack as i32);
    assert_eq!(rolled_back.attempt_id.as_deref(), Some(POD_UID));

    crate::db::delete_sandbox(&f.service.db.lock().unwrap(), &f.sandbox_id).unwrap();
    assert!(f.service.lookup_sandbox(&f.sandbox_id).is_err());

    let disk_calls = calls.lock().unwrap().len();
    let node_calls = f._node.calls().len();
    let mut staged = request();
    staged.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{}/{checkpoint}?region=us-east-1",
            f.sandbox_id
        ),
        suspend_restore_source_node: None,
    });
    let retry = upgrade(&f.service, staged)
        .await
        .expect_err("a retry from the same pod gets its rollback back");

    assert_eq!(retry.code(), tonic::Code::FailedPrecondition, "{retry}");
    assert!(retry.message().contains("cold boot failed"), "{retry}");
    assert_eq!(calls.lock().unwrap().len(), disk_calls, "{calls:?}");
    assert_eq!(f._node.calls().len(), node_calls, "{:?}", f._node.calls());
    assert!(
        f.service.lookup_sandbox(&f.sandbox_id).is_err(),
        "nothing was staged for the retry"
    );
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id).status,
        RuntimeUpgradeStatus::RolledBack as i32,
        "the operation's report outlives the row"
    );
    let own = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(
        own.status,
        RuntimeUpgradeStatus::RolledBack as i32,
        "{own:?}"
    );
    assert_eq!(own.attempt_id.as_deref(), Some(POD_UID));
    assert!(
        own.failure
            .as_deref()
            .is_some_and(|failure| failure.contains("cold boot failed")),
        "{own:?}"
    );
}

/// A request that names no attempt runs as a fresh one under an id the node
/// generates: the response returns it and the report names it. A rollback
/// is final for that id as for any other, so a retry that names it gets the
/// rollback back without fencing or touching the disk again.
#[tokio::test]
async fn an_omitted_attempt_id_runs_under_one_the_node_generates() {
    // `pod_upgrade` names no attempt; [`upgrade`] would derive one from the
    // pod UID, so these call the service directly.
    // Already on the target: the response carries the generated id.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let operation_id = operation();
    let response = f
        .service
        .upgrade_runtime(internal_request(pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        )))
        .await
        .unwrap()
        .into_inner();
    let generated = response.attempt_id.expect("the node names the attempt");
    assert!(!generated.is_empty());
    assert_ne!(generated, POD_UID, "the node doesn't read the pod UID");
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id)
            .attempt_id
            .as_deref(),
        Some(generated.as_str())
    );

    // Rolled back: the report names the generated id, and a retry under it
    // gets the rollback back.
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (source, _) = environments();
    let target = certified_target(&source);
    let f = fixture(
        SandboxState::Stopped,
        false,
        node_reaching_the_boot(&target, &calls),
    );
    let operation_id = operation();
    let error = f
        .service
        .upgrade_runtime(internal_request(pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        )))
        .await
        .expect_err("the harness can't boot a sandbox");
    assert!(error.message().contains("cold boot failed"), "{error}");
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(reported.status, RuntimeUpgradeStatus::RolledBack as i32);
    let generated = reported
        .attempt_id
        .clone()
        .expect("the rollback names its attempt");
    assert!(!generated.is_empty());
    assert_ne!(generated, POD_UID, "the node doesn't read the pod UID");

    let disk_calls = calls.lock().unwrap().len();
    let mut retry = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Stopped,
    );
    retry.attempt_id = Some(generated);
    let retried = f
        .service
        .upgrade_runtime(internal_request(retry))
        .await
        .expect_err("the attempt's rollback is final");
    assert_eq!(retried.code(), tonic::Code::FailedPrecondition, "{retried}");
    assert!(
        retried.message().contains("only a new attempt retries it")
            && retried.message().contains("cold boot failed"),
        "{retried}"
    );
    assert_eq!(calls.lock().unwrap().len(), disk_calls, "{:?}", calls);
    assert_eq!(report(&f.service, &f.sandbox_id, operation_id), reported);
}

/// A sandbox already on the target fences nothing, records that, and leaves a
/// stopped target as it is. Asked again under the same operation, the node
/// answers the same without touching the disk.
#[tokio::test]
async fn an_upgrade_already_on_its_target_is_recorded_and_replays_the_same() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let operation_id = operation();
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id).status,
        RuntimeUpgradeStatus::Absent as i32
    );

    for _ in 0..2 {
        let response = upgrade(
            &f.service,
            pod_upgrade(
                &f.sandbox_id,
                &target,
                operation_id,
                WakeTargetState::Stopped,
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            response.outcome,
            RuntimeUpgradeOutcome::AlreadyOnTarget as i32
        );
        assert_eq!(response.start, None);
        assert_eq!(
            report(&f.service, &f.sandbox_id, operation_id).status,
            RuntimeUpgradeStatus::AlreadyOnTarget as i32
        );
    }
    f.assert_no_node_calls();
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Stopped));
    // An operation names one sandbox.
    let other = SandboxId::new().to_string();
    let refused = f
        .service
        .get_runtime_upgrade(&internal_request(GetRuntimeUpgradeRequest {
            sandbox_id: other,
            operation_id: operation_id.to_string(),
            attempt_id: None,
        }))
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
}

/// A started target on a stopped sandbox already on it is the pod's
/// activation: the same `UpgradeRuntime` cold-starts it with the pod's start,
/// rather than answering with nothing and leaving the shim to issue a second
/// RPC. This harness can't launch, so the start's own failure is what the
/// call returns, after the upgrade recorded it found its target.
#[tokio::test]
async fn a_started_target_already_reached_is_activated_in_place() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let operation_id = operation();
    let request = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    );
    let plain = f
        .service
        .start_with_runtime_upgrade(
            internal_request(request.start.clone().unwrap()),
            crate::service::start::StartAdmission::default(),
        )
        .await
        .expect_err("the harness can't boot a sandbox");

    let activated = upgrade(&f.service, request)
        .await
        .expect_err("the harness can't boot a sandbox");

    // The same start, so the same refusal.
    assert_eq!(activated.code(), plain.code(), "{activated} / {plain}");
    assert_eq!(activated.message(), plain.message());
    // The start was claimed before it ran. This harness refuses it before
    // the activation begins, so the sandbox is still at rest on the execution
    // it had, and a retry of the operation from a new pod may try it again.
    // The refused pod's own retry tries it again too: a start refused before
    // its activation began isn't final for the attempt.
    let mut from_new_pod = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    );
    from_new_pod.start.as_mut().unwrap().route_identity =
        Some(pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
    let retried = upgrade(&f.service, from_new_pod).await.unwrap_err();
    assert_eq!(retried.code(), plain.code(), "{retried} / {plain}");
    assert_eq!(retried.message(), plain.message());
    let same_pod = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(same_pod.code(), plain.code(), "{same_pod} / {plain}");
    assert_eq!(same_pod.message(), plain.message());
    // The control plane reads that the operation claimed its start, and that
    // no attempt's activation was refused for good.
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(reported.refused_attempt_id, None, "{reported:?}");
    assert_eq!(
        reported.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert!(reported.activation_claimed, "{reported:?}");
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id).status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert!(
        !f._node
            .calls()
            .iter()
            .any(|call| call.contains("BtrfsSnapshot") || call.contains("InstanceSnapshot")),
        "{:?}",
        f._node.calls()
    );
}

/// Write `edge` on the fixture's sandbox with the generic state writer,
/// which must apply.
fn apply(f: &Fixture, edge: &'static crate::db::Edge) {
    crate::db::test_fixtures::state_write_fixtures::apply_edge(
        &f.service.db.lock().unwrap(),
        &f.sandbox_id,
        edge,
    );
}

/// Stop the fixture's sandbox as a non-blocking Stop does, from its
/// admission to its completion, which keeps the route identity's generation
/// and pod on the row.
fn stop(f: &Fixture) {
    crate::db::test_fixtures::state_write_fixtures::stop(
        &f.service.db.lock().unwrap(),
        &f.sandbox_id,
    );
}

/// Pause the fixture's started sandbox and suspend it through the generic
/// state writer's pause and suspend edges; unlike Suspend, this publishes
/// and pins no suspend artifact.
fn suspend(f: &Fixture) {
    for edge in [
        &crate::db::edges::PAUSE_BEGIN,
        &crate::db::edges::PAUSE_COMPLETE,
        &crate::db::edges::SUSPEND_BEGIN,
        &crate::db::edges::SUSPEND_COMPLETE,
    ] {
        apply(f, edge);
    }
}

/// Give the fixture's sandbox a live started execution with route
/// `identity`, as a verified upgrade boot leaves it: a cold start of the
/// sandbox at rest, stopping one that runs another execution first.
fn run_as(f: &Fixture, identity: &SpaceApiRouteIdentity) {
    if f.row().state == SandboxStatus::from(SandboxState::Started) {
        stop(f);
    }
    apply(f, &crate::db::edges::COLD_START_BEGIN);
    let db = f.service.db.lock().unwrap();
    crate::db::update_runtime_fields(
        &db,
        f.sandbox_id.parse().unwrap(),
        crate::db::RuntimeFields {
            uid: 10000,
            slot: 7,
            guest_cid: 37,
            pid: std::process::id(),
            spaced_host_pid: Some(10001),
            netgtw_pid: 10002,
            vsock_uds_path: "/space/run/firecracker/sandboxes/test/root/v.sock",
            api_socket_path: "/space/run/firecracker/sandboxes/test/api.sock",
            spaced_endpoint_proof: None,
            space_api_route_identity:
                crate::service::activation_support::space_api_route_identity_from_wire(Some(
                    identity,
                ))
                .unwrap(),
            route_identity_provenance:
                crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance::Unfenced,
        },
    )
    .unwrap();
    drop(db);
    apply(f, &crate::db::edges::START_COMPLETE);
}

/// Fence the fixture's sandbox for an upgrade under `operation_id`, run as
/// the attempt `attempt_id`.
fn fence(
    f: &Fixture,
    target: &ExecutionMetadata,
    operation_id: RuntimeUpgradeOperationId,
    target_state: crate::db::RuntimeUpgradeTargetState,
    attempt_id: &str,
) {
    let db = f.service.db.lock().unwrap();
    let sandbox = crate::db::read::sandbox(&db, &f.sandbox_id)
        .unwrap()
        .unwrap();
    let begun = crate::db::begin_runtime_upgrade(
        &db,
        crate::db::NewRuntimeUpgrade {
            operation_id,
            sandbox_id: &f.sandbox_id,
            observed: crate::db::ObservedSandbox::of(&sandbox),
            target_environment: target.environment().unwrap(),
            target_state,
            authorization: &crate::db::RuntimeUpgradeAuthorization {
                id: "environment-block-e0".into(),
                reason: "e0 runs a blocked runtime".into(),
                memory_loss: true,
            },
            checkpoint_dir_identity: None,
            previous_execution: &f.source,
            attempt_id: Some(attempt_id),
        },
    )
    .unwrap();
    assert!(
        matches!(begun, crate::db::BeginRuntimeUpgrade::Fenced(_)),
        "{begun:?}"
    );
}

/// The attempt `attempt_id` of `operation_id` fenced the fixture's sandbox,
/// rolled back with attempt finality, and its preserved disk was discarded
/// since.
fn roll_back_attempt(
    f: &Fixture,
    target: &ExecutionMetadata,
    operation_id: RuntimeUpgradeOperationId,
    attempt_id: &str,
    failure: &str,
) {
    fence(
        f,
        target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
        attempt_id,
    );
    let db = f.service.db.lock().unwrap();
    let rolled_back = crate::db::roll_back_runtime_upgrade_for_sandbox(
        &db,
        operation_id,
        &f.sandbox_id,
        failure,
        true,
    )
    .unwrap()
        && crate::db::finish_runtime_upgrade_rollback_for_sandbox(&db, operation_id, &f.sandbox_id)
            .unwrap();
    assert!(rolled_back, "the attempt's rollback must apply");
}

/// Record a retired upgrade of the fixture's sandbox under `operation_id`.
pub(in crate::service::runtime_upgrade) fn retire(
    f: &Fixture,
    target: &ExecutionMetadata,
    operation_id: RuntimeUpgradeOperationId,
    target_state: crate::db::RuntimeUpgradeTargetState,
) {
    fence(
        f,
        target,
        operation_id,
        target_state,
        &crate::db::new_runtime_upgrade_attempt_id(),
    );
    let db = f.service.db.lock().unwrap();
    assert!(
        crate::db::advance_runtime_upgrade(
            &db,
            operation_id,
            RuntimeUpgradePhase::Fenced,
            RuntimeUpgradePhase::Preserved
        )
        .unwrap()
    );
    assert!(
        crate::db::bind_runtime_upgrade_consumer(&db, operation_id, &f.sandbox_id, target).unwrap()
    );
    for (from, to) in [
        (RuntimeUpgradePhase::Booting, RuntimeUpgradePhase::Verified),
        (RuntimeUpgradePhase::Verified, RuntimeUpgradePhase::Retired),
    ] {
        assert!(crate::db::advance_runtime_upgrade(&db, operation_id, from, to).unwrap());
    }
}

/// Who runs the sandbox when a finished upgrade is replayed.
#[derive(Clone, Copy, Debug)]
enum Runner {
    /// Nothing: the sandbox is stopped, as the upgrade left it.
    Nobody,
    /// The pod with this UID, started.
    Pod(&'static str),
    /// The replaying pod's UID at an earlier execution generation.
    EarlierGeneration,
    /// The replaying pod's execution, stopped since.
    StoppedSince,
    /// A started execution replayed by a request that names no pod, as an
    /// operator's for a Direct sandbox: it gets the live execution.
    Unidentified,
}

/// A replay of an upgrade that already finished never moves the sandbox
/// again. For a started target it reports the execution the boot left
/// running, but only to the pod that runs it: a fresh pod replaying the same
/// operation is refused cleanly, so the control plane re-places it, rather
/// than handed another pod's execution. A stopped target answers upgraded
/// with nothing to run.
#[tokio::test]
async fn a_replay_of_a_finished_upgrade_answers_only_the_pod_that_runs_it() {
    use crate::db::RuntimeUpgradeTargetState::{Started, Stopped};
    for (target_state, runner, expect) in [
        (Started, Runner::Pod(POD_UID), Ok(true)),
        (Started, Runner::Pod(OTHER_POD_UID), Err(())),
        (Started, Runner::EarlierGeneration, Err(())),
        (Started, Runner::StoppedSince, Err(())),
        (Started, Runner::Nobody, Err(())),
        (Started, Runner::Unidentified, Ok(true)),
        (Stopped, Runner::Nobody, Ok(false)),
    ] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        let operation_id = operation();
        retire(&f, &target, operation_id, target_state);
        let wire_state = match target_state {
            Started => WakeTargetState::Started,
            Stopped => WakeTargetState::Stopped,
        };
        let mut request = pod_upgrade(&f.sandbox_id, &target, operation_id, wire_state);
        match runner {
            Runner::Nobody => {}
            Runner::Pod(pod_uid) => run_as(&f, &pod_identity(&f.sandbox_id, pod_uid, 4)),
            Runner::EarlierGeneration => run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 3)),
            Runner::StoppedSince => {
                run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 4));
                stop(&f);
            }
            Runner::Unidentified => {
                let mut identity = pod_identity(&f.sandbox_id, POD_UID, 4);
                identity.pod_uid = None;
                identity.substrate_kind = SandboxSubstrateKind::Unspecified as i32;
                run_as(&f, &identity);
                request.start.as_mut().unwrap().route_identity = Some(identity);
            }
        }
        let service = f.live_service();
        let before = f.row();

        let outcome = upgrade(&service, request).await;

        match (expect, outcome) {
            (Ok(attached), Ok(response)) => {
                assert_eq!(response.outcome, RuntimeUpgradeOutcome::Upgraded as i32);
                assert_eq!(
                    response.start.as_ref().map(|start| start.pid),
                    attached.then(std::process::id),
                    "{target_state:?} {runner:?}"
                );
            }
            (Err(()), Err(error)) => {
                assert_eq!(
                    error.code(),
                    tonic::Code::FailedPrecondition,
                    "{runner:?}: {error}"
                );
                assert!(error.message().contains("not running this pod"), "{error}");
            }
            (expect, outcome) => {
                panic!("{target_state:?} {runner:?}: expected {expect:?}, got {outcome:?}")
            }
        }
        let after = f.row();
        assert_eq!(
            after.state, before.state,
            "a replay must not move the sandbox"
        );
        assert_eq!(after.node_execution_id, before.node_execution_id);
        assert_eq!(
            report(&f.service, &f.sandbox_id, operation_id).status,
            RuntimeUpgradeStatus::Upgraded as i32
        );
        f.assert_no_node_calls();
    }
}

/// An upgrade's Start takes no expected policy reference. A fresh upgrade, a
/// replay of a finished one and a sandbox already running on the target all
/// refuse one as an invalid argument before anything is read or changed.
#[tokio::test]
async fn an_upgrade_start_with_an_expected_policy_ref_is_refused_before_anything_changes() {
    for case in ["fresh", "replay", "already running"] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        let operation_id = operation();
        match case {
            "fresh" => {}
            "replay" => {
                retire(
                    &f,
                    &target,
                    operation_id,
                    crate::db::RuntimeUpgradeTargetState::Started,
                );
                run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 4));
            }
            _ => {
                f.put_on(&target);
                run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 4));
            }
        }
        let service = f.live_service();
        let mut request = pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        );
        // A well-formed reference to this sandbox, so only the upgrade's
        // refusal of any reference can turn it away.
        request.start.as_mut().unwrap().expected_policy_ref =
            pplx_space_net_common::EffectiveNetworkPolicyRef::cluster(
                pplx_space_net_common::EffectiveNetworkPolicyRefScope::Sandbox,
                f.sandbox_id.to_string(),
                1,
                "ab".repeat(32),
            )
            .unwrap()
            .to_string();
        let before = (f.row(), report(&f.service, &f.sandbox_id, operation_id));

        let error = upgrade(&service, request).await.unwrap_err();

        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "{case}: {error}"
        );
        assert!(
            error.message().contains("expected_policy_ref"),
            "{case}: {error}"
        );
        let after = (f.row(), report(&f.service, &f.sandbox_id, operation_id));
        assert_eq!(after.0.state, before.0.state, "{case}");
        assert_eq!(
            after.0.node_execution_id, before.0.node_execution_id,
            "{case}"
        );
        assert_eq!(after.1, before.1, "{case}");
        f.assert_no_node_calls();
    }
}

/// A started sandbox already on the target is the pod's only if it runs the
/// pod's execution: the same pod gets its execution back, any other pod is
/// refused, and nothing is stopped or started either way.
#[tokio::test]
async fn a_started_sandbox_already_on_its_target_answers_only_its_own_pod() {
    for (runner, attached) in [(POD_UID, true), (OTHER_POD_UID, false)] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        f.put_on(&target);
        run_as(&f, &pod_identity(&f.sandbox_id, runner, 4));
        let service = f.live_service();
        let operation_id = operation();

        let outcome = upgrade(
            &service,
            pod_upgrade(
                &f.sandbox_id,
                &target,
                operation_id,
                WakeTargetState::Started,
            ),
        )
        .await;

        if attached {
            let response = outcome.unwrap();
            assert_eq!(
                response.outcome,
                RuntimeUpgradeOutcome::AlreadyOnTarget as i32
            );
            assert_eq!(
                response.start.map(|start| start.pid),
                Some(std::process::id())
            );
        } else {
            let error = outcome.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
            assert!(
                error
                    .message()
                    .contains("already on the runtime upgrade's target"),
                "{error}"
            );
        }
        assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Started));
        let reported = report(&f.service, &f.sandbox_id, operation_id);
        assert_eq!(
            reported.status,
            RuntimeUpgradeStatus::AlreadyOnTarget as i32
        );
        // An answer with the running execution is the operation's
        // activation; a refusal leaves it unspent.
        assert_eq!(reported.activation_claimed, attached, "{reported:?}");
        f.assert_no_node_calls();
    }
}

/// An operation answered with the execution already running never starts
/// the sandbox again: a retry after a later stop, from a caller that names
/// no pod and so would take any execution, is refused rather than undoing
/// that stop.
#[tokio::test]
async fn an_operation_answered_with_a_running_execution_never_starts_it_after_a_stop() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let mut direct = pod_identity(&f.sandbox_id, POD_UID, 4);
    direct.pod_uid = None;
    direct.substrate_kind = SandboxSubstrateKind::Direct as i32;
    run_as(&f, &direct);
    let service = f.live_service();
    let operation_id = operation();
    let request = || {
        let mut request = pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        );
        request.start.as_mut().unwrap().route_identity = Some(direct.clone());
        request
    };
    let attached = upgrade(&service, request()).await.unwrap();
    assert_eq!(
        attached.start.map(|start| start.pid),
        Some(std::process::id())
    );
    // The sandbox is stopped after the answer, which the caller lost.
    stop(&f);

    let error = upgrade(&service, request()).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("already activated"), "{error}");
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Stopped));
    f.assert_no_node_calls();
}

/// A suspended sandbox whose checkpoint the target produced is activated by
/// restoring that checkpoint, with the pod's start: the `Start` a restore
/// pod sends, keeping the sandbox's memory.
#[tokio::test]
async fn a_suspended_sandbox_already_on_its_target_is_restored_in_place() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    std::fs::write(
        f.checkpoint().join("runtime.json"),
        serde_json::to_vec(
            &pplx_space_execution_spec::SnapshotExecutionMetadata::new(target.clone()).unwrap(),
        )
        .unwrap(),
    )
    .unwrap();
    let checkpoint = f.adopt_checkpoint();
    f.write_sidecar(checkpoint_sidecar(&f, false, Some(checkpoint)));
    f.materialize_local_snapshot();
    let operation_id = operation();
    let mut request = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    );
    request.checkpoint_local_artifact_id = Some(checkpoint.to_string());
    let activated = upgrade(&f.service, request)
        .await
        .expect_err("the harness can't restore a sandbox");

    // The checkpoint launch's template lookup is what this harness can't
    // answer; a cold start of the suspended row is refused before any.
    assert!(activated.message().contains("GetTemplate"), "{activated}");
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id).status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
}

/// A suspended sandbox whose checkpoint here was produced by the target is
/// on its target only if the checkpoint is the one the row pins and the
/// upgrade was decided from. A sidecar naming another artifact, as a
/// checkpoint left in the pinned one's place would, is refused and records
/// nothing, so the same operation answers once the pinned checkpoint is back.
#[tokio::test]
async fn a_checkpoint_on_the_target_counts_only_if_it_is_the_pinned_one() {
    for encrypted in [false, true] {
        let f = fixture(
            SandboxState::Suspended,
            encrypted,
            FakeNodeManager::default(),
        );
        let target = certified_target(&f.source);
        std::fs::write(
            f.checkpoint().join("runtime.json"),
            serde_json::to_vec(
                &pplx_space_execution_spec::SnapshotExecutionMetadata::new(target.clone()).unwrap(),
            )
            .unwrap(),
        )
        .unwrap();
        let pinned = f.adopt_checkpoint();
        f.write_sidecar(checkpoint_sidecar(
            &f,
            encrypted,
            Some(LocalArtifactId::new()),
        ));
        let operation_id = operation();
        let request = || {
            let mut request = pod_upgrade(
                &f.sandbox_id,
                &target,
                operation_id,
                WakeTargetState::Stopped,
            );
            request.checkpoint_local_artifact_id = Some(pinned.to_string());
            request
        };

        let refused = upgrade(&f.service, request()).await.unwrap_err();

        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
        assert!(
            refused.message().contains("checkpoint it pins"),
            "{refused}"
        );
        assert_eq!(
            report(&f.service, &f.sandbox_id, operation_id).status,
            RuntimeUpgradeStatus::Absent as i32,
            "encrypted: {encrypted}"
        );
        assert_eq!(f.row().current_local_artifact_id, Some(pinned));

        f.write_sidecar(checkpoint_sidecar(&f, encrypted, Some(pinned)));
        upgrade(&f.service, request()).await.unwrap();
        assert_eq!(
            report(&f.service, &f.sandbox_id, operation_id).status,
            RuntimeUpgradeStatus::AlreadyOnTarget as i32,
            "encrypted: {encrypted}"
        );
    }
}

/// A suspended sandbox absent from the node is staged from `stage_from`
/// before the upgrade looks for it. This harness has no object store, so
/// staging is what fails; without `stage_from` the upgrade finds no sandbox.
#[tokio::test]
async fn an_absent_suspended_sandbox_is_staged_before_the_upgrade() {
    let (source, _) = environments();
    let target = certified_target(&source);
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test(),
    );
    let sandbox_id = SandboxId::new().to_string();
    let request = || {
        let mut request = pod_upgrade(&sandbox_id, &target, operation(), WakeTargetState::Started);
        request.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
        request
    };

    let unstaged = upgrade(&service, request()).await.unwrap_err();
    assert_eq!(unstaged.code(), tonic::Code::NotFound, "{unstaged}");

    let mut staged = request();
    staged.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{sandbox_id}/{}?region=us-east-1",
            uuid::Uuid::now_v7()
        ),
        suspend_restore_source_node: None,
    });
    let error = upgrade(&service, staged).await.unwrap_err();
    assert_ne!(error.code(), tonic::Code::NotFound, "{error}");
    assert!(error.message().contains("stage"), "{error}");
}

/// An operation abandoned on a node that doesn't hold its sandbox stays
/// abandoned: a call for it that was still on its way, carrying
/// `stage_from`, is refused before it stages the sandbox.
#[tokio::test]
async fn an_abandon_before_the_sandbox_is_staged_refuses_the_stage() {
    let (source, _) = environments();
    let target = certified_target(&source);
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test(),
    );
    let sandbox_id = SandboxId::new().to_string();
    let operation_id = operation();

    abandon(&service, &sandbox_id, operation_id)
        .await
        .expect("an operation for an absent sandbox is abandoned");

    let mut late = pod_upgrade(&sandbox_id, &target, operation_id, WakeTargetState::Started);
    late.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
    late.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{sandbox_id}/{}?region=us-east-1",
            uuid::Uuid::now_v7()
        ),
        suspend_restore_source_node: None,
    });
    let error = upgrade(&service, late).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("abandoned"), "{error}");
    assert!(
        crate::db::get_sandbox(&service.db.lock().unwrap(), &sandbox_id)
            .unwrap()
            .is_none(),
        "nothing was staged"
    );
}

/// A suspended sandbox is upgraded only from the checkpoint the upgrade was
/// decided from, as the Wake's upgrade is: a copy pinning another artifact,
/// or an upgrade naming none, is refused before anything is fenced.
#[tokio::test]
async fn a_pods_upgrade_of_a_suspended_sandbox_needs_the_decided_checkpoint() {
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
        let target = certified_target(&f.source);
        let mut request = pod_upgrade(
            &f.sandbox_id,
            &target,
            operation(),
            WakeTargetState::Started,
        );
        request.checkpoint_local_artifact_id = decided.map(|id| id.to_string());

        let error = upgrade(&f.service, request).await.unwrap_err();

        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(error.message().contains("decided from"), "{error}");
        assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Suspended));
        f.assert_no_node_calls();
    }

    // The decided checkpoint passes the check and reaches the upgrade's node
    // work, which this fake doesn't answer.
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let checkpoint = f.adopt_checkpoint();
    let mut request = pod_upgrade(
        &f.sandbox_id,
        &certified_target(&f.source),
        operation(),
        WakeTargetState::Started,
    );
    request.checkpoint_local_artifact_id = Some(checkpoint.to_string());
    let error = upgrade(&f.service, request).await.unwrap_err();
    assert!(
        f._node
            .calls()
            .iter()
            .any(|call| call.contains("BtrfsSnapshot")),
        "{error}: {:?}",
        f._node.calls()
    );
}

/// `stage_from` stages only a sandbox absent from the node; with a row here
/// it is ignored, and the upgrade goes on to the row the node holds.
#[tokio::test]
async fn staging_leaves_a_present_sandbox_to_the_upgrade() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let mut request = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation(),
        WakeTargetState::Stopped,
    );
    request.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: "s3://space-test/suspend-snapshots/current?region=us-east-1"
            .into(),
        suspend_restore_source_node: Some("worker-source".into()),
    });
    let unnamed = request.clone();
    request.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());

    // Staging names the checkpoint it stages; refused before any transfer.
    let refused = upgrade(&f.service, unnamed).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
    assert!(
        refused
            .message()
            .contains("requires checkpoint_local_artifact_id"),
        "{refused}"
    );

    let response = upgrade(&f.service, request).await.unwrap();

    assert_eq!(
        response.outcome,
        RuntimeUpgradeOutcome::AlreadyOnTarget as i32
    );
    f.assert_no_node_calls();

    let mut malformed = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation(),
        WakeTargetState::Stopped,
    );
    malformed.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
    malformed.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: " ".into(),
        suspend_restore_source_node: None,
    });
    let refused = upgrade(&f.service, malformed).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
}

/// A Kubernetes sandbox launches in its pod's shim, which never sees a Wake,
/// so a Wake carrying a runtime upgrade with a Kubernetes route identity is
/// refused before anything is staged, fenced or booted, with or without a
/// namespace. A Direct identity keeps its Wake path.
#[tokio::test]
async fn a_kubernetes_wake_refuses_a_runtime_upgrade() {
    for netns_path in [None, Some(POD_NETNS.to_string())] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        let request = crate::proto::WakeRequest {
            sandbox_id: f.sandbox_id.clone(),
            blocking: true,
            start_context: Some(crate::proto::WakeStartContext {
                route_identity: Some(pod_identity(&f.sandbox_id, POD_UID, 4)),
                netns_path,
                ..Default::default()
            }),
            runtime_upgrade: Some(crate::proto::WakeRuntimeUpgrade {
                operation_id: operation().to_string(),
                target_environment: target.environment().unwrap().to_string(),
                authorization: Some(authorization()),
                checkpoint_local_artifact_id: None,
            }),
            ..Default::default()
        };

        let error = f.service.wake(internal_request(request)).await.unwrap_err();

        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        assert!(error.message().contains("never from a Wake"), "{error}");
        assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Stopped));
        f.assert_no_node_calls();
        assert_eq!(
            crate::db::read::runtime_upgrade_fence(&f.service.db.lock().unwrap(), &f.sandbox_id)
                .unwrap(),
            None
        );
    }
}

/// The sandbox's own row decides too: a Wake that names a Direct identity
/// for a sandbox whose row records a Kubernetes pod is still refused.
#[tokio::test]
async fn a_wake_for_a_kubernetes_row_refuses_a_runtime_upgrade_whatever_it_claims() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 4));
    stop(&f);
    let mut direct = pod_identity(&f.sandbox_id, POD_UID, 4);
    direct.pod_uid = None;
    direct.substrate_kind = SandboxSubstrateKind::Direct as i32;
    let request = crate::proto::WakeRequest {
        sandbox_id: f.sandbox_id.clone(),
        blocking: true,
        start_context: Some(crate::proto::WakeStartContext {
            route_identity: Some(direct),
            ..Default::default()
        }),
        runtime_upgrade: Some(crate::proto::WakeRuntimeUpgrade {
            operation_id: operation().to_string(),
            target_environment: target.environment().unwrap().to_string(),
            authorization: Some(authorization()),
            checkpoint_local_artifact_id: None,
        }),
        ..Default::default()
    };

    let error = f.service.wake(internal_request(request)).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("never from a Wake"), "{error}");
    f.assert_no_node_calls();
}

/// What a shim that predates the runtime-upgrade checkpoint sends for an
/// upgrade pod: the checkpoint passed through as a `Start` checkpoint, with
/// the pod's namespace and identity. sandbox-manager refuses it for a stopped
/// row and for a suspended one, without staging or launching anything, so an
/// old shim fails closed whatever the row.
#[tokio::test]
async fn an_old_shims_runtime_upgrade_start_is_refused_on_a_stopped_suspended_or_absent_sandbox() {
    for state in [SandboxState::Stopped, SandboxState::Suspended] {
        let f = fixture(state, false, FakeNodeManager::default());
        let before = f.row();
        let error = f
            .service
            .start_with_runtime_upgrade(
                internal_request(StartRequest {
                    sandbox_id: f.sandbox_id.clone(),
                    checkpoint: Some("runtime-upgrade".to_string()),
                    netns_path: Some(POD_NETNS.to_string()),
                    suspend_restore_storage_uri: Some(
                        "s3://space-test/suspend-snapshots/current?region=us-east-1".into(),
                    ),
                    route_identity: Some(pod_identity(&f.sandbox_id, POD_UID, 4)),
                    ..Default::default()
                }),
                crate::service::start::StartAdmission::default(),
            )
            .await
            .expect_err("an unknown checkpoint must not start or restore the sandbox");

        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{state}: {error}"
        );
        assert!(
            error.message().contains("runtime-upgrade"),
            "{state}: {error}"
        );
        let after = f.row();
        assert_eq!(after.state, SandboxStatus::from(state));
        assert_eq!(after.pid, None, "nothing may have launched");
        assert_eq!(
            after.current_local_artifact_id,
            before.current_local_artifact_id
        );
        f.assert_no_node_calls();
    }

    // Nor is an absent sandbox materialized from it.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let absent = SandboxId::new().to_string();
    let error = f
        .service
        .start_with_runtime_upgrade(
            internal_request(StartRequest {
                sandbox_id: absent.clone(),
                checkpoint: Some("runtime-upgrade".to_string()),
                netns_path: Some(POD_NETNS.to_string()),
                suspend_restore_storage_uri: Some(
                    "s3://space-test/suspend-snapshots/current?region=us-east-1".into(),
                ),
                route_identity: Some(pod_identity(&absent, POD_UID, 4)),
                ..Default::default()
            }),
            crate::service::start::StartAdmission::default(),
        )
        .await
        .expect_err("an unknown checkpoint must not materialize a sandbox");
    assert_eq!(error.code(), tonic::Code::NotFound, "{error}");
    assert!(
        crate::db::get_sandbox(&f.service.db.lock().unwrap(), &absent)
            .unwrap()
            .is_none()
    );
    f.assert_no_node_calls();
}

/// A stage interrupted after it adopted the row leaves it `restoring`. A
/// retry with `stage_from` resumes that stage instead of handing the upgrade
/// a row it refuses. This harness has no object store, so the resumed stage
/// is what fails.
#[tokio::test]
async fn an_interrupted_stage_is_resumed_before_the_upgrade() {
    let f = fixture(SandboxState::Restoring, false, FakeNodeManager::default());
    // A remote stage that adopted the row and recorded its metadata staging,
    // then stopped.
    f.interrupt_remote_stage();
    let operation_id = operation();
    let mut request = pod_upgrade(
        &f.sandbox_id,
        &certified_target(&f.source),
        operation_id,
        WakeTargetState::Started,
    );
    request.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
    request.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{}/{}?region=us-east-1",
            f.sandbox_id,
            uuid::Uuid::now_v7()
        ),
        suspend_restore_source_node: None,
    });

    let error = upgrade(&f.service, request).await.unwrap_err();

    assert!(
        error
            .message()
            .contains("resume interrupted cross-node restore staging"),
        "{error}"
    );
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Restoring));
    assert_eq!(
        crate::db::read::runtime_upgrade_fence(&f.service.db.lock().unwrap(), &f.sandbox_id)
            .unwrap(),
        None
    );
    // A stage that failed rather than refused the start is a retry: the pod
    // that sent it gets nothing recorded.
    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id).status,
        RuntimeUpgradeStatus::Absent as i32
    );
}

/// No staging refusal is final for its attempt, not even one whose code
/// says the start can't be staged here: staging belongs to the restore path,
/// whose refusals depend on copies and transfers the upgrade doesn't own. A
/// stage interrupted after it adopted the row is resumed, and refused here
/// because the start names another node; nothing is recorded, and a retry
/// stages again.
#[tokio::test]
async fn a_staging_refusal_is_never_recorded_for_its_attempt() {
    let f = fixture(SandboxState::Restoring, false, FakeNodeManager::default());
    f.interrupt_remote_stage();
    let operation_id = operation();
    let request = || {
        let mut request = pod_upgrade(
            &f.sandbox_id,
            &certified_target(&f.source),
            operation_id,
            WakeTargetState::Started,
        );
        request.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
        request.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
            suspend_restore_storage_uri: format!(
                "s3://space-test/suspend/{}/{}?region=us-east-1",
                f.sandbox_id,
                uuid::Uuid::now_v7()
            ),
            suspend_restore_source_node: None,
        });
        request
            .start
            .as_mut()
            .unwrap()
            .route_identity
            .as_mut()
            .unwrap()
            .current_node_id = Some(uuid::Uuid::now_v7().to_string());
        request
    };

    let refused = upgrade(&f.service, request()).await.unwrap_err();

    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    assert!(refused.message().contains("targets node"), "{refused}");
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id).status,
        RuntimeUpgradeStatus::Absent as i32
    );
    assert_eq!(
        report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID).status,
        RuntimeUpgradeStatus::Absent as i32
    );
    let retried = upgrade(&f.service, request()).await.unwrap_err();
    assert_eq!(retried.code(), tonic::Code::FailedPrecondition, "{retried}");
    assert!(retried.message().contains("targets node"), "{retried}");
}

/// The node's report of `operation_id` for the attempt `attempt_id`.
pub(in crate::service::runtime_upgrade) fn report_for_attempt(
    service: &SandboxManagerService,
    sandbox_id: &str,
    operation_id: RuntimeUpgradeOperationId,
    attempt_id: &str,
) -> crate::proto::GetRuntimeUpgradeResponse {
    service
        .get_runtime_upgrade(&internal_request(GetRuntimeUpgradeRequest {
            sandbox_id: sandbox_id.to_string(),
            operation_id: operation_id.to_string(),
            attempt_id: Some(attempt_id.to_string()),
        }))
        .unwrap()
}

/// What a control plane waiting on an attempt does with a
/// `GetRuntimeUpgrade` answer, as "Waiting on an attempt" in
/// `docs/execution-environments.md` writes it down.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConsumerAction {
    /// Nothing is final for the attempt yet.
    Wait,
    /// The attempt is over and failed: its retries never upgrade or
    /// activate the sandbox, so its pod can go.
    Release,
    /// The operation reached its target; the attempt succeeded once its pod
    /// runs.
    DoneOncePodRuns,
    /// The request itself is wrong.
    FixRequest,
}

/// The documented consumer: it settles `attempt` only on an answer that
/// names it.
fn consumer_action(
    answer: Result<crate::proto::GetRuntimeUpgradeResponse, Status>,
    attempt: &str,
) -> ConsumerAction {
    let answer = match answer {
        Ok(answer) => answer,
        Err(status) if status.code() == tonic::Code::InvalidArgument => {
            return ConsumerAction::FixRequest;
        }
        Err(_) => return ConsumerAction::Wait,
    };
    if answer.refused_attempt_id.as_deref() == Some(attempt) {
        return ConsumerAction::Release;
    }
    match RuntimeUpgradeStatus::try_from(answer.status) {
        Ok(RuntimeUpgradeStatus::RolledBack | RuntimeUpgradeStatus::Refused)
            if answer.attempt_id.as_deref() == Some(attempt) =>
        {
            ConsumerAction::Release
        }
        Ok(RuntimeUpgradeStatus::Upgraded | RuntimeUpgradeStatus::AlreadyOnTarget) => {
            ConsumerAction::DoneOncePodRuns
        }
        _ => ConsumerAction::Wait,
    }
}

/// The documented consumer, driven against the node, releases an attempt
/// only on that attempt's own final answer: never on another attempt's
/// failure, an operation the node hasn't seen, an error, or a report from a
/// node with attempt finality off, whose retries are decided again.
#[tokio::test]
async fn a_consumer_settles_an_attempt_only_on_its_own_final_answer() {
    const LATER_POD_UID: &str = "2c8f5a1d-7b3e-4f6a-9d0c-1e2b3a4c5d60";
    let ask = |service: &SandboxManagerService,
               sandbox_id: &str,
               operation_id: RuntimeUpgradeOperationId,
               attempt: &str| {
        consumer_action(
            service.get_runtime_upgrade(&internal_request(GetRuntimeUpgradeRequest {
                sandbox_id: sandbox_id.to_string(),
                operation_id: operation_id.to_string(),
                attempt_id: Some(attempt.to_string()),
            })),
            attempt,
        )
    };

    // Refused before the fence for the first pod.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let refused = operation();
    {
        let db = f.service.db.lock().unwrap();
        let identity = crate::db::RuntimeUpgradeRequestIdentity {
            operation_id: refused,
            sandbox_id: f.sandbox_id.clone(),
            target_environment: target.environment().unwrap(),
            target_state: crate::db::RuntimeUpgradeTargetState::Started,
            authorization_id: authorization().authorization_id,
        };
        assert!(
            crate::db::record_runtime_upgrade_refusal(&db, &identity, POD_UID, "refused", None)
                .unwrap()
        );
    }
    assert_eq!(
        ask(&f.service, &f.sandbox_id, refused, POD_UID),
        ConsumerAction::Release
    );
    assert_eq!(
        ask(&f.service, &f.sandbox_id, refused, LATER_POD_UID),
        ConsumerAction::Wait,
        "another attempt's refusal"
    );
    assert_eq!(
        ask(&f.service, &SandboxId::new().to_string(), refused, POD_UID),
        ConsumerAction::FixRequest
    );
    assert_eq!(
        ask(&f.service, &f.sandbox_id, operation(), POD_UID),
        ConsumerAction::Wait,
        "an operation the node hasn't seen"
    );
    let off = SandboxManagerService {
        runtime_upgrade_attempt_finality: false,
        ..f.service.clone()
    };
    // Recorded as final while the switch was on, the refusal stays final
    // for its attempt once it's off, and the attempt's retries are still
    // refused from it, so its caller still settles on it.
    assert_eq!(
        ask(&off, &f.sandbox_id, refused, POD_UID),
        ConsumerAction::Release,
        "finality turned off since"
    );

    // Upgraded, then refused the first pod's activation.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let upgraded = operation();
    retire(
        &f,
        &target,
        upgraded,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    assert_eq!(
        ask(&f.service, &f.sandbox_id, upgraded, POD_UID),
        ConsumerAction::DoneOncePodRuns
    );
    {
        let db = f.service.db.lock().unwrap();
        let decided_on = crate::db::read::sandbox(&db, &f.sandbox_id).unwrap();
        assert!(
            crate::db::record_runtime_upgrade_refused_attempt(
                &db,
                upgraded,
                &f.sandbox_id,
                POD_UID,
                "the create failed",
                decided_on.as_ref(),
            )
            .unwrap()
        );
    }
    assert_eq!(
        ask(&f.service, &f.sandbox_id, upgraded, POD_UID),
        ConsumerAction::Release
    );
    assert_eq!(
        ask(&f.service, &f.sandbox_id, upgraded, LATER_POD_UID),
        ConsumerAction::DoneOncePodRuns,
        "another attempt's refused activation"
    );

    // An error is never settled on.
    assert_eq!(
        consumer_action(Err(Status::internal("read runtime upgrade")), POD_UID),
        ConsumerAction::Wait
    );
}

/// `GetRuntimeUpgrade` holds a set attempt id to `UpgradeRuntime`'s rule:
/// an empty, whitespace-only or oversized one is refused with
/// `INVALID_ARGUMENT` rather than read as unset; one at the bound is read.
#[tokio::test]
async fn a_report_refuses_an_attempt_id_upgrade_runtime_would_refuse() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let get = |attempt_id: String| {
        f.service
            .get_runtime_upgrade(&internal_request(GetRuntimeUpgradeRequest {
                sandbox_id: f.sandbox_id.clone(),
                operation_id: operation().to_string(),
                attempt_id: Some(attempt_id),
            }))
    };
    let longest = super::super::MAX_ATTEMPT_ID_BYTES;
    for refused in [String::new(), "  ".into(), "a".repeat(longest + 1)] {
        let error = get(refused.clone()).unwrap_err();
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "{refused:?}: {error}"
        );
    }
    let at_bound = get("a".repeat(longest)).unwrap();
    assert_eq!(at_bound.status, RuntimeUpgradeStatus::Absent as i32);
}

/// A caller that names its pod gets that pod's own answer, whatever a later
/// pod recorded since: its own refused create, never another pod's, and its
/// own refusal before the fence, or `ABSENT` in place of another pod's.
#[tokio::test]
async fn a_report_for_a_named_attempt_is_that_attempts_own() {
    const LATER_POD_UID: &str = "2c8f5a1d-7b3e-4f6a-9d0c-1e2b3a4c5d60";
    const UNSEEN_POD_UID: &str = "6e1d2c3b-4a5f-4e6d-8c7b-9a0f1e2d3c70";

    // Refused creates after the operation upgraded the sandbox.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    {
        let db = f.service.db.lock().unwrap();
        let decided_on = crate::db::read::sandbox(&db, &f.sandbox_id).unwrap();
        for (pod_uid, failure) in [
            (POD_UID, "the first create failed"),
            (LATER_POD_UID, "the later create failed"),
        ] {
            assert!(
                crate::db::record_runtime_upgrade_refused_attempt(
                    &db,
                    operation_id,
                    &f.sandbox_id,
                    pod_uid,
                    failure,
                    decided_on.as_ref(),
                )
                .unwrap()
            );
        }
    }
    let latest = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(latest.refused_attempt_id.as_deref(), Some(LATER_POD_UID));
    let own = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(own.status, RuntimeUpgradeStatus::Upgraded as i32);
    assert_eq!(own.refused_attempt_id.as_deref(), Some(POD_UID));
    assert_eq!(
        own.refused_attempt_failure.as_deref(),
        Some("the first create failed")
    );
    let unseen = report_for_attempt(&f.service, &f.sandbox_id, operation_id, UNSEEN_POD_UID);
    assert_eq!(unseen.status, RuntimeUpgradeStatus::Upgraded as i32);
    assert_eq!(unseen.refused_attempt_id, None);

    // Refusals before the fence, the later pod's replacing the earlier's as
    // the operation's latest. An earlier attempt fenced the sandbox and
    // rolled back first; the refusals replace its rollback too.
    const ROLLED_BACK_POD_UID: &str = "7a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c80";
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    roll_back_attempt(
        &f,
        &target,
        operation_id,
        ROLLED_BACK_POD_UID,
        "the earlier boot failed",
    );
    {
        let db = f.service.db.lock().unwrap();
        let identity = crate::db::RuntimeUpgradeRequestIdentity {
            operation_id,
            sandbox_id: f.sandbox_id.clone(),
            target_environment: target.environment().unwrap(),
            target_state: crate::db::RuntimeUpgradeTargetState::Started,
            authorization_id: authorization().authorization_id,
        };
        for (pod_uid, failure) in [
            (POD_UID, "the first refusal"),
            (LATER_POD_UID, "the later refusal"),
        ] {
            assert!(
                crate::db::record_runtime_upgrade_refusal(&db, &identity, pod_uid, failure, None)
                    .unwrap()
            );
        }
    }
    let latest = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(latest.status, RuntimeUpgradeStatus::Refused as i32);
    assert_eq!(latest.failure.as_deref(), Some("the later refusal"));
    let own = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(own.status, RuntimeUpgradeStatus::Refused as i32);
    assert_eq!(own.failure.as_deref(), Some("the first refusal"));
    assert_eq!(own.attempt_id.as_deref(), Some(POD_UID));
    let unseen = report_for_attempt(&f.service, &f.sandbox_id, operation_id, UNSEEN_POD_UID);
    assert_eq!(unseen.status, RuntimeUpgradeStatus::Absent as i32);
    assert_eq!(unseen.attempt_id, None);
    assert_eq!(unseen.failure, None);
    // An attempt's own rollback, which a later attempt's refusal replaced as
    // the operation's outcome, is still that attempt's answer, with no
    // refused activation.
    let rolled_back =
        report_for_attempt(&f.service, &f.sandbox_id, operation_id, ROLLED_BACK_POD_UID);
    assert_eq!(rolled_back.status, RuntimeUpgradeStatus::RolledBack as i32);
    assert_eq!(
        rolled_back.failure.as_deref(),
        Some("the earlier boot failed")
    );
    assert_eq!(rolled_back.attempt_id.as_deref(), Some(ROLLED_BACK_POD_UID));
    assert_eq!(rolled_back.refused_attempt_id, None);

    // A pod's rollback still on its live row, its disk discard not yet
    // finished: the rollback wrote the attempt's final outcome with it, so
    // that pod is told, another isn't. A rolled-back row with no final
    // outcome, as finality off or an earlier release leaves one, names no
    // attempt, so that pod is told nothing is final for it.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    {
        let db = f.service.db.lock().unwrap();
        let sandbox = crate::db::read::sandbox(&db, &f.sandbox_id)
            .unwrap()
            .unwrap();
        let begun = crate::db::begin_runtime_upgrade(
            &db,
            crate::db::NewRuntimeUpgrade {
                operation_id,
                sandbox_id: &f.sandbox_id,
                observed: crate::db::ObservedSandbox::of(&sandbox),
                target_environment: target.environment().unwrap(),
                target_state: crate::db::RuntimeUpgradeTargetState::Started,
                authorization: &crate::db::RuntimeUpgradeAuthorization {
                    id: "environment-block-e0".into(),
                    reason: "e0 runs a blocked runtime".into(),
                    memory_loss: true,
                },
                checkpoint_dir_identity: None,
                previous_execution: &f.source,
                attempt_id: Some(POD_UID),
            },
        )
        .unwrap();
        assert!(
            matches!(begun, crate::db::BeginRuntimeUpgrade::Fenced(_)),
            "{begun:?}"
        );
        // Rolled back with attempt finality off.
        assert!(
            crate::db::roll_back_runtime_upgrade_for_sandbox(
                &db,
                operation_id,
                &f.sandbox_id,
                "the boot never became ready",
                false
            )
            .unwrap()
        );
    }
    let unrecorded = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(
        unrecorded.status,
        RuntimeUpgradeStatus::Absent as i32,
        "{unrecorded:?}"
    );
    assert_eq!(unrecorded.attempt_id, None);
    // The same rollback of another operation, with attempt finality on.
    let operation_id = operation();
    fence(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
        POD_UID,
    );
    {
        let db = f.service.db.lock().unwrap();
        assert!(
            crate::db::roll_back_runtime_upgrade(
                &db,
                operation_id,
                "the boot never became ready",
                true
            )
            .unwrap()
        );
    }
    let own = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(own.status, RuntimeUpgradeStatus::RolledBack as i32);
    assert_eq!(own.failure.as_deref(), Some("the boot never became ready"));
    assert_eq!(own.attempt_id.as_deref(), Some(POD_UID));
    let unseen = report_for_attempt(&f.service, &f.sandbox_id, operation_id, UNSEEN_POD_UID);
    assert_eq!(unseen.status, RuntimeUpgradeStatus::Absent as i32);
}

/// An operation that claimed the start of a sandbox it found on its target
/// never starts it again: a retry finds it stopped since and is refused, and
/// the pod whose execution still runs gets that execution back.
#[tokio::test]
async fn an_activated_upgrade_never_starts_its_sandbox_again() {
    for running in [false, true] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        f.put_on(&target);
        let operation_id = operation();
        {
            let db = f.service.db.lock().unwrap();
            assert!(
                crate::db::record_runtime_upgrade_already_on_target(
                    &db,
                    &crate::db::RuntimeUpgradeRequestIdentity {
                        operation_id,
                        sandbox_id: f.sandbox_id.clone(),
                        target_environment: target.environment().unwrap(),
                        target_state: crate::db::RuntimeUpgradeTargetState::Started,
                        authorization_id: authorization().authorization_id,
                    },
                    Some(&crate::db::new_runtime_upgrade_attempt_id()),
                )
                .unwrap()
            );
            assert!(
                crate::db::claim_runtime_upgrade_activation(
                    &db,
                    operation_id,
                    &f.sandbox_id,
                    // Another execution than the row's: something started
                    // the sandbox since the claim.
                    crate::db::RuntimeUpgradeActivationClaim::Start {
                        from_execution: Some(
                            pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
                        ),
                    },
                )
                .unwrap()
            );
        }
        if running {
            run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 4));
        }

        let outcome = upgrade(
            &f.live_service(),
            pod_upgrade(
                &f.sandbox_id,
                &target,
                operation_id,
                WakeTargetState::Started,
            ),
        )
        .await;

        if running {
            assert_eq!(
                outcome.unwrap().start.map(|start| start.pid),
                Some(std::process::id())
            );
        } else {
            let error = outcome.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
            assert!(error.message().contains("already activated"), "{error}");
            assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Stopped));
            // At rest, but on another execution than the claim's: the claimed
            // start ran, so the refusal is final for the attempt.
            assert_eq!(
                report(&f.service, &f.sandbox_id, operation_id)
                    .refused_attempt_id
                    .as_deref(),
                Some(POD_UID)
            );
        }
        f.assert_no_node_calls();
    }
}

/// A Wake replaying an upgrade that already retired must still name the
/// checkpoint the node holds: the replay itself moves nothing, and the Wake
/// goes on to restore whatever the row pins. A Direct sandbox that suspended
/// again since pins a newer checkpoint, and a replay naming the older one is
/// refused before anything is restored.
#[tokio::test]
async fn a_wake_replay_of_a_retired_upgrade_never_restores_a_newer_checkpoint() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    // The sandbox suspended again since, to a checkpoint the node now pins.
    f.adopt_checkpoint();
    let mut direct = pod_identity(&f.sandbox_id, POD_UID, 4);
    direct.pod_uid = None;
    direct.substrate_kind = SandboxSubstrateKind::Direct as i32;
    let request = crate::proto::WakeRequest {
        sandbox_id: f.sandbox_id.clone(),
        blocking: true,
        start_context: Some(crate::proto::WakeStartContext {
            route_identity: Some(direct),
            ..Default::default()
        }),
        runtime_upgrade: Some(crate::proto::WakeRuntimeUpgrade {
            operation_id: operation_id.to_string(),
            target_environment: target.environment().unwrap().to_string(),
            authorization: Some(authorization()),
            checkpoint_local_artifact_id: Some(LocalArtifactId::new().to_string()),
        }),
        ..Default::default()
    };

    let error = f.service.wake(internal_request(request)).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("decided from"), "{error}");
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Suspended));
    f.assert_no_node_calls();
}

/// A retry under an operation the node recorded an outcome for must ask for
/// what the operation asked for: one that found its sandbox on the target for
/// a stopped lifecycle can't come back as a start of it.
#[tokio::test]
async fn a_recorded_operation_cant_be_retried_as_another() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let operation_id = operation();
    let stopped = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        stopped.outcome,
        RuntimeUpgradeOutcome::AlreadyOnTarget as i32
    );

    let started = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        ),
    )
    .await
    .unwrap_err();

    assert_eq!(started.code(), tonic::Code::InvalidArgument, "{started}");
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Stopped));
    f.assert_no_node_calls();
}

/// A replay that restores nothing answers whatever checkpoint the sandbox
/// holds since: a stopped-target upgrade that retired is still upgraded after
/// the sandbox suspended to a newer checkpoint.
#[tokio::test]
async fn a_stopped_target_replay_ignores_a_newer_checkpoint() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Stopped,
    );
    // The sandbox suspended again since, to a checkpoint the node now pins,
    // newer than the one the upgrade was decided from.
    f.adopt_checkpoint();
    let mut request = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Stopped,
    );
    request.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());

    let response = upgrade(&f.service, request).await.unwrap();

    assert_eq!(response.outcome, RuntimeUpgradeOutcome::Upgraded as i32);
    assert_eq!(response.start, None);
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Suspended));
    f.assert_no_node_calls();
}

/// A Direct Wake that replays a retired upgrade from the checkpoint the node
/// pins goes on to restore that checkpoint, as a Wake without the upgrade
/// would. CI builds these tests unoptimized, and the replay and the restore
/// together must still fit the test thread's stack. This harness has no
/// template-manager, so the checkpoint launch's template lookup is what
/// fails.
#[tokio::test]
async fn a_wake_replay_of_a_retired_upgrade_goes_on_to_restore() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    let pin = f.adopt_checkpoint();
    f.materialize_local_snapshot();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    let mut direct = pod_identity(&f.sandbox_id, POD_UID, 4);
    direct.pod_uid = None;
    direct.substrate_kind = SandboxSubstrateKind::Direct as i32;
    let request = crate::proto::WakeRequest {
        sandbox_id: f.sandbox_id.clone(),
        blocking: true,
        start_context: Some(crate::proto::WakeStartContext {
            route_identity: Some(direct),
            ..Default::default()
        }),
        runtime_upgrade: Some(crate::proto::WakeRuntimeUpgrade {
            operation_id: operation_id.to_string(),
            target_environment: target.environment().unwrap().to_string(),
            authorization: Some(authorization()),
            checkpoint_local_artifact_id: Some(pin.to_string()),
        }),
        ..Default::default()
    };

    let error = f.service.wake(internal_request(request)).await.unwrap_err();

    assert!(
        error.message().contains("GetTemplate"),
        "the Wake must reach the checkpoint launch: {error}"
    );
}

/// An operation id names one upgrade of one sandbox. A staged request that
/// reuses one another sandbox's upgrade recorded is refused before anything
/// is staged for the sandbox it names.
#[tokio::test]
async fn a_reused_operation_id_stages_nothing() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let operation_id = operation();
    upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .unwrap();

    let absent = SandboxId::new().to_string();
    let mut request = pod_upgrade(&absent, &target, operation_id, WakeTargetState::Started);
    request.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
    request.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{absent}/{}?region=us-east-1",
            uuid::Uuid::now_v7()
        ),
        suspend_restore_source_node: None,
    });

    let error = upgrade(&f.service, request).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::InvalidArgument, "{error}");
    assert!(
        f.service.lookup_sandbox(&absent).is_err(),
        "nothing may have been staged"
    );
}

/// A stopped-target upgrade that finds the sandbox running on its target is
/// refused rather than answered as stopped: the pod would otherwise stand in
/// for a stopped sandbox while a microVM runs. The operation is recorded as
/// already on target, and nothing is recorded for the attempt: a stopped
/// target never sets `refused_attempt_id`.
#[tokio::test]
async fn a_stopped_target_never_answers_for_a_running_sandbox() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
    let operation_id = operation();

    let error = upgrade(
        &f.live_service(),
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("not stopped"), "{error}");
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Started));
    f.assert_no_node_calls();
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(
        reported.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert_eq!(reported.refused_attempt_id, None);
}

/// A replay of a retired stopped-target upgrade answers only for a sandbox at
/// rest: one started since is refused, not reported as stopped.
#[tokio::test]
async fn a_stopped_target_replay_never_answers_for_a_running_sandbox() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Stopped,
    );
    run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));

    let error = upgrade(
        &f.live_service(),
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("not stopped"), "{error}");
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Started));
    f.assert_no_node_calls();
}

/// Staging runs a restore with the start's namespace and identity, so it
/// takes the authority a `Start` carrying them does. A local operator may
/// upgrade, but may not stage.
#[tokio::test]
async fn staging_takes_a_starts_authority() {
    use pplx_space_uds_peer_auth::{LocalRole, UdsPeerAccount, UdsPeerAuthorizer};
    let (source, _) = environments();
    let target = certified_target(&source);
    let mut service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test(),
    );
    service.peer_authorizer = UdsPeerAuthorizer::new(
        "runtime-upgrade-test",
        [UdsPeerAccount::role_with_fallback_uid(
            "runtime-upgrade-test-operator",
            LocalRole::Operator,
            16001,
        )],
    );
    let sandbox_id = SandboxId::new().to_string();
    let mut request = pod_upgrade(&sandbox_id, &target, operation(), WakeTargetState::Started);
    request.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
    request.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{sandbox_id}/{}?region=us-east-1",
            uuid::Uuid::now_v7()
        ),
        suspend_restore_source_node: None,
    });
    let mut operator = tonic::Request::new(request);
    operator
        .extensions_mut()
        .insert(pplx_space_uds_peer_auth::PeerIdentity::new(
            16001, 16001, None,
        ));

    let error = service.upgrade_runtime(operator).await.unwrap_err();

    assert_eq!(error.code(), tonic::Code::PermissionDenied, "{error}");
    assert!(
        service.lookup_sandbox(&sandbox_id).is_err(),
        "nothing may have been staged"
    );
}

/// An operation that found its sandbox on the target never boots it: replayed
/// after the sandbox moved back to another environment, it's refused before
/// anything is fenced rather than undoing that move.
#[tokio::test]
async fn an_operation_that_found_its_target_never_boots_on_a_replay() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let operation_id = operation();
    upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .unwrap();
    // Another operation moved the sandbox off the target since.
    f.put_on(&f.source);

    let error = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(error.message().contains("on its target before"), "{error}");
    assert_eq!(
        crate::db::read::runtime_upgrade_fence(&f.service.db.lock().unwrap(), &f.sandbox_id)
            .unwrap(),
        None
    );
    f.assert_no_node_calls();
}

/// A sandbox another activation or stop is moving is answered with a
/// retryable refusal, not a terminal one, and the refusal isn't recorded for
/// the attempt, even once the operation found its target: a sandbox stopping
/// or suspending for an earlier pod's deletion comes to rest, and the same
/// attempt's retry then activates it.
#[tokio::test]
async fn an_activation_meeting_a_moving_sandbox_is_retryable() {
    let f = fixture(SandboxState::Starting, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);

    let error = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation(),
            WakeTargetState::Started,
        ),
    )
    .await
    .unwrap_err();

    assert_eq!(error.code(), tonic::Code::Unavailable, "{error}");
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Starting));
    f.assert_no_node_calls();

    for moving in ["stopping", "suspending"] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        f.put_on(&target);
        run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
        let db = || f.service.db.lock().unwrap();
        match moving {
            // A graceful stop admitted for the running execution, which
            // persists no cleanup intent.
            "stopping" => {
                crate::db::mark_stopping_superseding_activation(&db(), &f.sandbox_id).unwrap()
            }
            _ => {
                for edge in [
                    &crate::db::edges::PAUSE_BEGIN,
                    &crate::db::edges::PAUSE_COMPLETE,
                    &crate::db::edges::SUSPEND_BEGIN,
                ] {
                    apply(&f, edge);
                }
            }
        }
        let operation_id = operation();
        let request = || {
            pod_upgrade(
                &f.sandbox_id,
                &target,
                operation_id,
                WakeTargetState::Started,
            )
        };

        let error = upgrade(&f.service, request()).await.unwrap_err();

        assert_eq!(error.code(), tonic::Code::Unavailable, "{moving}: {error}");
        assert_eq!(
            report(&f.service, &f.sandbox_id, operation_id).status,
            RuntimeUpgradeStatus::AlreadyOnTarget as i32,
            "{moving}"
        );
        assert!(
            crate::db::read::runtime_upgrade_attempt_outcome(
                &f.service.db.lock().unwrap(),
                operation_id,
                POD_UID
            )
            .unwrap()
            .is_none(),
            "{moving}: a retryable refusal is final for no attempt"
        );

        // At rest, the same attempt's retry activates it. This harness can't
        // launch, so the start's own failure, reaching for the absent
        // template-manager, comes back, not the refusal.
        match moving {
            "stopping" => {
                crate::db::test_fixtures::state_write_fixtures::complete_stop(&db(), &f.sandbox_id)
            }
            _ => {
                // The suspend fails and rolls back; then the sandbox is
                // stopped.
                apply(&f, &crate::db::edges::SUSPEND_ROLLBACK);
                stop(&f);
            }
        }
        let retried = upgrade(&f.service, request()).await.unwrap_err();
        assert_eq!(retried.code(), tonic::Code::Internal, "{moving}: {retried}");
        assert!(
            retried
                .message()
                .contains("cannot connect to template-manager"),
            "{moving}: {retried}"
        );
    }
}

/// A stopped target is answered only for a sandbox at rest; one another
/// stop or activation is still moving, or whose pending cleanup recovery is
/// still driving, is refused as retryable, not as a sandbox that runs. A
/// started target already on a sandbox a cleanup owns is retryable too, not
/// already on target.
#[tokio::test]
async fn a_stopped_target_meeting_a_moving_sandbox_is_retryable() {
    for (mut state, delete_row, target_state) in [
        (
            SandboxStatus::CLEANUP_REQUIRED,
            false,
            WakeTargetState::Started,
        ),
        (
            SandboxStatus::CLEANUP_FAILED,
            false,
            WakeTargetState::Started,
        ),
    ]
    .into_iter()
    .chain(
        [
            (SandboxState::Stopping.into(), false),
            (SandboxStatus::CLEANUP_REQUIRED, false),
            (SandboxStatus::CLEANUP_FAILED, false),
            (SandboxStatus::CLEANUP_REQUIRED, true),
            (SandboxStatus::CLEANUP_FAILED, true),
        ]
        .map(|(state, delete_row)| (state, delete_row, WakeTargetState::Stopped)),
    ) {
        let f = fixture(state, false, FakeNodeManager::default());
        if delete_row {
            assert!(
                crate::db::set_cleanup_intent(
                    &f.service.db.lock().unwrap(),
                    &f.sandbox_id,
                    false,
                    crate::db::CleanupCompletion::DeleteRow,
                )
                .unwrap()
            );
            state =
                SandboxStatus::owned(crate::state::Teardown::Deleting, state.cleanup().unwrap());
        }
        let target = certified_target(&f.source);
        f.put_on(&target);

        let error = upgrade(
            &f.service,
            pod_upgrade(&f.sandbox_id, &target, operation(), target_state),
        )
        .await
        .unwrap_err();

        assert_eq!(error.code(), tonic::Code::Unavailable, "{state}: {error}");
        assert_eq!(f.row().state, state);
        f.assert_no_node_calls();
    }
}

/// `GetRuntimeUpgrade` answers only the upgrade's own principals: an
/// operator reads an operation's report, and a peer the node doesn't know is
/// refused before anything is read.
#[tokio::test]
async fn the_runtime_upgrade_report_is_read_only_by_the_upgrades_principals() {
    use pplx_space_uds_peer_auth::{LocalRole, UdsPeerAccount, UdsPeerAuthorizer};
    let mut service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test(),
    );
    service.peer_authorizer = UdsPeerAuthorizer::new(
        "runtime-upgrade-test",
        [UdsPeerAccount::role_with_fallback_uid(
            "runtime-upgrade-test-operator",
            LocalRole::Operator,
            16001,
        )],
    );
    let as_peer = |uid| {
        let mut request = tonic::Request::new(GetRuntimeUpgradeRequest {
            sandbox_id: SandboxId::new().to_string(),
            operation_id: operation().to_string(),
            attempt_id: None,
        });
        request
            .extensions_mut()
            .insert(pplx_space_uds_peer_auth::PeerIdentity::new(uid, uid, None));
        request
    };

    let read = service.get_runtime_upgrade(&as_peer(16001)).unwrap();
    assert_eq!(read.status, RuntimeUpgradeStatus::Absent as i32);
    let error = service.get_runtime_upgrade(&as_peer(16002)).unwrap_err();
    assert_eq!(error.code(), tonic::Code::PermissionDenied, "{error}");
}

/// An activation in place answers from the sandbox once its start returned,
/// never from the start's own response: a stop or suspend that finished in
/// between keeps the pod's identity on the row while the runtime is gone, and
/// the pod must not get a pid for a sandbox that no longer runs. A sandbox
/// still running the pod's execution answers with its live runtime; one at
/// rest is refused finally, and a started one whose runtime isn't found live
/// is retried.
#[tokio::test]
async fn an_activation_in_place_answers_only_a_sandbox_still_running_the_pods_execution() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let identity = pod_identity(&f.sandbox_id, POD_UID, 4);
    run_as(&f, &identity);
    let service = f.live_service();
    let start = StartRequest {
        sandbox_id: f.sandbox_id.clone(),
        route_identity: Some(identity.clone()),
        ..Default::default()
    };

    let answered = service
        .answer_after_activation(operation(), &start)
        .unwrap();
    assert_eq!(answered.pid, std::process::id());

    // Torn down before the answer: the row is at rest with the pod's
    // identity still on it.
    for state in ["stopped", "suspended"] {
        match state {
            "stopped" => stop(&f),
            _ => {
                run_as(&f, &identity);
                suspend(&f);
            }
        }
        let refused = service
            .answer_after_activation(operation(), &start)
            .unwrap_err();
        // Decided on the row: a sandbox at rest doesn't run the pod's VM.
        assert!(
            refused.as_final().is_some_and(|(status, row)| status.code()
                == tonic::Code::FailedPrecondition
                && row.is_some()),
            "{state}: {refused:?}"
        );
    }

    // Started, but the probe doesn't find its runtime live: a retry decides
    // it again from the row recovery moves it to.
    run_as(&f, &identity);
    let gone = f
        .service
        .answer_after_activation(operation(), &start)
        .unwrap_err();
    assert!(gone.as_final().is_none(), "{gone:?}");
    assert_eq!(gone.into_status().code(), tonic::Code::FailedPrecondition);
}

/// How a started target reached its target before refusing the pod's create.
#[derive(Clone, Copy, Debug)]
enum Reached {
    /// The node upgraded the sandbox (the operation retired).
    Upgraded,
    /// The node found the sandbox on the target already.
    AlreadyOnTarget,
}

/// A started target's operation that reached its target, upgraded or found
/// there, but refused the pod's create (here, the sandbox runs another
/// pod's execution) leaves that pod pending in its create, which kubelet
/// retries under the same pod UID. The node records the refusal for that pod
/// and reports it, so the control plane can settle on it, and the refusal is
/// final for the pod: its retry gets it back even once the sandbox would run
/// for it, while a retry from a new pod is answered afresh. A stopped
/// target's records nothing.
#[tokio::test]
async fn a_started_targets_refused_activation_is_recorded_and_final_for_its_attempt() {
    const NEW_POD_UID: &str = "1b7e4c2a-3f5d-4e6a-9c8b-7d6e5f4a3b20";
    for reached in [Reached::Upgraded, Reached::AlreadyOnTarget] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        let operation_id = operation();
        let expected_status = match reached {
            Reached::Upgraded => {
                retire(
                    &f,
                    &target,
                    operation_id,
                    crate::db::RuntimeUpgradeTargetState::Started,
                );
                RuntimeUpgradeStatus::Upgraded
            }
            Reached::AlreadyOnTarget => {
                f.put_on(&target);
                RuntimeUpgradeStatus::AlreadyOnTarget
            }
        };
        run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
        let service = f.live_service();
        let request = |pod_uid: &str| {
            let mut request = pod_upgrade(
                &f.sandbox_id,
                &target,
                operation_id,
                WakeTargetState::Started,
            );
            request.start.as_mut().unwrap().route_identity =
                Some(pod_identity(&f.sandbox_id, pod_uid, 4));
            request
        };

        let refused = upgrade(&service, request(POD_UID)).await.unwrap_err();

        assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
        let reported = report(&f.service, &f.sandbox_id, operation_id);
        assert_eq!(reported.status, expected_status as i32, "{reached:?}");
        assert_eq!(reported.refused_attempt_id.as_deref(), Some(POD_UID));
        assert_eq!(
            reported.refused_attempt_failure.as_deref(),
            Some(refused.message()),
            "{reached:?}"
        );

        // Final for that pod: once the sandbox runs its execution, a fresh
        // answer would hand it over, but the retry gets the refusal back.
        run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 4));
        let retried = upgrade(&service, request(POD_UID)).await.unwrap_err();
        assert_eq!(retried.code(), tonic::Code::FailedPrecondition, "{retried}");
        assert!(
            retried.message().contains("only a new attempt retries it")
                && retried.message().contains(refused.message()),
            "{reached:?}: {retried}"
        );
        assert_eq!(
            f.row().state,
            crate::state::SandboxStatus::from(SandboxState::Started)
        );

        // A new pod is answered afresh, and its refusal is the one reported:
        // the sandbox runs POD_UID's execution, not this pod's, so it's the
        // same refusal decided again rather than POD_UID's handed back.
        let fresh = upgrade(&service, request(NEW_POD_UID)).await.unwrap_err();
        assert_eq!(fresh.code(), tonic::Code::FailedPrecondition, "{fresh}");
        assert_eq!(fresh.message(), refused.message(), "{reached:?}");
        assert!(
            !fresh.message().contains("only a new attempt retries it"),
            "{reached:?}: {fresh}"
        );
        let reported = report(&f.service, &f.sandbox_id, operation_id);
        assert_eq!(reported.refused_attempt_id.as_deref(), Some(NEW_POD_UID));
        f.assert_no_node_calls();
    }

    // A stopped target's refusal records no refused activation.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
    let operation_id = operation();
    upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .unwrap_err();
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(
        reported.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert_eq!(reported.refused_attempt_id, None, "{reported:?}");
}

/// A started sandbox on its target whose runtime the probe doesn't find live
/// isn't refused finally, even for a caller that names no pod, which the
/// sandbox runs for: the probe can't tell a runtime that died from one it
/// couldn't read, so nothing is recorded for the attempt, and its retry, once
/// the probe finds the runtime live, gets the sandbox's execution.
#[tokio::test]
async fn a_started_target_whose_runtime_is_not_found_live_is_retried_not_refused() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
    let operation_id = operation();
    let mut request = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    );
    request.attempt_id = Some("attempt-direct".to_string());
    let identity = request
        .start
        .as_mut()
        .unwrap()
        .route_identity
        .as_mut()
        .unwrap();
    identity.pod_uid = None;
    identity.substrate_kind = SandboxSubstrateKind::Direct as i32;

    let refused = upgrade(&f.service, request.clone()).await.unwrap_err();

    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(
        reported.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert_eq!(reported.refused_attempt_id, None, "{reported:?}");
    assert!(
        crate::db::read::runtime_upgrade_attempt_outcome(
            &f.service.db.lock().unwrap(),
            operation_id,
            "attempt-direct",
        )
        .unwrap()
        .is_none()
    );

    let retried = upgrade(&f.live_service(), request).await.unwrap();

    assert_eq!(
        retried.outcome,
        RuntimeUpgradeOutcome::AlreadyOnTarget as i32
    );
    assert_eq!(
        retried.start.map(|start| start.pid),
        Some(std::process::id())
    );
    f.assert_no_node_calls();
}

/// With attempt finality off (the default), a started target's refused
/// activation is recorded for no attempt, the attempt's retry is answered
/// afresh, and a report that names the attempt, or an attempt that rolled
/// back, is the operation's report, naming no attempt.
#[tokio::test]
async fn with_attempt_finality_off_a_refused_activation_is_final_for_no_attempt() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
    let service = SandboxManagerService {
        runtime_upgrade_attempt_finality: false,
        ..f.live_service()
    };
    let operation_id = operation();
    let request = || {
        let mut request = pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        );
        request.start.as_mut().unwrap().route_identity =
            Some(pod_identity(&f.sandbox_id, POD_UID, 4));
        request
    };

    let refused = upgrade(&service, request()).await.unwrap_err();

    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    let reported = report(&service, &f.sandbox_id, operation_id);
    assert_eq!(
        reported.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert_eq!(reported.refused_attempt_id, None);
    assert!(
        crate::db::read::runtime_upgrade_attempt_outcome(
            &f.service.db.lock().unwrap(),
            operation_id,
            POD_UID
        )
        .unwrap()
        .is_none()
    );
    // Named, the attempt gets the operation's report, naming no attempt, as
    // a node that predates attempt ids answers: nothing is final for one.
    let named = report_for_attempt(&service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(named.status, RuntimeUpgradeStatus::AlreadyOnTarget as i32);
    assert_eq!((named.attempt_id, named.refused_attempt_id), (None, None));
    // So does one whose rollback a build from before attempt identity kept:
    // that row isn't final for its attempt, whose retry runs again, so the
    // rollback isn't its answer. (With finality off this build records no
    // rollback for an attempt at all.)
    const ROLLED_BACK_POD_UID: &str = "7a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c80";
    crate::db::test_fixtures::other_release::pre_identity_rollback_outcome(
        &f.service.db.lock().unwrap(),
        &operation_id.to_string(),
        ROLLED_BACK_POD_UID,
        &f.sandbox_id,
    );
    let rolled_back =
        report_for_attempt(&service, &f.sandbox_id, operation_id, ROLLED_BACK_POD_UID);
    assert_eq!(
        rolled_back.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert_eq!(rolled_back.attempt_id, None);

    // Once the sandbox runs this pod's execution, its retry gets it, and the
    // response names no attempt either.
    run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 4));
    let retried = upgrade(&service, request()).await.unwrap();
    assert!(retried.start.is_some());
    assert_eq!(retried.attempt_id, None);
}

/// A refused activation outlives the sandbox's row, as the operation's
/// already-on-target report does, and stays visible: `GetRuntimeUpgrade` for
/// that attempt names it as `refused_attempt_id`, so a caller waiting on it
/// settles while its retries are still refused, and it does so, as ABSENT,
/// once another attempt's refusal or upgrade in progress is the operation's
/// report, or once the operation's outcome row is pruned ahead of the attempt.
/// Another attempt sees nothing, and a request naming another sandbox for
/// that attempt is told so by both RPCs, not handed the refusal.
#[tokio::test]
async fn a_refused_activation_stays_reported_after_its_sandbox_row_is_deleted() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    f.put_on(&target);
    run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
    let request =
        |sandbox_id: &str| pod_upgrade(sandbox_id, &target, operation_id, WakeTargetState::Started);
    let refused = upgrade(&f.service, request(&f.sandbox_id))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition, "{refused}");
    let own = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(own.status, RuntimeUpgradeStatus::AlreadyOnTarget as i32);
    assert_eq!(own.refused_attempt_id.as_deref(), Some(POD_UID));

    crate::db::delete_sandbox(&f.service.db.lock().unwrap(), &f.sandbox_id).unwrap();

    let retried = upgrade(&f.service, request(&f.sandbox_id))
        .await
        .unwrap_err();
    assert!(
        retried.message().contains("only a new attempt retries it"),
        "{retried}"
    );
    // The attempt asked for a started target; asking for a stopped one is
    // another request, even with the operation's records gone.
    let stopped = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(stopped.code(), tonic::Code::InvalidArgument, "{stopped}");
    let reported = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(
        reported.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert_eq!(reported.refused_attempt_id.as_deref(), Some(POD_UID));
    assert_eq!(
        reported.refused_attempt_failure.as_deref(),
        Some(refused.message())
    );
    let other = report_for_attempt(&f.service, &f.sandbox_id, operation_id, OTHER_POD_UID);
    assert_eq!(other.refused_attempt_id, None, "{other:?}");
    // A malformed attempt id is refused before any kept row is read.
    let blank = f
        .service
        .get_runtime_upgrade(&internal_request(GetRuntimeUpgradeRequest {
            sandbox_id: f.sandbox_id.clone(),
            operation_id: operation_id.to_string(),
            attempt_id: Some("  ".to_string()),
        }))
        .unwrap_err();
    assert_eq!(blank.code(), tonic::Code::InvalidArgument, "{blank}");

    // The sandbox is back, and another attempt is refused; beside the
    // operation's already-on-target outcome, which outlived the row, that
    // refusal is the other attempt's alone, and this attempt's refused
    // activation still speaks for it.
    {
        let db = f.service.db.lock().unwrap();
        crate::db::fixture::insert_test_sandbox(&db, &f.sandbox_id, SandboxState::Stopped);
        let identity = crate::db::RuntimeUpgradeRequestIdentity {
            operation_id,
            sandbox_id: f.sandbox_id.clone(),
            target_environment: target.environment().unwrap(),
            target_state: crate::db::RuntimeUpgradeTargetState::Started,
            authorization_id: authorization().authorization_id,
        };
        assert!(
            crate::db::record_runtime_upgrade_refusal(
                &db,
                &identity,
                OTHER_POD_UID,
                "the other attempt was refused",
                None,
            )
            .unwrap()
        );
    }
    let latest = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(latest.status, RuntimeUpgradeStatus::AlreadyOnTarget as i32);
    assert_eq!(
        latest.refused_attempt_id.as_deref(),
        Some(POD_UID),
        "{latest:?}"
    );
    let other = report_for_attempt(&f.service, &f.sandbox_id, operation_id, OTHER_POD_UID);
    assert_eq!(
        other.status,
        RuntimeUpgradeStatus::Refused as i32,
        "{other:?}"
    );
    let reported = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(
        reported.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    assert_eq!(reported.refused_attempt_id.as_deref(), Some(POD_UID));
    assert_eq!(
        reported.refused_attempt_failure.as_deref(),
        Some(refused.message())
    );

    // Deleted and staged again once more, the sandbox is fenced by a third
    // attempt whose upgrade is still in progress: that report doesn't speak
    // for this attempt either.
    crate::db::delete_sandbox(&f.service.db.lock().unwrap(), &f.sandbox_id).unwrap();
    {
        let db = f.service.db.lock().unwrap();
        crate::db::fixture::insert_test_sandbox(&db, &f.sandbox_id, SandboxState::Stopped);
        crate::db::upsert_sandbox_execution_metadata(&db, &f.sandbox_id, &f.source).unwrap();
        let row = crate::db::get_sandbox(&db, &f.sandbox_id).unwrap().unwrap();
        let fenced = crate::db::begin_runtime_upgrade(
            &db,
            crate::db::NewRuntimeUpgrade {
                operation_id,
                sandbox_id: &f.sandbox_id,
                observed: crate::db::ObservedSandbox::of(&row),
                target_environment: target.environment().unwrap(),
                target_state: crate::db::RuntimeUpgradeTargetState::Started,
                authorization: &crate::db::RuntimeUpgradeAuthorization {
                    id: authorization().authorization_id,
                    reason: "a third attempt".to_string(),
                    memory_loss: false,
                },
                checkpoint_dir_identity: None,
                previous_execution: &f.source,
                attempt_id: Some("attempt-c"),
            },
        )
        .unwrap();
        assert!(matches!(fenced, crate::db::BeginRuntimeUpgrade::Fenced(_)));
    }
    let latest = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(latest.status, RuntimeUpgradeStatus::InProgress as i32);
    assert_eq!(latest.refused_attempt_id, None, "{latest:?}");
    let reported = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(reported.status, RuntimeUpgradeStatus::Absent as i32);
    assert_eq!(reported.refused_attempt_id.as_deref(), Some(POD_UID));

    // Deleted and staged again once more, the sandbox is found on its target
    // by a fourth attempt. A report that reached the target carries the
    // named attempt's refused activation, as it does before any deletion.
    crate::db::delete_sandbox(&f.service.db.lock().unwrap(), &f.sandbox_id).unwrap();
    {
        let db = f.service.db.lock().unwrap();
        crate::db::fixture::insert_test_sandbox(&db, &f.sandbox_id, SandboxState::Stopped);
        let identity = crate::db::RuntimeUpgradeRequestIdentity {
            operation_id,
            sandbox_id: f.sandbox_id.clone(),
            target_environment: target.environment().unwrap(),
            target_state: crate::db::RuntimeUpgradeTargetState::Started,
            authorization_id: authorization().authorization_id,
        };
        assert!(
            crate::db::record_runtime_upgrade_already_on_target(&db, &identity, Some("attempt-e"))
                .unwrap()
        );
    }
    let reported = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(
        reported.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32,
        "{reported:?}"
    );
    assert_eq!(reported.refused_attempt_id.as_deref(), Some(POD_UID));

    // Once the sandbox's row is gone and the operation's outcome row is pruned
    // ahead of the later attempt row, `GetRuntimeUpgrade` for the refused
    // attempt answers ABSENT naming `refused_attempt_id` and its failure, while
    // an attempt with no refused activation sees plain ABSENT. Another sandbox
    // naming this attempt is still told so by both RPCs from the kept attempt
    // row alone, and the store refuses to begin the operation for it under a
    // fresh attempt, so that sandbox never holds a report of the operation.
    let elsewhere = pplx_space_sandbox_model::SandboxId::new().to_string();
    {
        let db = f.service.db.lock().unwrap();
        crate::db::delete_sandbox(&db, &f.sandbox_id).unwrap();
        db.execute(
            "DELETE FROM sandbox_runtime_upgrade_outcomes WHERE operation_id = ?1",
            [operation_id.to_string()],
        )
        .unwrap();
    }
    let pruned = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(
        pruned.status,
        RuntimeUpgradeStatus::Absent as i32,
        "{pruned:?}"
    );
    assert_eq!(pruned.refused_attempt_id.as_deref(), Some(POD_UID));
    assert_eq!(
        pruned.refused_attempt_failure.as_deref(),
        Some(refused.message())
    );
    let plain = report_for_attempt(&f.service, &f.sandbox_id, operation_id, "attempt-e");
    assert_eq!(
        plain.status,
        RuntimeUpgradeStatus::Absent as i32,
        "{plain:?}"
    );
    assert_eq!(plain.refused_attempt_id, None, "{plain:?}");
    assert_eq!(plain.refused_attempt_failure, None, "{plain:?}");
    let read_elsewhere = || {
        f.service
            .get_runtime_upgrade(&internal_request(GetRuntimeUpgradeRequest {
                sandbox_id: elsewhere.clone(),
                operation_id: operation_id.to_string(),
                attempt_id: Some(POD_UID.to_string()),
            }))
            .unwrap_err()
    };
    let named = upgrade(&f.service, request(&elsewhere)).await.unwrap_err();
    assert_eq!(named.code(), tonic::Code::InvalidArgument, "{named}");
    let read = read_elsewhere();
    assert_eq!(read.code(), tonic::Code::InvalidArgument, "{read}");
    {
        let db = f.service.db.lock().unwrap();
        crate::db::fixture::insert_test_sandbox(&db, &elsewhere, SandboxState::Stopped);
        crate::db::upsert_sandbox_execution_metadata(&db, &elsewhere, &f.source).unwrap();
        let row = crate::db::get_sandbox(&db, &elsewhere).unwrap().unwrap();
        let fenced = crate::db::begin_runtime_upgrade(
            &db,
            crate::db::NewRuntimeUpgrade {
                operation_id,
                sandbox_id: &elsewhere,
                observed: crate::db::ObservedSandbox::of(&row),
                target_environment: target.environment().unwrap(),
                target_state: crate::db::RuntimeUpgradeTargetState::Started,
                authorization: &crate::db::RuntimeUpgradeAuthorization {
                    id: authorization().authorization_id,
                    reason: "an operation id reused for another sandbox".to_string(),
                    memory_loss: false,
                },
                checkpoint_dir_identity: None,
                previous_execution: &f.source,
                attempt_id: Some("attempt-d"),
            },
        )
        .unwrap();
        assert!(
            matches!(
                fenced,
                crate::db::BeginRuntimeUpgrade::OperationNamesAnother
            ),
            "{fenced:?}"
        );
    }
    let read = read_elsewhere();
    assert_eq!(read.code(), tonic::Code::InvalidArgument, "{read}");
}

/// A started-target request that reuses an operation id with another target
/// or authorization records no refused create for its pod, even once the
/// operation reached its target: it isn't one of the operation's pods, and a
/// recorded refusal would refuse that pod's own request and be reported as
/// the operation's.
#[tokio::test]
async fn a_request_naming_another_operation_records_no_refused_create() {
    for reached in [Reached::Upgraded, Reached::AlreadyOnTarget] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        let operation_id = operation();
        match reached {
            Reached::Upgraded => retire(
                &f,
                &target,
                operation_id,
                crate::db::RuntimeUpgradeTargetState::Started,
            ),
            // Recorded for a started target, as the request below asks, so
            // only its authorization differs.
            Reached::AlreadyOnTarget => {
                f.put_on(&target);
                let identity = crate::db::RuntimeUpgradeRequestIdentity {
                    operation_id,
                    sandbox_id: f.sandbox_id.clone(),
                    target_environment: target.environment().unwrap(),
                    target_state: crate::db::RuntimeUpgradeTargetState::Started,
                    authorization_id: authorization().authorization_id,
                };
                assert!(
                    crate::db::record_runtime_upgrade_already_on_target(
                        &f.service.db.lock().unwrap(),
                        &identity,
                        Some(OTHER_POD_UID),
                    )
                    .unwrap()
                );
            }
        }
        let mut another = pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        );
        another.authorization.as_mut().unwrap().authorization_id = "another-authorization".into();

        let refused = upgrade(&f.service, another).await.unwrap_err();

        assert_eq!(
            refused.code(),
            tonic::Code::InvalidArgument,
            "{reached:?}: {refused}"
        );
        let reported = report(&f.service, &f.sandbox_id, operation_id);
        assert_eq!(reported.refused_attempt_id, None, "{reached:?}");
        assert!(
            crate::db::read::runtime_upgrade_attempt_outcome(
                &f.service.db.lock().unwrap(),
                operation_id,
                POD_UID
            )
            .unwrap()
            .is_none(),
            "{reached:?}"
        );
    }
}

/// A sandbox that can't be read may hold the pod's VM, so a refused create
/// is recorded only once it can: reading it fails here (its table is hidden),
/// and the same refusal of the same stopped sandbox records once it's back.
#[tokio::test]
async fn an_unreadable_sandbox_records_no_refused_create() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    let start = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    )
    .start
    .unwrap();
    let refusal = Refusal::Final(Status::unavailable("the activation failed"));
    let refused_pod = || {
        crate::db::read::runtime_upgrade_attempt_outcome(
            &f.service.db.lock().unwrap(),
            operation_id,
            POD_UID,
        )
        .unwrap()
        .filter(|outcome| outcome.outcome == crate::db::RecordedAttemptOutcome::ActivationRefused)
    };
    let rename = |from: &str, to: &str| {
        f.service
            .db
            .lock()
            .unwrap()
            .execute_batch(&format!("ALTER TABLE {from} RENAME TO {to}"))
            .unwrap();
    };

    rename("sandboxes", "sandboxes_hidden");
    f.service
        .record_refused_attempt(operation_id, POD_UID, &start, &refusal);
    rename("sandboxes_hidden", "sandboxes");
    assert!(
        refused_pod().is_none(),
        "an unreadable sandbox recorded a refusal"
    );

    f.service
        .record_refused_attempt(operation_id, POD_UID, &start, &refusal);
    assert!(
        refused_pod().is_some(),
        "a stopped sandbox records the refusal"
    );
}

/// An error for a pod whose execution the sandbox does run (a start that
/// failed after its guest was ready, say), in any state that may still hold
/// its VM, records no refusal: a caller that settled on one would delete the
/// pod and the VM with it. So does one for a sandbox an activation is
/// starting or restoring, or a cleanup owns, whichever pod its
/// route identity names: an activation writes that identity only once it
/// runs. And so does one for a sandbox another stop or lifecycle step is
/// moving for another pod: it comes to rest, and the retry is answered then.
/// Only a sandbox at rest, or one settled running another pod's execution,
/// records it.
#[tokio::test]
async fn an_error_for_the_pod_the_sandbox_runs_records_no_refusal() {
    for (runner, state, cleanup_owned, recorded) in [
        (POD_UID, "started", false, false),
        (POD_UID, "paused", false, false),
        (POD_UID, "pausing", false, false),
        (POD_UID, "suspending", false, false),
        (POD_UID, "checkpointing", false, false),
        (POD_UID, "starting", false, false),
        (POD_UID, "restoring", false, false),
        (POD_UID, "deleting", true, false),
        (POD_UID, "stopped", false, true),
        (POD_UID, "suspended", false, true),
        (OTHER_POD_UID, "started", false, true),
        (OTHER_POD_UID, "paused", false, true),
        (OTHER_POD_UID, "suspending", false, false),
        (OTHER_POD_UID, "stopping", false, false),
        (OTHER_POD_UID, "pausing", false, false),
        (OTHER_POD_UID, "resuming", false, false),
        (OTHER_POD_UID, "checkpointing", false, false),
        (OTHER_POD_UID, "starting", false, false),
        (OTHER_POD_UID, "restoring", false, false),
        (OTHER_POD_UID, "deleting", true, false),
        (OTHER_POD_UID, "quarantined", false, false),
        (OTHER_POD_UID, "failed", false, false),
        (OTHER_POD_UID, "stopped", false, true),
        (OTHER_POD_UID, "suspended", false, true),
    ] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        let operation_id = operation();
        retire(
            &f,
            &target,
            operation_id,
            crate::db::RuntimeUpgradeTargetState::Started,
        );
        run_as(&f, &pod_identity(&f.sandbox_id, runner, 4));
        move_from_started(&f, state);
        assert_eq!(f.row().state.is_cleanup_owned(), cleanup_owned);
        let request = pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        );

        f.service.record_refused_attempt(
            operation_id,
            POD_UID,
            request.start.as_ref().unwrap(),
            &Refusal::Final(Status::internal("the gateway push failed after readiness")),
        );

        let reported = report(&f.service, &f.sandbox_id, operation_id);
        assert_eq!(
            reported.refused_attempt_id.is_some(),
            recorded,
            "{runner} {state} cleanup-owned={cleanup_owned}: {reported:?}"
        );
    }

    // The pod's own VM from an earlier execution generation is still in the
    // pod: deleting the pod would take it, so nothing is recorded.
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    run_as(&f, &pod_identity(&f.sandbox_id, POD_UID, 3));
    let request = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    );
    f.service.record_refused_attempt(
        operation_id,
        POD_UID,
        request.start.as_ref().unwrap(),
        &Refusal::Final(Status::internal("the gateway push failed after readiness")),
    );
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id).refused_attempt_id,
        None,
        "the pod's earlier-generation VM is still in the pod"
    );
}

/// Move the fixture's started sandbox to `state` through the writers that
/// reach it, keeping the route identity its execution wrote.
fn move_from_started(f: &Fixture, state: &str) {
    use crate::db::edges::*;
    let edges: &[&'static crate::db::Edge] = match state {
        "started" => &[],
        "pausing" => &[&PAUSE_BEGIN],
        "paused" => &[&PAUSE_BEGIN, &PAUSE_COMPLETE],
        "resuming" => &[&PAUSE_BEGIN, &PAUSE_COMPLETE, &RESUME_BEGIN],
        "suspending" => &[&PAUSE_BEGIN, &PAUSE_COMPLETE, &SUSPEND_BEGIN],
        "checkpointing" => &[&CHECKPOINT_BEGIN],
        "suspended" => return suspend(f),
        "restoring" => {
            suspend(f);
            &[&RESTORE_BEGIN]
        }
        "stopped" => return stop(f),
        // A graceful stop admitted for the running execution, which persists
        // no cleanup intent.
        "stopping" => {
            return crate::db::mark_stopping_superseding_activation(
                &f.service.db.lock().unwrap(),
                &f.sandbox_id,
            )
            .unwrap();
        }
        "starting" => {
            stop(f);
            &[&COLD_START_BEGIN]
        }
        // A cleanup that deletes the row owns it in `deleting`.
        "deleting" => {
            return crate::db::mark_cleanup_required(
                &f.service.db.lock().unwrap(),
                &f.sandbox_id,
                false,
                crate::db::CleanupCompletion::DeleteRow,
                "the delete's cleanup failed",
            )
            .unwrap();
        }
        // A pause node-manager never confirmed.
        "quarantined" => {
            apply(f, &PAUSE_BEGIN);
            let quarantined = crate::db::mark_quarantined_from_state(
                &f.service.db.lock().unwrap(),
                &f.sandbox_id,
                SandboxState::Pausing,
                pplx_space_sandbox_model::SandboxQuarantineSource::SbxManager,
                pplx_space_sandbox_model::SandboxQuarantineReasonCode::PauseFailed,
                "the pause was never confirmed",
                pplx_space_sandbox_model::SandboxQuarantineNextAction::RequiresOperatorAttention,
            )
            .unwrap();
            assert!(quarantined, "the quarantine must apply");
            return;
        }
        // The lifecycle `failed` a release before the public one wrote: no
        // writer has written it since, but the lifecycle validators still
        // admit it, so a node's database may still hold one.
        "failed" => {
            let failed = crate::db::test_fixtures::other_release::failed_lifecycle(
                &f.service.db.lock().unwrap(),
                &f.sandbox_id,
            );
            assert_eq!(failed, 1, "the seed must write the row");
            return;
        }
        other => panic!("no writer moves a started sandbox to {other}"),
    };
    for edge in edges {
        apply(f, edge);
    }
}

/// A delayed retry from a pod whose rollback is final, once a later pod's
/// attempt reached the target and that pod's create was refused, gets its own
/// rollback back and records nothing: recording it as a refused create would
/// replace the later pod, which a caller waits on, as the latest refused pod.
#[tokio::test]
async fn a_final_attempts_late_retry_never_replaces_the_latest_refused_attempt() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    roll_back_attempt(&f, &target, operation_id, POD_UID, "boot failed");
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    let mut later = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    );
    later.start.as_mut().unwrap().route_identity =
        Some(pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
    f.service.record_refused_attempt(
        operation_id,
        OTHER_POD_UID,
        later.start.as_ref().unwrap(),
        &Refusal::Final(Status::failed_precondition(
            "the sandbox runs another pod's execution",
        )),
    );
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id)
            .refused_attempt_id
            .as_deref(),
        Some(OTHER_POD_UID)
    );

    let late = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        ),
    )
    .await
    .unwrap_err();

    assert_eq!(late.code(), tonic::Code::FailedPrecondition, "{late}");
    assert!(late.message().contains("boot failed"), "{late}");
    assert_eq!(
        report(&f.service, &f.sandbox_id, operation_id)
            .refused_attempt_id
            .as_deref(),
        Some(OTHER_POD_UID),
        "the later pod stays the latest refused pod"
    );
}

pub(in crate::service::runtime_upgrade) fn abandon(
    service: &SandboxManagerService,
    sandbox_id: &str,
    operation_id: RuntimeUpgradeOperationId,
) -> impl std::future::Future<Output = Result<crate::proto::AbandonRuntimeUpgradeResponse, Status>>
{
    let service = service.clone();
    let request = internal_request(AbandonRuntimeUpgradeRequest {
        sandbox_id: sandbox_id.to_string(),
        operation_id: operation_id.to_string(),
    });
    async move { service.abandon_runtime_upgrade(request).await }
}

/// The control plane abandons an operation before it captures the stopped
/// sandbox's disk. A call for it that was still on its way, from a pod the
/// node never saw, then arrives: it's refused before it stages, fences or
/// touches the disk, and the sandbox stays stopped on its old environment.
/// Abandoning is idempotent, and an id that names another sandbox is
/// refused.
#[tokio::test]
async fn a_call_for_an_abandoned_operation_never_touches_the_disk() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (source, _) = environments();
    let target = certified_target(&source);
    let f = fixture(
        SandboxState::Stopped,
        false,
        node_reaching_the_boot(&target, &calls),
    );
    let operation_id = operation();

    abandon(&f.service, &f.sandbox_id, operation_id)
        .await
        .expect("an unseen operation is abandoned");
    abandon(&f.service, &f.sandbox_id, operation_id)
        .await
        .expect("abandoning again changes nothing");
    let other = abandon(&f.service, &SandboxId::new().to_string(), operation_id)
        .await
        .expect_err("the id names this sandbox");
    assert_eq!(other.code(), tonic::Code::InvalidArgument, "{other}");

    let late = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .expect_err("an abandoned operation is refused");

    assert_eq!(late.code(), tonic::Code::FailedPrecondition, "{late}");
    assert!(late.message().contains("abandoned"), "{late}");
    // The same pod's call from a shim that sends no attempt id runs under a
    // generated one, which the abandonment, keyed by the operation, refuses
    // too: `upgrade` would name the pod's attempt, so it goes straight in.
    let unnamed = f
        .service
        .upgrade_runtime(internal_request(pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        )))
        .await
        .expect_err("an abandoned operation is refused under any attempt id");
    assert_eq!(unnamed.code(), tonic::Code::FailedPrecondition, "{unnamed}");
    assert!(unnamed.message().contains("abandoned"), "{unnamed}");
    // A late call naming another sandbox names another operation than the
    // abandonment's, so it's refused as one that names another sandbox.
    let elsewhere = upgrade(
        &f.service,
        pod_upgrade(
            &SandboxId::new().to_string(),
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .expect_err("an abandoned operation is refused");
    assert_eq!(
        elsewhere.code(),
        tonic::Code::InvalidArgument,
        "{elsewhere}"
    );
    assert!(elsewhere.message().contains("abandoned"), "{elsewhere}");
    // It never began here and never will, which the report says.
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(reported.status, RuntimeUpgradeStatus::Absent as i32);
    assert!(reported.abandoned, "{reported:?}");
    let elsewhere = f
        .service
        .get_runtime_upgrade(&internal_request(GetRuntimeUpgradeRequest {
            sandbox_id: SandboxId::new().to_string(),
            operation_id: operation_id.to_string(),
            attempt_id: None,
        }))
        .expect_err("the abandonment names this sandbox");
    assert_eq!(
        elsewhere.code(),
        tonic::Code::InvalidArgument,
        "{elsewhere}"
    );
    assert!(calls.lock().unwrap().is_empty(), "{:?}", calls);
    let row = f.row();
    assert_eq!(
        row.state,
        crate::state::SandboxStatus::from(SandboxState::Stopped)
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

/// Fence `operation_id` on the fixture's stopped sandbox for `target_state`,
/// as an interrupted upgrade leaves it.
fn fence_interrupted(
    f: &Fixture,
    operation_id: RuntimeUpgradeOperationId,
    target_state: crate::db::RuntimeUpgradeTargetState,
) {
    let (source, _) = environments();
    let target = certified_target(&source);
    // `ObservedSandbox` borrows the row, so the row outlives it here.
    let row = crate::db::get_sandbox(&f.service.db.lock().unwrap(), &f.sandbox_id)
        .unwrap()
        .unwrap();
    let observed = crate::db::ObservedSandbox::of(&row);
    let fenced = crate::db::begin_runtime_upgrade(
        &f.service.db.lock().unwrap(),
        crate::db::NewRuntimeUpgrade {
            operation_id,
            sandbox_id: &f.sandbox_id,
            observed,
            target_environment: target.environment().unwrap(),
            target_state,
            authorization: &crate::db::RuntimeUpgradeAuthorization {
                id: "environment-block-e0".to_string(),
                reason: "e0 runs a blocked runtime".to_string(),
                memory_loss: false,
            },
            checkpoint_dir_identity: None,
            previous_execution: &source,
            attempt_id: Some(POD_UID),
        },
    )
    .unwrap();
    assert!(matches!(fenced, crate::db::BeginRuntimeUpgrade::Fenced(_)));
}

/// A started target's operation that still fences the sandbox isn't
/// settled by an abandon, which leaves it to its own retry or to recovery:
/// it answers ABORTED and records nothing.
#[tokio::test]
async fn an_unsettled_started_operation_isnt_abandoned() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let operation_id = operation();
    fence_interrupted(
        &f,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );

    let refused = abandon(&f.service, &f.sandbox_id, operation_id)
        .await
        .expect_err("an unsettled started target isn't abandoned");

    assert_eq!(refused.code(), tonic::Code::Aborted, "{refused}");
    let conn = f.service.db.lock().unwrap();
    assert!(!crate::db::read::runtime_upgrade_abandoned(&conn, operation_id).unwrap());
    assert_eq!(
        crate::db::read::runtime_upgrade_fence(&conn, &f.sandbox_id).unwrap(),
        Some(operation_id),
        "the operation still fences the sandbox, for its own retry or recovery"
    );
}

/// A late call for an abandoned operation whose sandbox is already on its
/// target never reaches the fence: the check under the upgrade lock refuses
/// it, and the already-on-target write would too, before it claims or runs
/// the in-place start, and nothing is recorded for it.
#[tokio::test]
async fn an_abandoned_operation_never_starts_a_sandbox_on_its_target() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    f.put_on(&target);
    let operation_id = operation();
    abandon(&f.service, &f.sandbox_id, operation_id)
        .await
        .expect("an unseen operation is abandoned");

    let late = upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Started,
        ),
    )
    .await
    .expect_err("an abandoned operation is refused");

    assert_eq!(late.code(), tonic::Code::FailedPrecondition, "{late}");
    assert!(late.message().contains("abandoned"), "{late}");
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(reported.status, RuntimeUpgradeStatus::Absent as i32);
    assert!(reported.abandoned, "{reported:?}");
    assert_eq!(
        f.row().state,
        crate::state::SandboxStatus::from(SandboxState::Stopped)
    );
}

/// A rolled-back operation is settled for either target: its sandbox's disk
/// is restored and its fence released, and what it still owes, deleting the
/// preserved copy, never touches the sandbox. So the abandon records it as it
/// stands, without finishing the rollback first, and recovery deletes the
/// copy afterwards as it would have before.
#[tokio::test]
async fn a_rolled_back_operation_is_abandoned_as_it_stands() {
    for target_state in [
        crate::db::RuntimeUpgradeTargetState::Stopped,
        crate::db::RuntimeUpgradeTargetState::Started,
    ] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let operation_id = operation();
        fence_interrupted(&f, operation_id, target_state);
        assert!(
            crate::db::roll_back_runtime_upgrade(
                &f.service.db.lock().unwrap(),
                operation_id,
                "boot failed",
                true,
            )
            .unwrap()
        );

        abandon(&f.service, &f.sandbox_id, operation_id)
            .await
            .unwrap_or_else(|error| panic!("{target_state:?}: {error}"));

        let conn = f.service.db.lock().unwrap();
        assert!(crate::db::read::runtime_upgrade_abandoned(&conn, operation_id).unwrap());
        assert_eq!(
            crate::db::read::runtime_upgrade(&conn, operation_id)
                .unwrap()
                .map(|record| record.phase),
            Some(RuntimeUpgradePhase::RolledBack),
            "{target_state:?}: the preserved copy is left to recovery"
        );
    }
}

/// How long an abandon waits for the sandbox's upgrade lock before it answers
/// `UNAVAILABLE`, stated independently of the constants that implement it.
const ABANDON_LOCK_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// An abandon is ordered against an `UpgradeRuntime` by the sandbox's upgrade
/// lock, which the call holds from its abandoned check through staging,
/// evicting a stale copy and the fence. A call that is still staging has no
/// row yet, so only the lock keeps an abandon from answering OK while it goes
/// on: the abandon waits behind it, records nothing while it waits, and gives
/// up with UNAVAILABLE after the lock wait.
#[tokio::test(start_paused = true)]
async fn an_abandon_waits_behind_a_call_holding_the_upgrade_lock() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let operation_id = operation();
    let abandoned = |f: &Fixture| {
        crate::db::read::runtime_upgrade_abandoned(&f.service.db.lock().unwrap(), operation_id)
            .unwrap()
    };

    // A call that holds the lock past the wait: the abandon gives up.
    let held = f
        .service
        .auto_lifecycle
        .runtime_upgrade_lock(&f.sandbox_id)
        .lock_owned()
        .await;
    // The test's own deadline, past the contract's wait, makes a wait with no
    // deadline fail here rather than hang; the paused clock measures it.
    let waited = tokio::time::Instant::now();
    let busy = tokio::time::timeout(
        ABANDON_LOCK_WAIT * 2,
        abandon(&f.service, &f.sandbox_id, operation_id),
    )
    .await
    .expect("the abandon gives up within its own lock wait")
    .expect_err("the lock stays held");
    assert_eq!(busy.code(), tonic::Code::Unavailable, "{busy}");
    assert!(
        waited.elapsed() >= ABANDON_LOCK_WAIT,
        "the abandon gave up after {:?}, before the whole wait",
        waited.elapsed()
    );
    assert!(
        waited.elapsed() <= ABANDON_LOCK_WAIT + std::time::Duration::from_millis(10),
        "the abandon gave up after {:?}, past its lock wait",
        waited.elapsed()
    );
    assert!(!abandoned(&f), "a refused abandon records nothing");

    // A call that releases the lock within the wait, two seconds into it:
    // the abandon records the operation only once it has, and still gets it.
    let mut waiting = Box::pin(abandon(&f.service, &f.sandbox_id, operation_id));
    tokio::select! {
        answered = &mut waiting => panic!("the abandon answered with the lock held: {answered:?}"),
        () = tokio::time::sleep(std::time::Duration::from_secs(2)) => {}
    }
    assert!(
        !abandoned(&f),
        "nothing is recorded while the call holds the lock"
    );
    drop(held);
    waiting
        .await
        .expect("the abandon runs once the lock is free");
    assert!(abandoned(&f));
}

/// An abandon behind a running `UpgradeRuntime` waits for it: the upgrade
/// holds the sandbox's upgrade lock from before it fences until it answers,
/// so the abandon records nothing while the upgrade preserves the disk or
/// rolls it back, and abandons the operation only once the upgrade has
/// answered. The paused clock advances only to the earliest timer, each
/// checkpoint's own, so a stalled runner can't run out the abandon's lock
/// wait before a checkpoint.
#[tokio::test(start_paused = true)]
async fn an_abandon_waits_behind_a_running_upgrade() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (source, _) = environments();
    let target = certified_target(&source);
    let preserving = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let restoring = Arc::new(tokio::sync::Notify::new());
    let restore = Arc::new(tokio::sync::Notify::new());
    let resolved = resolution_of(&target);
    let (deleted, created, restored) = (calls.clone(), calls.clone(), calls.clone());
    let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let held_restore = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let node = {
        let (preserving, release) = (preserving.clone(), release.clone());
        let (restoring, restore) = (restoring.clone(), restore.clone());
        FakeNodeManager::default()
            .unary(
                "DeleteBtrfsSnapshot",
                move |request: DeleteBtrfsSnapshotRequest| {
                    recording(&deleted, format!("delete {}", request.snapshot_name));
                    Err::<DeleteBtrfsSnapshotResponse, _>(Status::not_found("absent"))
                },
            )
            .unary_async(
                "CreateBtrfsSnapshot",
                move |request: CreateBtrfsSnapshotRequest| {
                    recording(&created, format!("create {}", request.snapshot_name));
                    let hold = !held.swap(true, std::sync::atomic::Ordering::SeqCst);
                    let (preserving, release) = (preserving.clone(), release.clone());
                    async move {
                        if hold {
                            preserving.notify_one();
                            release.notified().await;
                        }
                        Ok(CreateBtrfsSnapshotResponse {})
                    }
                },
            )
            .unary(
                "ResolveExecutionEnvironment",
                move |_: ResolveExecutionEnvironmentRequest| Ok(resolved.clone()),
            )
            .unary_async(
                "RestoreInstanceSnapshot",
                move |request: RestoreInstanceSnapshotRequest| {
                    recording(&restored, format!("restore {}", request.snapshot_name));
                    let hold = !held_restore.swap(true, std::sync::atomic::Ordering::SeqCst);
                    let (restoring, restore) = (restoring.clone(), restore.clone());
                    async move {
                        if hold {
                            restoring.notify_one();
                            restore.notified().await;
                        }
                        Ok(RestoreInstanceSnapshotResponse {})
                    }
                },
            )
    };
    let f = fixture(SandboxState::Stopped, false, node);
    let operation_id = operation();
    let abandoned = |f: &Fixture| {
        crate::db::read::runtime_upgrade_abandoned(&f.service.db.lock().unwrap(), operation_id)
            .unwrap()
    };

    let mut upgrading = Box::pin(upgrade(
        &f.service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    ));
    tokio::select! {
        answered = &mut upgrading => panic!("the upgrade answered before preserving the disk: {answered:?}"),
        () = preserving.notified() => {}
    }

    // Drives the same abandon for a while: it stays pending and records
    // nothing.
    async fn still_waiting<F, T>(abandoning: &mut std::pin::Pin<Box<F>>)
    where
        F: std::future::Future<Output = T>,
        T: std::fmt::Debug,
    {
        tokio::select! {
            answered = abandoning => panic!("the abandon answered while the upgrade ran: {answered:?}"),
            () = tokio::time::sleep(std::time::Duration::from_millis(250)) => {}
        }
    }
    let mut abandoning = Box::pin(abandon(&f.service, &f.sandbox_id, operation_id));
    still_waiting(&mut abandoning).await;
    assert!(
        !abandoned(&f),
        "nothing is recorded while the upgrade preserves the disk"
    );

    // The boot fails, as the harness can't boot a sandbox, and the upgrade
    // rolls back with the lock still held.
    release.notify_one();
    tokio::select! {
        answered = &mut upgrading => panic!("the upgrade answered before rolling back: {answered:?}"),
        () = restoring.notified() => {}
    }
    still_waiting(&mut abandoning).await;
    assert!(
        !abandoned(&f),
        "nothing is recorded while the upgrade rolls back"
    );

    restore.notify_one();
    let error = upgrading
        .await
        .expect_err("the harness can't boot a sandbox");
    assert!(error.message().contains("rolled back"), "{error}");
    abandoning
        .await
        .expect("the abandon runs once the upgrade has answered");
    assert!(abandoned(&f));
}

/// An abandon that names another sandbox than the operation's never settles
/// the operation: the stay-stopped upgrade it names stays fenced, for its own
/// retry or the abandon that names its sandbox.
#[tokio::test]
async fn an_abandon_naming_another_sandbox_leaves_the_operation_alone() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let operation_id = operation();
    fence_interrupted(
        &f,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Stopped,
    );

    let refused = abandon(&f.service, &SandboxId::new().to_string(), operation_id)
        .await
        .expect_err("the operation names another sandbox");

    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{refused}");
    let conn = f.service.db.lock().unwrap();
    assert!(!crate::db::read::runtime_upgrade_abandoned(&conn, operation_id).unwrap());
    assert!(
        crate::db::read::runtime_upgrade_fence(&conn, &f.sandbox_id)
            .unwrap()
            .is_some(),
        "the operation still fences its own sandbox"
    );
}

/// Acknowledge every queued inventory update for `sandbox_id`, as the node
/// state sync does once it has sent them, so only an update queued after this
/// is pending.
fn acknowledge_inventory(f: &Fixture) {
    let conn = f.service.db.lock().unwrap();
    let rows: Vec<_> = crate::db::list_node_dirty_refs(&conn, 100)
        .unwrap()
        .into_iter()
        .filter(|dirty| {
            dirty.element_kind == "sandbox_inventory" && dirty.element_value == f.sandbox_id
        })
        .collect();
    crate::db::delete_node_dirty_refs(&conn, &rows).unwrap();
}

/// An abandon whose client goes away while it settles is dropped at that
/// await, after the rollback it settled committed and released the fence.
/// The sandbox is still published again: a retry finds the row rolled back,
/// which counts as settled, so it wouldn't settle (or publish) it again.
#[tokio::test]
async fn an_abandon_dropped_while_settling_still_publishes_the_sandbox() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let node = {
        let entered = entered.clone();
        FakeNodeManager::default().unary_async(
            "DeleteBtrfsSnapshot",
            move |_: DeleteBtrfsSnapshotRequest| {
                let hold = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
                let entered = entered.clone();
                async move {
                    if hold {
                        entered.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Ok(DeleteBtrfsSnapshotResponse::default())
                }
            },
        )
    };
    let f = fixture(SandboxState::Stopped, false, node);
    let operation_id = operation();
    fence_interrupted(
        &f,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Stopped,
    );
    let republished = |f: &Fixture| {
        crate::db::list_node_dirty_refs(&f.service.db.lock().unwrap(), 100)
            .unwrap()
            .into_iter()
            .any(|dirty| {
                dirty.element_kind == "sandbox_inventory" && dirty.element_value == f.sandbox_id
            })
    };
    assert!(!republished(&f));

    let mut abandoning = Box::pin(abandon(&f.service, &f.sandbox_id, operation_id));
    tokio::select! {
        answered = &mut abandoning => panic!("the abandon answered mid-settle: {answered:?}"),
        () = entered.notified() => {}
    }
    assert_eq!(
        crate::db::read::runtime_upgrade(&f.service.db.lock().unwrap(), operation_id)
            .unwrap()
            .map(|record| record.phase),
        Some(crate::db::RuntimeUpgradePhase::RolledBack),
        "the rollback committed before the call was dropped"
    );
    // Whatever the call queued before the rollback was sent already; only
    // the dropped call's own update after the rollback counts.
    acknowledge_inventory(&f);
    assert!(!republished(&f));
    drop(abandoning);
    assert!(
        republished(&f),
        "the released fence is published again by the dropped call"
    );

    abandon(&f.service, &f.sandbox_id, operation_id)
        .await
        .expect("a retry finishes the rollback and abandons the operation");
    assert!(
        crate::db::read::runtime_upgrade_abandoned(&f.service.db.lock().unwrap(), operation_id)
            .unwrap()
    );
}

/// A stay-stopped operation that hasn't settled is settled by the abandon
/// first, as a retry of it would be, since its pod (whose kubelet retries
/// would settle it) may be gone: an interrupted one rolls back, releasing
/// its fence, and only then is it abandoned.
#[tokio::test]
async fn an_unsettled_stay_stopped_operation_is_settled_then_abandoned() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (source, _) = environments();
    let target = certified_target(&source);
    let f = fixture(
        SandboxState::Stopped,
        false,
        node_reaching_the_boot(&target, &calls),
    );
    let operation_id = operation();
    fence_interrupted(
        &f,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Stopped,
    );
    let republished = |conn: &crate::db::Connection| {
        crate::db::list_node_dirty_refs(conn, 100)
            .unwrap()
            .into_iter()
            .any(|dirty| {
                dirty.element_kind == "sandbox_inventory" && dirty.element_value == f.sandbox_id
            })
    };
    assert!(!republished(&f.service.db.lock().unwrap()));

    abandon(&f.service, &f.sandbox_id, operation_id)
        .await
        .expect("the interrupted operation is rolled back, then abandoned");

    let conn = f.service.db.lock().unwrap();
    assert!(republished(&conn), "the released fence is published again");
    assert!(crate::db::read::runtime_upgrade_abandoned(&conn, operation_id).unwrap());
    assert_eq!(
        crate::db::read::runtime_upgrade_fence(&conn, &f.sandbox_id).unwrap(),
        None
    );
    drop(conn);
    let reported = report(&f.service, &f.sandbox_id, operation_id);
    assert_eq!(reported.status, RuntimeUpgradeStatus::RolledBack as i32);
    assert!(reported.abandoned, "{reported:?}");
    // A caller waiting on an attempt reads the abandonment too, with that
    // attempt's own rollback or with another attempt's left out.
    let own = report_for_attempt(&f.service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(own.status, RuntimeUpgradeStatus::RolledBack as i32);
    assert!(own.abandoned, "{own:?}");
    let other = report_for_attempt(&f.service, &f.sandbox_id, operation_id, "another-attempt");
    assert_eq!(other.status, RuntimeUpgradeStatus::Absent as i32);
    assert!(other.abandoned, "{other:?}");
    assert_eq!(
        f.row().state,
        crate::state::SandboxStatus::from(SandboxState::Stopped)
    );
}

/// A stay-stopped operation whose boot was verified but not yet retired is
/// settled by the abandon the way a retry of it would be: what the boot
/// superseded is retired, here the preserved copy, and only then is it
/// abandoned. The sandbox stays stopped on its target.
#[tokio::test]
async fn a_verified_stay_stopped_operation_is_retired_then_abandoned() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (source, _) = environments();
    let target = certified_target(&source);
    let f = fixture(
        SandboxState::Stopped,
        false,
        node_reaching_the_boot(&target, &calls),
    );
    let operation_id = operation();
    fence_interrupted(
        &f,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Stopped,
    );
    {
        let db = f.service.db.lock().unwrap();
        assert!(
            crate::db::advance_runtime_upgrade(
                &db,
                operation_id,
                RuntimeUpgradePhase::Fenced,
                RuntimeUpgradePhase::Preserved
            )
            .unwrap()
        );
        assert!(
            crate::db::bind_runtime_upgrade_consumer(&db, operation_id, &f.sandbox_id, &target)
                .unwrap()
        );
        assert!(
            crate::db::advance_runtime_upgrade(
                &db,
                operation_id,
                RuntimeUpgradePhase::Booting,
                RuntimeUpgradePhase::Verified
            )
            .unwrap()
        );
    }

    abandon(&f.service, &f.sandbox_id, operation_id)
        .await
        .expect("the verified operation is retired, then abandoned");

    let conn = f.service.db.lock().unwrap();
    assert!(crate::db::read::runtime_upgrade_abandoned(&conn, operation_id).unwrap());
    assert_eq!(
        crate::db::read::runtime_upgrade(&conn, operation_id)
            .unwrap()
            .map(|record| record.phase),
        Some(RuntimeUpgradePhase::Retired)
    );
    drop(conn);
    // The owning sandbox's copy, not one of the same name under another ID.
    let preserved = format!(
        "delete {}/{}",
        f.sandbox_id,
        super::super::preserved_disk_name(operation_id)
    );
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call.starts_with("delete "))
            .collect::<Vec<_>>(),
        [&preserved],
        "only the preserved copy is discarded"
    );
    assert_eq!(
        f.row().state,
        crate::state::SandboxStatus::from(SandboxState::Stopped)
    );
}

/// A stay-stopped operation verified while its boot still runs, as a crash
/// between the verification and the stop leaves it, is stopped by the
/// abandon, which can stop the sandbox as the operation's own retry would,
/// and only then retired and abandoned. Recovery, which can't stop it, would
/// leave it verified.
#[tokio::test]
async fn a_verified_operation_whose_boot_still_runs_is_stopped_then_abandoned() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let (source, _) = environments();
    let target = certified_target(&source);
    let cleaned = calls.clone();
    // The stop answers only once released, so the test sees the operation
    // while its boot is being stopped.
    let stopping = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // Which sandbox and which execution each stop names.
    let stops = Arc::new(Mutex::new(Vec::new()));
    let node = {
        let (stopping, release, stops) = (stopping.clone(), release.clone(), stops.clone());
        node_reaching_the_boot(&target, &calls).unary_async(
            "CleanupSandbox",
            move |request: pplx_space_node_mgr_client::proto::CleanupSandboxRequest| {
                recording(&cleaned, "cleanup".to_string());
                stops
                    .lock()
                    .unwrap()
                    .push((request.sandbox_id.clone(), request.execution_fence.clone()));
                let hold = !held.swap(true, std::sync::atomic::Ordering::SeqCst);
                let (stopping, release) = (stopping.clone(), release.clone());
                async move {
                    // The stopped sandbox's disk is what the operation
                    // preserved and its retirement captures, so the stop must
                    // keep it.
                    if !request.keep_filesystem {
                        return Err(Status::failed_precondition(
                            "a runtime upgrade's stop must keep the sandbox's disk",
                        ));
                    }
                    if hold {
                        stopping.notify_one();
                        release.notified().await;
                    }
                    Ok(pplx_space_node_mgr_client::proto::CleanupSandboxResponse::default())
                }
            },
        )
    };
    let f = fixture(SandboxState::Stopped, false, node);
    let operation_id = operation();
    fence_interrupted(
        &f,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Stopped,
    );
    {
        let db = f.service.db.lock().unwrap();
        assert!(
            crate::db::advance_runtime_upgrade(
                &db,
                operation_id,
                RuntimeUpgradePhase::Fenced,
                RuntimeUpgradePhase::Preserved
            )
            .unwrap()
        );
        assert!(
            crate::db::bind_runtime_upgrade_consumer(&db, operation_id, &f.sandbox_id, &target)
                .unwrap()
        );
    }
    // The upgrade's own boot: a cold start under its fence, whose start
    // records the boot's node execution and verifies the operation.
    {
        let db = f.service.db.lock().unwrap();
        let episode = crate::db::begin_activation_with_route_evidence(
            &db,
            &f.sandbox_id,
            SandboxState::Stopped,
            crate::db::ActivationKind::ColdStart,
            None,
            None,
            crate::db::ActivationRouteAdmission {
                runtime_upgrade: Some(operation_id),
                ..crate::db::ActivationRouteAdmission::default()
            },
        )
        .unwrap()
        .expect("the upgrade's own boot claims the sandbox");
        assert!(crate::db::mark_start_succeeded(&db, &f.sandbox_id, Some(episode.id)).unwrap());
    }
    let boot_fence =
        crate::service::cleanup_support::read_node_execution_fence(&f.service.db, &f.sandbox_id)
            .unwrap()
            .map(Into::into);
    assert!(boot_fence.is_some(), "the boot's execution has a fence");
    assert_eq!(
        crate::db::read::runtime_upgrade(&f.service.db.lock().unwrap(), operation_id)
            .unwrap()
            .map(|record| record.phase),
        Some(RuntimeUpgradePhase::Verified),
        "the boot's start verifies the operation"
    );

    let mut abandoning = Box::pin(abandon(&f.service, &f.sandbox_id, operation_id));
    tokio::select! {
        answered = &mut abandoning => panic!("the abandon answered before stopping the boot: {answered:?}"),
        () = stopping.notified() => {}
    }
    // The stop names this sandbox and is fenced to the verified boot, so a
    // node running another execution refuses it.
    assert_eq!(
        *stops.lock().unwrap(),
        [(f.sandbox_id.clone(), boot_fence)],
        "the stop targets the verified boot"
    );
    assert_eq!(
        crate::db::read::runtime_upgrade(&f.service.db.lock().unwrap(), operation_id)
            .unwrap()
            .map(|record| record.phase),
        Some(RuntimeUpgradePhase::Verified),
        "the operation is retired only once its boot has stopped"
    );
    release.notify_one();
    abandoning
        .await
        .expect("the running boot is stopped, then the operation retired and abandoned");

    let conn = f.service.db.lock().unwrap();
    assert!(crate::db::read::runtime_upgrade_abandoned(&conn, operation_id).unwrap());
    assert_eq!(
        crate::db::read::runtime_upgrade(&conn, operation_id)
            .unwrap()
            .map(|record| record.phase),
        Some(RuntimeUpgradePhase::Retired)
    );
    drop(conn);
    assert!(
        calls.lock().unwrap().iter().any(|call| call == "cleanup"),
        "the boot's execution is stopped: {calls:?}"
    );
    assert_eq!(
        f.row().state,
        crate::state::SandboxStatus::from(SandboxState::Stopped)
    );
}

/// A settling that fails answers its own error and records no abandonment,
/// so the caller retries rather than capturing a disk an upgrade may still
/// own. The retry finds the rollback committed, which counts as settled, and
/// abandons the operation.
#[tokio::test]
async fn a_failed_settle_answers_its_error_and_records_nothing() {
    // The first delete waits, after the rollback committed, until released;
    // every delete fails.
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let node = {
        let (entered, release) = (entered.clone(), release.clone());
        FakeNodeManager::default().unary_async(
            "DeleteBtrfsSnapshot",
            move |_: DeleteBtrfsSnapshotRequest| {
                let hold = !held.swap(true, std::sync::atomic::Ordering::SeqCst);
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    if hold {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Err::<DeleteBtrfsSnapshotResponse, _>(Status::internal(
                        "snapshot delete failed",
                    ))
                }
            },
        )
    };
    let f = fixture(SandboxState::Stopped, false, node);
    let operation_id = operation();
    fence_interrupted(
        &f,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Stopped,
    );
    let republished = |f: &Fixture| {
        crate::db::list_node_dirty_refs(&f.service.db.lock().unwrap(), 100)
            .unwrap()
            .into_iter()
            .any(|dirty| {
                dirty.element_kind == "sandbox_inventory" && dirty.element_value == f.sandbox_id
            })
    };
    assert!(!republished(&f));

    let mut abandoning = Box::pin(abandon(&f.service, &f.sandbox_id, operation_id));
    tokio::select! {
        answered = &mut abandoning => panic!("the abandon answered mid-settle: {answered:?}"),
        () = entered.notified() => {}
    }
    // Whatever the call queued before the rollback was sent already; only
    // the failed call's own update after the rollback counts.
    acknowledge_inventory(&f);
    assert!(!republished(&f));
    release.notify_one();
    let error = abandoning
        .await
        .expect_err("the failed settling is the abandon's answer");
    assert_eq!(error.code(), tonic::Code::Internal, "{error:?}");
    assert!(
        error.message().contains("snapshot delete failed"),
        "{error:?}"
    );
    assert!(
        !crate::db::read::runtime_upgrade_abandoned(&f.service.db.lock().unwrap(), operation_id)
            .unwrap(),
        "nothing is recorded while the settling failed"
    );
    // The rollback committed and released the fence before the settling
    // failed, and a retry, which finds the row rolled back, publishes nothing.
    assert!(
        republished(&f),
        "the released fence is published after the settling failed"
    );

    abandon(&f.service, &f.sandbox_id, operation_id)
        .await
        .expect("a retry finds the rollback committed and abandons the operation");
    assert!(
        crate::db::read::runtime_upgrade_abandoned(&f.service.db.lock().unwrap(), operation_id)
            .unwrap()
    );
}

mod finality;

#[tokio::test]
async fn closure_pod_ownership_matrix() {
    const SPACED_UID: &str = " 4f6b0d4e-6a59-4b5c-9e43-3a1d0d6f2a10 ";
    const KUBERNETES: SandboxSubstrateKind = SandboxSubstrateKind::Kubernetes;
    const UNSPECIFIED: SandboxSubstrateKind = SandboxSubstrateKind::Unspecified;
    let mut mismatches = Vec::new();
    for (caller_uid, substrate, stored_uid, request_generation, expected) in [
        (
            Some(POD_UID),
            KUBERNETES,
            Some(POD_UID),
            4,
            ConsumerAction::DoneOncePodRuns,
        ),
        (
            Some(OTHER_POD_UID),
            KUBERNETES,
            Some(POD_UID),
            4,
            ConsumerAction::Release,
        ),
        (
            Some(POD_UID),
            KUBERNETES,
            Some(POD_UID),
            3,
            ConsumerAction::Wait,
        ),
        (
            Some(SPACED_UID),
            KUBERNETES,
            Some(POD_UID),
            4,
            ConsumerAction::DoneOncePodRuns,
        ),
        (None, KUBERNETES, Some(POD_UID), 4, ConsumerAction::Wait),
        (
            Some(OTHER_POD_UID),
            KUBERNETES,
            None,
            4,
            ConsumerAction::Wait,
        ),
        // A pod UID field makes the caller a pod's shim, as the upgrade's
        // replay check has always read it.
        (
            Some("  "),
            UNSPECIFIED,
            Some(POD_UID),
            4,
            ConsumerAction::Wait,
        ),
    ] {
        let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
        let target = certified_target(&f.source);
        let op = operation();
        f.put_on(&target);
        let mut running = pod_identity(&f.sandbox_id, POD_UID, 4);
        running.pod_uid = stored_uid.map(str::to_owned);
        run_as(&f, &running);
        let mut request = pod_upgrade(&f.sandbox_id, &target, op, WakeTargetState::Started);
        request.attempt_id = Some(OTHER_POD_UID.to_owned());
        let route = request
            .start
            .as_mut()
            .unwrap()
            .route_identity
            .as_mut()
            .unwrap();
        route.pod_uid = caller_uid.map(str::to_owned);
        route.substrate_kind = substrate as i32;
        route.execution_generation = Some(request_generation);
        let actual = match upgrade(&f.live_service(), request).await {
            Ok(ok) => {
                assert_eq!(ok.start.unwrap().pid, std::process::id());
                assert_eq!(ok.attempt_id.as_deref(), Some(OTHER_POD_UID));
                ConsumerAction::DoneOncePodRuns
            }
            // A failed create leaves the control plane only the report, read
            // as it reads it: either of its release signals releases the
            // pod, and anything else leaves it waiting.
            Err(_) => match consumer_action(
                Ok(report_for_attempt(
                    &f.service,
                    &f.sandbox_id,
                    op,
                    OTHER_POD_UID,
                )),
                OTHER_POD_UID,
            ) {
                ConsumerAction::Release => ConsumerAction::Release,
                _ => ConsumerAction::Wait,
            },
        };
        if actual != expected {
            mismatches.push((
                caller_uid,
                substrate,
                stored_uid,
                request_generation,
                expected,
                actual,
            ));
        }
    }
    assert!(
        mismatches.is_empty(),
        "unexpected pod ownership decisions: {mismatches:?}"
    );
}

#[tokio::test]
async fn closure_stopped_attempt_after_move() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let op = operation();
    f.put_on(&target);
    let request = |attempt: &str| {
        let mut req = pod_upgrade(&f.sandbox_id, &target, op, WakeTargetState::Stopped);
        req.attempt_id = Some(attempt.to_owned());
        req
    };
    upgrade(&f.service, request(POD_UID)).await.unwrap();
    f.put_on(&f.source);
    let error = upgrade(&f.service, request(OTHER_POD_UID))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    let after = report_for_attempt(&f.service, &f.sandbox_id, op, OTHER_POD_UID);
    let historical = report(&f.service, &f.sandbox_id, op);
    assert_eq!(
        historical.status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
    f.put_on(&target);
    let retry = upgrade(&f.service, request(OTHER_POD_UID)).await;
    assert_eq!(
        consumer_action(Ok(after), OTHER_POD_UID),
        ConsumerAction::Release
    );
    assert_eq!(retry.unwrap_err().code(), tonic::Code::FailedPrecondition);
}

/// Once an operation found its sandbox on the target, a later attempt that
/// meets the sandbox off the target and running isn't refused for good: the
/// sandbox may still hold a VM for that attempt's pod, so nothing is recorded
/// for the attempt and it stays retryable.
#[tokio::test]
async fn a_found_target_refusal_on_a_running_sandbox_is_not_final_for_its_attempt() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let op = operation();
    f.put_on(&target);
    let request = |attempt: &str| {
        let mut req = pod_upgrade(&f.sandbox_id, &target, op, WakeTargetState::Stopped);
        req.attempt_id = Some(attempt.to_owned());
        req
    };
    upgrade(&f.service, request(POD_UID)).await.unwrap();
    f.put_on(&f.source);
    run_as(&f, &pod_identity(&f.sandbox_id, OTHER_POD_UID, 4));
    let error = upgrade(&f.service, request(OTHER_POD_UID))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        crate::db::read::runtime_upgrade_attempt_outcome(
            &f.service.db.lock().unwrap(),
            op,
            OTHER_POD_UID
        )
        .unwrap(),
        None
    );
    assert_eq!(
        report(&f.service, &f.sandbox_id, op).status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
}

#[tokio::test]
async fn closure_interleaved_identity_and_replay() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let other = SandboxId::new().to_string();
    let target = certified_target(&f.source);
    let op = operation();
    let req = |sbx: &str| {
        let mut req = pod_upgrade(sbx, &target, op, WakeTargetState::Started);
        req.attempt_id = Some(POD_UID.to_owned());
        req
    };
    let pending = super::super::parse_request(req(&other)).unwrap();
    let driver = f
        .service
        .caller_upgrader(Default::default(), Default::default());
    driver.refuse_another_request(&pending).unwrap();
    upgrade(&f.service, req(&f.sandbox_id)).await.unwrap_err();
    let wrong = driver.refuse_settled_for_attempt(&pending).unwrap_err();
    assert_eq!(wrong.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        driver.refuse_another_request(&pending).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
}

#[tokio::test]
async fn closure_recovery_guard_for_reused_operation() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let node = {
        let entered = entered.clone();
        let resume = resume.clone();
        FakeNodeManager::default().unary_async(
            "DeleteBtrfsSnapshot",
            move |_: DeleteBtrfsSnapshotRequest| {
                let wait = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
                let entered = entered.clone();
                let resume = resume.clone();
                async move {
                    if wait {
                        entered.notify_one();
                        resume.notified().await;
                    }
                    Ok(DeleteBtrfsSnapshotResponse::default())
                }
            },
        )
    };
    let f = fixture(SandboxState::Stopped, false, node);
    let target = certified_target(&f.source);
    let first: RuntimeUpgradeOperationId = "019f8000-0000-7000-8000-000000000001".parse().unwrap();
    let op: RuntimeUpgradeOperationId = "019f8000-0000-7000-8000-000000000002".parse().unwrap();
    let second = SandboxId::new().to_string();
    let begin = |op: RuntimeUpgradeOperationId, sandbox_id: &str, attempt: &str| {
        let db = f.service.db.lock().unwrap();
        let sandbox = crate::db::read::sandbox(&db, sandbox_id).unwrap().unwrap();
        assert!(matches!(
            crate::db::begin_runtime_upgrade(
                &db,
                crate::db::NewRuntimeUpgrade {
                    operation_id: op,
                    sandbox_id,
                    observed: crate::db::ObservedSandbox::of(&sandbox),
                    target_environment: target.environment().unwrap(),
                    target_state: crate::db::RuntimeUpgradeTargetState::Started,
                    authorization: &crate::db::RuntimeUpgradeAuthorization {
                        id: authorization().authorization_id,
                        reason: authorization().reason,
                        memory_loss: true
                    },
                    checkpoint_dir_identity: None,
                    previous_execution: &f.source,
                    attempt_id: Some(attempt)
                }
            )
            .unwrap(),
            crate::db::BeginRuntimeUpgrade::Fenced(_)
        ));
    };
    // Hold the worker on its first scanned sandbox while the second finishes and is evicted.
    let sentinel = SandboxId::new().to_string();
    crate::db::fixture::insert_test_sandbox(
        &f.service.db.lock().unwrap(),
        &sentinel,
        SandboxState::Stopped,
    );
    begin(first, &sentinel, "unrelated");
    begin(op, &f.sandbox_id, POD_UID);
    let recovery = {
        let service = f.service.clone();
        tokio::spawn(async move {
            service.recover_runtime_upgrades().await;
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    {
        let db = f.service.db.lock().unwrap();
        assert!(
            crate::db::advance_runtime_upgrade(
                &db,
                op,
                RuntimeUpgradePhase::Fenced,
                RuntimeUpgradePhase::Preserved
            )
            .unwrap()
        );
        assert!(crate::db::bind_runtime_upgrade_consumer(&db, op, &f.sandbox_id, &target).unwrap());
        for (a, b) in [
            (RuntimeUpgradePhase::Booting, RuntimeUpgradePhase::Verified),
            (RuntimeUpgradePhase::Verified, RuntimeUpgradePhase::Retired),
        ] {
            assert!(crate::db::advance_runtime_upgrade(&db, op, a, b).unwrap());
        }
        crate::db::delete_sandbox(&db, &f.sandbox_id).unwrap();
        // The upgraded outcome outlives the row and holds the operation to its
        // sandbox; it's pruned once idle past the retention window, after
        // which another sandbox may reuse the id.
        db.execute(
            "DELETE FROM sandbox_runtime_upgrade_outcomes WHERE operation_id = ?1",
            [op.to_string()],
        )
        .unwrap();
        crate::db::fixture::insert_test_sandbox(&db, &second, SandboxState::Stopped);
    }
    // The new owner is still driving its fence when recovery resumes.
    let _second_guard = f.service.runtime_upgrade_guard(&second).await.unwrap();
    begin(op, &second, OTHER_POD_UID);
    resume.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(5), recovery)
        .await
        .unwrap()
        .unwrap();
    let report = report_for_attempt(&f.service, &second, op, OTHER_POD_UID);
    assert_eq!(
        report.status,
        RuntimeUpgradeStatus::InProgress as i32,
        "{report:?}"
    );
    assert_eq!(
        report.phase,
        crate::proto::RuntimeUpgradePhase::Fenced as i32
    );
    assert_eq!(report.attempt_id.as_deref(), Some(OTHER_POD_UID));
}

/// The refusal a sealed node answers a new upgrade of a sandbox that has no
/// VM and isn't stopped with.
#[track_caller]
fn assert_sealed(error: &Status) {
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    assert!(
        error
            .message()
            .starts_with(crate::activation_seal::ACTIVATIONS_SEALED_MARKER),
        "{error}"
    );
}

/// An upgrade of suspended `sandbox_id` that stages it from object storage
/// if it's absent from the node.
fn staged_upgrade(
    sandbox_id: &str,
    target: &ExecutionMetadata,
    operation_id: RuntimeUpgradeOperationId,
) -> UpgradeRuntimeRequest {
    let mut request = pod_upgrade(sandbox_id, target, operation_id, WakeTargetState::Started);
    request.checkpoint_local_artifact_id = Some(LocalArtifactId::new().to_string());
    request.stage_from = Some(crate::proto::RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{sandbox_id}/{}?region=us-east-1",
            uuid::Uuid::now_v7()
        ),
        suspend_restore_source_node: None,
    });
    request
}

impl Fixture {
    /// Leave the fixture's `restoring` row as a remote stage that adopted it
    /// and recorded its metadata staging, then stopped: the cross-node
    /// restore's insert of a sandbox the node has no row for, its staged
    /// execution, and the artifact staging it recorded next.
    fn interrupt_remote_stage(&self) {
        let db = self.service.db.lock().unwrap();
        crate::db::delete_sandbox(&db, &self.sandbox_id).unwrap();
        let uuid8 = pplx_space_sandbox_model::SandboxRuntimeLabel::from_sandbox_id(
            self.sandbox_id.parse().unwrap(),
        );
        let user = pplx_space_accounts::SandboxOwner::parse("user").unwrap();
        let source = format!(
            "s3://space-test/suspend/{}?region=us-east-1",
            self.sandbox_id
        );
        crate::db::restore_adopt_orphan_or_insert_sandbox_in_transaction(
            &db,
            crate::db::InsertSandboxParams {
                guest_image: Default::default(),
                id: &self.sandbox_id,
                uuid8: &uuid8,
                state: SandboxState::Restoring.into(),
                template: "seed",
                template_hash: Some("hash"),
                user: &user,
                runtime: "fc",
                snapshots_enabled: false,
                rootfs_size_mb: None,
                disk_io_limits: Default::default(),
                pool_template: None,
                volume_encryption: false,
                process_env: &std::collections::BTreeMap::new(),
                auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
                network_policy_override: None,
                network_policy_generation: 0,
                network_policy_authority: crate::db::PolicyAuthority::Cluster,
                auto_lifecycle_authority: crate::db::PolicyAuthority::Cluster,
            },
            &crate::restore_operation::RemoteRestoreOperation::metadata_staging(
                source.parse().unwrap(),
            ),
        )
        .unwrap();
        crate::db::upsert_sandbox_execution_metadata(&db, &self.sandbox_id, &self.source).unwrap();
        assert!(crate::db::record_remote_restore_artifact_staging(&db, &self.sandbox_id).unwrap());
    }
}

/// A node known sealed refuses a new upgrade of a sandbox that has no VM and
/// isn't stopped before it changes anything there: a suspended sandbox
/// absent from the node isn't staged onto it, and one present isn't finished,
/// fenced or preserved, node-manager asked for nothing. A stopped sandbox's
/// upgrade, which a v2 drain doesn't move, reaches its node work as on a
/// node never sealed.
#[tokio::test]
async fn a_sealed_node_refuses_a_new_upgrade_before_it_stages_or_fences() {
    let (source, _) = environments();
    let target = certified_target(&source);
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions::for_test(),
    );
    service.activation_seal.seal(&service.db, 7).unwrap();
    let sandbox_id = SandboxId::new().to_string();
    let staged = staged_upgrade(&sandbox_id, &target, operation());
    assert_sealed(&upgrade(&service, staged).await.unwrap_err());
    assert!(
        service.lookup_sandbox(&sandbox_id).is_err(),
        "nothing staged"
    );

    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let checkpoint = f.adopt_checkpoint();
    f.service.activation_seal.seal(&f.service.db, 7).unwrap();
    let mut request = pod_upgrade(
        &f.sandbox_id,
        &certified_target(&f.source),
        operation(),
        WakeTargetState::Started,
    );
    request.checkpoint_local_artifact_id = Some(checkpoint.to_string());
    assert_sealed(&upgrade(&f.service, request).await.unwrap_err());
    f.assert_no_node_calls();
    assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Suspended));
    assert_eq!(
        crate::db::read::runtime_upgrade_fence(&f.service.db.lock().unwrap(), &f.sandbox_id)
            .unwrap(),
        None
    );

    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    f.service.activation_seal.seal(&f.service.db, 7).unwrap();
    let request = pod_upgrade(
        &f.sandbox_id,
        &certified_target(&f.source),
        operation(),
        WakeTargetState::Started,
    );
    let error = upgrade(&f.service, request).await.unwrap_err();
    assert!(
        f._node
            .calls()
            .iter()
            .any(|call| call.contains("BtrfsSnapshot")),
        "{error}: {:?}",
        f._node.calls()
    );
}

/// A node known sealed resumes a stage interrupted after it adopted the row
/// as a node never sealed does: a drain already waits on that row, which
/// stays pending until the stage settles, and a refused resume would leave
/// the drain waiting until the undrain. This harness has no object store, so
/// the resumed stage fails at its pull on either node. A new stage, of a
/// sandbox absent from the node, is refused on the sealed node before it
/// stages anything.
#[tokio::test]
async fn a_sealed_node_resumes_an_interrupted_stage_and_refuses_a_new_one() {
    for sealed in [false, true] {
        let f = fixture(SandboxState::Restoring, false, FakeNodeManager::default());
        f.interrupt_remote_stage();
        if sealed {
            f.service.activation_seal.seal(&f.service.db, 7).unwrap();
        }
        let target = certified_target(&f.source);

        let resumed = upgrade(
            &f.service,
            staged_upgrade(&f.sandbox_id, &target, operation()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            resumed.code(),
            tonic::Code::Unavailable,
            "sealed: {sealed}: {resumed}"
        );
        assert!(
            resumed
                .message()
                .contains("resume interrupted cross-node restore staging"),
            "sealed: {sealed}: {resumed}"
        );
        assert_eq!(f.row().state, SandboxStatus::from(SandboxState::Restoring));

        let absent = SandboxId::new().to_string();
        let new = upgrade(&f.service, staged_upgrade(&absent, &target, operation()))
            .await
            .unwrap_err();
        if sealed {
            assert_sealed(&new);
        } else {
            assert!(
                !new.message()
                    .contains(crate::activation_seal::ACTIVATIONS_SEALED_MARKER),
                "{new}"
            );
        }
        assert!(f.service.lookup_sandbox(&absent).is_err(), "nothing staged");
        f.service.activation_seal.assert_quiesced();
    }
}

/// One `DrainNode` call under generation 7 that leaves running sandboxes
/// running, and its report.
async fn drain_pass(service: &SandboxManagerService) -> crate::proto::DrainReport {
    use crate::proto::drain_node_request::{Drain, Op};
    let response = service
        .drain_node(internal_request(crate::proto::DrainNodeRequest {
            generation: 7,
            op: Some(Op::Drain(Drain { evacuate: false })),
        }))
        .await
        .unwrap()
        .into_inner();
    match response.result {
        Some(crate::proto::drain_node_response::Result::Drain(report)) => report,
        other => panic!("a drain call answers a report: {other:?}"),
    }
}

/// A new stage is counted in flight from its admission until it returns: it
/// adopts the row only once it has pulled the metadata, so until then a
/// drain has no row of it to find. A drain whose seal lands while the stage
/// is past its admission and short of the adoption reports the sandbox
/// pending on every pass, never finished. Once the stage returns, here
/// having staged nothing for lack of an object store, the drain finishes.
/// Holding the sandbox's staging lock parks the stage short of the adoption.
#[tokio::test]
async fn a_stage_admitted_before_the_seal_keeps_the_drain_pending_until_it_returns() {
    let node = FakeNodeManager::default()
        .unary(
            "ListOrphanCandidates",
            |_: pplx_space_node_mgr_client::proto::ListOrphanCandidatesRequest| {
                Ok(
                    pplx_space_node_mgr_client::proto::ListOrphanCandidatesResponse {
                        complete: true,
                        ..Default::default()
                    },
                )
            },
        )
        .serve();
    let service = SandboxManagerService::new_with_options(
        crate::db::test_conn(),
        crate::service::SandboxManagerServiceOptions {
            node_manager: node.connector(),
            ..crate::service::SandboxManagerServiceOptions::for_test()
        },
    );
    let (source, _) = environments();
    let sandbox_id = SandboxId::new().to_string();
    let staging = service.auto_lifecycle.staging_lock(&sandbox_id);
    let parked = Arc::clone(&staging).lock_owned().await;
    let unstaged = Arc::strong_count(&staging);
    let stage = tokio::spawn({
        let service = service.clone();
        let request = staged_upgrade(&sandbox_id, &certified_target(&source), operation());
        async move { upgrade(&service, request).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while Arc::strong_count(&staging) == unstaged {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the stage reaches the staging lock");

    for pass in 0..2 {
        let report = drain_pass(&service).await;
        assert!(
            report
                .pending
                .iter()
                .any(|entry| entry.sandbox_id == sandbox_id),
            "pass {pass}: {report:?}"
        );
        assert!(report.evacuated.is_empty(), "pass {pass}: {report:?}");
    }

    drop(parked);
    stage.await.unwrap().unwrap_err();
    assert!(
        service.lookup_sandbox(&sandbox_id).is_err(),
        "nothing staged"
    );
    let report = drain_pass(&service).await;
    assert!(
        report.pending.is_empty() && report.blocked.is_empty(),
        "{report:?}"
    );
    service.activation_seal.assert_quiesced();
}
