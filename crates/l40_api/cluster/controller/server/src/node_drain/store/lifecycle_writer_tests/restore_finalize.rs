//! Characterization of the evacuation restore's finalize, node drain's
//! `restoring` → target write to Postgres `sandboxes.lifecycle`, through
//! [`NodeDrainSink::restore_evacuated_sandbox`] on a sink over the production
//! Kubernetes substrate.
//!
//! The restore is a resident one: the marked `suspended` row still has its
//! running execution and pod, so the substrate claims the row `restoring` and
//! wakes the pod through its node-api, and no pod is created. The node-api is
//! a double serving the node-api simulator's worker API and a Wake that
//! succeeds. The Wake unplaces the row, so the finalize's own placement write
//! shows, and optionally lands another writer's lifecycle on it, which is the
//! window the finalize's guard closes.
//!
//! Each case's double listens on a port of its own on `127.0.0.1`, and its
//! substrate dials the pod's sandbox proxy on that port, where the double
//! serves the worker APIs.

use std::net::Ipv4Addr;

use pplx_space_node_api_client::proto::worker_api_internal_server::{
    WorkerApiInternal, WorkerApiInternalServer,
};
use pplx_space_node_api_client::proto::worker_api_server::WorkerApiServer;
use pplx_space_node_api_sim::{SimState, SimWorkerApiService};
use pplx_space_sbx_mgr_client::proto::{
    AdoptPoolSandboxRequest, AdoptPoolSandboxResponse, WakeRequest, WakeResponse, WakeTransition,
};
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use uuid::Uuid;

use pplx_space_sandbox_pod::{
    SANDBOX_CHECKPOINT_ANNOTATION, SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION,
    SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION, STOPPED_MATERIALIZATION_CHECKPOINT,
};

use pplx_space_accounts::OrgId;
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_cluster_pool::ClaimedSlotBindSource;
use pplx_space_db_test_fixtures::SEED_ORG_ID;
use pplx_space_sandbox_model::SandboxActivationAttemptId;
use pplx_space_sandbox_store::k8s_executions::active_execution;
use pplx_space_sandbox_store::k8s_executions::pool_claim::insert_first_generation;
use pplx_space_snapshot_model::{SnapshotId, SnapshotKind, SnapshotState};
use pplx_space_snapshot_store::{InsertOutcome, NewSnapshot};

use super::*;
use crate::lifecycle_writer_test_support::{
    KUBERNETES_NAMESPACE, enter_node_api_client_process, kubernetes_substrate_creating_pods,
    kubernetes_substrate_with_pods,
};
use crate::node_drain::{InstanceTerminator, Reconciler, ReconcilerConfig, TerminateError};

/// The Kubernetes node the resident's pod runs on.
const WORKER_NODE: &str = "node-a";

/// A Wake that succeeds, after unplacing the row and landing
/// `concurrent_lifecycle` on it when set, and reports the route identity it
/// was asked to publish as current on `node_id`.
struct SucceedingWake {
    pool: PgPool,
    node_id: NodeId,
    concurrent_lifecycle: Option<&'static str>,
}

#[tonic::async_trait]
impl WorkerApiInternal for SucceedingWake {
    async fn drain_node(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::DrainNodeRequest>,
    ) -> Result<tonic::Response<pplx_space_sbx_mgr_client::proto::DrainNodeResponse>, tonic::Status>
    {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn preview_drain_node(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn abandon_runtime_upgrade(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented(
            "a restore runs no runtime upgrade",
        ))
    }

    async fn get_runtime_upgrade(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented(
            "a restore runs no runtime upgrade",
        ))
    }

    async fn adopt_pool_sandbox(
        &self,
        _request: tonic::Request<AdoptPoolSandboxRequest>,
    ) -> Result<tonic::Response<AdoptPoolSandboxResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "a restore adopts no pool sandbox",
        ))
    }

    async fn wake_sandbox(
        &self,
        request: tonic::Request<WakeRequest>,
    ) -> Result<tonic::Response<WakeResponse>, tonic::Status> {
        let request = request.into_inner();
        sqlx::query(sql!(
            "UPDATE sandboxes
                SET placement = 'unplaced',
                    lifecycle = COALESCE($2, lifecycle)
              WHERE id = $1::uuid"
        ))
        .bind(&request.sandbox_id)
        .bind(self.concurrent_lifecycle)
        .execute(&self.pool)
        .await
        .map_err(|error| tonic::Status::internal(error.to_string()))?;
        let route_identity = request
            .start_context
            .and_then(|context| context.route_identity)
            .map(|mut identity| {
                identity.current_node_id = Some(self.node_id.to_string());
                identity
            });
        Ok(tonic::Response::new(WakeResponse {
            sandbox_id: request.sandbox_id,
            transition: WakeTransition::Noop as i32,
            route_identity,
            effective_shape: None,
        }))
    }
}

/// A Wake answered the way sandbox-manager answers a stopped target it has
/// materialized: success, with no route identity, because nothing was
/// launched. Every request is
/// kept for the test to inspect. A Wake for a sandbox in `stalled` is never
/// answered, the way a destination that can't materialize it never confirms.
#[derive(Default)]
struct StoppedWake {
    requests: Arc<std::sync::Mutex<Vec<WakeRequest>>>,
    stalled: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
}

#[tonic::async_trait]
impl WorkerApiInternal for StoppedWake {
    async fn drain_node(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::DrainNodeRequest>,
    ) -> Result<tonic::Response<pplx_space_sbx_mgr_client::proto::DrainNodeResponse>, tonic::Status>
    {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn preview_drain_node(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn abandon_runtime_upgrade(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented(
            "a restore runs no runtime upgrade",
        ))
    }

    async fn get_runtime_upgrade(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented(
            "a restore runs no runtime upgrade",
        ))
    }

    async fn adopt_pool_sandbox(
        &self,
        _request: tonic::Request<AdoptPoolSandboxRequest>,
    ) -> Result<tonic::Response<AdoptPoolSandboxResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "a re-placement adopts no pool sandbox",
        ))
    }

    async fn wake_sandbox(
        &self,
        request: tonic::Request<WakeRequest>,
    ) -> Result<tonic::Response<WakeResponse>, tonic::Status> {
        let request = request.into_inner();
        let sandbox_id = request.sandbox_id.clone();
        self.requests.lock().expect("wake requests").push(request);
        if self
            .stalled
            .lock()
            .expect("stalled wakes")
            .contains(&sandbox_id)
        {
            std::future::pending::<()>().await;
        }
        Ok(tonic::Response::new(WakeResponse {
            sandbox_id,
            transition: WakeTransition::Restore as i32,
            route_identity: None,
            effective_shape: None,
        }))
    }
}

/// The node-api double, stopped on drop.
struct NodeApi {
    port: u16,
    shutdown: CancellationToken,
    _state_dir: tempfile::TempDir,
}

impl Drop for NodeApi {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

async fn start_node_api(wake: impl WorkerApiInternal) -> TestResult<NodeApi> {
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let port = listener.local_addr()?.port();
    let state_dir = tempfile::tempdir()?;
    let state = SimState::new(
        state_dir.path().join("snapshots"),
        state_dir.path().join("sandboxes"),
        WORKER_NODE.to_owned(),
    );
    let (health, health_service) = pplx_space_grpc_server::grpc_health_service();
    for service in [
        pplx_space_sbx_mgr_client::ACTIVATION_POLICY_HEALTH_SERVICE,
        pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
    ] {
        health
            .set_service_status(service, tonic_health::ServingStatus::Serving)
            .await;
    }
    let shutdown = CancellationToken::new();
    let stopped = shutdown.clone().cancelled_owned();
    tokio::spawn(async move {
        if let Err(error) = Server::builder()
            .add_service(health_service)
            .add_service(WorkerApiServer::new(
                SimWorkerApiService::new(state).with_unregistered_sandboxes_present(),
            ))
            .add_service(WorkerApiInternalServer::new(wake))
            .serve_with_incoming_shutdown(
                TcpIncoming::from(listener).with_nodelay(Some(true)),
                stopped,
            )
            .await
        {
            tracing::warn!(%error, "node-api double exited with an error");
        }
    });
    Ok(NodeApi {
        port,
        shutdown,
        _state_dir: state_dir,
    })
}

/// Register a ready full snapshot of `sandbox_id`, from `source_node_id`, with
/// its storage location, stamped now: after the row's last lifecycle change,
/// which the seed dates an hour back.
async fn register_ready_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    source_node_id: Option<NodeId>,
) -> TestResult {
    let snapshot_id = SnapshotId::new();
    let storage_uri = ExactStorageUri::parse(&format!(
        "s3://synthetic-bucket/{snapshot_id}?region=us-east-1"
    ))?;
    let snapshot = NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        SnapshotState::Ready,
        OrgId::from_uuid(SEED_ORG_ID),
        storage_uri,
    )
    .with_source_node_id(source_node_id);
    let (_, outcome) =
        pplx_space_snapshot_store::insert(&mut *pool.acquire().await?, &snapshot).await?;
    if outcome != InsertOutcome::Created {
        return Err(format!("snapshot {snapshot_id} was already registered").into());
    }
    Ok(())
}

/// Register the worker [`WORKER_NODE`] as `node_id`, `ready` at `pod_ip`, as
/// kube node sync does. A registration that changes nothing writes nothing.
async fn register_worker(pool: &PgPool, node_id: NodeId, pod_ip: Ipv4Addr) -> TestResult {
    let address = pod_ip.to_string();
    register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id,
            name: WORKER_NODE,
            uid: "uid-worker",
            role: NodeRole::Worker,
            address: Some(&address),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    Ok(())
}

/// A marked `suspended` row resident on the worker node at `pod_ip`, with a
/// ready full snapshot, its running generation-1 execution and the Running
/// pod that backs it. Returns the pod object.
async fn insert_resident_suspended(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    pod_ip: Ipv4Addr,
) -> TestResult<serde_json::Value> {
    insert_sandbox(
        pool,
        sandbox_id,
        &SandboxSeed::new("suspended", "k8s")
            .on_node(node_id)
            .marked("paused"),
    )
    .await?;
    register_ready_snapshot(pool, sandbox_id, Some(node_id)).await?;
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    let pod_uid = format!("{pod_name}-uid");
    insert_first_generation(
        &mut *pool.acquire().await?,
        sandbox_id,
        &ClaimedSlotBindSource {
            pod_name: pod_name.clone(),
            pod_namespace: KUBERNETES_NAMESPACE.to_owned(),
            pod_uid: Some(pod_uid.clone()),
            pod_ip: Some(pod_ip.to_string()),
            k8s_node_name: None,
        },
        Uuid::now_v7(),
    )
    .await?;
    Ok(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": pod_name,
            "namespace": KUBERNETES_NAMESPACE,
            "uid": pod_uid,
            "resourceVersion": "1",
        },
        "status": {
            "phase": "Running",
            "podIP": pod_ip.to_string(),
            "podIPs": [{ "ip": pod_ip.to_string() }],
        },
    }))
}

/// The finalize moves the restored row to its target, `on_node` and
/// unmarked, only while the row is still `restoring`: a lifecycle another
/// writer lands during the Wake, from every stored value, stands, unplaced as
/// the Wake left it, and the restore reports the lost finalize CAS.
#[rstest::rstest]
#[tokio::test(flavor = "current_thread")]
async fn restore_finalize_moves_only_a_row_still_restoring(
    #[values(0, 1, 2)] shard: usize,
) -> TestResult {
    if !enter_node_api_client_process()? {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let node_id = pplx_space_k8s_node_id::space_k8s_node_id(WORKER_NODE, "worker");
    let timeout = PositiveDuration::new(Duration::from_secs(10)).expect("non-zero");

    let mut mismatches = Vec::new();
    // A third of the landed lifecycles per case, so the thirds run side by
    // side.
    let landed = [None]
        .into_iter()
        .chain(StoredSandboxLifecycle::all_as_str().map(Some));
    for concurrent_lifecycle in landed.skip(shard).step_by(3) {
        let pod_ip = Ipv4Addr::LOCALHOST;
        register_worker(pool, node_id, pod_ip).await?;
        let sandbox_id = SandboxId::new();
        let pod = insert_resident_suspended(pool, sandbox_id, node_id, pod_ip).await?;
        let node_api = start_node_api(SucceedingWake {
            pool: pool.clone(),
            node_id,
            concurrent_lifecycle,
        })
        .await?;
        let substrate = kubernetes_substrate_with_pods(pool, vec![pod], node_api.port)?;
        let sink = SubstrateSink::new(
            pool.clone(),
            Arc::new(substrate),
            ResidencyEvidence::NodeCensusAware,
            true,
            true,
            true,
        );

        let result = Box::pin(sink.restore_evacuated_sandbox(
            sandbox_id,
            SandboxLifecycle::Paused,
            timeout,
            None,
        ))
        .await;

        let during = concurrent_lifecycle.unwrap_or("restoring");
        let finalizes = during == "restoring";
        let expected = if finalizes {
            Row::new("paused", None, Some(node_id))
        } else {
            Row {
                placement: "unplaced".to_owned(),
                ..Row::new(
                    during,
                    keeps_marker(during).then_some("paused"),
                    Some(node_id),
                )
            }
        };
        let outcome_matches = match &result {
            Ok(RestoreOutcome::Restored) => finalizes,
            Err(EvacuateError::Restore(message)) => {
                !finalizes && message.starts_with("post-restore finalize CAS missed")
            }
            _ => false,
        };
        let actual = row(pool, sandbox_id).await?;
        if !outcome_matches || actual != expected {
            let outcome = match &result {
                Ok(RestoreOutcome::Restored) => "restored".to_owned(),
                Ok(_) => "deferred or converging".to_owned(),
                Err(error) => error.to_string(),
            };
            mismatches.push(format!(
                "landed {concurrent_lifecycle:?}: {outcome}, row {actual:?}"
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

/// A forced drain's released stopped evacuation is placed `stopped` on another
/// node by the restore sweep, through the production Kubernetes substrate:
/// the claim takes the row, a pod is created for it whose shim materializes
/// the drain's pinned disk artifact without a VM, the node confirms it through
/// a stopped Wake, and the finalize settles the row `stopped`, `on_node` and
/// unmarked.
///
/// What the pod and the Wake carry is the property the shim and
/// sandbox-manager depend on: the stopped-materialization checkpoint, the
/// stopped target, the artifact by URI and by id, no source node, and no
/// network namespace. And the node answering with no route identity, as a real
/// stopped materialization does, must still count as success. The shim's half
/// runs in neither double; its own tests and the kind scenario
/// `native.forced_drain_re_drains_restarted_re_placed_stopped_sandbox` cover it.
#[tokio::test(flavor = "current_thread")]
async fn a_released_stopped_evacuation_is_re_placed_stopped() -> TestResult {
    if !enter_node_api_client_process()? {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let StoppedReplacement {
        sandbox_id,
        pin,
        storage_uri,
        sink,
        created_pods,
        requests,
        _node_api,
        ..
    } = released_stopped_evacuation(pool, &[]).await?;

    let outcome = Box::pin(sink.restore_evacuated_sandbox(
        sandbox_id,
        SandboxLifecycle::Stopped,
        PositiveDuration::new(Duration::from_secs(10)).expect("non-zero"),
        None,
    ))
    .await?;

    assert!(
        matches!(outcome, RestoreOutcome::Restored),
        "the re-placement must report a completed restore"
    );
    let record = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the re-placed sandbox must have a row")?;
    let row = (
        record.lifecycle,
        record.placement,
        record.evacuation_restore_target,
    );
    assert_eq!(
        row,
        ("stopped".to_owned(), "on_node".to_owned(), None),
        "the re-placed sandbox must settle stopped, placed and unmarked"
    );
    // Nothing was activated, so no node receipt will release the attempt the
    // re-placement claimed; left set, it refuses the owner's next `start`.
    let attempts: Vec<Option<SandboxActivationAttemptId>> = active_execution(pool, sandbox_id, 0)
        .await?
        .map(|execution| execution.activation_attempt_id)
        .into_iter()
        .collect();
    assert_eq!(
        attempts,
        vec![None],
        "the settled re-placement must leave its execution with no activation attempt"
    );
    let created_pods = created_pods.lock().expect("created pods").clone();
    let [pod] = created_pods.as_slice() else {
        panic!(
            "expected exactly one created pod, got {}",
            created_pods.len()
        );
    };
    // What the pod's shim acts on: materialize exactly this artifact, and boot
    // nothing. Any other checkpoint would have the shim start a restore.
    let annotations = &pod["metadata"]["annotations"];
    assert_eq!(
        (
            annotations[SANDBOX_CHECKPOINT_ANNOTATION].as_str(),
            annotations[SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION].as_str(),
            annotations[SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION].as_str(),
        ),
        (
            Some(STOPPED_MATERIALIZATION_CHECKPOINT),
            Some(pin.to_string().as_str()),
            Some(storage_uri.as_str()),
        ),
        "the re-placement pod must ask its shim to materialize the pinned artifact"
    );
    // A sandbox with no earlier execution has no node to keep the pod off.
    assert!(
        excluded_hosts(pod).iter().all(Vec::is_empty),
        "a re-placement with no prior host must not exclude any node: {:?}",
        excluded_hosts(pod)
    );
    let requests = requests.lock().expect("wake requests").clone();
    let [request] = requests.as_slice() else {
        panic!("expected exactly one Wake, got {}", requests.len());
    };
    assert_eq!(
        request.target_state,
        pplx_space_sbx_mgr_client::proto::WakeTargetState::Stopped as i32,
        "the node must be asked to leave the sandbox stopped"
    );
    let context = request
        .start_context
        .as_ref()
        .expect("a stopped Wake must carry its start context");
    assert_eq!(
        (
            context.suspend_restore_storage_uri.as_deref(),
            context.expected_local_artifact_id.clone(),
            context.suspend_restore_source_node.as_deref(),
            context.netns_path.as_deref(),
        ),
        (
            Some(storage_uri.as_str()),
            Some(pin.to_string()),
            None,
            None
        ),
        "the node must be sent the pinned artifact by URI and id, and no source node"
    );
    Ok(())
}

/// **A re-placement already claimed when
/// `SPACE_NODE_DRAIN_REPLACE_STOPPED_EVACUATIONS` goes off still proceeds.**
///
/// The flag-off gate refuses only a stopped re-placement no attempt has
/// claimed yet. One claimed before the flag went off (the row is `restoring`,
/// marked `stopped`, its disk durable) passes it: refusing it would leave the
/// sandbox on no node, unstartable until the flag came back.
#[tokio::test(flavor = "current_thread")]
async fn with_re_placement_off_a_claimed_re_placement_still_proceeds() -> TestResult {
    if !enter_node_api_client_process()? {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let StoppedReplacement {
        sandbox_id,
        mut sink,
        _node_api,
        ..
    } = released_stopped_evacuation(pool, &[]).await?;
    pplx_space_sandbox_store::restore_lease::claim_evacuation_restore(
        pool,
        sandbox_id,
        60,
        60,
        Some(SandboxLifecycle::Stopped),
    )
    .await?
    .ok_or_else(|| format!("sandbox {sandbox_id}: the re-placement claim refused"))?;
    sink.replace_stopped_evacuations = false;

    let result = Box::pin(sink.restore_evacuated_sandbox(
        sandbox_id,
        SandboxLifecycle::Stopped,
        PositiveDuration::new(Duration::from_secs(10)).expect("non-zero"),
        None,
    ))
    .await;

    assert!(
        !matches!(&result, Err(EvacuateError::Restore(message))
            if message.contains("SPACE_NODE_DRAIN_REPLACE_STOPPED_EVACUATIONS")),
        "a claimed re-placement must pass the flag-off gate, got {}",
        describe(&result)
    );
    assert!(
        matches!(result, Ok(RestoreOutcome::Restored)),
        "the claimed re-placement must complete, got {}",
        describe(&result)
    );
    Ok(())
}

/// A stopped re-placement is kept off every node an earlier execution of the
/// sandbox ran on, because sandbox-manager there may hold a `stopped` row
/// pinned to another artifact, which it refuses to materialize over. The
/// excluded nodes are exactly the recorded hosts of retired executions; one
/// whose pod never bound records none.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_re_placement_is_kept_off_every_prior_host() -> TestResult {
    if !enter_node_api_client_process()? {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let StoppedReplacement {
        sandbox_id,
        sink,
        created_pods,
        _node_api,
        ..
    } = released_stopped_evacuation(pool, &[Some("node-z"), None, Some("node-y")]).await?;

    let outcome = Box::pin(sink.restore_evacuated_sandbox(
        sandbox_id,
        SandboxLifecycle::Stopped,
        PositiveDuration::new(Duration::from_secs(10)).expect("non-zero"),
        None,
    ))
    .await?;

    assert!(
        matches!(outcome, RestoreOutcome::Restored),
        "a worker that isn't a prior host must take the re-placement"
    );
    let created_pods = created_pods.lock().expect("created pods").clone();
    let [pod] = created_pods.as_slice() else {
        panic!(
            "expected exactly one created pod, got {}",
            created_pods.len()
        );
    };
    let excluded = excluded_hosts(pod);
    assert!(!excluded.is_empty(), "the pod must carry required terms");
    for term in excluded {
        assert_eq!(
            term,
            vec!["node-y".to_owned(), "node-z".to_owned()],
            "every required term must exclude each prior host, and only those"
        );
    }
    Ok(())
}

/// With every worker a prior host, nothing can take the re-placement. The pod
/// is `Unschedulable`, which the restore reports as a failure: the sweep backs
/// it off and, after repeated failures, names it at ERROR, instead of
/// re-driving it every tick as a converging restore. The row stays a claimed
/// re-placement, so the pending gauge counts it while the backoff keeps it out
/// of the sweep, and a retry reads the same pod rather than creating another.
/// Nothing reaches the node: no Wake is sent.
#[tokio::test(flavor = "current_thread")]
async fn a_re_placement_every_worker_excludes_waits_unschedulable_and_backs_off() -> TestResult {
    if !enter_node_api_client_process()? {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let StoppedReplacement {
        sandbox_id,
        sink,
        created_pods,
        requests,
        _node_api,
        ..
    } = released_stopped_evacuation(pool, &[Some(WORKER_NODE)]).await?;
    let restore = || {
        Box::pin(sink.restore_evacuated_sandbox(
            sandbox_id,
            SandboxLifecycle::Stopped,
            PositiveDuration::new(Duration::from_secs(10)).expect("non-zero"),
            None,
        ))
    };

    let first = restore().await;
    assert!(
        first
            .as_ref()
            .is_err_and(|error| error.to_string().contains("unschedulable")),
        "an unschedulable re-placement must fail, not converge: {}",
        describe(&first)
    );
    let record = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("the re-placement must have a row")?;
    let row = (record.lifecycle, record.evacuation_restore_target);
    assert_eq!(
        row,
        ("restoring".to_owned(), Some("stopped".to_owned())),
        "the claim must stand, so the re-placement is still owned and counted"
    );

    let attempts = sink
        .schedule_restore_retry(
            sandbox_id,
            PositiveDuration::new(Duration::from_secs(60)).expect("non-zero"),
            PositiveDuration::new(Duration::from_secs(1800)).expect("non-zero"),
        )
        .await?;
    assert_eq!(attempts, Some(1), "the failure must arm the backoff");
    let swept = pplx_space_sandbox_store::evacuation_restores::pending(pool, true).await?;
    assert!(
        !swept.iter().any(|row| row.id == sandbox_id),
        "the backoff must keep the re-placement out of the next sweep: {swept:?}"
    );
    let pending = pplx_space_sandbox_store::stopped_replacements::pending(pool).await?;
    assert_eq!(
        pending, 1,
        "the pending gauge must count the stuck re-placement"
    );

    let retried = restore().await;
    assert!(
        retried.is_err(),
        "still unschedulable: {}",
        describe(&retried)
    );
    assert_eq!(
        created_pods.lock().expect("created pods").len(),
        1,
        "a retry must read the unschedulable pod, not create another"
    );
    assert!(
        requests.lock().expect("wake requests").is_empty(),
        "an unscheduled pod has no node to send a Wake to"
    );
    Ok(())
}

/// A re-placement every worker excludes waits `Unschedulable`, and its retry
/// comes after the activation lease its first attempt took has run out, so
/// the retry owns the execution again rather than joining that attempt. It
/// must still be a stopped re-placement: the retry doesn't delete and replace
/// the pod the first attempt created, which asks the shim to materialize the
/// pinned artifact and keeps off every prior host. The replacement a re-drive
/// would build is an ordinary restore pod carrying neither.
#[tokio::test(flavor = "current_thread")]
async fn a_re_placement_retried_after_its_lease_expires_stays_a_stopped_re_placement() -> TestResult
{
    if !enter_node_api_client_process()? {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let StoppedReplacement {
        sandbox_id,
        pin,
        storage_uri,
        sink,
        created_pods,
        _node_api,
        ..
    } = released_stopped_evacuation(pool, &[Some(WORKER_NODE)]).await?;
    let restore = || {
        Box::pin(sink.restore_evacuated_sandbox(
            sandbox_id,
            SandboxLifecycle::Stopped,
            PositiveDuration::new(Duration::from_secs(10)).expect("non-zero"),
            None,
        ))
    };

    let first = restore().await;
    assert!(
        first
            .as_ref()
            .is_err_and(|error| error.to_string().contains("sandbox pod is unschedulable")),
        "fixture precondition: with every worker excluded the first attempt waits \
         unschedulable: {}",
        describe(&first)
    );
    let expired = sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_expires_at = NOW() - INTERVAL '1 second'
          WHERE sandbox_id = $1 AND active AND activation_attempt_id IS NOT NULL"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    assert_eq!(
        expired.rows_affected(),
        1,
        "fixture precondition: the first attempt left its activation attempt to expire"
    );

    let attempt_before = active_execution(pool, sandbox_id, 0)
        .await?
        .ok_or("the re-placement must have an active execution")?
        .activation_attempt_id;

    let retried = restore().await;
    let attempt_after = active_execution(pool, sandbox_id, 0)
        .await?
        .ok_or("the re-placement must have an active execution")?
        .activation_attempt_id;
    assert!(
        attempt_after.is_some() && attempt_after != attempt_before,
        "the retry must take an activation attempt of its own rather than join the expired \
         one: {attempt_before:?} -> {attempt_after:?}"
    );
    let pods = created_pods.lock().expect("created pods").clone();
    assert_eq!(
        pods.len(),
        1,
        "the retry must keep the re-placement's pod, not replace it with another: {:?}",
        pods.iter()
            .map(|pod| &pod["metadata"]["annotations"])
            .collect::<Vec<_>>()
    );
    for pod in &pods {
        let annotations = &pod["metadata"]["annotations"];
        assert_eq!(
            (
                annotations[SANDBOX_CHECKPOINT_ANNOTATION].as_str(),
                annotations[SANDBOX_STOPPED_MATERIALIZATION_ARTIFACT_ID_ANNOTATION].as_str(),
                annotations[SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION].as_str(),
            ),
            (
                Some(STOPPED_MATERIALIZATION_CHECKPOINT),
                Some(pin.to_string().as_str()),
                Some(storage_uri.as_str()),
            ),
            "every pod the re-placement creates must stay a stopped materialization of the \
             pinned artifact: {}",
            pod["metadata"]["name"]
        );
        let excluded = excluded_hosts(pod);
        assert!(
            !excluded.is_empty()
                && excluded
                    .iter()
                    .all(|term| term == &vec![WORKER_NODE.to_owned()]),
            "every pod must keep off the prior host in every required term: {excluded:?}"
        );
    }
    assert!(
        retried
            .as_ref()
            .is_err_and(|error| error.to_string().contains("sandbox pod is unschedulable")),
        "the retry still waits unschedulable rather than becoming something else: {}",
        describe(&retried)
    );
    Ok(())
}

/// A stopped re-placement whose destination never confirms it (a shim or
/// sandbox-manager that can't materialize it) must not keep the cluster's
/// restore budget from every other evacuation. With one slot, it takes the slot
/// for one wait; the failure backs it off, and on the next sweep the slot goes
/// to the started evacuation queued behind it.
#[tokio::test(flavor = "current_thread")]
async fn a_stopped_re_placement_that_never_confirms_backs_off_out_of_the_only_slot() -> TestResult {
    if !enter_node_api_client_process()? {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let StoppedReplacement {
        sandbox_id: stuck,
        sink,
        created_pods,
        requests,
        stalled_wakes,
        _node_api,
        ..
    } = released_stopped_evacuation(pool, &[]).await?;
    stalled_wakes
        .lock()
        .expect("stalled wakes")
        .insert(stuck.to_string());
    let started = SandboxId::new();
    insert_released_suspended_evacuation(pool, started, "started").await?;
    // The stuck re-placement became the sweep's responsibility most recently,
    // so it leads the never-failed tier and takes the only slot first.
    sqlx::query(sql!(
        "UPDATE sandboxes SET placement_changed_at = NOW() + INTERVAL '1 hour' WHERE id = $1"
    ))
    .bind(stuck)
    .execute(pool)
    .await?;
    let listed = sink.list_restore_pending_evacuations(true).await?;
    assert_eq!(
        listed,
        vec![
            (stuck, SandboxLifecycle::Stopped),
            (started, SandboxLifecycle::Started)
        ],
        "fixture precondition: both are offered, the stuck re-placement first"
    );

    let reconciler = Reconciler::new(
        ReconcilerConfig {
            max_per_cluster: 1,
            evacuate_timeout: PositiveDuration::new(Duration::from_secs(1)).expect("non-zero"),
            ..ReconcilerConfig::default()
        },
        sink,
        UnusedTerminator,
    );
    let dispatched = |pods: &[serde_json::Value], sandbox_id: SandboxId| {
        let prefix = format!("space-sbx-{}-", sandbox_id.as_uuid().simple());
        pods.iter()
            .filter(|pod| {
                pod["metadata"]["name"]
                    .as_str()
                    .is_some_and(|name| name.starts_with(&prefix))
            })
            .count()
    };

    assert_eq!(reconciler.run_restore_sweep(false).await, 1);
    reconciler.drain_evacuations(Duration::from_secs(30)).await;
    let pods = created_pods.lock().expect("created pods").clone();
    assert_eq!(
        (dispatched(&pods, stuck), dispatched(&pods, started)),
        (1, 0),
        "the first sweep's only slot goes to the stuck re-placement"
    );
    let record = pplx_space_sandbox_store::get(pool, stuck)
        .await?
        .ok_or("the sandboxes row is missing")?;
    // The clock is read after the row, so a retry still ahead of it was
    // ahead of the row read too.
    let now = database_now(pool).await?;
    let backoff = (
        record.restore_attempt_count,
        record
            .next_restore_attempt_at
            .is_some_and(|next_attempt_at| next_attempt_at > now),
    );
    assert_eq!(
        backoff,
        (1, true),
        "a wait the destination never confirms is a failure, so it arms the backoff"
    );

    assert_eq!(reconciler.run_restore_sweep(false).await, 1);
    reconciler.drain_evacuations(Duration::from_secs(30)).await;
    let pods = created_pods.lock().expect("created pods").clone();
    assert_eq!(
        dispatched(&pods, started),
        1,
        "the next sweep's slot goes to the started evacuation behind it"
    );
    let stuck_wakes = requests
        .lock()
        .expect("wake requests")
        .iter()
        .filter(|request| request.sandbox_id == stuck.to_string())
        .count();
    assert_eq!(
        stuck_wakes, 1,
        "and the stuck re-placement isn't re-driven inside its backoff window"
    );
    Ok(())
}

/// A re-placement slow enough to outlast one wait is retried, and the retry
/// joins the activation attempt the timed-out wait left inside its lease. Once
/// the node confirms it, the sandbox must be left as an owned success leaves
/// it: no attempt on its execution, so the materialization pod can be released
/// and the owner's next `start` isn't refused until the lease runs out.
#[tokio::test(flavor = "current_thread")]
async fn a_re_placement_that_succeeds_on_a_retry_releases_the_attempt_it_joined() -> TestResult {
    if !enter_node_api_client_process()? {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let StoppedReplacement {
        sandbox_id,
        sink,
        requests,
        stalled_wakes,
        _node_api,
        ..
    } = released_stopped_evacuation(pool, &[]).await?;
    let restore = || {
        Box::pin(sink.restore_evacuated_sandbox(
            sandbox_id,
            SandboxLifecycle::Stopped,
            PositiveDuration::new(Duration::from_secs(1)).expect("non-zero"),
            None,
        ))
    };
    // Per active execution, whether its activation attempt is held with a
    // lease that hasn't ended (or has no end). The database clock is read on
    // both sides of the execution read: `Some(true)` when the lease is live
    // even at the later reading, `Some(false)` when it isn't even at the
    // earlier one, `None` when it ended between them.
    let live_attempts = || async {
        let before = database_now(pool).await?;
        let executions =
            pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id).await?;
        let after = database_now(pool).await?;
        TestResult::Ok(
            executions
                .into_iter()
                .filter(|execution| execution.active)
                .map(|execution| {
                    let held = execution.activation_attempt_id.is_some();
                    let live_at = |now: time::OffsetDateTime| {
                        held && execution
                            .activation_attempt_expires_at
                            .is_none_or(|expires_at| expires_at > now)
                    };
                    match (live_at(before), live_at(after)) {
                        (_, true) => Some(true),
                        (false, _) => Some(false),
                        (true, false) => None,
                    }
                })
                .collect::<Vec<_>>(),
        )
    };

    stalled_wakes
        .lock()
        .expect("stalled wakes")
        .insert(sandbox_id.to_string());
    let first = restore().await;
    assert!(
        first.is_err(),
        "a wait the node doesn't answer in time fails: {}",
        describe(&first)
    );
    assert_eq!(
        live_attempts().await?,
        vec![Some(true)],
        "fixture precondition: the timed-out wait leaves its attempt inside its lease, so the \
         retry joins it rather than taking its own"
    );
    let left_behind = active_execution(pool, sandbox_id, 0)
        .await?
        .and_then(|execution| execution.activation_attempt_id)
        .ok_or("the timed-out wait must leave its activation attempt")?;

    stalled_wakes.lock().expect("stalled wakes").clear();
    let retried = restore().await;
    assert!(
        matches!(retried, Ok(RestoreOutcome::Restored)),
        "the retry must complete the re-placement: {}",
        describe(&retried)
    );
    let wake_attempts: Vec<Vec<String>> = requests
        .lock()
        .expect("wake requests")
        .iter()
        .map(|request| {
            let context = request.start_context.as_ref();
            context
                .and_then(|context| context.route_identity.as_ref())
                .and_then(|identity| identity.activation_attempt_id.clone())
                .into_iter()
                .chain(context.and_then(|context| context.operation_activation_attempt_id.clone()))
                .collect()
        })
        .collect();
    assert_eq!(
        wake_attempts.len(),
        2,
        "fixture precondition: the retry sent its own Wake"
    );
    assert!(
        wake_attempts
            .iter()
            .all(|ids| !ids.is_empty() && ids.iter().all(|id| *id == left_behind.to_string())),
        "fixture precondition: both Wakes ran under the attempt the timed-out wait left, so \
         the retry joined it: {wake_attempts:?} vs {left_behind}"
    );
    assert_eq!(
        live_attempts().await?,
        vec![Some(false)],
        "the settled re-placement must leave no attempt on its execution, joined or owned"
    );
    Ok(())
}

/// Never called: the restore sweep terminates no instance.
struct UnusedTerminator;

impl InstanceTerminator for UnusedTerminator {
    async fn terminate(&self, node_id: NodeId) -> Result<(), TerminateError> {
        panic!("the restore sweep terminated node {node_id}")
    }
}

/// A suspend evacuation whose source node is gone: `suspended`, marked for
/// `target`, on no node and with no execution, with a ready full snapshot of
/// the current suspend in S3.
async fn insert_released_suspended_evacuation(
    pool: &PgPool,
    sandbox_id: SandboxId,
    target: &'static str,
) -> TestResult {
    insert_sandbox(
        pool,
        sandbox_id,
        &SandboxSeed::new("suspended", "k8s").marked(target),
    )
    .await?;
    register_ready_snapshot(pool, sandbox_id, None).await
}

/// One earlier execution of `sandbox_id`, through the verbs its life ran:
/// claimed `creating` at the next generation under the row lock, its pod's
/// UID recorded, the node its pod bound to recorded (none for a pod that
/// never bound), then retired `terminated`. `generation` is the one the
/// claim must mint.
async fn retire_prior_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    host: Option<&str>,
) -> TestResult {
    use pplx_space_sandbox_store::k8s_executions::{claim, materialize, retire};
    let pod_name = format!("space-sbx-{}-g{generation}", sandbox_id.as_uuid().simple());
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::row_locks::lock_id(&mut *tx, sandbox_id)
        .await?
        .ok_or("the sandbox row must exist")?;
    let minted = claim::mint_generation(&mut *tx, sandbox_id).await?;
    if minted != generation {
        return Err(format!("expected generation {generation}, minted {minted}").into());
    }
    claim::insert_creating_claim(
        &mut *tx,
        sandbox_id,
        generation,
        &pod_name,
        KUBERNETES_NAMESPACE,
    )
    .await?
    .ok_or("the claim must insert the execution")?;
    tx.commit().await?;
    let pod_uid = format!("uid-prior-{generation}");
    if !materialize::record_pod_metadata(pool, sandbox_id, generation, Some(&pod_uid), None).await?
    {
        return Err("the pod watcher must record the pod's UID".into());
    }
    if let Some(host) = host
        && !materialize::record_node_name(pool, sandbox_id, host).await?
    {
        return Err("the pod's node must be recorded on the active execution".into());
    }
    if !retire::finish_active(pool, sandbox_id, "terminated").await? {
        return Err("the execution must retire".into());
    }
    Ok(())
}

/// A released stopped evacuation and a sink to re-place it with, through the
/// production Kubernetes substrate against an apiserver double with one
/// worker, [`WORKER_NODE`].
struct StoppedReplacement {
    sandbox_id: SandboxId,
    pin: LocalArtifactId,
    storage_uri: String,
    sink: SubstrateSink,
    created_pods: crate::lifecycle_writer_test_support::CreatedPods,
    requests: Arc<std::sync::Mutex<Vec<WakeRequest>>>,
    /// Sandbox ids whose Wake the node-api double never answers.
    stalled_wakes: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    _node_api: NodeApi,
}

/// What a stopped evacuation's teardown leaves: `stopped`, marked, on no node,
/// pinning the disk artifact whose ready copy is in S3. `prior_hosts` seeds
/// one retired execution per entry, in generation order, recording the node
/// its pod ran on (`None` for one that never bound).
async fn released_stopped_evacuation(
    pool: &PgPool,
    prior_hosts: &[Option<&str>],
) -> TestResult<StoppedReplacement> {
    let pod_ip = Ipv4Addr::LOCALHOST;
    let node_id = pplx_space_k8s_node_id::space_k8s_node_id(WORKER_NODE, "worker");
    register_worker(pool, node_id, pod_ip).await?;

    let sandbox_id = SandboxId::new();
    insert_sandbox(
        pool,
        sandbox_id,
        &SandboxSeed::new("stopped", "k8s").marked("stopped"),
    )
    .await?;
    for (generation, host) in (1_i64..).zip(prior_hosts) {
        retire_prior_execution(pool, sandbox_id, generation, *host).await?;
    }
    let pin = LocalArtifactId::new();
    let storage_uri = format!("s3://synthetic-bucket/{}?region=us-east-1", Uuid::now_v7());
    pplx_space_db_test_fixtures::publish_ready_disk_artifact(pool, sandbox_id, pin, &storage_uri)
        .await?;

    let wake = StoppedWake::default();
    let requests = Arc::clone(&wake.requests);
    let stalled_wakes = Arc::clone(&wake.stalled);
    let node_api = start_node_api(wake).await?;
    let (substrate, created_pods) =
        kubernetes_substrate_creating_pods(pool, node_api.port, pod_ip)?;
    let sink = SubstrateSink::new(
        pool.clone(),
        Arc::new(substrate),
        ResidencyEvidence::NodeCensusAware,
        true,
        true,
        true,
    );
    Ok(StoppedReplacement {
        sandbox_id,
        pin,
        storage_uri,
        sink,
        created_pods,
        requests,
        stalled_wakes,
        _node_api: node_api,
    })
}

/// The node names each required node-affinity term of `pod` excludes by a
/// `metadata.name NotIn`, sorted, one list per term (empty for a term that
/// excludes nothing); no lists when the pod has no required terms.
fn excluded_hosts(pod: &serde_json::Value) -> Vec<Vec<String>> {
    pod["spec"]["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
        ["nodeSelectorTerms"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|term| {
            let mut names: Vec<String> = term["matchFields"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|field| field["key"] == "metadata.name" && field["operator"] == "NotIn")
                .flat_map(|field| field["values"].as_array().cloned().unwrap_or_default())
                .filter_map(|value| value.as_str().map(str::to_owned))
                .collect();
            names.sort();
            names
        })
        .collect()
}

fn describe(result: &Result<RestoreOutcome, EvacuateError>) -> String {
    match result {
        Ok(RestoreOutcome::Restored) => "restored".to_owned(),
        Ok(RestoreOutcome::Deferred) => "deferred".to_owned(),
        Ok(RestoreOutcome::Converging { detail, .. }) => format!("converging: {detail}"),
        Err(error) => error.to_string(),
    }
}

/// The database clock now, to compare a stored lease or backoff with the
/// `NOW()` its writers and readers use.
async fn database_now(pool: &PgPool) -> TestResult<time::OffsetDateTime> {
    Ok(sqlx::query_scalar(sql!("SELECT NOW()"))
        .fetch_one(pool)
        .await?)
}
