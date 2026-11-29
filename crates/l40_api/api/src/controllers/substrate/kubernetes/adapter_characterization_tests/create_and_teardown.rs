//! Refusal and failure arms of `create_execution` and `teardown_execution`.

use axum::http::{Method, StatusCode};

use super::super::scripted_test_doubles::{
    KubeLog, KubeReply, ScriptedReply, ScriptedWorkerConfig, kube_status, pod_path, pod_reply,
    requests_matching, scripted_kube_client, start_scripted_worker,
};
use super::super::tests::{
    insert_test_sandbox_row, node_with_network_slots, sandbox_pod_on_node,
    substrate_with_inventory_caches_and_pool, substrate_with_store_and_client,
    substrate_with_store_client_proxy_port_and_pod,
    substrate_with_store_client_proxy_port_and_pods,
};
use super::*;
use crate::controllers::substrate::{PodIdentityFence, RecordedExecution};
use pplx_space_k8s_ids::{PodName, PodResourceVersion, PodUid};

// ── create_execution ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy)]
enum CreateBackpressure {
    CancelStorm,
    NetworkSlotsFull,
}

/// Admission backpressure refuses a create as retryable before it claims an
/// execution row or touches the apiserver.
#[rstest::rstest]
#[case::cancel_storm(CreateBackpressure::CancelStorm)]
#[case::network_slots_full(CreateBackpressure::NetworkSlotsFull)]
#[tokio::test(flavor = "current_thread")]
async fn create_execution_backpressure_refuses_before_claiming_an_execution(
    #[case] backpressure: CreateBackpressure,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let mut substrate = match backpressure {
        CreateBackpressure::CancelStorm => {
            substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone())
        }
        CreateBackpressure::NetworkSlotsFull => {
            let labels = SandboxPodConfigValues::default()
                .base_node_selector()
                .into_labels();
            substrate_with_inventory_caches_and_pool(
                vec![
                    (*sandbox_pod_on_node("space-sbx-neighbor-g1", WORKER_NODE, 1, "Running"))
                        .clone(),
                ],
                vec![
                    (*node_with_network_slots(WORKER_NODE, labels, Some(1), Some(1), true, false))
                        .clone(),
                ],
                db.pool.clone(),
            )
        }
    };
    let (client, log) =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    substrate.k8s.client = client;
    if let CreateBackpressure::CancelStorm = backpressure {
        // The tracker counts cancellations over a trailing one-second window
        // of its own clock, so the one recorded here is still counted when
        // the create checks it a few milliseconds later; only a runner stalled
        // for a full second between these lines could miss it.
        let tracker = CancelRateTracker::with_budget(0);
        tracker.record_cancel();
        substrate.cancel_tracker = Arc::new(tracker);
    }
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();

    let outcome = substrate
        .create_execution(inputs.create_request(sandbox_id, &template_ref))
        .await;

    assert!(
        matches!(outcome, Err(SubstrateError::Unavailable { .. })),
        "{backpressure:?}: expected a retryable refusal, got {:?}",
        outcome.map(|outcome| outcome.sandbox_id)
    );
    let executions: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        executions, 0,
        "{backpressure:?}: no execution may be claimed"
    );
    assert!(
        log.lock().unwrap().is_empty(),
        "{backpressure:?}: the apiserver must not be contacted"
    );
    Ok(())
}

/// A cold create's pod carries the creating client's
/// `space.pplx.net/client-id` label, and no label without one.
#[rstest::rstest]
#[case::labeled(Some("creator"))]
#[case::unlabeled(None)]
#[tokio::test(flavor = "current_thread")]
async fn create_execution_labels_the_pod_with_the_creating_client(
    #[case] creator: Option<&str>,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let (client, log) = scripted_kube_client(|request| match request.method {
        Method::POST => kube_status(StatusCode::FORBIDDEN, "Forbidden"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let substrate = substrate_with_store_and_client(db.pool.clone(), client);
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let creator = creator.map(|id| pplx_space_accounts::ClientId::parse(id).unwrap());
    let mut request = inputs.create_request(sandbox_id, &template_ref);
    request.client_id = creator.as_ref();

    let _ = substrate.create_execution(request).await;

    let posts = requests_matching(&log, &Method::POST);
    let [post] = posts.as_slice() else {
        panic!("expected one pod create, got {}", posts.len());
    };
    assert_eq!(
        post.body
            .as_ref()
            .and_then(|pod| pod.pointer("/metadata/labels"))
            .and_then(|labels| { labels.get(pplx_space_sandbox_pod::SANDBOX_CLIENT_ID_LABEL) })
            .and_then(serde_json::Value::as_str),
        creator.as_ref().map(|id| id.as_str())
    );
    Ok(())
}

/// A pod create the apiserver rejects fails the create and releases the
/// execution it had claimed, so the sandbox is not left bound to a pod that
/// never existed.
#[tokio::test(flavor = "current_thread")]
async fn create_execution_releases_tracking_when_the_pod_create_is_rejected() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let (client, log) = scripted_kube_client(|request| match request.method {
        Method::POST => kube_status(StatusCode::FORBIDDEN, "Forbidden"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let substrate = substrate_with_store_and_client(db.pool.clone(), client);
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();

    let outcome = substrate
        .create_execution(inputs.create_request(sandbox_id, &template_ref))
        .await;

    assert!(
        matches!(outcome, Err(SubstrateError::Failed { .. })),
        "expected a failed create, got {:?}",
        outcome.map(|outcome| outcome.sandbox_id)
    );
    assert!(
        !requests_matching(&log, &Method::POST).is_empty(),
        "the pod create must have been attempted"
    );
    assert_eq!(
        active_execution_count(&db.pool, sandbox_id).await?,
        0,
        "the claimed execution must be released"
    );
    Ok(())
}

/// A cold create seeds the pod's network policy on the generation lineage
/// node-ctl reconciles the sandbox with: an inherited policy at 0, below the
/// sandbox's generation, and an override at the sandbox's own generation,
/// never at the template's counter.
#[rstest::rstest]
#[case::inherited(false, "0")]
#[case::override_policy(true, "2")]
#[tokio::test(flavor = "current_thread")]
async fn cold_create_seeds_the_network_policy_generation_on_the_sandbox_lineage(
    #[case] has_override: bool,
    #[case] seeded_generation: &str,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    // The pod is recorded, then refused, so the create stops at the POST.
    let (client, log) = scripted_kube_client(|request| match request.method {
        Method::POST => kube_status(StatusCode::FORBIDDEN, "Forbidden"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let substrate = substrate_with_store_and_client(db.pool.clone(), client);
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let override_policy = NetworkPolicyV1::allow_all();
    let request = CreateExecutionRequest {
        network_policy_override: has_override.then_some(&override_policy),
        network_policy_generation: 2,
        template_network_policy_generation: 3,
        ..inputs.create_request(sandbox_id, &template_ref)
    };

    let _ = substrate.create_execution(request).await;

    let posts = requests_matching(&log, &Method::POST);
    let [pod_create] = posts.as_slice() else {
        panic!("expected one pod create, got {posts:?}");
    };
    let annotation = pod_create
        .body
        .as_ref()
        .and_then(|pod| pod.pointer("/metadata/annotations"))
        .and_then(|annotations| {
            annotations.get(pplx_space_sandbox_pod::SANDBOX_NETWORK_POLICY_GENERATION_ANNOTATION)
        })
        .and_then(serde_json::Value::as_str);
    assert_eq!(annotation, Some(seeded_generation));
    Ok(())
}

const E0: &str = "sha256:0000000000000000000000000000000000000000000000000000000000000000";
const E1: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";

/// Seed template `seed` at `sha256:seed`, its release bound to `E1`, and a
/// substrate with the gate on whose apiserver records the pod create and
/// refuses it, so the create stops at the POST.
async fn gated_create_fixture(pool: &PgPool) -> Result<(KubernetesSubstrate, KubeLog), BoxError> {
    sqlx::query(sql!(
        "INSERT INTO templates (id, name, org_id) VALUES ($1, 'seed', $2)
         ON CONFLICT (name) DO NOTHING"
    ))
    .bind(Uuid::now_v7())
    .bind(pplx_space_db_test_fixtures::SEED_ORG_ID)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "DELETE FROM template_releases WHERE template_name = 'seed'"
    ))
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO template_releases (template_name, type, hash, execution_metadata)
         VALUES ('seed', 'fc', 'sha256:seed', $1)"
    ))
    .bind(sqlx::types::Json(
        serde_json::json!({"environment": E1, "components": []}),
    ))
    .execute(pool)
    .await?;
    let (client, log) = scripted_kube_client(|request| match request.method {
        Method::POST => kube_status(StatusCode::FORBIDDEN, "Forbidden"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let mut substrate = substrate_with_store_and_client(pool.clone(), client);
    substrate.k8s.environment_placement =
        crate::controllers::substrate::environment_placement::EnvironmentPlacementGate::On;
    Ok((substrate, log))
}

/// The one pod create `log` recorded.
fn created_pod(log: &KubeLog) -> serde_json::Value {
    let posts = requests_matching(log, &Method::POST);
    let [pod_create] = posts.as_slice() else {
        panic!("expected one pod create, got {posts:?}");
    };
    pod_create.body.clone().expect("a pod body")
}

/// A cold create boots the requested template build, so its pod records
/// the release's environment and, with the gate on, requires its label.
#[tokio::test(flavor = "current_thread")]
async fn cold_create_requires_the_release_environment_when_the_gate_is_on() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let (substrate, log) = gated_create_fixture(&db.pool).await?;
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();

    let _ = substrate
        .create_execution(inputs.create_request(sandbox_id, &template_ref))
        .await;

    assert_eq!(
        super::super::tests::environment_placement::created_pod_environment(&created_pod(&log)),
        (Some(E1.to_string()), true)
    );
    Ok(())
}

/// A fork boots its source's disk artifact, not the template build, so its
/// pod requires the environment the source snapshot was produced under.
#[tokio::test(flavor = "current_thread")]
async fn a_fork_requires_its_source_snapshot_environment_not_the_templates() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let source = SandboxId::new();
    insert_test_sandbox_row(&db.pool, source, "suspended").await?;
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, org_id, execution_metadata)
         VALUES ($1, $2, 'full', 'ready', NOW(), $3, $4)"
    ))
    .bind(snapshot_id)
    .bind(source)
    .bind(pplx_space_db_test_fixtures::SEED_ORG_ID)
    .bind(sqlx::types::Json(
        serde_json::json!({"environment": E0, "components": []}),
    ))
    .execute(&db.pool)
    .await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let (substrate, log) = gated_create_fixture(&db.pool).await?;
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let snapshot_id = snapshot_id.to_string();

    let _ = substrate
        .create_execution(CreateExecutionRequest {
            restore_from: Some(crate::controllers::substrate::SnapshotRef {
                snapshot_id: &snapshot_id,
                storage_uri: Some("s3://synthetic-bucket/fork-source"),
                source_sandbox_id: source,
            }),
            ..inputs.create_request(sandbox_id, &template_ref)
        })
        .await;

    assert_eq!(
        super::super::tests::environment_placement::created_pod_environment(&created_pod(&log)),
        (Some(E0.to_string()), true)
    );
    Ok(())
}

// ── teardown_execution ──────────────────────────────────────────────────────

/// Apiserver for teardown: the pod is live in the reflector, DELETEs succeed.
fn teardown_kube_client() -> (Client, KubeLog) {
    scripted_kube_client(|request| match request.method {
        Method::DELETE => kube_status(StatusCode::OK, "Success"),
        _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
    })
}

pub(super) async fn retire(
    substrate: &KubernetesSubstrate,
    sandbox_id: SandboxId,
) -> Result<RetireExecutionOutcome, SubstrateError> {
    substrate
        .retire_execution(RetireExecutionRequest {
            sandbox_id,
            fence: RetireFence::Unobserved,
            stop_route: RetireStopRoute::Execution,
        })
        .await
}

#[derive(Debug, Clone, Copy)]
enum TeardownCase {
    /// The pod worker cannot be dialed, so the in-VM stop cannot be sent.
    RetireWorkerUnreachable,
    DeleteWorkerUnreachable,
    DeleteFailsBeforeAdmission,
    DeleteReplyLostWithMissingRow,
    RetireStopFails,
    RetireBackupFails,
    DeleteDefersToSuspendPublication,
    DeleteRefusesRetainedOnlyCopy,
    /// The node-local delete outlasts the wait budget while the node still
    /// reports the sandbox outside `deleting`: sbx-mgr has not yet run the
    /// delete's refusals.
    DeleteNotAdmittedWithinWaitBudget,
    /// The node-local delete outlasts the wait budget and the node cannot say
    /// whether it admitted it.
    DeleteAdmissionUnconfirmed,
}

/// A teardown whose node-side preservation step fails or is refused keeps the
/// execution tracked and the pod in place, so the retry owner can find both.
#[rstest::rstest]
#[case::retire_worker_unreachable(TeardownCase::RetireWorkerUnreachable)]
#[case::delete_worker_unreachable(TeardownCase::DeleteWorkerUnreachable)]
#[case::delete_fails_before_admission(TeardownCase::DeleteFailsBeforeAdmission)]
#[case::delete_reply_lost_with_missing_row(TeardownCase::DeleteReplyLostWithMissingRow)]
#[case::retire_stop_fails(TeardownCase::RetireStopFails)]
#[case::retire_backup_fails(TeardownCase::RetireBackupFails)]
#[case::delete_defers_to_suspend_publication(TeardownCase::DeleteDefersToSuspendPublication)]
#[case::delete_refuses_retained_only_copy(TeardownCase::DeleteRefusesRetainedOnlyCopy)]
#[case::delete_not_admitted_within_wait_budget(TeardownCase::DeleteNotAdmittedWithinWaitBudget)]
#[case::delete_admission_unconfirmed(TeardownCase::DeleteAdmissionUnconfirmed)]
#[tokio::test(flavor = "current_thread")]
async fn teardown_keeps_execution_tracked_when_the_node_cannot_finish(
    #[case] case: TeardownCase,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-teardown-g1";
    // The unreachable case's worker sits at an address nothing answers on;
    // every other case dials the scripted worker.
    let pod_ip = match case {
        TeardownCase::RetireWorkerUnreachable | TeardownCase::DeleteWorkerUnreachable => {
            UNDIALED_POD_IP
        }
        _ => "127.0.0.1",
    };
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            pod_ip: Some(pod_ip),
            ..ExecutionSeed::running(pod_name, "teardown-uid")
        },
    )
    .await?;
    let reply = match case {
        TeardownCase::RetireWorkerUnreachable | TeardownCase::DeleteWorkerUnreachable => None,
        TeardownCase::DeleteFailsBeforeAdmission | TeardownCase::DeleteReplyLostWithMissingRow => {
            Some((
                "WorkerApi/DeleteSandbox",
                ScriptedReply::Status(tonic::Status::internal("scripted admission failure")),
            ))
        }
        TeardownCase::RetireStopFails => Some((
            "WorkerApi/StopSandbox",
            ScriptedReply::Status(tonic::Status::internal("scripted stop failure")),
        )),
        TeardownCase::RetireBackupFails => Some((
            "WorkerApi/EnqueueSandboxArtifactBackup",
            ScriptedReply::Status(tonic::Status::internal("scripted backup failure")),
        )),
        TeardownCase::DeleteDefersToSuspendPublication => Some((
            "WorkerApi/DeleteSandbox",
            ScriptedReply::Status(
                pplx_space_sbx_mgr_client::suspend_publication_pending_status(
                    "scripted suspend publication pending",
                ),
            ),
        )),
        TeardownCase::DeleteRefusesRetainedOnlyCopy => Some((
            "WorkerApi/DeleteSandbox",
            ScriptedReply::Status(
                pplx_space_sbx_mgr_client::retained_filesystem_only_copy_status(
                    "scripted retained filesystem",
                ),
            ),
        )),
        TeardownCase::DeleteNotAdmittedWithinWaitBudget
        | TeardownCase::DeleteAdmissionUnconfirmed => {
            Some(("WorkerApi/DeleteSandbox", ScriptedReply::Hang))
        }
    };
    let state_reply = match case {
        TeardownCase::DeleteAdmissionUnconfirmed => Some((
            "WorkerApi/SandboxState",
            ScriptedReply::Status(tonic::Status::unavailable("scripted state failure")),
        )),
        TeardownCase::DeleteReplyLostWithMissingRow => Some((
            "WorkerApi/SandboxState",
            ScriptedReply::message(&pplx_space_sbx_mgr_client::proto::StateResponse {
                sandboxes: Vec::new(),
                missing_ids: vec![sandbox_id.to_string()],
            }),
        )),
        _ => None,
    };
    let worker = start_scripted_worker(ScriptedWorkerConfig::new(
        reply.into_iter().chain(state_reply),
    ))
    .await?;
    worker
        .sim
        .ensure_default_running(&sandbox_id.to_string())
        .await?;
    let (client, log) = teardown_kube_client();
    let mut substrate = substrate_with_store_client_proxy_port_and_pod(
        db.pool.clone(),
        client,
        worker.port,
        Some(sandbox_pod(
            pod_name,
            "teardown-uid",
            sandbox_id,
            1,
            "Running",
            Some(pod_ip),
        )),
    );
    if matches!(
        case,
        TeardownCase::RetireWorkerUnreachable | TeardownCase::DeleteWorkerUnreachable
    ) {
        // The TEST-NET dial never connects. Where the host silently drops the
        // SYN, this budget ends it, and the bound below proves the substrate's
        // budget rather than the production constant is the one teardown
        // uses. Where the host answers `ENETUNREACH`, the dial fails at once
        // and the bound holds trivially.
        substrate.budgets.teardown_worker_connect = Duration::from_millis(300);
    }
    substrate.budgets.teardown_node_delete_wait = Duration::from_millis(300);

    let started = Instant::now();
    let outcome = match case {
        TeardownCase::RetireWorkerUnreachable
        | TeardownCase::RetireStopFails
        | TeardownCase::RetireBackupFails => retire(&substrate, sandbox_id).await.map(|_| ()),
        TeardownCase::DeleteDefersToSuspendPublication
        | TeardownCase::DeleteWorkerUnreachable
        | TeardownCase::DeleteFailsBeforeAdmission
        | TeardownCase::DeleteReplyLostWithMissingRow
        | TeardownCase::DeleteRefusesRetainedOnlyCopy
        | TeardownCase::DeleteNotAdmittedWithinWaitBudget
        | TeardownCase::DeleteAdmissionUnconfirmed => substrate.delete_execution(sandbox_id).await,
    };

    match (case, &outcome) {
        (
            TeardownCase::RetireWorkerUnreachable
            | TeardownCase::RetireStopFails
            | TeardownCase::RetireBackupFails,
            Err(SubstrateError::Failed { .. }),
        )
        | (
            TeardownCase::DeleteDefersToSuspendPublication,
            Err(SubstrateError::SuspendInFlight { .. }),
        )
        | (
            TeardownCase::DeleteNotAdmittedWithinWaitBudget
            | TeardownCase::DeleteWorkerUnreachable
            | TeardownCase::DeleteFailsBeforeAdmission
            | TeardownCase::DeleteReplyLostWithMissingRow
            | TeardownCase::DeleteAdmissionUnconfirmed,
            Err(SubstrateError::NodeDeleteNotAdmitted { .. }),
        )
        | (
            TeardownCase::DeleteRefusesRetainedOnlyCopy,
            Err(SubstrateError::RetainedFilesystemOnlyCopy { .. }),
        ) => {}
        (case, outcome) => panic!("{case:?}: unexpected teardown outcome {outcome:?}"),
    }
    if let TeardownCase::RetireWorkerUnreachable = case {
        assert!(
            started.elapsed() < POD_WORKER_CONNECT_TIMEOUT,
            "the substrate's teardown connect budget, not the production one, must end the dial"
        );
    }
    assert!(
        requests_matching(&log, &Method::DELETE).is_empty(),
        "{case:?}: the pod must not be deleted"
    );
    assert_eq!(
        active_execution_count(&db.pool, sandbox_id).await?,
        1,
        "{case:?}: the execution must stay tracked for retry"
    );
    Ok(())
}

/// A dead VM can take its pod's network namespace with it while its node
/// still answers: a runtime crash, or a quarantined sandbox an operator then
/// discarded. A delete whose pod worker is unreachable reaches the same
/// sbx-mgr through the node-api of the execution's node, so the delete is
/// admitted and the teardown finishes instead of retrying it unadmitted. A
/// node-reported address kubelet has not published is confirmed the same way.
#[tokio::test(flavor = "current_thread")]
async fn a_delete_reaches_the_node_api_when_its_pod_worker_is_gone() -> TestResult {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    for published in [true, false] {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let sandbox_id = SandboxId::new();
        let pod_name = "space-sbx-teardown-node-route-g1";
        let pod_uid = "teardown-node-route-uid";
        insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
        // The execution names its node, and its pod sits at an address
        // nothing answers on.
        insert_execution(
            &db.pool,
            sandbox_id,
            ExecutionSeed::running(pod_name, pod_uid),
        )
        .await?;
        let worker = start_scripted_worker(ScriptedWorkerConfig::new(std::iter::empty())).await?;
        if published {
            worker
                .sim
                .ensure_default_running(&sandbox_id.to_string())
                .await?;
        } else {
            let mut record = pplx_space_node_api_sim::SandboxRecord::new_creating(
                sandbox_id.to_string(),
                "seed".into(),
                "fc".into(),
                "root".into(),
                None,
                false,
            )
            .with_allocation(1, pod_uid, UNDIALED_POD_IP);
            record.status = "running".into();
            worker.sim.insert_new(record).await?;
        }
        let pod = sandbox_pod(
            pod_name,
            pod_uid,
            sandbox_id,
            1,
            "Running",
            published.then_some(UNDIALED_POD_IP),
        );
        let pod_json = serde_json::to_value(&pod)?;
        let (client, log) = scripted_kube_client(move |request| match request.method {
            Method::DELETE => kube_status(StatusCode::OK, "Success"),
            Method::GET => KubeReply::Json(StatusCode::OK, pod_json.clone()),
            _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
        });
        let mut substrate = substrate_with_store_client_proxy_port_and_pods(
            db.pool.clone(),
            client,
            DEFAULT_SANDBOX_PROXY_PORT,
            vec![pod, super::hydration_and_suspend::node_api_pod(worker.port)],
        );
        // Only the node-api pod's advertised port reaches the worker.
        substrate.k8s.node_api_port = 1;
        substrate.budgets.teardown_worker_connect = Duration::from_millis(300);
        substrate.budgets.teardown_node_delete_wait = Duration::from_millis(300);

        substrate.delete_execution(sandbox_id).await?;

        assert_eq!(
            worker.received("WorkerApi/DeleteSandbox").len(),
            1,
            "published={published}: the delete reached sbx-mgr through the node-api"
        );
        assert_eq!(
            requests_matching(&log, &Method::DELETE).len(),
            1,
            "published={published}: the admitted delete removes the pod"
        );
        assert_eq!(
            active_execution_count(&db.pool, sandbox_id).await?,
            0,
            "published={published}: the admitted delete releases the execution"
        );
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum BestEffortNodeFailure {
    /// Admission committed, but the node's reply was lost.
    DeleteFails,
    /// The durable executor has accepted cleanup without waiting for it.
    DeleteAcknowledged,
    /// Delete's node-local delete never answers within the teardown's wait
    /// budget after sbx-mgr admitted it, as a node still freeing a killed
    /// guest's memory does.
    DeleteOutlastsWaitBudget,
    /// Retire's stopped-disk backup is moot: the node has no sandbox row.
    RetireBackupMoot,
}

/// A node-side step that is best-effort for the teardown mode does not block
/// it: the pod is deleted and tracking released.
#[rstest::rstest]
#[case::delete_fails(BestEffortNodeFailure::DeleteFails)]
#[case::delete_acknowledged(BestEffortNodeFailure::DeleteAcknowledged)]
#[case::delete_outlasts_wait_budget(BestEffortNodeFailure::DeleteOutlastsWaitBudget)]
#[case::retire_backup_moot(BestEffortNodeFailure::RetireBackupMoot)]
#[tokio::test(flavor = "current_thread")]
async fn teardown_continues_past_a_best_effort_node_failure(
    #[case] failure: BestEffortNodeFailure,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-teardown-continue-g1";
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            pod_ip: Some("127.0.0.1"),
            ..ExecutionSeed::running(pod_name, "teardown-continue-uid")
        },
    )
    .await?;
    let (failed_method, reply) = match failure {
        BestEffortNodeFailure::DeleteAcknowledged => (
            "WorkerApi/DeleteSandbox",
            ScriptedReply::message(&pplx_space_sbx_mgr_client::proto::DeleteResponse {
                deleted_ids: vec![sandbox_id.to_string()],
            }),
        ),
        BestEffortNodeFailure::DeleteFails => (
            "WorkerApi/DeleteSandbox",
            ScriptedReply::Status(tonic::Status::internal("scripted delete failure")),
        ),
        BestEffortNodeFailure::DeleteOutlastsWaitBudget => {
            ("WorkerApi/DeleteSandbox", ScriptedReply::Hang)
        }
        BestEffortNodeFailure::RetireBackupMoot => (
            "WorkerApi/EnqueueSandboxArtifactBackup",
            ScriptedReply::Status(tonic::Status::not_found("scripted no sandbox")),
        ),
    };
    // sbx-mgr moved the row to `deleting` when it admitted the delete.
    let admitted = (
        "WorkerApi/SandboxState",
        ScriptedReply::message(&pplx_space_sbx_mgr_client::proto::StateResponse {
            sandboxes: vec![pplx_space_sbx_mgr_client::proto::SandboxInfo {
                sandbox_id: sandbox_id.to_string(),
                lifecycle: Some(
                    pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Deleting as i32,
                ),
                ..Default::default()
            }],
            missing_ids: Vec::new(),
        }),
    );
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([
        (failed_method, reply),
        admitted,
    ]))
    .await?;
    worker
        .sim
        .ensure_default_running(&sandbox_id.to_string())
        .await?;
    let (client, log) = teardown_kube_client();
    let mut substrate = substrate_with_store_client_proxy_port_and_pod(
        db.pool.clone(),
        client,
        worker.port,
        Some(sandbox_pod(
            pod_name,
            "teardown-continue-uid",
            sandbox_id,
            1,
            "Running",
            Some("127.0.0.1"),
        )),
    );

    let node_delete_wait = Duration::from_millis(300);
    substrate.budgets.teardown_node_delete_wait = node_delete_wait;

    let started = Instant::now();
    match failure {
        BestEffortNodeFailure::DeleteFails
        | BestEffortNodeFailure::DeleteOutlastsWaitBudget
        | BestEffortNodeFailure::DeleteAcknowledged => {
            substrate.delete_execution(sandbox_id).await?
        }
        BestEffortNodeFailure::RetireBackupMoot => assert_eq!(
            retire(&substrate, sandbox_id).await?,
            RetireExecutionOutcome::Retired
        ),
    }

    assert!(
        !worker.received(failed_method).is_empty(),
        "{failure:?}: the failing step must have run"
    );
    if matches!(failure, BestEffortNodeFailure::DeleteAcknowledged) {
        use prost::Message;
        let calls = worker.received("WorkerApi/DeleteSandbox");
        let request = pplx_space_sbx_mgr_client::proto::DeleteRequest::decode(calls[0].clone())?;
        assert!(
            !request.blocking,
            "teardown must request admission, not cleanup completion"
        );
        assert!(
            worker.received("WorkerApi/SandboxState").is_empty(),
            "an acknowledged delete needs no recovery probe"
        );
    }
    if let BestEffortNodeFailure::DeleteOutlastsWaitBudget = failure {
        // The substrate's wait budget, not the node RPC timeout, ends the
        // wait, so the teardown frees its dispatcher slot.
        assert!(
            started.elapsed() < crate::controllers::substrate::NODE_RPC_TIMEOUT,
            "the teardown wait budget must end the node-local delete wait"
        );
        assert!(
            started.elapsed() >= node_delete_wait,
            "the teardown must wait the budget for the node-local delete"
        );
    }
    let deletes = requests_matching(&log, &Method::DELETE);
    assert!(
        deletes
            .iter()
            .any(|request| request.path == pod_path(pod_name)),
        "{failure:?}: the tracked pod must be deleted: {deletes:?}"
    );
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
    Ok(())
}

/// An apiserver fault while resolving the runtime is not "no runtime": the
/// teardown fails before deleting anything.
#[tokio::test(flavor = "current_thread")]
async fn teardown_propagates_an_apiserver_fault_while_resolving_the_runtime() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "deleting").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed::running("space-sbx-teardown-fault-g1", "teardown-fault-uid"),
    )
    .await?;
    // Not in the reflector, and the authoritative read is refused.
    let (client, log) = scripted_kube_client(|_| kube_status(StatusCode::FORBIDDEN, "Forbidden"));
    let substrate = substrate_with_store_and_client(db.pool.clone(), client);

    let outcome = substrate.delete_execution(sandbox_id).await;

    assert!(
        matches!(outcome, Err(SubstrateError::Failed { .. })),
        "{outcome:?}"
    );
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
    Ok(())
}

/// The shape the sweeper's lifecycle-only revert leaves with abandoned-restore
/// retirement disabled, the default until every routing replica refuses to
/// route to a `restoring` sandbox: the restore's execution still active. A
/// restore pod that came up after the sweeper's live-pod check may then have
/// served a user request through a replica without that guard. The cleanup
/// that follows the revert retires under the candidate's fence, which sees the
/// pod at a newer resourceVersion and refuses: the pod and its execution are
/// kept, so the sweeper puts the row back to `restoring` rather than losing
/// what the pod served. (That the revert leaves this shape with retirement
/// disabled is pinned in the sweeper's own store tests.)
#[tokio::test(flavor = "current_thread")]
async fn without_retirement_the_sweeper_cleanup_keeps_a_restore_pod_that_came_up_after_its_check()
-> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-late-serve-g1";
    insert_test_sandbox_row(&db.pool, sandbox_id, "suspended").await?;
    // What the lifecycle-only revert left: the restore's execution still
    // active and the row still placed.
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed::running(pod_name, "late-serve-uid"),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET placement = 'on_node' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    // The pod bound and came up after the check: a newer resourceVersion.
    let (client, log) = scripted_kube_client(move |request| match request.method {
        Method::DELETE => kube_status(StatusCode::OK, "Success"),
        _ => {
            let mut pod = (*sandbox_pod_on_node(pod_name, WORKER_NODE, 1, "Running")).clone();
            pod.metadata.uid = Some("late-serve-uid".to_string());
            pod.metadata.resource_version = Some("2".to_string());
            pod_reply(&pod)
        }
    });
    let substrate = substrate_with_store_and_client(db.pool.clone(), client);
    let observed = PodIdentityFence::new(PodName::parse(pod_name)?)
        .with_recorded(RecordedExecution::Read {
            pod_uid: Some(PodUid::parse("late-serve-uid")?),
            route_activation_id: None,
        })
        .with_generation(1)
        .with_pod_uid(PodUid::parse("late-serve-uid")?)
        .with_resource_version(PodResourceVersion::parse("1")?);

    let outcome = substrate
        .retire_execution(RetireExecutionRequest::fenced(sandbox_id, observed))
        .await?;

    assert!(
        matches!(outcome, RetireExecutionOutcome::PodIdentityChanged { .. }),
        "the cleanup must refuse a pod that came up after the check: {outcome:?}"
    );
    assert!(
        requests_matching(&log, &Method::DELETE).is_empty(),
        "a pod that may have served a request must not be deleted"
    );
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
    Ok(())
}

/// The transient-lifecycle sweeper reverts an aged `restoring` row by
/// retiring its execution as `replaced` in the revert's own transaction, and
/// only after checking the candidate's live pod. A restore pod that binds and
/// comes up after that check is the abandoned restore's leftover: the cleanup
/// that follows deletes it rather than letting it recover, the row stays
/// `suspended`, and restore still selects the durable pre-restore snapshot
/// the revert proved.
#[tokio::test(flavor = "current_thread")]
async fn sweeper_revert_cleanup_deletes_a_restore_pod_that_bound_after_its_check() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-late-bind-g1";
    let source_uri = "s3://space-test/pre-restore?region=us-east-1";
    insert_test_sandbox_row(&db.pool, sandbox_id, "suspended").await?;
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, timestamp, org_id)
         VALUES ($1, $2, 'full', 'ready', NOW() - INTERVAL '10 minutes',
                 '00000000-0000-0000-0000-000000000001')"
    ))
    .bind(Uuid::now_v7())
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, $2, org_id FROM snapshots WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .bind(source_uri)
    .execute(&db.pool)
    .await?;
    // What the sweeper's revert left: its execution retired as an abandoned
    // restore, the row still reading as placed from when the pod bound, and
    // the placement clock the bind moved past the snapshot cleared.
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            state: "replaced",
            ..ExecutionSeed::running(pod_name, "late-bind-uid")
        },
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET placement = 'on_node',
                placement_changed_at = NULL
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    // The live pod has moved on since the candidate observed it: it bound
    // and is Running at a newer resourceVersion.
    let (client, log) = scripted_kube_client(move |request| match request.method {
        Method::DELETE => kube_status(StatusCode::OK, "Success"),
        _ => {
            let mut pod = (*sandbox_pod_on_node(pod_name, WORKER_NODE, 1, "Running")).clone();
            pod.metadata.uid = Some("late-bind-uid".to_string());
            pod.metadata.resource_version = Some("2".to_string());
            pod_reply(&pod)
        }
    });
    let substrate = substrate_with_store_and_client(db.pool.clone(), client);
    let observed = PodIdentityFence::new(PodName::parse(pod_name)?)
        .with_recorded(RecordedExecution::Read {
            pod_uid: Some(PodUid::parse("late-bind-uid")?),
            route_activation_id: None,
        })
        .with_generation(1)
        .with_pod_uid(PodUid::parse("late-bind-uid")?)
        .with_resource_version(PodResourceVersion::parse("1")?);

    let outcome = substrate
        .retire_execution(RetireExecutionRequest::fenced(sandbox_id, observed))
        .await?;

    assert_eq!(outcome, RetireExecutionOutcome::Retired);
    let deletes = requests_matching(&log, &Method::DELETE);
    assert!(
        deletes
            .iter()
            .any(|request| request.path == pod_path(pod_name)),
        "the late-bound restore pod must be deleted: {deletes:?}"
    );
    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "suspended");
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");
    assert_eq!(sandbox.placement, "unplaced");
    assert_eq!(
        substrate
            .store
            .selected_suspend_restore_storage_uri(
                &sandbox,
                RestoreSnapshotChoice::SourceNodeOrFresh
            )
            .await?
            .as_deref(),
        Some(source_uri),
        "the next wake must restore from the durable pre-restore snapshot"
    );
    Ok(())
}

/// Regression: `cleanup_failed_create_pod` sends a UID-preconditioned `DELETE`
/// for the pod `create_execution` just created. Accepted (`200`) and already
/// absent (`404`) deletes retire execution tracking and preserve retryable
/// `Unavailable`; `409 Conflict` (`PreconditionFailed`) means a replacement pod
/// with another UID now occupies `pod_name`, so cleanup keeps the execution row
/// `active = TRUE` (releasing `activation_attempt_id`), demotes `Unavailable`
/// to `Failed`, and prevents `delete_failed_create_if_unclaimed` from deleting
/// the `sandboxes` row under the live replacement pod.
#[rstest::rstest]
#[case::deleted_200(StatusCode::OK, "OK", true)]
#[case::not_found_404(StatusCode::NOT_FOUND, "NotFound", true)]
#[case::precondition_failed_409(StatusCode::CONFLICT, "Conflict", false)]
#[tokio::test(flavor = "current_thread")]
async fn cleanup_failed_create_pod_fences_delete_by_created_pod_uid(
    #[case] delete_status: StatusCode,
    #[case] delete_reason: &'static str,
    #[case] cleanup_accepted: bool,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
    let expected_delete_path = pod_path(&pod_name);
    let (client, log) = scripted_kube_client(move |request| match request.method {
        Method::POST => {
            let mut created =
                sandbox_pod(&pod_name, "created-uid-1", sandbox_id, 1, "Pending", None);
            created.spec.as_mut().unwrap().node_name = Some("uncached-worker".to_string());
            pod_reply(&created)
        }
        Method::GET if request.path == "/api/v1/nodes/uncached-worker" => {
            kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
        }
        Method::DELETE if request.path == expected_delete_path => {
            if delete_status == StatusCode::OK {
                let deleting =
                    sandbox_pod(&pod_name, "created-uid-1", sandbox_id, 1, "Pending", None);
                pod_reply(&deleting)
            } else {
                kube_status(delete_status, delete_reason)
            }
        }
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let substrate = substrate_with_store_and_client(db.pool.clone(), client);
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();

    let Err(err) = substrate
        .create_execution(inputs.create_request(sandbox_id, &template_ref))
        .await
    else {
        panic!("throttled cold Node GET must trigger cleanup_failed_create_pod");
    };
    if cleanup_accepted {
        assert!(
            matches!(err, SubstrateError::Unavailable { .. }),
            "accepted/404 UID-fenced DELETE must preserve retryable Unavailable: {err:?}"
        );
    } else {
        assert!(
            matches!(err, SubstrateError::Failed { .. }),
            "409 PreconditionFailed on UID-fenced DELETE must demote Unavailable to Failed: {err:?}"
        );
    }

    let deletes = requests_matching(&log, &Method::DELETE);
    let [delete_req] = deletes.as_slice() else {
        panic!("expected one UID-preconditioned DELETE, got {deletes:?}");
    };
    assert_eq!(
        delete_req
            .body
            .as_ref()
            .and_then(|b| b.pointer("/preconditions/uid"))
            .and_then(serde_json::Value::as_str),
        Some("created-uid-1"),
        "cleanup DELETE must carry preconditions.uid for the created pod: {delete_req:?}"
    );
    let row: Option<(bool, Option<uuid::Uuid>)> = sqlx::query_as(sql!(
        "SELECT active, activation_attempt_id
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox_id)
    .fetch_optional(&db.pool)
    .await?;
    let mut tx = db.pool.begin().await?;
    let deleted_sandbox =
        pplx_space_sandbox_store::create::delete_failed_create_if_unclaimed(&mut *tx, sandbox_id)
            .await?;
    tx.commit().await?;
    if cleanup_accepted {
        assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
        assert!(
            deleted_sandbox,
            "retired failed-create execution must allow sandbox row cleanup"
        );
    } else {
        assert_eq!(
            row,
            Some((true, None)),
            "409 cleanup conflict must keep execution row active while releasing activation_attempt_id"
        );
        assert!(
            !deleted_sandbox,
            "active replacement execution must block delete_failed_create_if_unclaimed"
        );
    }
    Ok(())
}

/// Regression: `existing_suspend_restore_annotations` verifies `execution.pod_uid`
/// and `execution-generation`, refusing restore annotations on a stale
/// predecessor pod while accepting the matching execution's pod on fallback GET.
#[rstest::rstest]
#[case::rejects_mismatched_uid_across_cache_and_get(false)]
#[case::bypasses_stale_cached_uid_for_matching_apiserver_pod(true)]
#[tokio::test(flavor = "current_thread")]
async fn existing_suspend_restore_annotations_verifies_execution_pod_uid(
    #[case] apiserver_matches: bool,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "restoring").await?;
    let pod_name = K8sStore::execution_pod_name(sandbox_id, 2);
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 2,
            pod_name: &pod_name,
            pod_uid: Some("restore-uid-2"),
            pod_ip: None,
            k8s_node_name: None,
            state: "creating",
        },
    )
    .await?;

    let annotated_pod = |uid: &str, uri: &str| {
        let mut pod = sandbox_pod(&pod_name, uid, sandbox_id, 2, "Pending", None);
        pod.metadata
            .annotations
            .get_or_insert_with(Default::default)
            .insert(
                pplx_space_sandbox_pod::SANDBOX_SUSPEND_RESTORE_STORAGE_URI_ANNOTATION.to_string(),
                uri.to_string(),
            );
        pod
    };
    let stale_cached = annotated_pod("stale-uid-1", "s3://restore-bucket/stale?region=us-east-1");
    let get_pod = if apiserver_matches {
        annotated_pod(
            "restore-uid-2",
            "s3://restore-bucket/fresh?region=us-east-1",
        )
    } else {
        annotated_pod("stale-uid-1", "s3://restore-bucket/stale?region=us-east-1")
    };
    let expected_get_path = pod_path(&pod_name);
    let (client, _log) = scripted_kube_client(move |request| match request.method {
        Method::GET if request.path == expected_get_path => pod_reply(&get_pod),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let mut substrate = substrate_with_inventory_caches_and_pool(
        vec![stale_cached],
        vec![cached_worker_node()],
        db.pool.clone(),
    );
    substrate.k8s.client = client;
    substrate.budgets.reflector_wait = std::time::Duration::from_millis(10);

    let plan = substrate
        .existing_suspend_restore_annotations(sandbox_id)
        .await?;
    if apiserver_matches {
        assert_eq!(
            plan.and_then(|p| p.storage_uri).as_deref(),
            Some("s3://restore-bucket/fresh?region=us-east-1")
        );
    } else {
        assert!(
            plan.is_none(),
            "mismatched pod UID must not supply suspend-restore annotations"
        );
    }
    Ok(())
}

/// Regression: `completed_execution_binding` rejects an `PodIp` resolved from a
/// newer generation when the active execution moved after `execution` was read.
#[tokio::test(flavor = "current_thread")]
async fn completed_execution_binding_rejects_generation_mismatch_after_resolution() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    let gen1_pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
    let gen2_pod_name = K8sStore::execution_pod_name(sandbox_id, 2);
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_name: &gen1_pod_name,
            pod_uid: Some("gen1-uid"),
            pod_ip: None,
            k8s_node_name: Some(WORKER_NODE),
            state: "created",
        },
    )
    .await?;
    let mut substrate = substrate_with_inventory_caches_and_pool(
        vec![sandbox_pod(
            &gen2_pod_name,
            "gen2-uid",
            sandbox_id,
            2,
            "Running",
            Some(UNDIALED_POD_IP),
        )],
        vec![cached_worker_node()],
        db.pool.clone(),
    );
    substrate.k8s.client =
        scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest")).0;
    let stale_execution = substrate
        .store
        .active_execution_status(sandbox_id)
        .await?
        .expect("generation 1 active row");

    // Advance active execution to generation 2 before `completed_execution_binding` resolves.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 2,
            pod_name: &gen2_pod_name,
            pod_uid: Some("gen2-uid"),
            pod_ip: Some(UNDIALED_POD_IP),
            k8s_node_name: Some(WORKER_NODE),
            state: "running",
        },
    )
    .await?;

    let err = substrate
        .completed_execution_binding(sandbox_id, &stale_execution, None)
        .await
        .expect_err("generation mismatch during IP resolution must fail closed");
    assert!(
        matches!(err, SubstrateError::Unavailable { ref message } if message.contains("changed while resolving")),
        "expected Unavailable on generation mismatch, got {err:?}"
    );
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SettledOnlyProductionCaller {
    UnfencedDelete,
    CompletedWakeBinding,
}

/// Unfenced destructive teardown (`delete_execution`) and completed legacy wake
/// binding (`completed_execution_binding`) must wait out `reflector_wait` and
/// verify via a bounded `GET` when a healthy reflector still holds a lagging
/// `Pending` snapshot, rather than treating the cached `Pending` pod as proof
/// that no runtime is reachable.
#[rstest::rstest]
#[case::unfenced_delete(SettledOnlyProductionCaller::UnfencedDelete)]
#[case::completed_wake_binding(SettledOnlyProductionCaller::CompletedWakeBinding)]
#[tokio::test(flavor = "current_thread")]
async fn settled_only_callers_bypass_cached_pending_pod_in_production_wiring(
    #[case] caller: SettledOnlyProductionCaller,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let lifecycle = match caller {
        SettledOnlyProductionCaller::UnfencedDelete => "deleting",
        SettledOnlyProductionCaller::CompletedWakeBinding => "started",
    };
    insert_test_sandbox_row(&db.pool, sandbox_id, lifecycle).await?;
    let pod_name = format!("space-sbx-{sandbox_id}-g1");
    let pod_uid = "settled-caller-uid";
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_name: &pod_name,
            pod_uid: Some(pod_uid),
            pod_ip: None,
            k8s_node_name: Some(WORKER_NODE),
            state: "running",
        },
    )
    .await?;

    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    worker
        .sim
        .ensure_default_running(&sandbox_id.to_string())
        .await?;
    let expected_pod_path = pod_path(&pod_name);
    let running_pod = sandbox_pod(
        &pod_name,
        pod_uid,
        sandbox_id,
        1,
        "Running",
        Some("127.0.0.1"),
    );
    let (client, log) = scripted_kube_client(move |req| match req.method {
        Method::GET if req.path == expected_pod_path => pod_reply(&running_pod),
        Method::DELETE if req.path == expected_pod_path => kube_status(StatusCode::OK, "Success"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let cached_pending = sandbox_pod(&pod_name, pod_uid, sandbox_id, 1, "Pending", None);
    let mut substrate = substrate_with_store_client_proxy_port_and_pod(
        db.pool.clone(),
        client,
        worker.port,
        Some(cached_pending),
    );
    substrate.budgets.reflector_wait = Duration::from_millis(20);

    match caller {
        SettledOnlyProductionCaller::UnfencedDelete => {
            substrate.delete_execution(sandbox_id).await?;
            assert!(
                !worker.received("WorkerApi/DeleteSandbox").is_empty(),
                "unfenced delete must bypass lagging cached Pending pod and dial WorkerApi/DeleteSandbox"
            );
            assert_eq!(requests_matching(&log, &Method::DELETE).len(), 1);
        }
        SettledOnlyProductionCaller::CompletedWakeBinding => {
            let execution = substrate
                .store
                .active_execution_status(sandbox_id)
                .await?
                .expect("active execution row");
            let binding = substrate
                .completed_execution_binding(sandbox_id, &execution, None)
                .await
                .expect("completed_execution_binding must bypass lagging cached Pending pod via uncached GET");
            assert_eq!(binding.execution_generation, 1);
        }
    }
    assert_eq!(requests_matching(&log, &Method::GET).len(), 1);
    Ok(())
}

pub(super) fn cached_worker_node() -> k8s_openapi::api::core::v1::Node {
    k8s_openapi::api::core::v1::Node {
        metadata: kube::api::ObjectMeta {
            name: Some(WORKER_NODE.to_string()),
            uid: Some(format!("{WORKER_NODE}-uid")),
            ..Default::default()
        },
        status: Some(k8s_openapi::api::core::v1::NodeStatus {
            addresses: Some(vec![k8s_openapi::api::core::v1::NodeAddress {
                type_: "InternalIP".to_string(),
                address: "127.0.0.1".to_string(),
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}
