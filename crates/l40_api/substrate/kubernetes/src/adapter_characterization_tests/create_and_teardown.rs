//! Refusal and failure arms of `create_execution` and `teardown_execution`.

use axum::http::{Method, StatusCode};
use pplx_space_node_api_sim::{ScriptedReply, ScriptedWorkerConfig, start_scripted_worker};

use super::super::test_fixtures::{
    KubeLog, KubeReply, kube_status, pod_path, pod_reply, requests_matching, scripted_kube_client,
};
use super::super::test_fixtures::{
    node_with_network_slots, sandbox_pod_on_node, substrate_with_inventory_caches_and_pool,
    substrate_with_store_and_client, substrate_with_store_client_proxy_port_and_pod,
    substrate_with_store_client_proxy_port_and_pods,
};
use super::*;
use pplx_space_k8s_ids::{PodName, PodResourceVersion, PodUid};
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
use pplx_space_substrate::{PodIdentityFence, RecordedExecution};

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
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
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
    let executions = debug_reads::executions(&db.pool, sandbox_id).await?.len();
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
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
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
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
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
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let override_policy = NetworkPolicyV1::allow_all();
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET network_policy_override_json = $1, network_policy_generation = 2
          WHERE id = $2"
    ))
    .bind(
        has_override
            .then(|| serde_json::to_value(&override_policy))
            .transpose()?,
    )
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    // The pod is recorded, then refused, so the create stops at the POST.
    let (client, log) = scripted_kube_client(|request| match request.method {
        Method::POST => kube_status(StatusCode::FORBIDDEN, "Forbidden"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let substrate = substrate_with_store_and_client(db.pool.clone(), client);
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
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
    super::super::tests::environment_placement::seed_template(pool).await?;
    pplx_space_template_release_store::removal::delete_releases_of_template(pool, "seed").await?;
    pplx_space_template_release_store::registration::insert_release(
        &mut *pool.acquire().await?,
        "seed",
        "fc",
        "sha256:seed",
        None,
        Some(&serde_json::to_value(
            super::super::tests::environment_placement::execution(Some(E1))?,
        )?),
    )
    .await?
    .ok_or("the release conflicted")?;
    let (client, log) = scripted_kube_client(|request| match request.method {
        Method::POST => kube_status(StatusCode::FORBIDDEN, "Forbidden"),
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let mut substrate = substrate_with_store_and_client(pool.clone(), client);
    substrate.k8s.environment_placement =
        pplx_space_substrate_placement::environment_placement::EnvironmentPlacementGate::On;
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
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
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
    insert_unplaced_k8s_sandbox(&db.pool, source, "suspended").await?;
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    let source_uri = "s3://synthetic-bucket/fork-source?region=us-east-1";
    let mut tx = db.pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(
        &mut *tx,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            source,
            pplx_space_snapshot_model::SnapshotKind::Full,
            pplx_space_snapshot_model::SnapshotState::Ready,
            OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(source_uri)?,
        )
        .with_execution_metadata(
            pplx_space_execution_spec::SnapshotExecutionMetadata::new(
                super::super::tests::environment_placement::execution(Some(E0))?,
            )?,
        ),
    )
    .await?;
    tx.commit().await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the snapshot was already registered".into());
    }
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "creating").await?;
    let (substrate, log) = gated_create_fixture(&db.pool).await?;
    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let snapshot_id = snapshot_id.to_string();

    let _ = substrate
        .create_execution(CreateExecutionRequest {
            restore_from: Some(pplx_space_substrate::SnapshotRef {
                snapshot_id: &snapshot_id,
                storage_uri: Some(source_uri),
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

async fn retire(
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
    /// The execution records the address its node reported, which kubelet
    /// hasn't published yet, and neither the address nor the node's node-api
    /// answers, so the runtime can't be confirmed.
    DeleteNodeReportedAddressUnconfirmed,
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
#[case::delete_node_reported_address_unconfirmed(
    TeardownCase::DeleteNodeReportedAddressUnconfirmed
)]
#[tokio::test(flavor = "current_thread")]
async fn teardown_keeps_execution_tracked_when_the_node_cannot_finish(
    #[case] case: TeardownCase,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-teardown-g1";
    // The unreachable case's worker sits at an address nothing answers on;
    // every other case dials the scripted worker.
    let pod_ip = match case {
        TeardownCase::RetireWorkerUnreachable
        | TeardownCase::DeleteWorkerUnreachable
        | TeardownCase::DeleteNodeReportedAddressUnconfirmed => UNDIALED_POD_IP,
        _ => "127.0.0.1",
    };
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "started").await?;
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
        TeardownCase::RetireWorkerUnreachable
        | TeardownCase::DeleteWorkerUnreachable
        | TeardownCase::DeleteNodeReportedAddressUnconfirmed => None,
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
    // The node-reported case's pod has no published IP, and the execution's
    // node has no node-api in the reflector, so neither route reaches a worker.
    let pod = match case {
        TeardownCase::DeleteNodeReportedAddressUnconfirmed => Some(sandbox_pod(
            pod_name,
            "teardown-uid",
            sandbox_id,
            1,
            "Running",
            None,
        )),
        _ => Some(sandbox_pod(
            pod_name,
            "teardown-uid",
            sandbox_id,
            1,
            "Running",
            Some(pod_ip),
        )),
    };
    let (client, log) = match case {
        // The apiserver agrees with the reflector: the pod is there, unpublished.
        TeardownCase::DeleteNodeReportedAddressUnconfirmed => {
            let pod_json = serde_json::to_value(pod.as_ref().expect("node-reported pod"))?;
            scripted_kube_client(move |request| match request.method {
                Method::DELETE => kube_status(StatusCode::OK, "Success"),
                Method::GET => KubeReply::Json(StatusCode::OK, pod_json.clone()),
                _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
            })
        }
        _ => teardown_kube_client(),
    };
    let mut substrate =
        substrate_with_store_client_proxy_port_and_pod(db.pool.clone(), client, worker.port, pod);
    if matches!(
        case,
        TeardownCase::RetireWorkerUnreachable
            | TeardownCase::DeleteWorkerUnreachable
            | TeardownCase::DeleteNodeReportedAddressUnconfirmed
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
        | TeardownCase::DeleteAdmissionUnconfirmed
        | TeardownCase::DeleteNodeReportedAddressUnconfirmed => {
            substrate.delete_execution(sandbox_id).await
        }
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
            | TeardownCase::DeleteAdmissionUnconfirmed
            | TeardownCase::DeleteNodeReportedAddressUnconfirmed,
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
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    for published in [true, false] {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let sandbox_id = SandboxId::new();
        let pod_name = "space-sbx-teardown-node-route-g1";
        let pod_uid = "teardown-node-route-uid";
        insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "started").await?;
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
        let (m_sbx, m_name) = (SandboxId::new(), "space-sbx-teardown-mismatch-g1");
        insert_unplaced_k8s_sandbox(&db.pool, m_sbx, "deleting").await?;
        let mut m_seed = ExecutionSeed::running(m_name, pod_uid);
        if !published {
            m_seed.k8s_node_name = Some("worker-other");
        }
        insert_execution(&db.pool, m_sbx, m_seed).await?;
        let mut m_pod = sandbox_pod(
            m_name,
            pod_uid,
            m_sbx,
            1,
            "Running",
            published.then_some(UNDIALED_POD_IP),
        );
        if published {
            m_pod.spec.get_or_insert_with(Default::default).node_name = Some("worker-other".into());
        }
        let m_json = serde_json::to_value(&m_pod)?;
        let (f_client, _) = scripted_kube_client(move |req| match req.method {
            Method::GET => KubeReply::Json(StatusCode::OK, m_json.clone()),
            _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
        });
        let pods = vec![
            m_pod,
            super::hydration_and_suspend::node_api_pod(worker.port),
        ];
        let mut f_sub = substrate_with_store_client_proxy_port_and_pods(
            db.pool.clone(),
            f_client,
            DEFAULT_SANDBOX_PROXY_PORT,
            pods,
        );
        (
            f_sub.k8s.node_api_port,
            f_sub.budgets.teardown_worker_connect,
        ) = (1, Duration::from_millis(50));
        let err = f_sub.delete_execution(m_sbx).await.unwrap_err();
        assert!(matches!(err, SubstrateError::NodeDeleteNotAdmitted { .. }));
        assert_eq!(worker.received("WorkerApi/DeleteSandbox").len(), 1);
        assert_eq!(active_execution_count(&db.pool, m_sbx).await?, 1);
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
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-teardown-continue-g1";
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "started").await?;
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
            started.elapsed() < pplx_space_substrate::NODE_RPC_TIMEOUT,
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
/// teardown fails before deleting anything, as not admitted, so the cluster
/// delete keeps the row and retries instead of dropping it with the pod still
/// running.
#[tokio::test(flavor = "current_thread")]
async fn teardown_propagates_an_apiserver_fault_while_resolving_the_runtime() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "deleting").await?;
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
        matches!(outcome, Err(SubstrateError::NodeDeleteNotAdmitted { .. })),
        "{outcome:?}"
    );
    assert!(requests_matching(&log, &Method::DELETE).is_empty());
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
    Ok(())
}

/// Claim a user restore of the `suspended` row, as the wake that brought up
/// the restore pod did.
async fn claim_user_restore(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    pplx_space_sandbox_store::restore_lease::claim_user_restore(
        pool,
        sandbox_id,
        60,
        Uuid::now_v7(),
        60,
        None,
    )
    .await?
    .ok_or("the restore claim lost")?;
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
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "suspended").await?;
    claim_user_restore(&db.pool, sandbox_id).await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed::running(pod_name, "late-serve-uid"),
    )
    .await?;
    // What the lifecycle-only revert leaves: the restore's execution still
    // active and the row still placed.
    let mut revert = db.pool.begin().await?;
    pplx_space_sandbox_store::restore_lease::revert_restore_claim_lifecycle(
        &mut *revert,
        sandbox_id,
    )
    .await?;
    revert.commit().await?;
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
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "suspended").await?;
    let mut tx = db.pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(
        &mut *tx,
        &pplx_space_snapshot_store::NewSnapshot::new(
            pplx_space_snapshot_model::SnapshotId::new(),
            sandbox_id,
            pplx_space_snapshot_model::SnapshotKind::Full,
            pplx_space_snapshot_model::SnapshotState::Ready,
            OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(source_uri)?,
        ),
    )
    .await?;
    tx.commit().await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the snapshot was already registered".into());
    }
    claim_user_restore(&db.pool, sandbox_id).await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed::running(pod_name, "late-bind-uid"),
    )
    .await?;
    // What the revert leaves here: its execution retired as an abandoned
    // restore, the row still placed (the sweeper's own retiring revert
    // also unplaces it), and the placement clock cleared.
    let mut revert = db.pool.begin().await?;
    let retired =
        pplx_space_sandbox_store::k8s_executions::transient_sweeper::retire_reverted_restore_execution(
            &mut *revert,
            sandbox_id,
            pod_name,
            Some(1),
            None,
            Some("late-bind-uid"),
            None,
        )
        .await?;
    if !retired {
        return Err("no restore execution to retire".into());
    }
    pplx_space_sandbox_store::restore_lease::revert_restore_claim_clearing_placement_clock(
        &mut *revert,
        sandbox_id,
    )
    .await?;
    revert.commit().await?;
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
    let sandbox = pplx_space_substrate::fetch_sandbox(&db.pool, sandbox_id)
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

#[tokio::test(flavor = "current_thread")]
async fn delete_execution_fenced_steps_aside_for_successor_attempt_and_releases_claim_on_not_admitted()
-> TestResult {
    use pplx_space_postgres_pool::Db;
    use pplx_space_sandbox_model::{
        SandboxActivationAttemptId as AttId, SandboxTransitionTargetState as TgtState,
    };
    use pplx_space_sandbox_store::{
        create::{self as c, CreateRollbackClaimSlot as Slot, CreateRollbackFence},
        k8s_executions::activation_fence as af,
    };

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let (dbh, pool_ref) = (Db::from(db.pool.clone()), &db.pool);
    let db_ref = &dbh;
    let seed_pod = |pod_name: &'static str, uid: &'static str, activation_attempt_id| async move {
        let sid = SandboxId::new();
        insert_unplaced_k8s_sandbox(pool_ref, sid, "creating").await?;
        insert_execution(pool_ref, sid, ExecutionSeed::running(pod_name, uid)).await?;
        let created_at = pplx_space_sandbox_store::get(pool_ref, sid)
            .await?
            .expect("row")
            .created_at;
        let f = CreateRollbackFence {
            created_at,
            active_node_id: None,
            restore_lease_token: None,
            execution_generation: Some(1),
            activation_attempt_id,
            only_failed: false,
        };
        pplx_space_db_test_fixtures::TestDbResult::Ok((sid, f))
    };
    use crate::{CreateRollbackTeardownLock as Lock, ReleasedAttemptProof as Proof};
    type KS = KubernetesSubstrate;
    type F = CreateRollbackFence;
    async fn refused(d: &Db, s: &KS, id: SandboxId, f: F) -> TestResult {
        let mut tx = d.begin().await?;
        let out = s
            .lock_owned_create_rollback_teardown_in(&mut tx, id, f, Proof::Unconfirmed)
            .await?;
        assert!(matches!(out, Lock::Disowned));
        tx.rollback().await?;
        Ok(())
    }
    let rel_att = |id, a| af::release_finished_attempt(pool_ref, id, 1, a);
    macro_rules! td {
        ($s:expr, $id:expr, $rf:expr, $sl:expr) => {
            $s.teardown_create_rollback_execution($id, $rf, $sl)
        };
    }

    let pod_name = "space-sbx-fenced-create-g1";
    let (att_old, att_new) = (AttId::new(), AttId::new());
    let (sid, fence) = seed_pod(pod_name, "fenced-create-uid", Some(att_old)).await?;
    let mut tx = db.pool.begin().await?;
    let c1 =
        af::claim_attempt_adopting_legacy_route(&mut *tx, sid, 1, att_old, "started", 60).await?;
    let p1 = af::publish_acknowledged_legacy_route(&mut *tx, sid, 1, att_old, "fenced-create-uid")
        .await?;
    let c2 =
        af::claim_attempt_with_published_route(&mut *tx, sid, 1, att_new, "started", 60).await?;
    assert!(c1.is_some() && p1.is_some() && c2.is_some());
    tx.commit().await?;

    let sub = substrate_with_store(db.pool.clone());
    refused(db_ref, &sub, sid, fence).await?;
    assert_eq!(rel_att(sid, att_new).await?, 1);
    let probe_sup = {
        let mut tx = dbh.begin().await?;
        let out = sub
            .lock_owned_create_rollback_teardown_in(&mut tx, sid, fence, Proof::Unconfirmed)
            .await?;
        tx.rollback().await?;
        match out {
            Lock::ConfirmReleasedAttempt(p) => p,
            other => panic!("expected ConfirmReleasedAttempt, got {other:?}"),
        }
    };
    let recorded = RecordedExecution::Read {
        pod_uid: Some(PodUid::parse("fenced-create-uid")?),
        route_activation_id: Some(att_old),
    };
    let id_att = pplx_space_substrate::ExecutionIdentity {
        pod_name: PodName::parse(pod_name)?,
        generation: Some(1),
        activation_attempt_id: Some(att_old),
        recorded,
        pod: pplx_space_substrate::ObservedPod::Unobserved,
    };
    let forgot = sub
        .store
        .forget_fenced_pod_tracking(sid, &id_att, crate::store::PlacementClock::Bump)
        .await?;
    assert!(!forgot);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET route_activation_id = NULL WHERE sandbox_id = $1"
    ))
    .bind(sid.as_uuid())
    .execute(&db.pool)
    .await?;
    refused(db_ref, &sub, sid, fence).await?;
    assert_eq!(active_execution_count(&db.pool, sid).await?, 1);

    let (sid_own, f_own) =
        seed_pod("space-sbx-fenced-own-g1", "fenced-own-uid", Some(att_old)).await?;
    let mut tx_own = db.pool.begin().await?;
    let o1 =
        af::claim_attempt_adopting_legacy_route(&mut *tx_own, sid_own, 1, att_old, "started", 60)
            .await?;
    let o2 =
        af::publish_acknowledged_legacy_route(&mut *tx_own, sid_own, 1, att_old, "fenced-own-uid")
            .await?;
    assert!(o1.is_some() && o2.is_some());
    tx_own.commit().await?;
    let mut c_own_tx = dbh.begin().await?;
    let c_own = c::claim_failed_create_for_delete(&mut c_own_tx, sid_own, f_own, None)
        .await?
        .expect("claim");
    let own_lk = sub
        .lock_owned_create_rollback_teardown_in(&mut c_own_tx, sid_own, f_own, Proof::Unconfirmed)
        .await?;
    assert!(matches!(own_lk, Lock::Owned(_)));
    c_own_tx.commit().await?;
    assert_eq!(rel_att(sid_own, att_old).await?, 0);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET activation_attempt_id = NULL, pod_ip = '127.0.0.1' WHERE sandbox_id = $1"
    ))
    .bind(sid_own.as_uuid())
    .execute(&db.pool)
    .await?;
    let probe_own = {
        let mut s_tx = dbh.begin().await?;
        let s_cl =
            c::claim_failed_create_for_delete(&mut s_tx, sid_own, f_own, Some(c_own)).await?;
        let p_lk = sub
            .lock_owned_create_rollback_teardown_in(&mut s_tx, sid_own, f_own, Proof::PriorClaim)
            .await?;
        let u_lk = sub
            .lock_owned_create_rollback_teardown_in(&mut s_tx, sid_own, f_own, Proof::Unconfirmed)
            .await?;
        assert!(s_cl.is_some() && matches!(p_lk, Lock::Owned(_)));
        s_tx.rollback().await?;
        match u_lk {
            Lock::ConfirmReleasedAttempt(p) => p,
            other => panic!("expected ConfirmReleasedAttempt, got {other:?}"),
        }
    };

    let pod_na_name = "space-sbx-fenced-not-admitted-g1";
    let (sid_na, f_na) = seed_pod(pod_na_name, "fenced-na-uid", None).await?;
    let mk_pod_na = |ip| sandbox_pod(pod_na_name, "fenced-na-uid", sid_na, 1, "Running", ip);
    let pod_na = mk_pod_na(None);
    let pod_na_json = serde_json::to_value(&pod_na)?;
    let (client_na, _) = scripted_kube_client(move |req| match req.method {
        Method::GET => KubeReply::Json(StatusCode::OK, pod_na_json.clone()),
        _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
    });
    let ms100 = Duration::from_millis(100);
    let mk_sub_with = |cl, port, pod| {
        let mut s =
            substrate_with_store_client_proxy_port_and_pod(db.pool.clone(), cl, port, Some(pod));
        s.budgets.teardown_worker_connect = ms100;
        s.budgets.teardown_node_delete_wait = ms100;
        s
    };
    let sub_na = mk_sub_with(client_na, 9, pod_na);

    let mut claim_tx = dbh.begin().await?;
    let cl_na = c::claim_failed_create_for_delete(&mut claim_tx, sid_na, f_na, None)
        .await?
        .expect("claim");
    let Lock::Owned(rf_na) = sub_na
        .lock_owned_create_rollback_teardown_in(&mut claim_tx, sid_na, f_na, Proof::Unconfirmed)
        .await?
    else {
        panic!("expected Owned");
    };
    claim_tx.commit().await?;

    let assign_err = sub_na
        .store
        .assign_activation_attempt(sid_na, 1, AttId::new(), TgtState::Started)
        .await;
    let sweep_slot = Slot::new();
    let empty_out = td!(sub_na, sid_na, &RetireFence::NoExecution, Some(&sweep_slot)).await?;
    let is_pic = matches!(empty_out, RetireExecutionOutcome::PodIdentityChanged { .. });
    let unmut = !sweep_slot.are_pods_deleted() && !sweep_slot.blocks_claim_release();
    assert!(is_pic && unmut && sweep_slot.cancel_if_undispatched());
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET pod_ip = '127.0.0.1' WHERE sandbox_id = $1"
    ))
    .bind(sid_na.as_uuid())
    .execute(&db.pool)
    .await?;
    let td_err = td!(sub_na, sid_na, &rf_na, None).await;
    assert!(matches!(assign_err, Err(SubstrateError::Conflict { .. })));
    assert!(matches!(
        td_err,
        Err(SubstrateError::NodeDeleteNotAdmitted { .. })
    ));

    let mut rel_tx = dbh.begin().await?;
    let rel_out =
        c::restore_failed_create_from_deleting(&mut rel_tx, sid_na, f_na, cl_na, false, true)
            .await?;
    assert_eq!(rel_out, c::RestoreRollbackClaimOutcome::Restored);
    rel_tx.commit().await?;

    if pplx_space_node_api_sim::enter_sim_worker_process() {
        use pplx_space_sbx_mgr_client::proto::{SandboxInfo, StateResponse, TransitionReceipt};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering::SeqCst},
        };
        let pod_own = sandbox_pod(
            "space-sbx-fenced-own-g1",
            "fenced-own-uid",
            sid_own,
            1,
            "Running",
            Some("127.0.0.1"),
        );
        let pod_own_json = serde_json::to_value(&pod_own)?;
        let (own_client, _) = scripted_kube_client(move |req| match req.method {
            Method::GET if req.path.ends_with("space-sbx-fenced-own-g1") => {
                KubeReply::Json(StatusCode::OK, pod_own_json.clone())
            }
            _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
        });
        let mk_state = |id: SandboxId, att: AttId| {
            ScriptedReply::message(&StateResponse {
                sandboxes: vec![SandboxInfo {
                    sandbox_id: id.to_string(),
                    transition_receipt: Some(TransitionReceipt {
                        kind: "activation_completed".into(),
                        execution_generation: 1,
                        activation_attempt_id: Some(att.to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
                missing_ids: Vec::new(),
            })
        };
        let state_seq = ScriptedReply::Sequence(Arc::from([
            mk_state(sid_own, att_old),
            mk_state(sid_own, att_new),
            mk_state(sid, att_old),
        ]));
        let w_probe = start_scripted_worker(ScriptedWorkerConfig::new([(
            "WorkerApi/SandboxState",
            state_seq,
        )]))
        .await?;
        let sub_pr = mk_sub_with(own_client.clone(), w_probe.port, pod_own.clone());
        assert!(
            sub_pr
                .confirm_released_create_attempt_unreplaced(sid_own, &probe_own)
                .await?
        );
        assert!(
            !sub_pr
                .confirm_released_create_attempt_unreplaced(sid_own, &probe_own)
                .await?
        );
        assert!(
            !sub_pr
                .confirm_released_create_attempt_unreplaced(sid_own, &probe_own)
                .await?
        );
        assert!(
            !sub_pr
                .confirm_released_create_attempt_unreplaced(sid, &probe_sup)
                .await?
        );
        let sub_pr_dead = mk_sub_with(own_client, 9, pod_own);
        assert!(matches!(
            sub_pr_dead
                .confirm_released_create_attempt_unreplaced(sid_own, &probe_own)
                .await,
            Err(SubstrateError::NodeDeleteNotAdmitted { .. })
        ));
        let mut r_tx = dbh.begin().await?;
        let r_ok = sub
            .lock_owned_create_rollback_teardown_in(
                &mut r_tx,
                sid_own,
                f_own,
                Proof::WorkerReceiptAt(probe_own.observed_updated_at()),
            )
            .await?;
        assert!(matches!(r_ok, Lock::Owned(_)));
        r_tx.rollback().await?;
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET updated_at = updated_at + INTERVAL '1 millisecond' WHERE sandbox_id = $1"
        ))
        .bind(sid_own.as_uuid())
        .execute(&db.pool)
        .await?;
        let mut r_stale_tx = dbh.begin().await?;
        let r_stale = sub
            .lock_owned_create_rollback_teardown_in(
                &mut r_stale_tx,
                sid_own,
                f_own,
                Proof::WorkerReceiptAt(probe_own.observed_updated_at()),
            )
            .await?;
        assert!(matches!(r_stale, Lock::ConfirmReleasedAttempt(_)));
        r_stale_tx.rollback().await?;

        let worker = start_scripted_worker(ScriptedWorkerConfig::new(std::iter::empty())).await?;
        worker
            .sim
            .ensure_default_running(&sid_na.to_string())
            .await?;
        let pod_with_ip = mk_pod_na(Some("127.0.0.1"));
        let pod_ip_json = serde_json::to_value(&pod_with_ip)?;
        let mk_flag = || Arc::new(AtomicBool::new(false));
        let (del_ok, pod_gone) = (mk_flag(), mk_flag());
        let (del_ok_k, pod_gone_k) = (Arc::clone(&del_ok), Arc::clone(&pod_gone));
        let (conflict_client, _) = scripted_kube_client(move |req| match req.method {
            Method::GET if !pod_gone_k.load(SeqCst) => {
                KubeReply::Json(StatusCode::OK, pod_ip_json.clone())
            }
            Method::DELETE if del_ok_k.load(SeqCst) => {
                pod_gone_k.store(true, SeqCst);
                kube_status(StatusCode::OK, "Success")
            }
            Method::DELETE => kube_status(StatusCode::CONFLICT, "Conflict"),
            _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
        });
        let sub_adm = mk_sub_with(conflict_client.clone(), worker.port, pod_with_ip.clone());
        let mut tx = dbh.begin().await?;
        let Lock::Owned(rf) = sub_adm
            .lock_owned_create_rollback_teardown_in(&mut tx, sid_na, f_na, Proof::Unconfirmed)
            .await?
        else {
            panic!("expected Owned");
        };
        tx.rollback().await?;
        let slot = Slot::new();
        let out = td!(sub_adm, sid_na, &rf, Some(&slot)).await?;
        let stopped = pplx_space_substrate::TeardownProgress::RuntimeStopped;
        let out_stopped = matches!(out, RetireExecutionOutcome::PodIdentityChanged { progress, .. } if progress == stopped);
        let st = (
            slot.is_worker_delete_admitted(),
            slot.blocks_claim_release(),
            slot.are_pods_deleted(),
            slot.is_teardown_confirmed(),
        );
        assert!(out_stopped && st == (true, true, false, false) && !pod_gone.load(SeqCst));
        del_ok.store(true, SeqCst);
        let sub_dead = mk_sub_with(conflict_client, 9, pod_with_ip);
        assert_eq!(
            td!(sub_dead, sid_na, &rf, Some(&slot)).await?,
            RetireExecutionOutcome::Retired
        );
        let gone_live = crate::fetch_sandbox_pod_uncached(&sub_dead.k8s, pod_na_name)
            .await?
            .is_none();
        assert!(slot.is_teardown_confirmed() && pod_gone.load(SeqCst) && gone_live);
    }

    for active in [true, false] {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET generation = 2, active = $2 WHERE sandbox_id = $1"
        ))
        .bind(sid_na.as_uuid())
        .bind(active)
        .execute(&db.pool)
        .await?;
        refused(db_ref, &sub_na, sid_na, f_na).await?;
    }
    Ok(())
}
