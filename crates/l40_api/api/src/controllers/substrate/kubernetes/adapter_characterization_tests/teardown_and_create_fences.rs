//! Execution-fence regressions for unbound pod teardown (`unbound_pod_fence`)
//! and failed-create / post-readiness placement cleanup.

use std::sync::Arc;

use axum::http::{Method, StatusCode};

use super::super::scripted_test_doubles::{
    KubeReply, ScriptedReply, ScriptedWorkerConfig, kube_status, pod_path, pod_reply,
    requests_matching, scripted_kube_client, scripted_kube_client_async, start_scripted_worker,
};
use super::super::tests::{
    insert_test_sandbox_row, node_api_pod_on_node, substrate_with_inventory_caches_and_pool,
};
use super::create_and_teardown::{cached_worker_node, retire};
use super::*;

/// Regression: when unfenced teardown observes a `NoReachableRuntime` pod, its
/// pod delete carries both `preconditions.uid` and `preconditions.resourceVersion`,
/// and revalidates `NoRuntimeNodeCheck` before deleting:
/// - when kube-scheduler binds that same pod UID concurrently (`409 Conflict`
///   on `resourceVersion`) and `podIP` is assigned, worker stop + artifact
///   backup run *before* the second pod `DELETE` retires the execution;
/// - when the bound pod still has no `podIP` on `PodStatus` (`WithoutIp*`),
///   Pass 2 probes `node-api` (`SandboxState`): if `node-api` reports a live
///   runtime for `(pod_name, pod_uid, generation)`, teardown stops + backs up
///   the runtime before deleting the pod; otherwise Pass 2 deletes fenced on
///   `(uid, rv-bound-2)` and defers on a second `409 Conflict`;
/// - when an unreachable node's `Node` object recovers its `InternalIP` before
///   the Pass-1 pod `DELETE`, `revalidate_no_runtime_pod_fence` switches to
///   live worker teardown before deleting the pod; if the node stays `404` and
///   Pass-1 `DELETE` hits `409 Conflict`, Pass 2 re-resolves cleanly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BoundSameUidCase {
    WithIp,
    WithoutIpFencedDeleteSucceeds,
    WithoutIpSecondConflictDefers,
    WithoutIpNodeReportedRuntimeStopsBeforeDelete,
    WithoutIpPredecessorSuspendedDeletesPodOnRetireAndWorkerOnDelete,
    UnreachableNodeUidConflictReresolves,
    UnreachableNodeRecoveredBeforeDelete,
    UnreachableNodeRecoveredDuringThrottledDeleteRetry,
    UnreachableNodeRecoveredWithDbOnlyIpProbesWorker,
    UnreachableNodeExistsWithoutInternalIpDefers,
    UnreachableNodeGetThrottledDefers,
}

#[rstest::rstest]
#[case::bound_with_ip(BoundSameUidCase::WithIp)]
#[case::bound_without_ip_fenced_delete(BoundSameUidCase::WithoutIpFencedDeleteSucceeds)]
#[case::bound_without_ip_second_conflict(BoundSameUidCase::WithoutIpSecondConflictDefers)]
#[case::bound_without_ip_node_reported_runtime(
    BoundSameUidCase::WithoutIpNodeReportedRuntimeStopsBeforeDelete
)]
#[case::bound_without_ip_predecessor_suspended(
    BoundSameUidCase::WithoutIpPredecessorSuspendedDeletesPodOnRetireAndWorkerOnDelete
)]
#[case::unreachable_node_uid_conflict_reresolves(
    BoundSameUidCase::UnreachableNodeUidConflictReresolves
)]
#[case::unreachable_node_recovered_before_delete(
    BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
)]
#[case::unreachable_node_recovered_during_throttled_delete_retry(
    BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry
)]
#[case::unreachable_node_recovered_with_db_only_ip_probes_worker(
    BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
)]
#[case::unreachable_node_exists_without_internal_ip_defers(
    BoundSameUidCase::UnreachableNodeExistsWithoutInternalIpDefers
)]
#[case::unreachable_node_get_throttled_defers(BoundSameUidCase::UnreachableNodeGetThrottledDefers)]
#[tokio::test(flavor = "current_thread")]
async fn retire_execution_reresolves_when_unbound_unschedulable_pod_binds_same_uid(
    #[case] case: BoundSameUidCase,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let target_generation = if matches!(
        case,
        BoundSameUidCase::WithoutIpPredecessorSuspendedDeletesPodOnRetireAndWorkerOnDelete
    ) {
        2
    } else {
        1
    };
    let pod_name = if target_generation == 2 {
        "space-sbx-retire-bind-race-g2"
    } else {
        "space-sbx-retire-bind-race-g1"
    };
    let pod_uid = "retire-bind-race-uid-1";
    let replacement_uid = "retire-bind-race-uid-2";
    let seeded_db_pod_ip = matches!(
        case,
        BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
    )
    .then_some("10.244.0.99");
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: target_generation,
            pod_name,
            pod_uid: Some(pod_uid),
            pod_ip: seeded_db_pod_ip,
            k8s_node_name: None,
            state: "running",
        },
    )
    .await?;

    let bound_pod_ip = matches!(
        case,
        BoundSameUidCase::WithIp | BoundSameUidCase::UnreachableNodeUidConflictReresolves
    )
    .then_some("127.0.0.1");
    let unreachable_node_case = matches!(
        case,
        BoundSameUidCase::UnreachableNodeUidConflictReresolves
            | BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
            | BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry
            | BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
            | BoundSameUidCase::UnreachableNodeExistsWithoutInternalIpDefers
            | BoundSameUidCase::UnreachableNodeGetThrottledDefers
    );
    let initial_cached_pod = if unreachable_node_case {
        let published_ip = match case {
            BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
            | BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry => {
                Some("127.0.0.1")
            }
            BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker => None,
            _ => Some("10.244.0.99"),
        };
        let mut vanished_node_pod = sandbox_pod(
            pod_name,
            pod_uid,
            sandbox_id,
            target_generation,
            "Running",
            published_ip,
        );
        vanished_node_pod.metadata.resource_version = Some("rv-vanished-1".to_string());
        vanished_node_pod.spec.as_mut().unwrap().node_name = Some("vanished-node".to_string());
        vanished_node_pod
    } else {
        let mut unbound = sandbox_pod(
            pod_name,
            pod_uid,
            sandbox_id,
            target_generation,
            "Pending",
            None,
        );
        unbound.metadata.resource_version = Some("rv-unbound-1".to_string());
        unbound.spec.as_mut().unwrap().node_name = None;
        unbound.status.as_mut().unwrap().conditions =
            Some(vec![k8s_openapi::api::core::v1::PodCondition {
                type_: "PodScheduled".to_string(),
                status: "False".to_string(),
                reason: Some("Unschedulable".to_string()),
                message: Some("0/1 nodes available".to_string()),
                ..Default::default()
            }]);
        unbound
    };

    let worker_cfg = match case {
        BoundSameUidCase::WithoutIpFencedDeleteSucceeds
        | BoundSameUidCase::WithoutIpSecondConflictDefers => ScriptedWorkerConfig::new([(
            "WorkerApi/SandboxState",
            ScriptedReply::message(&pplx_space_sbx_mgr_client::proto::StateResponse {
                sandboxes: Vec::new(),
                missing_ids: vec![sandbox_id.to_string()],
            }),
        )]),
        BoundSameUidCase::WithoutIpPredecessorSuspendedDeletesPodOnRetireAndWorkerOnDelete => {
            ScriptedWorkerConfig::new([(
                "WorkerApi/SandboxState",
                ScriptedReply::message(&pplx_space_sbx_mgr_client::proto::StateResponse {
                    sandboxes: vec![pplx_space_sbx_mgr_client::proto::SandboxInfo {
                        sandbox_id: sandbox_id.to_string(),
                        lifecycle: Some(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Suspended
                                as i32,
                        ),
                        pod_uid: Some("predecessor-g1-uid".to_string()),
                        execution_generation: Some(1),
                        ..Default::default()
                    }],
                    missing_ids: Vec::new(),
                }),
            )])
        }
        BoundSameUidCase::WithoutIpNodeReportedRuntimeStopsBeforeDelete
        | BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker => {
            ScriptedWorkerConfig::new([(
                "WorkerApi/SandboxState",
                ScriptedReply::message(&pplx_space_sbx_mgr_client::proto::StateResponse {
                    sandboxes: vec![pplx_space_sbx_mgr_client::proto::SandboxInfo {
                        sandbox_id: sandbox_id.to_string(),
                        lifecycle: Some(
                            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Started as i32,
                        ),
                        pod_uid: Some(pod_uid.to_string()),
                        execution_generation: Some(1),
                        external_address: Some("127.0.0.1".to_string()),
                        ..Default::default()
                    }],
                    missing_ids: Vec::new(),
                }),
            )])
        }
        BoundSameUidCase::WithIp
        | BoundSameUidCase::UnreachableNodeUidConflictReresolves
        | BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
        | BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry
        | BoundSameUidCase::UnreachableNodeExistsWithoutInternalIpDefers
        | BoundSameUidCase::UnreachableNodeGetThrottledDefers => ScriptedWorkerConfig::new([]),
    };
    let worker = Arc::new(start_scripted_worker(worker_cfg).await?);
    if matches!(
        case,
        BoundSameUidCase::WithIp
            | BoundSameUidCase::WithoutIpNodeReportedRuntimeStopsBeforeDelete
            | BoundSameUidCase::WithoutIpPredecessorSuspendedDeletesPodOnRetireAndWorkerOnDelete
            | BoundSameUidCase::UnreachableNodeUidConflictReresolves
            | BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
            | BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry
            | BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
    ) {
        worker
            .sim
            .ensure_default_running(&sandbox_id.to_string())
            .await?;
    }

    let node_gets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let node_gets_cl = Arc::clone(&node_gets);
    let delete_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let delete_calls_for_get = Arc::clone(&delete_calls);
    let delete_calls_cl = Arc::clone(&delete_calls);
    let worker_for_del = Arc::clone(&worker);
    let expected_pod_path = pod_path(pod_name);
    let initial_for_get = initial_cached_pod.clone();
    let recovered_vanished_node = {
        let mut node = cached_worker_node();
        node.metadata.name = Some("vanished-node".to_string());
        node
    };
    let addressless_vanished_node = {
        let mut node = cached_worker_node();
        node.metadata.name = Some("vanished-node".to_string());
        node.status.as_mut().unwrap().addresses = Some(Vec::new());
        node
    };
    let (client, log) = scripted_kube_client(move |request| match request.method {
        Method::GET if request.path == "/api/v1/nodes/vanished-node" && unreachable_node_case => {
            let call_idx = node_gets_cl.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            if case == BoundSameUidCase::UnreachableNodeExistsWithoutInternalIpDefers {
                KubeReply::Json(
                    StatusCode::OK,
                    serde_json::to_value(&addressless_vanished_node).expect("node serializes"),
                )
            } else if case == BoundSameUidCase::UnreachableNodeGetThrottledDefers && call_idx >= 1 {
                kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
            } else if (matches!(
                case,
                BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
                    | BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
            ) && call_idx >= 1)
                || (case == BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry
                    && call_idx >= 2)
            {
                KubeReply::Json(
                    StatusCode::OK,
                    serde_json::to_value(&recovered_vanished_node).expect("node serializes"),
                )
            } else {
                kube_status(StatusCode::NOT_FOUND, "NotFound")
            }
        }
        Method::GET if request.path == expected_pod_path => {
            if delete_calls_for_get.load(std::sync::atomic::Ordering::Acquire) == 0 {
                let mut reread = initial_for_get.clone();
                if unreachable_node_case {
                    // Authoritative re-GET after Node 404 / missing-IP must
                    // supply the `resourceVersion` fenced on Pass-1 DELETE.
                    reread.metadata.resource_version = Some("rv-vanished-2".to_string());
                }
                pod_reply(&reread)
            } else if matches!(case, BoundSameUidCase::UnreachableNodeUidConflictReresolves) {
                let mut replaced = sandbox_pod(
                    pod_name,
                    replacement_uid,
                    sandbox_id,
                    target_generation,
                    "Running",
                    bound_pod_ip,
                );
                replaced.metadata.resource_version = Some("rv-replaced-2".to_string());
                replaced.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
                pod_reply(&replaced)
            } else {
                let phase = if bound_pod_ip.is_some() {
                    "Running"
                } else {
                    "Pending"
                };
                let mut bound = sandbox_pod(
                    pod_name,
                    pod_uid,
                    sandbox_id,
                    target_generation,
                    phase,
                    bound_pod_ip,
                );
                bound.metadata.resource_version = Some("rv-bound-2".to_string());
                bound.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
                pod_reply(&bound)
            }
        }
        Method::DELETE if request.path == expected_pod_path => {
            let call_idx = delete_calls_cl.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            if matches!(
                case,
                BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
                    | BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
            ) {
                if worker_for_del.received("WorkerApi/StopSandbox").is_empty()
                    || worker_for_del
                        .received("WorkerApi/EnqueueSandboxArtifactBackup")
                        .is_empty()
                {
                    return kube_status(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "RecoveredNodeTeardownMustPrecedeFirstDelete",
                    );
                }
                return kube_status(StatusCode::OK, "Success");
            }
            if case == BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry {
                if call_idx == 0 {
                    let uid = request
                        .body
                        .as_ref()
                        .and_then(|b| b.pointer("/preconditions/uid"))
                        .and_then(serde_json::Value::as_str);
                    let rv = request
                        .body
                        .as_ref()
                        .and_then(|b| b.pointer("/preconditions/resourceVersion"))
                        .and_then(serde_json::Value::as_str);
                    if uid != Some(pod_uid) || rv != Some("rv-vanished-2") {
                        return kube_status(StatusCode::CONFLICT, "FirstDeleteFenceMismatch");
                    }
                    return kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests");
                }
                if worker_for_del.received("WorkerApi/StopSandbox").is_empty()
                    || worker_for_del
                        .received("WorkerApi/EnqueueSandboxArtifactBackup")
                        .is_empty()
                {
                    return kube_status(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "RecoveredNodeTeardownMustPrecedeThrottledRetryDelete",
                    );
                }
                return kube_status(StatusCode::OK, "Success");
            }
            if call_idx == 0 {
                kube_status(StatusCode::CONFLICT, "Conflict")
            } else {
                match case {
                    BoundSameUidCase::WithIp
                    | BoundSameUidCase::WithoutIpNodeReportedRuntimeStopsBeforeDelete
                    | BoundSameUidCase::UnreachableNodeUidConflictReresolves => {
                        let expected_uid = if matches!(
                            case,
                            BoundSameUidCase::UnreachableNodeUidConflictReresolves
                        ) {
                            replacement_uid
                        } else {
                            pod_uid
                        };
                        let uid = request
                            .body
                            .as_ref()
                            .and_then(|b| b.pointer("/preconditions/uid"))
                            .and_then(serde_json::Value::as_str);
                        if uid != Some(expected_uid) {
                            kube_status(StatusCode::CONFLICT, "SecondDeleteUidPreconditionMismatch")
                        } else if worker_for_del.received("WorkerApi/StopSandbox").is_empty()
                            || worker_for_del
                                .received("WorkerApi/EnqueueSandboxArtifactBackup")
                                .is_empty()
                        {
                            kube_status(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "WorkerTeardownMustPrecedeSecondDelete",
                            )
                        } else {
                            kube_status(StatusCode::OK, "Success")
                        }
                    }
                    BoundSameUidCase::WithoutIpFencedDeleteSucceeds => {
                        let uid = request
                            .body
                            .as_ref()
                            .and_then(|b| b.pointer("/preconditions/uid"))
                            .and_then(serde_json::Value::as_str);
                        let rv = request
                            .body
                            .as_ref()
                            .and_then(|b| b.pointer("/preconditions/resourceVersion"))
                            .and_then(serde_json::Value::as_str);
                        if uid == Some(pod_uid) && rv == Some("rv-bound-2") {
                            kube_status(StatusCode::OK, "Success")
                        } else {
                            kube_status(StatusCode::CONFLICT, "MissingBoundPreconditions")
                        }
                    }
                    BoundSameUidCase::WithoutIpPredecessorSuspendedDeletesPodOnRetireAndWorkerOnDelete => {
                        let uid = request
                            .body
                            .as_ref()
                            .and_then(|b| b.pointer("/preconditions/uid"))
                            .and_then(serde_json::Value::as_str);
                        if uid == Some(pod_uid) {
                            kube_status(StatusCode::OK, "Success")
                        } else {
                            kube_status(StatusCode::CONFLICT, "MissingUidPrecondition")
                        }
                    }
                    BoundSameUidCase::WithoutIpSecondConflictDefers => {
                        kube_status(StatusCode::CONFLICT, "Conflict")
                    }
                    BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
                    | BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry
                    | BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
                    | BoundSameUidCase::UnreachableNodeExistsWithoutInternalIpDefers
                    | BoundSameUidCase::UnreachableNodeGetThrottledDefers => unreachable!(),
                }
            }
        }
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });

    // Seed `pod_store` with the pre-conflict pod snapshot plus ready
    // `node-api` pods on `WORKER_NODE` and `vanished-node` so `BoundWithoutPodIp`
    // and recovered-`vanished-node` DB-only-IP checks can query
    // `WorkerApi/SandboxState` on `worker.port`.
    let mut node_api = node_api_pod_on_node("space-worker-node-a", WORKER_NODE);
    node_api.status.as_mut().unwrap().pod_ip = Some("127.0.0.1".to_string());
    let mut vanished_node_api = node_api_pod_on_node("space-worker-vanished", "vanished-node");
    vanished_node_api.status.as_mut().unwrap().pod_ip = Some("127.0.0.1".to_string());
    let mut substrate = substrate_with_inventory_caches_and_pool(
        vec![initial_cached_pod, node_api, vanished_node_api],
        vec![cached_worker_node()],
        db.pool.clone(),
    );
    substrate.k8s.client = client;
    substrate.k8s.sandbox_proxy_port = worker.port;
    substrate.k8s.node_api_port = worker.port;
    substrate.budgets.reflector_wait = Duration::ZERO;

    let outcome = retire(&substrate, sandbox_id).await;
    let deletes = requests_matching(&log, &Method::DELETE);
    if matches!(
        case,
        BoundSameUidCase::UnreachableNodeGetThrottledDefers
            | BoundSameUidCase::UnreachableNodeExistsWithoutInternalIpDefers
    ) {
        let err =
            outcome.expect_err("unconfirmed fresh Node check before pod DELETE must defer retire");
        assert!(
            matches!(err, SubstrateError::Unavailable { .. }),
            "expected retryable Unavailable on retire, got {err:?}"
        );
        assert!(
            deletes.is_empty(),
            "unconfirmed Node check must not issue any pod DELETE: {deletes:?}"
        );
        assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);

        node_gets.store(0, std::sync::atomic::Ordering::Release);
        let delete_err = substrate
            .delete_execution(sandbox_id)
            .await
            .expect_err("unconfirmed fresh Node check before pod DELETE must defer cluster delete");
        assert!(
            matches!(delete_err, SubstrateError::NodeDeleteNotAdmitted { .. }),
            "expected NodeDeleteNotAdmitted on delete_execution, got {delete_err:?}"
        );
        assert!(requests_matching(&log, &Method::DELETE).is_empty());
        assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
        return Ok(());
    }
    if matches!(
        case,
        BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
            | BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
    ) {
        assert_eq!(outcome?, RetireExecutionOutcome::Retired);
        assert_eq!(
            deletes.len(),
            1,
            "recovered node must run live worker teardown then a single pod DELETE: {deletes:?}"
        );
        if case == BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker {
            assert!(
                !worker.received("WorkerApi/SandboxState").is_empty(),
                "DB-only NodeReported pod IP must verify runtime via WorkerApi/SandboxState instead of trusting published_pod_ip"
            );
        }
        assert!(!worker.received("WorkerApi/StopSandbox").is_empty());
        assert!(
            !worker
                .received("WorkerApi/EnqueueSandboxArtifactBackup")
                .is_empty()
        );
        assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
        return Ok(());
    }
    if case == BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry {
        assert_eq!(outcome?, RetireExecutionOutcome::Retired);
        assert_eq!(
            deletes.len(),
            2,
            "expected 429 Pass-1 DELETE followed by recovered-node live teardown DELETE: {deletes:?}"
        );
        assert!(!worker.received("WorkerApi/StopSandbox").is_empty());
        assert!(
            !worker
                .received("WorkerApi/EnqueueSandboxArtifactBackup")
                .is_empty()
        );
        assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
        return Ok(());
    }

    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|b| b.pointer("/preconditions/uid"))
            .and_then(serde_json::Value::as_str),
        Some(pod_uid)
    );
    let expected_first_rv = if unreachable_node_case {
        Some("rv-vanished-2")
    } else {
        Some("rv-unbound-1")
    };
    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|b| b.pointer("/preconditions/resourceVersion"))
            .and_then(serde_json::Value::as_str),
        expected_first_rv,
        "Pass 1 DELETE must fence on both uid and resourceVersion"
    );

    match case {
        BoundSameUidCase::WithIp
        | BoundSameUidCase::WithoutIpNodeReportedRuntimeStopsBeforeDelete
        | BoundSameUidCase::UnreachableNodeUidConflictReresolves => {
            let expected_second_uid =
                if matches!(case, BoundSameUidCase::UnreachableNodeUidConflictReresolves) {
                    replacement_uid
                } else {
                    pod_uid
                };
            assert_eq!(outcome?, RetireExecutionOutcome::Retired);
            assert_eq!(
                deletes.len(),
                2,
                "expected fenced Pass-1 DELETE (409) followed by live teardown DELETE: {deletes:?}"
            );
            assert_eq!(
                deletes[1]
                    .body
                    .as_ref()
                    .and_then(|b| b.pointer("/preconditions/uid"))
                    .and_then(serde_json::Value::as_str),
                Some(expected_second_uid),
                "Pass 2 live teardown DELETE must fence on the re-resolved pod UID"
            );
            if case == BoundSameUidCase::WithoutIpNodeReportedRuntimeStopsBeforeDelete {
                assert!(
                    !worker.received("WorkerApi/SandboxState").is_empty(),
                    "bound IP-less pod must probe node-api SandboxState before deleting"
                );
            }
            assert!(
                !worker.received("WorkerApi/StopSandbox").is_empty(),
                "re-resolved bound pod must stop the worker runtime before deletion"
            );
            assert!(
                !worker
                    .received("WorkerApi/EnqueueSandboxArtifactBackup")
                    .is_empty(),
                "re-resolved bound pod must enqueue artifact backup before deletion"
            );
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
        }
        BoundSameUidCase::WithoutIpFencedDeleteSucceeds => {
            assert_eq!(outcome?, RetireExecutionOutcome::Retired);
            assert_eq!(
                deletes.len(),
                2,
                "bound IP-less pod must be deleted fenced on (uid, rv-bound-2) on Pass 2: {deletes:?}"
            );
            assert!(!worker.received("WorkerApi/SandboxState").is_empty());
            assert!(worker.received("WorkerApi/StopSandbox").is_empty());
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
        }
        BoundSameUidCase::WithoutIpPredecessorSuspendedDeletesPodOnRetireAndWorkerOnDelete => {
            assert_eq!(outcome?, RetireExecutionOutcome::Retired);
            assert_eq!(deletes.len(), 2);
            assert!(!worker.received("WorkerApi/SandboxState").is_empty());
            assert!(
                worker.received("WorkerApi/StopSandbox").is_empty(),
                "retiring bound IP-less restore pod must not send StopSandbox against predecessor Suspended state"
            );
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);

            // Re-seed generation 2 and verify `delete_execution` DOES route
            // `DeleteSandbox` to the worker so node-local predecessor artifacts
            // are purged before deleting the bound IP-less pod.
            sqlx::query(sql!(
                "DELETE FROM sandbox_k8s_executions WHERE sandbox_id = $1"
            ))
            .bind(sandbox_id)
            .execute(&db.pool)
            .await?;
            insert_execution(
                &db.pool,
                sandbox_id,
                ExecutionSeed {
                    generation: target_generation,
                    pod_name,
                    pod_uid: Some(pod_uid),
                    pod_ip: None,
                    k8s_node_name: None,
                    state: "running",
                },
            )
            .await?;
            delete_calls.store(0, std::sync::atomic::Ordering::Release);
            substrate.delete_execution(sandbox_id).await?;
            assert!(
                !worker.received("WorkerApi/DeleteSandbox").is_empty(),
                "delete_execution on bound IP-less pod must send DeleteSandbox to clean predecessor artifacts"
            );
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
        }
        BoundSameUidCase::WithoutIpSecondConflictDefers => {
            let err = outcome.expect_err("Pass 2 409 on bound IP-less pod must defer retire");
            assert!(
                matches!(err, SubstrateError::Unavailable { .. }),
                "expected retryable Unavailable on retire, got {err:?}"
            );
            assert_eq!(deletes.len(), 2);
            assert!(!worker.received("WorkerApi/SandboxState").is_empty());
            assert!(worker.received("WorkerApi/StopSandbox").is_empty());
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);

            delete_calls.store(0, std::sync::atomic::Ordering::Release);
            let delete_err = substrate
                .delete_execution(sandbox_id)
                .await
                .expect_err("Pass 2 409 on bound IP-less pod must defer cluster delete");
            assert!(
                matches!(delete_err, SubstrateError::NodeDeleteNotAdmitted { .. }),
                "delete_execution must return NodeDeleteNotAdmitted so lifecycle delete preserves the sandboxes row, got {delete_err:?}"
            );
            assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
        }
        BoundSameUidCase::UnreachableNodeRecoveredBeforeDelete
        | BoundSameUidCase::UnreachableNodeRecoveredDuringThrottledDeleteRetry
        | BoundSameUidCase::UnreachableNodeRecoveredWithDbOnlyIpProbesWorker
        | BoundSameUidCase::UnreachableNodeExistsWithoutInternalIpDefers
        | BoundSameUidCase::UnreachableNodeGetThrottledDefers => unreachable!(),
    }
    Ok(())
}

/// If a same-generation successor pod (`uid-successor`) takes over the active
/// execution row after `unbound_pod_fence`'s `DELETE` of `uid-unbound-1`
/// succeeds, `teardown_execution` must NOT retire the successor's active row
/// and must return retryable `SubstrateError::Unavailable` so teardown retries
/// against the live successor.
#[tokio::test(flavor = "current_thread")]
async fn retire_execution_unbound_pod_delete_preserves_same_generation_successor() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-unbound-successor-g1";
    let pod_uid = "unbound-uid-1";
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_name,
            pod_uid: Some(pod_uid),
            pod_ip: None,
            k8s_node_name: None,
            state: "running",
        },
    )
    .await?;

    let expected_pod_path = pod_path(pod_name);
    let pool_for_del = db.pool.clone();
    let (client, _log) = scripted_kube_client_async(move |request| {
        let pool = pool_for_del.clone();
        let expected_pod_path = expected_pod_path.clone();
        async move {
            match request.method {
                Method::GET if request.path == expected_pod_path => {
                    let mut unbound =
                        sandbox_pod(pod_name, pod_uid, sandbox_id, 1, "Pending", None);
                    unbound.metadata.resource_version = Some("rv-unbound-1".to_string());
                    unbound.spec.as_mut().unwrap().node_name = None;
                    pod_reply(&unbound)
                }
                Method::DELETE if request.path == expected_pod_path => {
                    sqlx::query(sql!(
                        "UPDATE sandbox_k8s_executions
                            SET pod_uid = 'uid-successor',
                                pod_ip = '192.0.2.55'::INET,
                                k8s_node_name = $2,
                                state = 'running'
                          WHERE sandbox_id = $1 AND generation = 1 AND active"
                    ))
                    .bind(sandbox_id)
                    .bind(WORKER_NODE)
                    .execute(&pool)
                    .await
                    .expect("publish concurrent successor pod_uid");
                    kube_status(StatusCode::OK, "Success")
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });

    let mut substrate = substrate_with_inventory_caches_and_pool(
        Vec::new(),
        vec![cached_worker_node()],
        db.pool.clone(),
    );
    substrate.k8s.client = client;
    substrate.budgets.reflector_wait = Duration::ZERO;

    let err = retire(&substrate, sandbox_id)
        .await
        .expect_err("concurrent successor after unbound pod DELETE must return retryable error");
    assert!(
        matches!(err, SubstrateError::Unavailable { .. }),
        "expected retryable Unavailable, got {err:?}"
    );
    let surviving_uid: Option<String> = sqlx::query_scalar(sql!(
        "SELECT pod_uid
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = 1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_optional(&db.pool)
    .await?
    .flatten();
    assert_eq!(
        surviving_uid.as_deref(),
        Some("uid-successor"),
        "unbound pod DELETE cleanup must preserve the active successor execution row"
    );

    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET pod_uid = $2,
                pod_ip = NULL,
                k8s_node_name = NULL,
                state = 'running'
          WHERE sandbox_id = $1 AND generation = 1 AND active"
    ))
    .bind(sandbox_id)
    .bind(pod_uid)
    .execute(&db.pool)
    .await?;
    let delete_err = substrate
        .delete_execution(sandbox_id)
        .await
        .expect_err("concurrent successor during delete_execution must defer cluster delete");
    assert!(
        matches!(delete_err, SubstrateError::NodeDeleteNotAdmitted { .. }),
        "delete_execution must return NodeDeleteNotAdmitted when forget CAS loses to a concurrent successor, got {delete_err:?}"
    );
    Ok(())
}

/// If `watch_until_pod_ip_assigned` aborts because a same-attempt successor
/// (`uid-successor`) replaced `pod_uid` on `(generation, activation_attempt_id)`,
/// `cleanup_failed_create_pod` deletes `created-uid-1` under UID precondition
/// and spares `uid-successor`'s active execution row. (Post-readiness placement
/// fence loss is covered in `create_readiness::create_bounds_stalled_readiness_pod_gets`.)
#[tokio::test(flavor = "current_thread")]
async fn create_execution_cleanup_spares_same_attempt_successor_when_watch_loses_fence()
-> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;

    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    worker
        .sim
        .ensure_default_running(&sandbox_id.to_string())
        .await?;

    let created_pod_uid = "created-uid-1";
    let deleted = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let deleted_for_get = Arc::clone(&deleted);
    let deleted_for_del = Arc::clone(&deleted);
    let pool_for_kube = db.pool.clone();
    let (client, log) = scripted_kube_client_async(move |request| {
        let pool = pool_for_kube.clone();
        let deleted_for_get = Arc::clone(&deleted_for_get);
        let deleted_for_del = Arc::clone(&deleted_for_del);
        async move {
            let expected_pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
            let expected_pod_path = pod_path(&expected_pod_name);
            match request.method {
                Method::POST if request.path == "/api/v1/namespaces/space/pods" => {
                    let mut created = sandbox_pod(
                        &expected_pod_name,
                        created_pod_uid,
                        sandbox_id,
                        1,
                        "Pending",
                        None,
                    );
                    created.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
                    pod_reply(&created)
                }
                Method::GET if request.path == "/api/v1/namespaces/space/pods" => {
                    sqlx::query(sql!(
                        "UPDATE sandbox_k8s_executions
                            SET pod_uid = 'uid-successor',
                                pod_ip = '192.0.2.77'::INET,
                                state = 'running'
                          WHERE sandbox_id = $1 AND generation = 1 AND active"
                    ))
                    .bind(sandbox_id)
                    .execute(&pool)
                    .await
                    .expect("publish same-attempt successor pod_uid");
                    let mut modified = sandbox_pod(
                        &expected_pod_name,
                        created_pod_uid,
                        sandbox_id,
                        1,
                        "Running",
                        Some("127.0.0.1"),
                    );
                    modified.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
                    KubeReply::WatchEvents(vec![serde_json::json!({
                        "type": "MODIFIED",
                        "object": modified,
                    })])
                }
                Method::GET if request.path == expected_pod_path => {
                    if deleted_for_get.load(std::sync::atomic::Ordering::Acquire) {
                        return kube_status(StatusCode::NOT_FOUND, "NotFound");
                    }
                    // Initial `resolve_pod_ip_for_readiness` sees `Pending`
                    // (`podIP = None`) so `wait_for_pod_ip_assignment` enters
                    // `watch_until_pod_ip_assigned`.
                    let mut pending = sandbox_pod(
                        &expected_pod_name,
                        created_pod_uid,
                        sandbox_id,
                        1,
                        "Pending",
                        None,
                    );
                    pending.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
                    pod_reply(&pending)
                }
                Method::DELETE if request.path == expected_pod_path => {
                    deleted_for_del.store(true, std::sync::atomic::Ordering::Release);
                    kube_status(StatusCode::OK, "Success")
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });

    let mut substrate = substrate_with_inventory_caches_and_pool(
        Vec::new(),
        vec![cached_worker_node()],
        db.pool.clone(),
    );
    substrate.k8s.client = client;
    substrate.k8s.sandbox_proxy_port = worker.port;
    substrate.budgets.reflector_wait = Duration::ZERO;

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let outcome = substrate
        .create_execution(inputs.create_request(sandbox_id, &template_ref))
        .await;

    let err = outcome
        .err()
        .expect("create_execution must fail when watch loses execution fence");
    assert!(
        matches!(err, SubstrateError::Failed { .. }),
        "expected SubstrateError::Failed, got {err:?}"
    );

    let deletes = requests_matching(&log, &Method::DELETE);
    assert_eq!(
        deletes.len(),
        1,
        "cleanup must issue exactly one UID-preconditioned DELETE for {created_pod_uid}: {deletes:?}"
    );
    assert_eq!(
        deletes[0]
            .body
            .as_ref()
            .and_then(|b| b.pointer("/preconditions/uid"))
            .and_then(serde_json::Value::as_str),
        Some(created_pod_uid),
        "DELETE must fence on created_pod_uid so a successor pod is never deleted"
    );

    let surviving_uid: Option<String> = sqlx::query_scalar(sql!(
        "SELECT pod_uid
           FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 AND generation = 1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_optional(&db.pool)
    .await?
    .flatten();
    assert_eq!(
        surviving_uid.as_deref(),
        Some("uid-successor"),
        "same-attempt successor row must remain active after failed-create cleanup"
    );

    // A re-materializing row (`pod_uid IS NULL`, `pod_materialized_at IS NOT NULL`)
    // must also survive both `ExplicitPodUid` and `AttemptAndPodUid` cleanup,
    // even when `activation_attempt_id` matches so the `pod_uid` fence is
    // isolated from attempt mismatch.
    let rematerializing_attempt = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET pod_uid = NULL, activation_attempt_id = $2, state = 'creating'
          WHERE sandbox_id = $1 AND generation = 1 AND active"
    ))
    .bind(sandbox_id)
    .bind(rematerializing_attempt)
    .execute(&db.pool)
    .await?;
    assert!(
        !substrate
            .store
            .forget_pod_tracking_if_generation_and_pod_uid(
                sandbox_id,
                1,
                Some(created_pod_uid),
                None,
                super::super::store::PlacementClock::Preserve,
            )
            .await?
    );
    assert!(
        !substrate
            .store
            .forget_pod_tracking_if_generation_attempt_and_pod_uid(
                sandbox_id,
                1,
                rematerializing_attempt,
                created_pod_uid,
            )
            .await?
    );
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
    Ok(())
}

/// Regression: if Pass-1 unfenced `NoReachableRuntime` pod `DELETE` loses its
/// `(uid, resourceVersion)` precondition (`409 Conflict`) while a concurrent
/// generation-2 `creating` activation claims `sandbox_k8s_executions`, Pass 2
/// observes `ResolvePodInstanceError::InFlightExecution { generation: 2 }` and
/// defers teardown (`Unavailable` on `retire_execution`, `NodeDeleteNotAdmitted`
/// on `delete_execution`) without deleting the generation-2 pod or retiring its
/// active execution row.
#[tokio::test(flavor = "current_thread")]
async fn unfenced_teardown_pass2_spares_concurrent_creating_successor_generation() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let gen1_pod_name = "space-sbx-pass2-gen-race-g1";
    let gen2_pod_name = "space-sbx-pass2-gen-race-g2";
    let gen1_uid = "pass2-gen1-uid";
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_name: gen1_pod_name,
            pod_uid: Some(gen1_uid),
            pod_ip: None,
            k8s_node_name: None,
            state: "running",
        },
    )
    .await?;

    let mut unbound = sandbox_pod(gen1_pod_name, gen1_uid, sandbox_id, 1, "Pending", None);
    unbound.metadata.resource_version = Some("rv-gen1-1".to_string());
    unbound.spec.as_mut().unwrap().node_name = None;
    unbound.status.as_mut().unwrap().conditions =
        Some(vec![k8s_openapi::api::core::v1::PodCondition {
            type_: "PodScheduled".to_string(),
            status: "False".to_string(),
            reason: Some("Unschedulable".to_string()),
            message: Some("0/1 nodes available".to_string()),
            ..Default::default()
        }]);
    let expected_gen1_path = pod_path(gen1_pod_name);
    let unbound_for_get = unbound.clone();
    let pool_for_del = db.pool.clone();
    let advanced_to_gen2 = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let advanced_cl = Arc::clone(&advanced_to_gen2);
    let (client, log) = scripted_kube_client_async(move |request| {
        let pool = pool_for_del.clone();
        let expected_gen1_path = expected_gen1_path.clone();
        let unbound_for_get = unbound_for_get.clone();
        let advanced = Arc::clone(&advanced_cl);
        async move {
            if request.method == Method::GET && request.path == expected_gen1_path {
                return pod_reply(&unbound_for_get);
            }
            if request.method == Method::DELETE && request.path == expected_gen1_path {
                if !advanced.swap(true, std::sync::atomic::Ordering::AcqRel) {
                    pplx_space_sandbox_store::k8s_executions::retire::finish_active(
                        &pool, sandbox_id, "retired",
                    )
                    .await
                    .expect("retire generation 1");
                    insert_execution(
                        &pool,
                        sandbox_id,
                        ExecutionSeed {
                            generation: 2,
                            pod_name: gen2_pod_name,
                            pod_uid: None,
                            pod_ip: None,
                            k8s_node_name: None,
                            state: "creating",
                        },
                    )
                    .await
                    .expect("insert active generation 2 creating row");
                }
                return kube_status(StatusCode::CONFLICT, "Conflict");
            }
            kube_status(StatusCode::BAD_REQUEST, "UnexpectedRequest")
        }
    });

    let mut substrate = substrate_with_inventory_caches_and_pool(
        vec![unbound],
        vec![cached_worker_node()],
        db.pool.clone(),
    );
    substrate.k8s.client = client;
    substrate.budgets.reflector_wait = Duration::ZERO;

    let retire_err = retire(&substrate, sandbox_id)
        .await
        .expect_err("Pass 2 seeing generation-2 creating row must defer retire");
    assert!(matches!(retire_err, SubstrateError::Unavailable { .. }));
    let active_gen: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT generation FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_optional(&db.pool)
    .await?;
    assert_eq!(active_gen, Some(2));
    assert!(
        requests_matching(&log, &Method::DELETE)
            .iter()
            .all(|req| req.path != pod_path(gen2_pod_name)),
        "unfenced teardown must never issue DELETE against the generation-2 pod"
    );

    // Reset Pass 1 so `delete_execution` hits the exact same Pass-1 409 -> Pass-2
    // `InFlightExecution { generation: 2 }` transition.
    sqlx::query(sql!(
        "DELETE FROM sandbox_k8s_executions WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_name: gen1_pod_name,
            pod_uid: Some(gen1_uid),
            pod_ip: None,
            k8s_node_name: None,
            state: "running",
        },
    )
    .await?;
    advanced_to_gen2.store(false, std::sync::atomic::Ordering::Release);
    let delete_err = substrate
        .delete_execution(sandbox_id)
        .await
        .expect_err("Pass 2 seeing generation-2 creating row must defer cluster delete");
    assert!(matches!(
        delete_err,
        SubstrateError::NodeDeleteNotAdmitted { .. }
    ));
    let active_gen_after_delete: Option<i64> = sqlx::query_scalar(sql!(
        "SELECT generation FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_optional(&db.pool)
    .await?;
    assert_eq!(active_gen_after_delete, Some(2));
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WatchPollFallbackCase {
    UncachedNodeGet429,
    UnboundUnschedulableRecoversWhenPodBinds,
    MissingNodeInternalIpRecoversOnRetry,
}

#[rstest::rstest]
#[case::uncached_node_get_429(WatchPollFallbackCase::UncachedNodeGet429)]
#[case::unbound_unschedulable_recovers_when_pod_binds(
    WatchPollFallbackCase::UnboundUnschedulableRecoversWhenPodBinds
)]
#[case::missing_node_internal_ip_recovers_on_retry(
    WatchPollFallbackCase::MissingNodeInternalIpRecoversOnRetry
)]
#[tokio::test(flavor = "current_thread")]
async fn create_watch_falls_back_to_polling_on_recoverable_watch_observations(
    #[case] case: WatchPollFallbackCase,
) -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;

    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    worker
        .sim
        .ensure_default_running(&sandbox_id.to_string())
        .await?;

    let uncached_node_name = "node-uncached-watch-fallback";
    let uncached_node_obj = {
        let mut node = cached_worker_node();
        node.metadata.name = Some(uncached_node_name.to_string());
        node
    };
    let ip_less_node_obj = {
        let mut node = uncached_node_obj.clone();
        node.status.as_mut().unwrap().addresses = None;
        node
    };
    let created_pod_uid = "watch-fallback-uid-1";
    let node_gets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let node_gets_cl = Arc::clone(&node_gets);
    let pod_gets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pod_gets_cl = Arc::clone(&pod_gets);
    let (client, _log) = scripted_kube_client(move |request| {
        let expected_pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
        let expected_pod_path = pod_path(&expected_pod_name);
        let expected_node_path = format!("/api/v1/nodes/{uncached_node_name}");
        match request.method {
            Method::POST if request.path == "/api/v1/namespaces/space/pods" => {
                let mut created = sandbox_pod(
                    &expected_pod_name,
                    created_pod_uid,
                    sandbox_id,
                    1,
                    "Pending",
                    None,
                );
                created.spec.as_mut().unwrap().node_name = None;
                pod_reply(&created)
            }
            Method::GET if request.path == "/api/v1/namespaces/space/pods" => {
                let modified = match case {
                    WatchPollFallbackCase::UnboundUnschedulableRecoversWhenPodBinds => {
                        let mut unbound = sandbox_pod(
                            &expected_pod_name,
                            created_pod_uid,
                            sandbox_id,
                            1,
                            "Pending",
                            None,
                        );
                        unbound.spec.as_mut().unwrap().node_name = None;
                        unbound.status.as_mut().unwrap().conditions =
                            Some(vec![k8s_openapi::api::core::v1::PodCondition {
                                type_: "PodScheduled".to_string(),
                                status: "False".to_string(),
                                reason: Some("Unschedulable".to_string()),
                                message: Some("0/1 nodes available".to_string()),
                                ..Default::default()
                            }]);
                        unbound
                    }
                    WatchPollFallbackCase::UncachedNodeGet429
                    | WatchPollFallbackCase::MissingNodeInternalIpRecoversOnRetry => {
                        let mut running = sandbox_pod(
                            &expected_pod_name,
                            created_pod_uid,
                            sandbox_id,
                            1,
                            "Running",
                            Some("127.0.0.1"),
                        );
                        running.spec.as_mut().unwrap().node_name =
                            Some(uncached_node_name.to_string());
                        running
                    }
                };
                KubeReply::WatchEvents(vec![serde_json::json!({
                    "type": "MODIFIED",
                    "object": modified,
                })])
            }
            Method::GET if request.path == expected_node_path => {
                let idx = node_gets_cl.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                match (case, idx) {
                    (WatchPollFallbackCase::UncachedNodeGet429, 0) => {
                        kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
                    }
                    (WatchPollFallbackCase::MissingNodeInternalIpRecoversOnRetry, 0) => {
                        KubeReply::Json(
                            StatusCode::OK,
                            serde_json::to_value(&ip_less_node_obj).expect("node serializes"),
                        )
                    }
                    _ => KubeReply::Json(
                        StatusCode::OK,
                        serde_json::to_value(&uncached_node_obj).expect("node serializes"),
                    ),
                }
            }
            Method::GET if request.path == expected_pod_path => {
                let idx = pod_gets_cl.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                if idx == 0 {
                    let mut pending = sandbox_pod(
                        &expected_pod_name,
                        created_pod_uid,
                        sandbox_id,
                        1,
                        "Pending",
                        None,
                    );
                    pending.spec.as_mut().unwrap().node_name = None;
                    pod_reply(&pending)
                } else {
                    let mut running = sandbox_pod(
                        &expected_pod_name,
                        created_pod_uid,
                        sandbox_id,
                        1,
                        "Running",
                        Some("127.0.0.1"),
                    );
                    running.spec.as_mut().unwrap().node_name = Some(uncached_node_name.to_string());
                    pod_reply(&running)
                }
            }
            _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
        }
    });

    let mut substrate =
        substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone());
    substrate.k8s.client = client;
    substrate.k8s.sandbox_proxy_port = worker.port;
    substrate.budgets.reflector_wait = Duration::ZERO;

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    substrate
        .create_execution(inputs.create_request(sandbox_id, &template_ref))
        .await
        .expect("recoverable watch observation must fall back to polling and succeed");
    if matches!(
        case,
        WatchPollFallbackCase::UncachedNodeGet429
            | WatchPollFallbackCase::MissingNodeInternalIpRecoversOnRetry
    ) {
        assert!(
            node_gets.load(std::sync::atomic::Ordering::Acquire) >= 2,
            "uncached Node GET must be retried on polling fallback"
        );
    }
    assert!(
        pod_gets.load(std::sync::atomic::Ordering::Acquire) >= 2,
        "polling fallback must re-GET the pod after watch stops early"
    );
    Ok(())
}
