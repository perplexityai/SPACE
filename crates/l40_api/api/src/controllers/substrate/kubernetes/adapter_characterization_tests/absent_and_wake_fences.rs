//! Absent-claim teardown CAS, post-readiness degraded-reflector lookup bypass,
//! conditional metadata write classification, and wake proxy refusal-event
//! fencing regressions.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::http::{Method, StatusCode};
use pplx_space_sandbox_model::{SandboxActivationAttemptId, SandboxTransitionTargetState};

use super::super::scripted_test_doubles::{
    KubeReply, ScriptedWorkerConfig, kube_status, pod_path, pod_reply, requests_matching,
    scripted_kube_client, scripted_kube_client_async, start_scripted_worker,
};
use super::super::store::{ActiveExecutionState, ConditionalPodMetadataWrite};
use super::super::tests::{insert_test_sandbox_row, substrate_with_inventory_caches_and_pool};
use super::create_and_teardown::cached_worker_node;
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum AbsentClaimRaceMode {
    None,
    /// Advance `updated_at` while keeping `generation = 1` and `pod_uid = NULL`
    /// so removing the `updated_at` CAS predicate causes the test to fail.
    BumpUpdatedAtOnly,
    /// Return `404` on the initial settled pod read, then return `200 Running`
    /// on `finish_unfenced_absent_teardown`'s authoritative re-proof `GET`.
    MaterializeOnReproofGet,
}

/// Regression: unfenced `delete_execution` retires an unmaterialized `creating`
/// claim (`404` pod, `pod_uid IS NULL`, no live `activation_attempt_id`) under
/// an `updated_at` CAS + authoritative re-proof `GET`, while deferring with
/// `NodeDeleteNotAdmitted` if:
/// 1. `updated_at` advances concurrently even with `generation` and
///    `pod_uid = NULL` unchanged;
/// 2. a live `activation_attempt_id` lease or a fresh non-`creating`
///    (`starting`) claim is still in flight; or
/// 3. the pod materializes (`200 Running`) between `resolve_pod_instance_settled`
///    and `finish_unfenced_absent_teardown`'s re-proof `GET`.
#[tokio::test(flavor = "current_thread")]
async fn unfenced_delete_execution_retires_absent_claim_under_updated_at_cas() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name_owned = super::super::store::K8sStore::execution_pod_name(sandbox_id, 1);
    let pod_name_g2_owned = super::super::store::K8sStore::execution_pod_name(sandbox_id, 2);
    let pod_name = pod_name_owned.as_str();
    let pod_name_g2 = pod_name_g2_owned.as_str();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_name,
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating",
        },
    )
    .await?;

    let mode = Arc::new(std::sync::Mutex::new(AbsentClaimRaceMode::None));
    let mode_cl = Arc::clone(&mode);
    let get_idx = Arc::new(AtomicUsize::new(0));
    let get_idx_cl = Arc::clone(&get_idx);
    let pool_for_get = db.pool.clone();
    let expected_pod_path = pod_path(pod_name);
    let expected_pod_path_g2 = pod_path(pod_name_g2);
    let pod_name_for_srv = pod_name_owned.clone();
    let (client, _log) = scripted_kube_client_async(move |request| {
        let pool = pool_for_get.clone();
        let expected_pod_path = expected_pod_path.clone();
        let expected_pod_path_g2 = expected_pod_path_g2.clone();
        let pod_name_for_srv = pod_name_for_srv.clone();
        let mode = Arc::clone(&mode_cl);
        let get_idx = Arc::clone(&get_idx_cl);
        async move {
            if (request.method == Method::GET || request.method == Method::DELETE)
                && (request.path == expected_pod_path || request.path == expected_pod_path_g2)
            {
                if request.method == Method::GET {
                    let call = get_idx.fetch_add(1, Ordering::AcqRel);
                    let active_mode = *mode.lock().unwrap();
                    match (active_mode, call) {
                        (AbsentClaimRaceMode::BumpUpdatedAtOnly, 0) => {
                            // Advance ONLY `updated_at` while keeping `generation = 1`
                            // and `pod_uid = NULL` untouched.
                            sqlx::query(sql!(
                                "UPDATE sandbox_k8s_executions
                                    SET updated_at = updated_at + INTERVAL '1 millisecond'
                                  WHERE sandbox_id = $1 AND generation = 1 AND active"
                            ))
                            .bind(sandbox_id)
                            .execute(&pool)
                            .await
                            .expect("bump updated_at without setting pod_uid");
                        }
                        (AbsentClaimRaceMode::MaterializeOnReproofGet, idx) if idx >= 1 => {
                            let mut late_pod = sandbox_pod(
                                &pod_name_for_srv,
                                "late-reproof-pod-uid",
                                sandbox_id,
                                1,
                                "Running",
                                Some("127.0.0.1"),
                            );
                            late_pod.spec.as_mut().unwrap().node_name =
                                Some(WORKER_NODE.to_string());
                            return pod_reply(&late_pod);
                        }
                        _ => {}
                    }
                }
                return kube_status(StatusCode::NOT_FOUND, "NotFound");
            }
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });

    let mut substrate = substrate_with_inventory_caches_and_pool(
        Vec::new(),
        vec![cached_worker_node()],
        db.pool.clone(),
    );
    substrate.k8s.client = client;
    substrate.budgets.reflector_wait = Duration::ZERO;

    // 1. Concurrent `updated_at` bump (`pod_uid` still NULL, `generation` still 1)
    //    loses `expected_updated_at` CAS -> `NodeDeleteNotAdmitted`, active row preserved.
    *mode.lock().unwrap() = AbsentClaimRaceMode::BumpUpdatedAtOnly;
    get_idx.store(0, Ordering::Release);
    let lost_cas_err = substrate
        .delete_execution(sandbox_id)
        .await
        .expect_err("updated_at bump with pod_uid = NULL must fail CAS on delete_execution");
    assert!(
        matches!(lost_cas_err, SubstrateError::NodeDeleteNotAdmitted { .. }),
        "expected NodeDeleteNotAdmitted on pure updated_at CAS loss, got {lost_cas_err:?}"
    );
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);

    // 2. Live `activation_attempt_id` lease (`activation_attempt_expires_at > NOW()`)
    //    must defer as `InFlightExecution` (`NodeDeleteNotAdmitted`), never retire.
    *mode.lock().unwrap() = AbsentClaimRaceMode::None;
    get_idx.store(0, Ordering::Release);
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = $2,
                activation_attempt_expires_at = NOW() + INTERVAL '60 seconds'
          WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox_id)
    .bind(SandboxActivationAttemptId::new())
    .execute(&db.pool)
    .await?;
    let live_attempt_err = substrate
        .delete_execution(sandbox_id)
        .await
        .expect_err("live activation_attempt_id must block absent-claim retirement");
    assert!(
        matches!(
            live_attempt_err,
            SubstrateError::NodeDeleteNotAdmitted { .. }
        ),
        "expected NodeDeleteNotAdmitted for live activation attempt, got {live_attempt_err:?}"
    );
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);

    // 3. Fresh non-`creating` sandbox lifecycle (`sandboxes.lifecycle = 'starting'`)
    //    with an unmaterialized `creating` execution row within
    //    `IN_FLIGHT_CREATE_PROTECTION` must also defer as `InFlightExecution`.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'starting'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = NULL,
                activation_attempt_expires_at = NULL,
                state = 'creating',
                created_at = NOW(),
                updated_at = NOW()
          WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    let starting_err = substrate
        .delete_execution(sandbox_id)
        .await
        .expect_err("fresh unmaterialized starting row must defer delete_execution");
    assert!(
        matches!(starting_err, SubstrateError::NodeDeleteNotAdmitted { .. }),
        "expected NodeDeleteNotAdmitted for fresh starting claim, got {starting_err:?}"
    );
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);

    // 4. Late `POST /pods` landing between `resolve_pod_instance_settled` (`404`)
    //    and `finish_unfenced_absent_teardown` re-proof `GET` (`200 Running`)
    //    hydrates `pod_uid` and defers (`NodeDeleteNotAdmitted`) instead of retiring.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'creating'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = 'creating',
                pod_uid = NULL,
                created_at = NOW(),
                updated_at = NOW()
          WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    *mode.lock().unwrap() = AbsentClaimRaceMode::MaterializeOnReproofGet;
    get_idx.store(0, Ordering::Release);
    let late_post_err = substrate
        .delete_execution(sandbox_id)
        .await
        .expect_err("pod materializing on re-proof GET must defer delete_execution");
    assert!(
        matches!(late_post_err, SubstrateError::NodeDeleteNotAdmitted { .. }),
        "expected NodeDeleteNotAdmitted when pod materializes before CAS, got {late_post_err:?}"
    );
    let recorded_uid: Option<String> = sqlx::query_scalar(sql!(
        "SELECT pod_uid FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(recorded_uid.as_deref(), Some("late-reproof-pod-uid"));

    // 5. Unchanged unleased `creating` claim (`pod_uid = NULL`, `404` on both GETs) retires.
    *mode.lock().unwrap() = AbsentClaimRaceMode::None;
    get_idx.store(0, Ordering::Release);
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
            pod_name,
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating",
        },
    )
    .await?;
    substrate.delete_execution(sandbox_id).await?;
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);

    // 6. `Started` sandbox with an expired `creating` claim (`ClaimPreserved`, `404` pod) retires.
    get_idx.store(0, Ordering::Release);
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 2,
            pod_name: pod_name_g2,
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating",
        },
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET created_at = NOW() - INTERVAL '10 minutes',
                updated_at = NOW() - INTERVAL '10 minutes'
          WHERE sandbox_id = $1 AND generation = 2"
    ))
    .bind(sandbox_id)
    .execute(&db.pool)
    .await?;
    substrate.delete_execution(sandbox_id).await?;
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
    Ok(())
}

/// Regression: owner `create_execution` bypasses a cached scheduled `Running`
/// pod in post-readiness `lookup_sandbox_pod` when the pod reflector watch is
/// unhealthy, reading authoritative node placement via bounded apiserver `GET`.
#[tokio::test(flavor = "current_thread")]
async fn owner_create_bypasses_degraded_reflector_scheduled_cache_after_readiness() -> TestResult {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;

    let expected_pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
    let expected_pod_uid = format!("{expected_pod_name}-uid");
    let expected_pod_path = pod_path(&expected_pod_name);
    let pod_name_for_srv = expected_pod_name.clone();
    let pod_uid_for_srv = expected_pod_uid.clone();
    let (client, log) = scripted_kube_client(move |request| match request.method {
        Method::POST if request.path == "/api/v1/namespaces/space/pods" => {
            let mut created: Pod =
                serde_json::from_value(request.body.clone().expect("POST /pods carries body"))
                    .expect("valid Pod JSON");
            created.metadata.uid = Some(pod_uid_for_srv.clone());
            created.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
            created.status = Some(k8s_openapi::api::core::v1::PodStatus {
                phase: Some("Running".to_string()),
                pod_ip: Some("127.0.0.1".to_string()),
                ..Default::default()
            });
            pod_reply(&created)
        }
        Method::GET if request.path == expected_pod_path => {
            let mut running = sandbox_pod(
                &pod_name_for_srv,
                &pod_uid_for_srv,
                sandbox_id,
                1,
                "Running",
                Some("127.0.0.1"),
            );
            running.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
            pod_reply(&running)
        }
        Method::GET if request.path == "/api/v1/namespaces/space/pods" => {
            KubeReply::WatchEvents(vec![])
        }
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });

    let mut stale_cached_pod = sandbox_pod(
        &expected_pod_name,
        &expected_pod_uid,
        sandbox_id,
        1,
        "Running",
        Some("127.0.0.1"),
    );
    stale_cached_pod.spec.as_mut().unwrap().node_name = Some("stale-cached-node".to_string());
    let mut stale_node = cached_worker_node();
    stale_node.metadata.name = Some("stale-cached-node".to_string());
    stale_node.metadata.uid = Some("stale-cached-node-uid".to_string());

    let mut substrate = substrate_with_inventory_caches_and_pool(
        vec![stale_cached_pod],
        vec![cached_worker_node(), stale_node],
        db.pool.clone(),
    );
    substrate.k8s.client = client;
    substrate.k8s.sandbox_proxy_port = worker.port;
    substrate.pod_client_index.mark_watch_error();

    let inputs = CreateInputs::new();
    let template_ref = inputs.template_ref();
    let outcome = substrate
        .create_execution(inputs.create_request(sandbox_id, &template_ref))
        .await?;
    assert_eq!(
        outcome.active_node_id,
        Some(space_k8s_node_id(
            WORKER_NODE,
            SpaceNodeRole::Worker.as_str()
        )),
        "owner create must bypass degraded reflector cache and resolve WORKER_NODE from GET"
    );
    let named_gets = requests_matching(&log, &Method::GET)
        .into_iter()
        .filter(|r| r.path == pod_path(&expected_pod_name))
        .count();
    assert!(
        named_gets >= 2,
        "expected readiness GET plus post-readiness GET when reflector is unhealthy, got {named_gets}"
    );
    Ok(())
}

/// Regression: `K8sStore::persist_pod_metadata_if_observed_pod_uid` propagates
/// the guarded update's match bool so an already-`Suspended` active row returns
/// `ConditionalPodMetadataWrite::Suspended` (never `Written(Suspended)`), while
/// idempotent writes on live rows return `Unchanged`.
#[tokio::test(flavor = "current_thread")]
async fn persist_pod_metadata_if_observed_pod_uid_distinguishes_written_unchanged_and_suspended()
-> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let substrate =
        substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone());
    let store = &substrate.store;
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;

    let claimed = store
        .begin_activation_execution_row(
            sandbox_id,
            SandboxActivationAttemptId::new(),
            SandboxTransitionTargetState::Started,
        )
        .await?;
    let initial = store
        .active_execution_status(sandbox_id)
        .await?
        .expect("active row exists");

    // 1. Real metadata transition (`creating` + IP -> `running`) returns `Written(Running)`.
    let written = store
        .persist_pod_metadata_if_observed_pod_uid(
            sandbox_id,
            claimed.generation,
            None,
            None,
            Some(initial.updated_at),
            Some("uid-live-1"),
            Some("10.244.0.10"),
            None,
        )
        .await?;
    assert_eq!(
        written,
        ConditionalPodMetadataWrite::Written(ActiveExecutionState::Running)
    );

    // 2. Idempotent call with matching `(pod_uid, pod_ip, updated_at)` returns `Unchanged`.
    let after_write = store
        .active_execution_status(sandbox_id)
        .await?
        .expect("active row exists");
    let unchanged = store
        .persist_pod_metadata_if_observed_pod_uid(
            sandbox_id,
            claimed.generation,
            Some("uid-live-1"),
            Some("10.244.0.10"),
            Some(after_write.updated_at),
            Some("uid-live-1"),
            Some("10.244.0.10"),
            None,
        )
        .await?;
    assert_eq!(
        unchanged,
        ConditionalPodMetadataWrite::Unchanged(ActiveExecutionState::Running)
    );

    // 3. Already-`Suspended` active row — even when `(pod_uid, pod_ip, updated_at)`
    //    all match — returns `ConditionalPodMetadataWrite::Suspended`.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET state = 'suspended'
          WHERE sandbox_id = $1 AND generation = $2 AND active"
    ))
    .bind(sandbox_id)
    .bind(claimed.generation)
    .execute(&db.pool)
    .await?;
    let suspended_status = store
        .active_execution_status(sandbox_id)
        .await?
        .expect("suspended active row exists");
    let suspended = store
        .persist_pod_metadata_if_observed_pod_uid(
            sandbox_id,
            claimed.generation,
            Some("uid-live-1"),
            Some("10.244.0.10"),
            Some(suspended_status.updated_at),
            Some("uid-live-1"),
            Some("10.244.0.10"),
            None,
        )
        .await?;
    assert_eq!(suspended, ConditionalPodMetadataWrite::Suspended);
    Ok(())
}

/// Regression: `PodProxyWaitPhase::Wake` ignores a retained cold-create
/// `InvalidArgument` refusal event on `pod_uid` while still enforcing
/// `target.pod_uid` against stale predecessor pods.
#[tokio::test(flavor = "current_thread")]
async fn wake_proxy_wait_ignores_retained_create_refusal_while_fencing_pod_uid() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-wake-refusal-fence-g1";
    let pod_uid = "wake-target-uid-1";
    insert_test_sandbox_row(&db.pool, sandbox_id, "started").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_name,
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

    let get_calls = Arc::new(AtomicUsize::new(0));
    let get_calls_cl = Arc::clone(&get_calls);
    let expected_pod_path = pod_path(pod_name);
    let (client, _log) = scripted_kube_client(move |request| {
        if request.method == Method::GET && request.path == expected_pod_path {
            let idx = get_calls_cl.fetch_add(1, Ordering::AcqRel);
            if idx == 0 {
                pod_reply(&sandbox_pod(
                    pod_name, pod_uid, sandbox_id, 1, "Pending", None,
                ))
            } else {
                let mut running = sandbox_pod(
                    pod_name,
                    pod_uid,
                    sandbox_id,
                    1,
                    "Running",
                    Some("127.0.0.1"),
                );
                running.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
                pod_reply(&running)
            }
        } else if request.method == Method::GET && request.path == "/api/v1/namespaces/space/pods" {
            let mut running = sandbox_pod(
                pod_name,
                pod_uid,
                sandbox_id,
                1,
                "Running",
                Some("127.0.0.1"),
            );
            running.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
            KubeReply::WatchEvents(vec![serde_json::json!({
                "type": "MODIFIED",
                "object": running,
            })])
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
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

    let refusal_event: k8s_openapi::api::core::v1::Event =
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "Event",
            "metadata": { "name": "wake-refusal.1", "namespace": "space", "resourceVersion": "2" },
            "involvedObject": { "kind": "Pod", "name": pod_name, "uid": pod_uid },
            "reason": "FailedCreatePodSandBox",
            "message": "Failed to create pod sandbox: rpc error: code = InvalidArgument desc = failed to create shim task: sbx-manager Wake [space-err=InvalidArgument]: prepare sandbox failed: code: 'Client specified an invalid argument', message: \"rootfs_size_mb=300 is smaller than cloned rootfs size 451 MiB\"",
            "type": "Warning",
        }))
        .expect("valid refusal Event JSON");
    substrate.pod_sandbox_rejections.observe(
        &refusal_event,
        jiff::Timestamp::now(),
        tokio::time::Instant::now(),
    );

    let metric_id = crate::metrics::sandbox::api::SandboxApiMetricIdentity::ecw("wake");
    let target = super::super::wait_ready::PodProxyWaitTarget {
        pod_name,
        pod_uid: Some(pod_uid),
        generation: 1,
    };
    let create_err = substrate
        .wait_for_pod_proxy_reachable(
            metric_id,
            sandbox_id,
            target,
            super::super::wait_ready::PodProxyWaitPhase::Create,
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await
        .expect_err("Create phase must fail fast on recorded InvalidArgument refusal");
    assert!(matches!(create_err, SubstrateError::InvalidRequest { .. }));

    get_calls.store(0, Ordering::Release);
    let binding = substrate
        .wait_for_pod_proxy_reachable(
            metric_id,
            sandbox_id,
            target,
            super::super::wait_ready::PodProxyWaitPhase::Wake,
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await
        .expect("Wake phase must ignore retained create refusal and resolve pod IP");
    assert_eq!(binding.1.execution_object_id, pod_uid);

    let stale_err = substrate
        .wait_for_pod_proxy_reachable(
            metric_id,
            sandbox_id,
            super::super::wait_ready::PodProxyWaitTarget {
                pod_name,
                pod_uid: Some("stale-predecessor-uid"),
                generation: 1,
            },
            super::super::wait_ready::PodProxyWaitPhase::Wake,
            tokio::time::Instant::now() + Duration::from_millis(80),
        )
        .await
        .expect_err("Wake phase must still enforce target.pod_uid against mismatched pods");
    assert!(matches!(
        stale_err,
        SubstrateError::Timeout {
            phase: Some(WaitReadyTimeoutPhase::PodNeverReady),
            ..
        }
    ));
    Ok(())
}

/// Regression: when create-time `persist_pod_metadata` failed transiently so
/// `sandbox_k8s_executions.pod_uid` is still `NULL` while `target.pod_uid` is
/// `Some(created_uid)`:
/// 1. `watch_until_pod_ip_assigned` captures `unrecorded_updated_at` from the DB
///    row so pre-IP `remember_pod_node_placement` and IP-time
///    `persist_watched_pod_metadata` adopt `created_uid` cleanly without
///    aborting the create.
/// 2. If a concurrent `reset_to_creating` advances `updated_at` (leaving
///    `pod_uid = NULL`) before the stale watch delivers `Running` + `podIP`,
///    `persist_watched_pod_metadata` rejects the stale write
///    (`ObservedMetadataChanged`) instead of overwriting the reset row.
#[tokio::test(flavor = "current_thread")]
async fn watch_pod_ip_with_unrecorded_db_uid_adopts_cleanly_and_rejects_post_reset_write()
-> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;

    // Case 1: DB `pod_uid` is `NULL`, `target.pod_uid` is `Some("adopt-uid-1")`,
    // watch delivers bound `Pending` (no IP yet) then `Running` (`127.0.0.1`).
    let adopt_id = SandboxId::new();
    let adopt_pod_name = format!("space-sbx-{}-g1", adopt_id.as_uuid().simple());
    insert_test_sandbox_row(&db.pool, adopt_id, "creating").await?;
    insert_execution(
        &db.pool,
        adopt_id,
        ExecutionSeed {
            generation: 1,
            pod_name: &adopt_pod_name,
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating",
        },
    )
    .await?;
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    worker
        .sim
        .ensure_default_running(&adopt_id.to_string())
        .await?;
    let adopt_pod_path = pod_path(&adopt_pod_name);
    let adopt_name_cl = adopt_pod_name.clone();
    let (adopt_client, _) = scripted_kube_client(move |req| match req.method {
        Method::GET if req.path == adopt_pod_path => {
            let mut p = sandbox_pod(&adopt_name_cl, "adopt-uid-1", adopt_id, 1, "Pending", None);
            p.spec.as_mut().unwrap().node_name = None;
            pod_reply(&p)
        }
        Method::GET if req.path == "/api/v1/namespaces/space/pods" => {
            let mut bound =
                sandbox_pod(&adopt_name_cl, "adopt-uid-1", adopt_id, 1, "Pending", None);
            bound.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
            let mut running = sandbox_pod(
                &adopt_name_cl,
                "adopt-uid-1",
                adopt_id,
                1,
                "Running",
                Some("127.0.0.1"),
            );
            running.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
            KubeReply::WatchEvents(vec![
                serde_json::json!({ "type": "ADDED", "object": bound }),
                serde_json::json!({ "type": "MODIFIED", "object": running }),
            ])
        }
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let mut substrate = substrate_with_inventory_caches_and_pool(
        Vec::new(),
        vec![cached_worker_node()],
        db.pool.clone(),
    );
    substrate.k8s.client = adopt_client;
    substrate.k8s.sandbox_proxy_port = worker.port;
    substrate.budgets.reflector_wait = Duration::ZERO;
    let target = crate::controllers::substrate::kubernetes::wait_ready::PodProxyWaitTarget {
        pod_name: &adopt_pod_name,
        pod_uid: Some("adopt-uid-1"),
        generation: 1,
    };
    let metric_id = crate::metrics::sandbox::api::SandboxApiMetricIdentity::ecw("create");
    let (ip, binding) = substrate
        .wait_for_pod_proxy_reachable(
            metric_id,
            adopt_id,
            target,
            crate::controllers::substrate::kubernetes::wait_ready::PodProxyWaitPhase::Create,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("unrecorded DB pod_uid must adopt target.pod_uid across bound->IP watch");
    assert_eq!(ip, super::super::PodIp::parse("127.0.0.1").unwrap());
    assert_eq!(binding.execution_object_id, "adopt-uid-1");
    let adopted: (Option<String>, Option<String>) = sqlx::query_as(sql!(
        "SELECT pod_uid, k8s_node_name FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(adopt_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(
        adopted,
        (
            Some("adopt-uid-1".to_string()),
            Some(WORKER_NODE.to_string())
        )
    );

    // Case 2: Concurrent `reset_to_creating` advances `updated_at` (with
    // `pod_uid = NULL`) before the stale watch delivers `Running` + `127.0.0.1`.
    let reset_id = SandboxId::new();
    let reset_pod_name = format!("space-sbx-{}-g1", reset_id.as_uuid().simple());
    insert_test_sandbox_row(&db.pool, reset_id, "creating").await?;
    insert_execution(
        &db.pool,
        reset_id,
        ExecutionSeed {
            generation: 1,
            pod_name: &reset_pod_name,
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating",
        },
    )
    .await?;
    let pool_for_reset = db.pool.clone();
    let reset_pod_path = pod_path(&reset_pod_name);
    let reset_name_cl = reset_pod_name.clone();
    let (reset_client, _) = scripted_kube_client_async(move |req| {
        let pool = pool_for_reset.clone();
        let reset_pod_path = reset_pod_path.clone();
        let reset_name_cl = reset_name_cl.clone();
        async move {
            match req.method {
                Method::GET if req.path == reset_pod_path => {
                    let mut p =
                        sandbox_pod(&reset_name_cl, "stale-uid-1", reset_id, 1, "Pending", None);
                    p.spec.as_mut().unwrap().node_name = None;
                    pod_reply(&p)
                }
                Method::GET if req.path == "/api/v1/namespaces/space/pods" => {
                    sqlx::query(sql!(
                        "UPDATE sandbox_k8s_executions
                            SET pod_uid = NULL,
                                pod_ip = NULL,
                                state = 'creating',
                                updated_at = updated_at + INTERVAL '1 second'
                          WHERE sandbox_id = $1 AND generation = 1 AND active"
                    ))
                    .bind(reset_id)
                    .execute(&pool)
                    .await
                    .expect("simulate concurrent reset_to_creating");
                    let mut running = sandbox_pod(
                        &reset_name_cl,
                        "stale-uid-1",
                        reset_id,
                        1,
                        "Running",
                        Some("127.0.0.1"),
                    );
                    running.spec.as_mut().unwrap().node_name = Some(WORKER_NODE.to_string());
                    KubeReply::WatchEvents(vec![serde_json::json!({
                        "type": "MODIFIED",
                        "object": running,
                    })])
                }
                _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
            }
        }
    });
    substrate.k8s.client = reset_client;
    let stale_target = crate::controllers::substrate::kubernetes::wait_ready::PodProxyWaitTarget {
        pod_name: &reset_pod_name,
        pod_uid: Some("stale-uid-1"),
        generation: 1,
    };
    let err = substrate
        .wait_for_pod_proxy_reachable(
            metric_id,
            reset_id,
            stale_target,
            crate::controllers::substrate::kubernetes::wait_ready::PodProxyWaitPhase::Create,
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect_err("stale watch after reset_to_creating must fail metadata fence");
    assert!(matches!(err, SubstrateError::Failed { .. }), "got {err:?}");
    let preserved: (Option<String>, Option<String>) = sqlx::query_as(sql!(
        "SELECT pod_uid, host(pod_ip) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND generation = 1"
    ))
    .bind(reset_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(preserved, (None, None));
    Ok(())
}

/// Regression: warm-pool-adopted generation-1 executions store their pool pod
/// name (`space-pool-...`) in `sandbox_k8s_executions.pod_name`. Unfenced absent
/// teardown (`finish_unfenced_absent_teardown`) must re-verify THAT recorded pod
/// name rather than synthesizing `space-sbx-<uuid>-g1`.
#[tokio::test(flavor = "current_thread")]
async fn unfenced_absent_teardown_reverifies_recorded_pool_pod_name() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pool_pod_name = "space-pool-adopted-slot-7";
    insert_test_sandbox_row(&db.pool, sandbox_id, "creating").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            pod_name: pool_pod_name,
            pod_uid: None,
            pod_ip: None,
            k8s_node_name: None,
            state: "creating",
        },
    )
    .await?;

    let expected_pool_path = pod_path(pool_pod_name);
    let expected_pool_path_cl = expected_pool_path.clone();
    let gets = Arc::new(AtomicUsize::new(0));
    let gets_cl = Arc::clone(&gets);
    let (client, log) = scripted_kube_client(move |req| match (&req.method, req.path.as_str()) {
        (&Method::GET, p) if p == expected_pool_path_cl => {
            if gets_cl.fetch_add(1, Ordering::AcqRel) == 0 {
                kube_status(StatusCode::NOT_FOUND, "NotFound")
            } else {
                pod_reply(&sandbox_pod(
                    pool_pod_name,
                    "late-pool-uid",
                    sandbox_id,
                    1,
                    "Running",
                    Some("192.0.2.88"),
                ))
            }
        }
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    let mut substrate =
        substrate_with_inventory_caches_and_pool(Vec::new(), Vec::new(), db.pool.clone());
    substrate.k8s.client = client;
    substrate.budgets.reflector_wait = Duration::ZERO;

    let err = substrate
        .delete_execution(sandbox_id)
        .await
        .expect_err("concurrently materialized pool pod must abort absent teardown");
    assert!(
        matches!(err, SubstrateError::NodeDeleteNotAdmitted { ref message } if message.contains(pool_pod_name)),
        "expected retryable NodeDeleteNotAdmitted naming {pool_pod_name}, got {err:?}"
    );
    let get_paths: Vec<String> = requests_matching(&log, &Method::GET)
        .into_iter()
        .map(|r| r.path)
        .collect();
    assert_eq!(
        get_paths,
        vec![expected_pool_path.clone(), expected_pool_path],
        "absent teardown re-verification must query the recorded pool pod name, not space-sbx-...-g1"
    );
    let recorded_uid: Option<String> = sqlx::query_scalar(sql!(
        "SELECT pod_uid FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(recorded_uid.as_deref(), Some("late-pool-uid"));
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 1);
    Ok(())
}
