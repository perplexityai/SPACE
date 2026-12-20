//! The ingress test in the parent module whose path differs by substrate,
//! run against the Kubernetes substrate under the same name.

use super::*;
use crate::test_support::kubernetes::{
    LiveExecution, RouteIdentity, insert_kubernetes_worker_node, insert_live_execution, kubernetes,
    substrate_over_pods,
};
use pplx_space_sandbox_store::action_stamp::{ActionStamp, StartSubstrate, stamp_action_lifecycle};

/// Same outcome as on direct. The paused execution is an active
/// `sandbox_k8s_executions` row whose `route_activation_id` is the attempt
/// the worker reports, the Kubernetes counterpart of the direct route
/// identity, and ingress resumes it through the pod instead of the
/// `node_direct` endpoint.
#[tokio::test(flavor = "current_thread")]
async fn stored_ingress_access_resumes_paused_execution_before_reporting_ready()
-> pplx_space_test_env::TestResult {
    use pplx_space_auto_lifecycle::AutoLifecycleWakeSource;
    use pplx_space_db_test_fixtures::try_pg_test_db;
    use pplx_space_node_api_sim::{SandboxRecord, SimWorkerHarness};
    use pplx_space_node_model::NodeManagedBy;
    use prost::Message;
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let worker = SimWorkerHarness::builder(crate::test_support::kubernetes::WORKER_NODE)
        .with_internal_api()
        .start()
        .await?;
    let node = insert_kubernetes_worker_node(&db.pool).await?;
    for (wake_enabled, pause_after_observation, worker_allows_access) in [
        (true, false, true),
        (false, false, true),
        (true, true, true),
        (false, true, true),
        (true, false, false),
        (true, true, false),
    ] {
        let id = SandboxId::new();
        let mut policy = AutoLifecyclePolicy::disabled();
        if wake_enabled {
            policy.wake.on.push(AutoLifecycleWakeSource::Access);
        }
        seed_pooled(&db.pool, id, "k8s", node, &policy, pause_after_observation).await?;
        let LiveExecution {
            pod,
            route_activation_id,
        } = insert_live_execution(&db.pool, id, RouteIdentity::Published).await?;
        let mut record = SandboxRecord::new_creating(
            id.to_string(),
            "seed".into(),
            "fc".into(),
            "test".into(),
            None,
            false,
        );
        // The worker regression pins Local authority against cluster replay;
        // this fixture models the resulting effective policy at the RPC boundary.
        record.auto_lifecycle_authority = pplx_space_policy_authority::PolicyAuthority::Local;
        let mut effective_policy = AutoLifecyclePolicy::disabled();
        if worker_allows_access {
            effective_policy
                .wake
                .on
                .push(AutoLifecycleWakeSource::Access);
        }
        record.access_idle_policy =
            crate::controllers::auto_lifecycle::policy_to_proto(&effective_policy).encode_to_vec();
        record.status = "paused".into();
        record.route_generation = Some(1);
        record.execution_generation = Some(1);
        record.activation_attempt_id = route_activation_id.map(|id| id.to_string());
        record.route_substrate_kind = Some(NodeManagedBy::Kubernetes);
        worker.state().insert_new(record).await?;
        let (substrate, _) = substrate_over_pods(&db.pool, worker.port(), vec![pod])?;
        let backend = StoredAccess {
            db: Db::from(db.pool.clone()),
            controller: SandboxController::new(kubernetes(substrate)),
            wakes: wakes(Some(true)),
        };
        let observed = backend.observe(id).await?;
        if pause_after_observation {
            assert_eq!(observed.lifecycle, SandboxLifecycle::Started);
            if !stamp_action_lifecycle(&db.pool, id, ActionStamp::Pause).await? {
                return Err("the started row takes the pause stamp".into());
            }
        }
        let outcome = backend.access(id).await;
        if wake_enabled && worker_allows_access {
            assert_eq!(outcome?, AccessOutcome::Ready);
            assert_eq!(
                worker.state().get(&id.to_string()).await?.status,
                "running",
                "fresh ingress preparation must resume the worker before bridge setup"
            );
            let current = fetch_sandbox(&db.pool, id).await?.unwrap();
            assert_eq!(current.lifecycle, "started");
            assert_eq!(current.active_execution_generation, Some(1));
        } else {
            let expected = if wake_enabled {
                tonic::Code::Unavailable
            } else {
                tonic::Code::FailedPrecondition
            };
            assert_eq!(outcome.unwrap_err().code(), expected);
            assert_eq!(worker.state().get(&id.to_string()).await?.status, "paused");
            assert_eq!(
                fetch_sandbox(&db.pool, id).await?.unwrap().lifecycle,
                "paused"
            );
        }
    }
    Ok(())
}

/// Ingress to a `restoring` sandbox whose restore lease has lapsed while its
/// execution still owns the restore (so `observe` reports no owner) reaches
/// `access`, which must not dial the restoring pod: it joins the restore and
/// reports ready only once the sandbox is `started`.
#[tokio::test(flavor = "current_thread")]
async fn stored_ingress_access_joins_a_restore_whose_lease_lapsed()
-> pplx_space_test_env::TestResult {
    use pplx_space_auto_lifecycle::AutoLifecycleWakeSource;
    use pplx_space_db_test_fixtures::try_pg_test_db;
    use pplx_space_node_api_sim::SimWorkerHarness;
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let worker = SimWorkerHarness::builder(crate::test_support::kubernetes::WORKER_NODE)
        .with_internal_api()
        .start()
        .await?;
    let node = insert_kubernetes_worker_node(&db.pool).await?;
    let id = SandboxId::new();
    let mut policy = AutoLifecyclePolicy::disabled();
    policy.wake.on.push(AutoLifecycleWakeSource::Access);
    // Suspended on its node, then claimed for a user restore whose owner
    // has let the lease go while the restore is still in flight. On a
    // Kubernetes row the suspend stamp stands in for the Kubernetes
    // suspend's claim and finalize, which need a running execution; it sets
    // only the lifecycle, so the row keeps the node columns it had before
    // the stamp, where the finalize would clear `active_node_id`.
    seed_pooled(&db.pool, id, "k8s", node, &policy, false).await?;
    if !stamp_action_lifecycle(&db.pool, id, ActionStamp::Suspend).await? {
        return Err("the paused row takes the suspend stamp".into());
    }
    let restore_lease_token = uuid::Uuid::now_v7();
    if pplx_space_sandbox_store::restore_lease::claim_user_restore(
        &db.pool,
        id,
        60,
        restore_lease_token,
        60,
        None,
    )
    .await?
    .is_none()
    {
        return Err("the suspended row takes a user restore claim".into());
    }
    pplx_space_sandbox_store::restore_lease::release_user_restore_lease(
        &db.pool,
        id,
        restore_lease_token,
    )
    .await?;
    let LiveExecution { pod, .. } =
        insert_live_execution(&db.pool, id, RouteIdentity::Published).await?;
    let (substrate, _) = substrate_over_pods(&db.pool, worker.port(), vec![pod])?;
    let backend = StoredAccess {
        db: Db::from(db.pool.clone()),
        controller: SandboxController::new(kubernetes(substrate)),
        wakes: wakes(Some(true)),
    };
    assert!(
        !backend.observe(id).await?.restore_owned,
        "the lapsed lease leaves ingress with no owner to observe"
    );
    let owner_pool = db.pool.clone();
    let owner = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        stamp_action_lifecycle(
            &owner_pool,
            id,
            ActionStamp::Start(StartSubstrate::ClaimsRestoring),
        )
        .await
    });

    let outcome = backend.access(id).await;
    let lifecycle_at_return = fetch_sandbox(&db.pool, id).await?.unwrap().lifecycle;
    if !owner.await?? {
        return Err("the restoring row takes the start stamp".into());
    }

    assert_eq!(outcome?, AccessOutcome::Ready);
    assert_eq!(
        lifecycle_at_return, "started",
        "ingress must not reach a restoring pod"
    );
    Ok(())
}

/// A session route's started recovery runs the real wake path. A `started`
/// row with no node whose placement has stood still is woken, as the
/// session's activity, through the Kubernetes substrate, which tries to
/// recreate its pod (the [`unavailable_apiserver`] refuses it, so the
/// recovery fails). One that was just unplaced, or that has an activation
/// queued, is left alone, and so is every row with the switch off: their
/// requests take the implicit-wake path, which creates no pod.
#[tokio::test(flavor = "current_thread")]
async fn session_route_started_recovery_drives_the_kubernetes_wake_path()
-> pplx_space_test_env::TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_and_client;
    use crate::test_support::kubernetes::{pod_creates, unavailable_apiserver};
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let node = insert_kubernetes_worker_node(&db.pool).await?;
    #[derive(Debug, Clone, Copy)]
    enum Row {
        Settled,
        JustUnplaced,
        ActivationQueued,
    }
    for (enabled, shape, recreates_pod) in [
        (true, Row::Settled, true),
        (true, Row::JustUnplaced, false),
        (true, Row::ActivationQueued, false),
        (false, Row::Settled, false),
    ] {
        let case = format!("enabled={enabled} {shape:?}");
        let id = SandboxId::new();
        seed_pooled(
            &db.pool,
            id,
            "k8s",
            node,
            &AutoLifecyclePolicy::disabled(),
            true,
        )
        .await?;
        if !pplx_space_sandbox_store::pod_tracking::unplace_after_pod_teardown(
            &mut *db.pool.acquire().await?,
            id,
        )
        .await?
        {
            return Err("the started row unplaces".into());
        }
        if !matches!(shape, Row::JustUnplaced) {
            pplx_space_sandbox_test_fixtures::aged::placement_changed_ago(
                &db.pool,
                id,
                Duration::from_secs(3600),
            )
            .await?;
        }
        if matches!(shape, Row::ActivationQueued) {
            let target_id = pplx_space_public_api::PublicSandboxId::from(id).to_string();
            pplx_space_public_operation_store::operations::insert(
                &db.pool,
                pplx_space_public_operation_store::operations::NewOperation {
                    operation_id: pplx_space_public_api::OperationId::new(),
                    org_id: pplx_space_accounts::OrgId::from_uuid(
                        pplx_space_db_test_fixtures::SEED_ORG_ID,
                    ),
                    actor_user_id: None,
                    api_product: "native",
                    kind: "wake_sandbox".parse()?,
                    target_type: Some(&pplx_space_public_api::OperationTargetType::Sandbox),
                    target_id: Some(&target_id),
                    payload_json: serde_json::json!({}),
                    gc_after_days: 7,
                    traceparent: None,
                },
            )
            .await?;
        }
        let (client, log) = unavailable_apiserver();
        let queue = wakes(Some(true));
        let tasks = TaskTracker::new();
        let activator = Activator {
            backend: Arc::new(StoredAccess {
                db: Db::from(db.pool.clone()),
                controller: SandboxController::new(kubernetes(substrate_with_store_and_client(
                    db.pool.clone(),
                    client,
                ))),
                wakes: queue.clone(),
            }),
            owners: ActivationOwners {
                tasks: tasks.clone(),
                slots: Arc::new(Semaphore::new(1)),
                shutdown: CancellationToken::new(),
            },
            started_recovery: enabled.then(|| {
                started_recovery::StartedRecoveries::new(tasks.clone(), CancellationToken::new())
            }),
        };
        let capture = pplx_space_metrics_emit::test_capture::capture_counters_guard();

        let keep_waiting = activator
            .queue_implicit_wake(id, ImplicitWakeActivity::Command, Duration::from_secs(5))
            .await?;
        tasks.close();
        tokio::time::timeout(Duration::from_secs(60), tasks.wait()).await?;

        assert!(keep_waiting, "{case}: the route keeps waiting");
        assert_eq!(
            pod_creates(&log),
            usize::from(recreates_pod),
            "{case}: the wake path recreates the pod only for a recovery"
        );
        let asked_wake = queue.asked.lock().unwrap().clone();
        if recreates_pod {
            assert!(asked_wake.is_empty(), "{case}: {asked_wake:?}");
            let results: Vec<_> = capture
                .finish()
                .into_iter()
                .filter(|counter| counter.name == "internal_api.ingress.started_recovery.result")
                .map(|counter| counter.tags)
                .collect();
            assert_eq!(
                results,
                vec![vec![pplx_space_metrics_emit::tag("result", "failed")]],
                "{case}"
            );
        } else {
            assert_eq!(
                asked_wake,
                vec![(id, ExecutionActivityKind::Command)],
                "{case}: the request is the implicit wake it was"
            );
        }
        let row = fetch_sandbox(&db.pool, id).await?.unwrap();
        assert_eq!(row.lifecycle, "started", "{case}");
        assert_eq!(row.active_node_id, None, "{case}");
    }
    Ok(())
}
