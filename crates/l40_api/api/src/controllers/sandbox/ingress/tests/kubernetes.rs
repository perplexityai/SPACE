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
