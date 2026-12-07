//! The tests in the parent module whose path differs by substrate, run
//! against the Kubernetes substrate. Each test is the twin of the direct test
//! of the same name and keeps its assertions; its doc says whether the
//! outcome differs.

use crate::test_support::kubernetes::{
    RouteIdentity, insert_kubernetes_worker_node, insert_live_execution, kubernetes,
    substrate_over_pods,
};

use super::*;
use pplx_space_node_registration_store::drain_v2::{
    drain_v2_columns, finish_v2_cancel, start_v2_drain,
};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_test_fixtures::{insert_ready_worker_node, ready_worker_node_uid};

async fn insert_stopped_sandbox(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    insert_pooled_sandbox(pool, sandbox_id, "k8s", None, None, Some(ActionStamp::Stop)).await
}

/// Same outcome as on direct. The Kubernetes teardown before the finalize
/// finds no execution to retire, so the delete reaches the same finalize
/// retry loop, and its exhausted budget is a retryable contention 503.
#[tokio::test(flavor = "current_thread")]
async fn exhausting_the_finalize_retry_budget_stays_retryable() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store;

    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_stopped_sandbox(&db.pool, sandbox_id).await?;
    sqlx::query(sql!(
        "CREATE FUNCTION fail_finalize_with_contention_for_test()
         RETURNS trigger
         LANGUAGE plpgsql
         AS $$
         BEGIN
             RAISE EXCEPTION USING
                 ERRCODE = '55P03',
                 MESSAGE = 'injected sustained finalize contention';
         END;
         $$"
    ))
    .execute(&db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER fail_finalize_with_contention_for_test
         BEFORE DELETE ON sandboxes
         FOR EACH ROW
         EXECUTE FUNCTION fail_finalize_with_contention_for_test()"
    ))
    .execute(&db.pool)
    .await?;

    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");
    let make_substrate = || kubernetes(substrate_with_store(db.pool.clone()));
    let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
        make_substrate(),
        crate::cluster_admission::ClusterSandboxAdmissionConfig {
            enabled: false,
            ..crate::test_support::enabled_config()
        },
        pplx_space_feature_flags::FeatureFlagClient::disabled(),
    );
    let controller = SandboxController::with_cluster_admission(make_substrate(), admission);
    let error = controller
        .delete_control_plane(&Db::from(db.pool.clone()), sandbox_id, Some(&sandbox))
        .await
        .expect_err("every finalize attempt must fail");

    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "an exhausted retry budget is not a 500"
    );
    assert!(
        error.is_lock_contention(),
        "the exhausted error must keep its contention identity so the public \
         and ECW translators do not re-label it as a fleet condition"
    );
    Ok(())
}

/// Same outcome as on direct: the pre-check is shared and runs before the
/// substrate. Once the lock is released, the retry clears it and, unlike the
/// direct test, which accepts any error but contention, completes the
/// delete: the Kubernetes teardown finds no execution to retire, and the
/// finalize deletes the row.
#[tokio::test(flavor = "current_thread")]
async fn a_contended_delete_precheck_stays_retryable() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store;

    let db = pg_test_db_with_max_connections(3).await?;
    let sandbox_id = SandboxId::new();
    insert_stopped_sandbox(&db.pool, sandbox_id).await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");

    // The role-level `lock_timeout`, applied here per session so the
    // pre-check aborts instead of blocking until the lock is released.
    let bounded = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(
            db.database_url
                .parse::<sqlx::postgres::PgConnectOptions>()?
                .options([("lock_timeout", "250ms")]),
        )
        .await?;

    let mut blocker = db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE snapshots IN ACCESS EXCLUSIVE MODE"))
        .execute(&mut *blocker)
        .await?;

    let controller = SandboxController::new(kubernetes(substrate_with_store(bounded.clone())));
    let error = controller
        .delete_control_plane(&Db::from(bounded.clone()), sandbox_id, Some(&sandbox))
        .await
        .expect_err("the pre-check cannot read snapshots while DDL holds the table");

    blocker.rollback().await?;

    assert_eq!(
        error.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "a pre-flight that wrote nothing is retryable, not an internal failure"
    );
    assert!(
        error.is_lock_contention(),
        "the error must carry the contention identity"
    );

    controller
        .delete_control_plane(&Db::from(bounded.clone()), sandbox_id, Some(&sandbox))
        .await
        .map_err(|error| format!("the retry must clear the pre-check and delete: {error}"))?;
    assert!(
        crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
            .await?
            .is_none(),
        "the retry's teardown and finalize delete the row"
    );

    Ok(())
}

/// Same outcome as on direct, with the runtime client resolved from the
/// active execution's pod instead of the `node_direct` endpoint.
#[tokio::test(flavor = "current_thread")]
async fn resume_uses_resolved_runtime_without_async_observation() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let node = insert_kubernetes_worker_node(&db.pool).await?;
    for (generation, supported) in [(Some(1), true), (None, true), (Some(1), false)] {
        let id = SandboxId::new();
        let builder = pplx_space_node_api_sim::SimWorkerHarness::builder(
            crate::test_support::kubernetes::WORKER_NODE,
        )
        .with_internal_api();
        let worker = if supported {
            builder
        } else {
            builder.without_activation_policy_support()
        }
        .start()
        .await?;
        insert_pooled_sandbox(&db.pool, id, "k8s", Some(node), None, None).await?;
        let pod = insert_live_execution(&db.pool, id, RouteIdentity::Published)
            .await?
            .pod;
        let mut record = pplx_space_node_api_sim::SandboxRecord::new_creating(
            id.to_string(),
            "seed".into(),
            "fc".into(),
            "test".into(),
            None,
            false,
        );
        record.status = "paused".into();
        record.execution_generation = generation;
        worker.state().insert_new(record).await?;
        let (substrate, _) = substrate_over_pods(&db.pool, worker.port(), vec![pod])?;
        let controller = SandboxController::new(kubernetes(substrate));
        let mut client = controller
            .substrate()
            .runtime_client(
                id,
                crate::controllers::substrate::RecoveryCharge::exempt_for_tests(),
            )
            .await?;
        let request = controller
            .lifecycle
            .resume_request_with_current_policy(
                &Db::from(db.pool.clone()),
                id,
                &mut client,
                crate::controllers::substrate::ActivationOptions {
                    blocking: true,
                    ready_timeout: std::time::Duration::from_secs(5),
                },
            )
            .await;
        if !supported {
            assert_eq!(
                request.unwrap_err().status(),
                axum::http::StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(worker.state().get(&id.to_string()).await?.status, "paused");
            continue;
        }
        let request = request?;
        assert_eq!(request.expected_execution_generation, generation);
        client.resume_sandbox(request).await?;
        assert_eq!(worker.state().get(&id.to_string()).await?.status, "running");
    }
    Ok(())
}

/// Only a cold create reads the slot check. A start or wake of a `stopped`
/// sandbox may be bound to the node its disk is on, a `created` one may
/// already have a pod, and a restore may reuse one, so on a full cluster with
/// the check on, every action and implicit wake is still admitted.
#[tokio::test(flavor = "current_thread")]
async fn actions_and_implicit_wakes_are_not_slot_checked() -> TestResult {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused@localhost/unused")
        .expect("lazy pool builds without connecting");
    let admission = std::sync::Arc::new(
        crate::test_support::kubernetes::full_cluster_slot_check_admission(&pool),
    );
    admission
        .admit_cold_create()
        .await
        .expect_err("the fixture's cluster is full");
    let controller = SandboxController::with_cluster_admission(
        kubernetes(
            crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
                pool.clone(),
            ),
        ),
        crate::test_support::kubernetes::full_cluster_slot_check_admission(&pool),
    );
    let attribution = crate::controllers::substrate::ActivationAttribution::native();
    for action in [SandboxAction::Start, SandboxAction::Wake] {
        for lifecycle in [
            None,
            Some(SandboxLifecycle::Created),
            Some(SandboxLifecycle::Stopped),
            Some(SandboxLifecycle::Suspended),
        ] {
            controller
                .lifecycle
                .admit_action_cluster_activation(action, lifecycle, SandboxId::new(), &attribution)
                .await
                .unwrap_or_else(|error| panic!("{action:?} from {lifecycle:?}: {error:?}"));
        }
    }
    for lifecycle in ["created", "stopped", "suspended"] {
        let sandbox =
            crate::controllers::substrate::kubernetes::test_fixtures::test_sandbox_with_lifecycle(
                lifecycle,
            );
        super::charge_implicit_activation(Some(&admission), &sandbox)
            .await
            .unwrap_or_else(|error| panic!("implicit wake from {lifecycle}: {error:?}"));
    }

    let backlog_admission =
        std::sync::Arc::new(crate::test_support::kubernetes::unscheduled_backlog_admission(&pool));
    assert_eq!(
        backlog_admission
            .admit_cold_create()
            .await
            .expect_err("the fixture's unscheduled-pod backlog is at the ceiling")
            .kind(),
        crate::controllers::substrate::ActivationRejectionKind::UnscheduledPodBacklog,
    );
    let backlog_controller = SandboxController::with_cluster_admission(
        kubernetes(
            crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
                pool.clone(),
            ),
        ),
        crate::test_support::kubernetes::unscheduled_backlog_admission(&pool),
    );
    for action in [SandboxAction::Start, SandboxAction::Wake] {
        for lifecycle in [
            None,
            Some(SandboxLifecycle::Created),
            Some(SandboxLifecycle::Stopped),
            Some(SandboxLifecycle::Suspended),
        ] {
            backlog_controller
                .lifecycle
                .admit_action_cluster_activation(action, lifecycle, SandboxId::new(), &attribution)
                .await
                .unwrap_or_else(|error| panic!("backlog {action:?} from {lifecycle:?}: {error:?}"));
        }
    }
    for lifecycle in ["created", "stopped", "suspended"] {
        let sandbox =
            crate::controllers::substrate::kubernetes::test_fixtures::test_sandbox_with_lifecycle(
                lifecycle,
            );
        super::charge_implicit_activation(Some(&backlog_admission), &sandbox)
            .await
            .unwrap_or_else(|error| panic!("backlog implicit wake from {lifecycle}: {error:?}"));
    }
    Ok(())
}

/// A create rolled back after a confirmed teardown stops counting against
/// its client's live cap at once, as a deleted sandbox does, rather than
/// holding the slot until its pending member lapses.
#[tokio::test(flavor = "current_thread")]
async fn a_rolled_back_create_stops_counting_against_the_live_cap() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        inert_kubernetes_client, substrate_with_store,
    };
    let Some((_node, redis_url)) = pplx_space_db_test_fixtures::try_redis_url().await? else {
        return Ok(());
    };
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let cap = crate::client_live_cap::ClientLiveCap::for_tests(
        Substrate::from_kubernetes(
            crate::controllers::substrate::kubernetes::KubernetesSubstrate::with_seeded_caches(
                pool.clone(),
                inert_kubernetes_client(),
                1,
                Vec::new(),
            ),
        ),
        &redis_url,
        "alpha",
        std::num::NonZeroU64::new(1).expect("nonzero"),
        std::time::Duration::from_secs(30),
    );
    let controller = SandboxController::with_cluster_admission(
        kubernetes(substrate_with_store(pool.clone())),
        crate::cluster_admission::ClusterSandboxAdmission::with_config(
            kubernetes(substrate_with_store(pool.clone())),
            crate::test_support::enabled_config(),
            pplx_space_feature_flags::FeatureFlagClient::disabled(),
        )
        .with_live_cap(cap.clone()),
    );
    let alpha = pplx_space_accounts::ClientId::parse("alpha")?;
    let created = SandboxId::new();
    cap.reserve(&alpha, created)
        .await
        .map_err(|refusal| refusal.message)?
        .expect("admitted under the cap")
        .keep();
    cap.precheck(&alpha, SandboxId::new())
        .await
        .expect_err("the created sandbox counts");

    controller
        .rollback_created_sandbox(&Db::from(pool.clone()), created)
        .await;
    cap.precheck(&alpha, SandboxId::new())
        .await
        .expect("the rolled-back create no longer counts");
    Ok(())
}

/// Direct twin for substrate-level fenced teardown lives in
/// `crates/l40_api/substrate/direct/src/tests.rs`
/// (`delete_execution_fenced_refuses_replacement_and_blocks_concurrent_activation`).
/// Here `rollback_created_sandbox_fenced` exercises controller-owned lifecycle
/// restoration after a substrate teardown failure or async future cancellation.
#[tokio::test(flavor = "current_thread")]
async fn rollback_created_sandbox_fenced_restores_failed_on_error_or_cancellation() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        KubeReply, kube_status, scripted_kube_client, scripted_kube_client_async,
        substrate_with_store_and_client,
    };
    use pplx_space_sandbox_store::create::{self as c, CreateRollbackFence};
    use pplx_space_sandbox_store::get as get_sbx;
    use pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim;

    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(3).await?;
    let pool = db.pool.clone();
    let db_handle = Db::from(pool.clone());
    let (pool_ref, db_ref) = (&pool, &db_handle);
    let mk_fence = |created_at, execution_generation| CreateRollbackFence {
        created_at,
        active_node_id: None,
        restore_lease_token: None,
        execution_generation,
        activation_attempt_id: None,
        only_failed: false,
    };
    let seed_k8s = |lifecycle: &'static str, exec_pod: Option<&'static str>| async move {
        let id = SandboxId::new();
        pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox(pool_ref, id, lifecycle)
            .await?;
        if let Some(pod_name) = exec_pod {
            insert_creating_claim(pool_ref, id, 1, pod_name, "space").await?;
        }
        let row = get_sbx(db_ref, id).await?.expect("seeded row");
        let f = mk_fence(row.created_at, exec_pod.map(|_| 1));
        pplx_space_db_test_fixtures::TestDbResult::Ok((id, row, f))
    };
    let (err_client, err_log) = scripted_kube_client(|_| {
        kube_status(hyper::http::StatusCode::INTERNAL_SERVER_ERROR, "Err")
    });
    let err_sub = substrate_with_store_and_client(pool.clone(), err_client);
    let controller = SandboxController::new(kubernetes(err_sub));

    for (lifecycle, exec_pod, bad_att, exp_rem, exp_lc) in [
        ("creating", None, false, true, ""),
        ("stopped", None, false, false, "stopped"),
        ("creating", Some("sbx-teardown-err"), false, false, "failed"),
        ("creating", Some("sbx-other-att"), true, false, "creating"),
    ] {
        let (sbx_id, _, mut fence) = seed_k8s(lifecycle, exec_pod).await?;
        if bad_att {
            fence.activation_attempt_id =
                Some(pplx_space_sandbox_model::SandboxActivationAttemptId::new());
        }
        let rem = controller
            .rollback_created_sandbox_fenced(&db_handle, sbx_id, fence)
            .await;
        assert_eq!(rem, exp_rem);
        if exp_rem {
            assert!(
                controller
                    .rollback_created_sandbox_fenced(&db_handle, sbx_id, fence)
                    .await
            );
        }
        let after = get_sbx(&db_handle, sbx_id).await?;
        assert_eq!(after.is_none(), exp_rem);
        if !exp_rem {
            assert_eq!(after.expect("kept row").lifecycle, exp_lc);
        }
    }
    assert!(
        err_log
            .lock()
            .unwrap()
            .iter()
            .all(|r| !r.path.ends_with("sbx-other-att"))
    );

    let assert_lc = |id: SandboxId, expected: &'static str| async move {
        assert_eq!(get_sbx(db_ref, id).await?.expect("row").lifecycle, expected);
        TestResult::Ok(())
    };
    let wait_for_lc = |id: SandboxId, expected: Option<&'static str>| async move {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while get_sbx(db_ref, id)
            .await?
            .as_ref()
            .map(|r| r.lifecycle.as_str())
            != expected
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {expected:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        TestResult::Ok(())
    };
    let delete_entered = std::sync::Arc::new(tokio::sync::Notify::new());
    let notify_entered = std::sync::Arc::clone(&delete_entered);
    let (hang_client, _) = scripted_kube_client(move |_| {
        notify_entered.notify_one();
        KubeReply::Hang
    });
    let hang_sub = substrate_with_store_and_client(pool.clone(), hang_client);
    let hang_controller = SandboxController::new(kubernetes(hang_sub));
    let (sbx_cancel, _, cancel_fence) = seed_k8s("creating", Some("sbx-cancel-pod")).await?;
    {
        let rollback =
            hang_controller.rollback_created_sandbox_fenced(&db_handle, sbx_cancel, cancel_fence);
        tokio::pin!(rollback);
        tokio::select! {
            () = delete_entered.notified() => {}
            _ = &mut rollback => panic!("hanging rollback returned early"),
        }
        assert_lc(sbx_cancel, "deleting").await?;
    }
    wait_for_lc(sbx_cancel, Some("failed")).await?;

    // Cancellation after confirmed teardown finishes deleting the row and
    // observed state in the background instead of restoring `failed`.
    let obs_node = pplx_space_accounts::NodeId::new();
    insert_ready_worker_node(&pool, obs_node).await?;
    let (sbx_post, _, post_fence) = seed_k8s("creating", None).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_observed_states (sandbox_id, node_id, status) VALUES ($1, $2, 'running')"
    ))
    .bind(sbx_post.as_uuid())
    .bind(obs_node.as_uuid())
    .execute(&pool)
    .await?;
    let mut lock_tx = pool.begin().await?;
    let wait_blocked_pid =
        |holder_pid: i32| async move {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            while !sqlx::query_scalar::<_, bool>(sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))"
        ))
        .bind(holder_pid)
        .fetch_one(pool_ref)
        .await?
        {
            assert!(tokio::time::Instant::now() < deadline, "cleanup lock wait timed out");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
            TestResult::Ok(())
        };
    let holder_pid: i32 = sqlx::query_scalar(sql!(
        "SELECT pg_backend_pid() FROM sandbox_observed_states WHERE sandbox_id = $1 FOR UPDATE"
    ))
    .bind(sbx_post.as_uuid())
    .fetch_one(&mut *lock_tx)
    .await?;
    {
        let post_rb = controller.rollback_created_sandbox_fenced(&db_handle, sbx_post, post_fence);
        tokio::pin!(post_rb);
        tokio::select! {
            res = wait_blocked_pid(holder_pid) => res?,
            _ = &mut post_rb => panic!("blocked post-teardown cleanup returned early"),
        }
    }
    lock_tx.rollback().await?;
    wait_for_lc(sbx_post, None).await?;
    let obs_rem: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_observed_states WHERE sandbox_id = $1"
    ))
    .bind(sbx_post.as_uuid())
    .fetch_one(&pool)
    .await?;
    assert_eq!(obs_rem, 0);

    // Deferred release: a running `delete_sandbox` operation after `xmin`
    // moved keeps the claim alive (`false`) until the operation exits without
    // taking ownership, then restores `failed` (`true`).
    let (sbx_def, def_row, def_fence) = seed_k8s("creating", None).await?;
    let slot = c::CreateRollbackClaimSlot::new();
    let mut claim_tx = pool.begin().await?;
    let def_claim = c::claim_failed_create_for_delete(&mut *claim_tx, sbx_def, def_fence, None)
        .await?
        .expect("claimed def");
    claim_tx.commit().await?;
    slot.confirm(def_claim);
    let op_id = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state)
         VALUES ($1, $2, 'delete_sandbox', 'sandbox', $3, 'running')"
    ))
    .bind(op_id)
    .bind(def_row.org_id)
    .bind(sbx_def.to_string())
    .execute(&pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'deleting' WHERE id = $1"
    ))
    .bind(sbx_def.as_uuid())
    .execute(&pool)
    .await?;
    let fail_op = |id: uuid::Uuid| async move {
        sqlx::query(sql!(
            "UPDATE public_operations SET state = 'failed' WHERE operation_id = $1"
        ))
        .bind(id)
        .execute(pool_ref)
        .await?;
        TestResult::Ok(())
    };
    use crate::controllers::substrate::release_create_rollback_claim as rel_claim;
    assert!(!rel_claim(&db_handle, sbx_def, def_fence, &slot).await && !slot.is_empty());
    assert_lc(sbx_def, "deleting").await?;
    fail_op(op_id).await?;
    assert!(rel_claim(&db_handle, sbx_def, def_fence, &slot).await && slot.is_empty());
    wait_for_lc(sbx_def, Some("failed")).await?;

    // Live and cancelled callers both survive a transient post-pod-delete
    // tracking error, retry settlement when an activation-completion receipt
    // clears `activation_attempt_id` on the same route (while refusing a
    // different route), report `true` if an explicit delete removes the row
    // before confirmed preparation reclaims it, defer while a preflight
    // `delete_sandbox` operation is `running`, and settle once it exits.
    use pplx_space_sandbox_model::SandboxActivationAttemptId as AttId;
    let (live_att, sup_att) = (AttId::new(), AttId::new());
    let (sbx_live, _, mut live_fence) = seed_k8s("creating", Some("sbx-live-pod")).await?;
    let (sbx_sup, _, mut sup_fence) = seed_k8s("creating", Some("sbx-sup-pod")).await?;
    let (sbx_gone, _, gone_fence) = seed_k8s("creating", Some("sbx-gone-pod")).await?;
    let (sbx_ret, _, ret_fence) = seed_k8s("creating", Some("sbx-ret-pod")).await?;
    (
        live_fence.activation_attempt_id,
        sup_fence.activation_attempt_id,
    ) = (Some(live_att), Some(sup_att));
    for (id, uid, att) in [
        (sbx_live, "uid-live", Some(live_att.as_uuid())),
        (sbx_sup, "uid-sup", Some(sup_att.as_uuid())),
        (sbx_gone, "uid-gone", None),
        (sbx_ret, "uid-ret", None),
    ] {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET pod_uid = $2, activation_attempt_id = $3, route_activation_id = $3 WHERE sandbox_id = $1"
        ))
        .bind(id.as_uuid())
        .bind(uid)
        .bind(att)
        .execute(&pool)
        .await?;
    }
    sqlx::raw_sql(sql!(
        "CREATE SEQUENCE _retire_seq;
         CREATE FUNCTION fail_k8s_exec_retire_once() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF OLD.active AND NOT NEW.active THEN
                 CASE nextval('_retire_seq')
                     WHEN 1, 3 THEN RAISE EXCEPTION 'injected post-pod-delete tracking failure';
                     WHEN 4 THEN
                         INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state)
                         SELECT '01950000-0000-7000-8000-000000000099'::uuid, org_id, 'delete_sandbox', 'sandbox', OLD.sandbox_id::text, 'running'
                         FROM sandboxes WHERE id = OLD.sandbox_id;
                     ELSE NULL;
                 END CASE;
             END IF;
             RETURN NEW;
         END; $$;
         CREATE TRIGGER trg_fail_k8s_exec_retire_once BEFORE UPDATE ON sandbox_k8s_executions
         FOR EACH ROW EXECUTE FUNCTION fail_k8s_exec_retire_once();
         CREATE FUNCTION complete_att_on_settle() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF (SELECT is_called FROM _retire_seq) AND NEW.lifecycle = 'deleting' THEN
                 UPDATE sandbox_k8s_executions
                    SET activation_attempt_id = NULL,
                        route_activation_id = CASE WHEN pod_name = 'sbx-sup-pod'
                            THEN '01950000-0000-7000-8000-000000000088'::uuid ELSE route_activation_id END
                  WHERE sandbox_id = NEW.id AND activation_attempt_id IS NOT NULL;
             END IF;
             RETURN NULL;
         END; $$;
         CREATE CONSTRAINT TRIGGER trg_complete_att_on_settle AFTER UPDATE ON sandboxes
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION complete_att_on_settle();"
    ))
    .execute(&pool)
    .await?;
    use std::sync::{Arc, Mutex};
    let (del_entered, del_release) = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let (del_entered_k, del_release_k) = (Arc::clone(&del_entered), Arc::clone(&del_release));
    let deleted_pods = Arc::new(Mutex::new(std::collections::HashSet::<String>::new()));
    let deleted_pods_k = Arc::clone(&deleted_pods);
    let (ret_client, _) = scripted_kube_client_async(move |req| {
        let (entered, release, deleted_pods) = (
            Arc::clone(&del_entered_k),
            Arc::clone(&del_release_k),
            Arc::clone(&deleted_pods_k),
        );
        async move {
            use hyper::http::{Method, StatusCode};
            let pod = [
                ("sbx-live-pod", "uid-live"),
                ("sbx-sup-pod", "uid-sup"),
                ("sbx-gone-pod", "uid-gone"),
                ("sbx-ret-pod", "uid-ret"),
            ]
            .into_iter()
            .find(|(name, _)| req.path.ends_with(name));
            match (req.method, pod) {
                (Method::GET, Some((name, uid)))
                    if !deleted_pods.lock().unwrap().contains(name) =>
                {
                    let body = serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": "space", "uid": uid}});
                    KubeReply::Json(StatusCode::OK, body)
                }
                (Method::DELETE, Some((name, _)))
                    if deleted_pods.lock().unwrap().insert(name.into()) =>
                {
                    if name != "sbx-live-pod" {
                        entered.notify_one();
                        release.notified().await;
                    }
                    kube_status(StatusCode::OK, "Success")
                }
                _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
            }
        }
    });
    let ret_sub = substrate_with_store_and_client(pool.clone(), ret_client);
    let ret_controller = SandboxController::new(kubernetes(ret_sub));
    let live_ok = ret_controller
        .rollback_created_sandbox_fenced(&db_handle, sbx_live, live_fence)
        .await;
    assert!(live_ok && get_sbx(&db_handle, sbx_live).await?.is_none());
    let sup_slot = c::CreateRollbackClaimSlot::new();
    sup_slot.mark_node_delete_admitted();
    let sup_prep = ret_controller
        .lifecycle
        .substrate
        .prepare_confirmed_create_rollback(&db_handle, sbx_sup, sup_fence, &sup_slot)
        .await?;
    use crate::controllers::substrate::ConfirmedRollbackPrep::Superseded;
    assert!(sup_prep == Superseded && !deleted_pods.lock().unwrap().contains("sbx-sup-pod"));

    {
        let gone_rb =
            ret_controller.rollback_created_sandbox_fenced(&db_handle, sbx_gone, gone_fence);
        tokio::pin!(gone_rb);
        tokio::select! { () = del_entered.notified() => {}, _ = &mut gone_rb => panic!("early") }
        sqlx::query(sql!("DELETE FROM sandboxes WHERE id = $1"))
            .bind(sbx_gone.as_uuid())
            .execute(&pool)
            .await?;
        del_release.notify_one();
        assert!(gone_rb.await);
    }

    {
        let rb = ret_controller.rollback_created_sandbox_fenced(&db_handle, sbx_ret, ret_fence);
        tokio::pin!(rb);
        tokio::select! { () = del_entered.notified() => {}, _ = &mut rb => panic!("early") }
    }
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_lc(sbx_ret, "deleting").await?;
    del_release.notify_one();
    let trig_op = uuid::Uuid::parse_str("01950000-0000-7000-8000-000000000099")?;
    let op_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (SELECT 1 FROM public_operations WHERE operation_id = $1 AND state = 'running')"
    ))
    .bind(trig_op)
    .fetch_one(&pool)
    .await?
    {
        assert!(tokio::time::Instant::now() < op_deadline, "injected op missing");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    for _ in 0..2 {
        let mut hold_tx = pool.begin().await?;
        let pid: i32 = sqlx::query_scalar(sql!(
            "SELECT pg_backend_pid() FROM sandboxes WHERE id = $1 FOR SHARE"
        ))
        .bind(sbx_ret.as_uuid())
        .fetch_one(&mut *hold_tx)
        .await?;
        wait_blocked_pid(pid).await?;
        hold_tx.rollback().await?;
    }
    assert_lc(sbx_ret, "deleting").await?;
    fail_op(trig_op).await?;
    wait_for_lc(sbx_ret, None).await?;
    Ok(())
}

/// No direct twin: the v2 admin route drains only Kubernetes nodes. A stop
/// or kill of a sandbox whose node has a v2 drain recorded is refused at the
/// action's entry, with the drain's retryable 503 and `Retry-After`,
/// before its `*_requested` event, so an operation retrying the refused stop
/// leaves no orphaned event. A rollback without restart is refused the same
/// way, before any runtime call. The gate follows the node's persisted drain:
/// this controller reads no drain v2 switch. Once the node has no drain, the
/// stop goes on to its runtime as before, emitting its requested event.
#[tokio::test(flavor = "current_thread")]
async fn a_stop_under_a_v2_drain_is_refused_before_its_requested_event() -> TestResult {
    use axum::response::IntoResponse as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    let db = pg_test_db_with_max_connections(3).await?;
    let node_id = pplx_space_accounts::NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    let node_uid = ready_worker_node_uid(node_id);
    // A v2 drain as the admin route starts one: `draining` with its start
    // stamped, then the v2 columns, holding for no time.
    if !update_drain_columns(
        &db.pool,
        node_id,
        DrainColumnsUpdate {
            phase: Some("draining"),
            set_started_at: true,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: None,
        },
    )
    .await?
    {
        return Err("the registered node takes the drain".into());
    }
    start_v2_drain(&mut *db.pool.acquire().await?, node_id, 0).await?;
    let generation = drain_v2_columns(&db.pool, node_id)
        .await?
        .and_then(|columns| columns.status)
        .ok_or("the v2 drain records its status")?
        .generation;
    let sandbox_id = SandboxId::new();
    let network_policy = serde_json::to_value(NetworkPolicyV1::default())?;
    insert_pooled_sandbox(
        &db.pool,
        sandbox_id,
        "k8s",
        Some(node_id),
        Some(&network_policy),
        Some(ActionStamp::Resume),
    )
    .await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(&db.pool, sandbox_id)
        .await?
        .expect("sandbox row exists");
    let controller = SandboxController::new(kubernetes(
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
            db.pool.clone(),
        ),
    ));
    let pool_db = Db::from(db.pool.clone());
    let act = |action: SandboxAction| {
        controller.action(
            &pool_db,
            sandbox_id,
            Some(&sandbox),
            crate::metrics::sandbox::api::SandboxApiMetricIdentity::native(action.as_str()),
            action,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
    };

    for (action, requested) in [
        (SandboxAction::Stop, "stop_requested"),
        (SandboxAction::Kill, "kill_requested"),
    ] {
        let capture = SandboxEventCapture::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let refused = act(action)
            .await
            .expect_err("a stop under a v2 drain is refused");
        drop(guard);
        assert!(
            refused.to_string().contains("under a v2 node drain"),
            "{action}: {refused}"
        );
        let response = refused.into_response();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "{action}"
        );
        assert!(
            response
                .headers()
                .contains_key(axum::http::header::RETRY_AFTER),
            "{action}"
        );
        let emitted = capture.types.lock().unwrap().clone();
        assert!(
            !emitted.iter().any(|event_type| event_type == requested),
            "{action}: a refused stop emits no {requested}; saw {emitted:?}"
        );
    }

    let refused = controller
        .rollback(
            &Db::from(db.pool.clone()),
            &sandbox,
            sandbox_id,
            "d-snap".to_owned(),
            false,
        )
        .await
        .expect_err("a rollback without restart under a v2 drain is refused");
    assert!(
        refused.to_string().contains("under a v2 node drain"),
        "{refused}"
    );
    assert_eq!(
        refused.into_response().status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );

    // The node's drain gone, the stop goes on to the runtime.
    if !update_drain_columns(
        &db.pool,
        node_id,
        DrainColumnsUpdate {
            phase: None,
            set_started_at: false,
            clear_started_at: false,
            terminate_decrement_capacity: None,
            drain_mode: None,
        },
    )
    .await?
    {
        return Err("the v2 node takes the undrain".into());
    }
    if !finish_v2_cancel(
        &db.pool,
        node_id,
        i64::try_from(generation)?,
        Some(&node_uid),
    )
    .await?
    {
        return Err("the undrained v2 node finishes its cancel".into());
    }
    let capture = SandboxEventCapture::default();
    let guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    let answer = act(SandboxAction::Stop).await;
    drop(guard);
    if let Err(err) = &answer {
        assert!(
            !err.to_string().contains("node drain"),
            "an undrained node's stop isn't refused by a drain: {err}"
        );
    }
    let emitted = capture.types.lock().unwrap().clone();
    assert!(
        emitted
            .iter()
            .any(|event_type| event_type == "stop_requested"),
        "{emitted:?}"
    );
    Ok(())
}
