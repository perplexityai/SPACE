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
        if generation.is_some() {
            // A worker can roll back to paused while the control row stays started.
            assert!(stamp_action_lifecycle(&db.pool, id, ActionStamp::Resume).await?);
            worker.state().set_status(&id.to_string(), "paused").await?;
            let row = crate::controllers::sandbox::fetch_sandbox(&db.pool, id)
                .await?
                .ok_or("missing resident")?;
            assert_eq!(row.lifecycle, "started");
            // Both callers observed the pause before the first resume.
            for _ in 0..2 {
                controller
                    .connect_wake(
                        &Db::from(db.pool.clone()),
                        &row,
                        SandboxApiMetricIdentity::ecw("connect"),
                        Some(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Paused),
                        ActivationClient::Native,
                        std::time::Instant::now(),
                    )
                    .await?;
            }
            assert_eq!(worker.state().get(&id.to_string()).await?.status, "running");
            assert!(worker.state().wakes(&id.to_string()).await.is_empty());
        }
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

/// A create the node gave up is removed pod first: while the API server
/// rejects the pod's delete, the failed row and the retired execution naming
/// the pod both stay, and once it accepts, the row goes. A failed row whose
/// execution is still active, and a row its create still owns, aren't this
/// path's to remove.
#[tokio::test(flavor = "current_thread")]
async fn a_create_its_node_failed_keeps_its_row_until_the_pod_delete_is_accepted() -> TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::{
        KubeRequest, kube_status, scripted_kube_client, substrate_with_store_and_client,
    };
    use hyper::http::{Method, StatusCode};
    use pplx_space_db_test_fixtures::pg_test_db;
    use pplx_space_sandbox_store::create::CreateRollbackFence;
    use pplx_space_sandbox_store::k8s_executions::{
        claim::insert_creating_claim, inactive_pod_names,
    };

    let db = pg_test_db().await?;
    let pool = &db.pool;
    let dbh = Db::from(pool.clone());
    let seed = async |lifecycle: &str, pod: &str, retired: bool| {
        let id = SandboxId::new();
        pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox(pool, id, lifecycle).await?;
        insert_creating_claim(pool, id, 1, pod, "space").await?;
        if retired {
            sqlx::query(sql!(
                "UPDATE sandbox_k8s_executions
                    SET active = FALSE, state = 'replaced', terminated_at = clock_timestamp()
                  WHERE sandbox_id = $1"
            ))
            .bind(id)
            .execute(pool)
            .await?;
        }
        let row = pplx_space_sandbox_store::get(&dbh, id)
            .await?
            .ok_or("no row")?;
        pplx_space_db_test_fixtures::TestDbResult::Ok((id, row.created_at))
    };
    let lifecycle = async |id| -> TestResult<Option<String>> {
        Ok(pplx_space_sandbox_store::get(&dbh, id)
            .await?
            .map(|row| row.lifecycle))
    };
    let controller = |status| {
        let (client, log) = scripted_kube_client(move |_| kube_status(status, "Scripted"));
        let substrate = substrate_with_store_and_client(pool.clone(), client);
        (SandboxController::new(kubernetes(substrate)), log)
    };

    let fence = |created_at| CreateRollbackFence {
        created_at,
        active_node_id: None,
        restore_lease_token: None,
        execution_generation: Some(1),
        activation_attempt_id: None,
        only_failed: true,
    };
    let deletes_pod =
        |r: &KubeRequest| r.method == Method::DELETE && r.path.ends_with("/sbx-given-up");
    let (rejecting, rejected) = controller(StatusCode::INTERNAL_SERVER_ERROR);
    let (id, created_at) = seed("failed", "sbx-given-up", true).await?;
    let changed_at = async || -> TestResult<Option<time::OffsetDateTime>> {
        Ok(pplx_space_sandbox_store::get(&dbh, id)
            .await?
            .map(|row| row.lifecycle_changed_at))
    };
    let failed_at = changed_at().await?;
    assert_eq!(
        rejecting
            .remove_node_failed_create(&dbh, id, fence(created_at))
            .await,
        Some(false)
    );
    assert!(rejected.lock().unwrap().iter().any(deletes_pod));
    assert_eq!(lifecycle(id).await?.as_deref(), Some("failed"));
    // The row never left `failed`: a claim put back would have moved the clock.
    assert_eq!(changed_at().await?, failed_at);
    assert_eq!(inactive_pod_names(pool, id).await?, ["sbx-given-up"]);

    let (accepting, accepted) = controller(StatusCode::OK);
    assert_eq!(
        accepting
            .remove_node_failed_create(&dbh, id, fence(created_at))
            .await,
        Some(true)
    );
    assert_eq!(lifecycle(id).await?, None);
    assert!(accepted.lock().unwrap().iter().any(deletes_pod));

    let (untouched, requests) = controller(StatusCode::NOT_FOUND);
    for (stored, pod, retired) in [
        ("failed", "sbx-still-active", false),
        ("creating", "sbx-owned", true),
    ] {
        let (id, created_at) = seed(stored, pod, retired).await?;
        // An older retired execution doesn't make an active one removable.
        sqlx::query(sql!(
            "INSERT INTO sandbox_k8s_executions
                    (sandbox_id, generation, pod_name, pod_namespace, state, active, terminated_at)
             VALUES ($1, 0, $2, 'space', 'replaced', FALSE, clock_timestamp())"
        ))
        .bind(id)
        .bind(format!("{pod}-older"))
        .execute(pool)
        .await?;
        assert_eq!(
            untouched
                .remove_node_failed_create(&dbh, id, fence(created_at))
                .await,
            None
        );
        assert_eq!(lifecycle(id).await?.as_deref(), Some(stored));
    }
    // A successor's execution, though retired, isn't this create's to remove.
    let (id, created_at) = seed("failed", "sbx-superseded", true).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
                (sandbox_id, generation, pod_name, pod_namespace, state, active, terminated_at)
         VALUES ($1, 2, 'sbx-successor', 'space', 'replaced', FALSE, clock_timestamp())"
    ))
    .bind(id)
    .execute(pool)
    .await?;
    assert_eq!(
        untouched
            .remove_node_failed_create(&dbh, id, fence(created_at))
            .await,
        None
    );
    assert_eq!(lifecycle(id).await?.as_deref(), Some("failed"));
    assert!(requests.lock().unwrap().is_empty());
    Ok(())
}

/// Direct twin lives in `crates/l40_api/substrate/direct/src/tests.rs`
/// (`delete_execution_fenced_refuses_replacement_and_blocks_concurrent_activation`).
#[tokio::test(flavor = "current_thread")]
async fn rollback_created_sandbox_fenced_restores_failed_on_error_or_cancellation() -> TestResult {
    use crate::controllers::substrate::{
        ConfirmedRollbackPrep::{Prepared, Superseded},
        kubernetes::test_fixtures::{
            KubeReply, kube_status, scripted_kube_client, scripted_kube_client_async,
            substrate_with_store_and_client as sub_with_client,
        },
        release_create_rollback_claim as rel_claim,
    };
    use hyper::http::{Method, StatusCode};
    use pplx_space_sandbox_model::SandboxActivationAttemptId as AttId;
    use pplx_space_sandbox_store::{
        create::{self as c, CreateRollbackClaimSlot as Slot, CreateRollbackFence},
        get as get_sbx,
        k8s_executions::claim::insert_creating_claim,
    };
    use std::sync::{Arc, Mutex};

    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(3).await?;
    let (pool, dbh) = (db.pool.clone(), Db::from(db.pool.clone()));
    let (pool_ref, db_ref) = (&pool, &dbh);
    let mk_fence = |created_at, execution_generation| CreateRollbackFence {
        created_at,
        active_node_id: None,
        restore_lease_token: None,
        execution_generation,
        activation_attempt_id: None,
        only_failed: false,
    };
    let seed_k8s = |lc: &'static str, exec_pod: Option<&'static str>| async move {
        let id = SandboxId::new();
        pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox(pool_ref, id, lc).await?;
        if let Some(pod_name) = exec_pod {
            insert_creating_claim(pool_ref, id, 1, pod_name, "space").await?;
        }
        let row = get_sbx(db_ref, id).await?.expect("seeded row");
        let f = mk_fence(row.created_at, exec_pod.map(|_| 1));
        pplx_space_db_test_fixtures::TestDbResult::Ok((id, row, f))
    };
    let mk_ctrl = |cl| SandboxController::new(kubernetes(sub_with_client(pool.clone(), cl)));
    macro_rules! rb_f {
        ($c:expr, $id:expr, $f:expr) => {
            $c.rollback_created_sandbox_fenced(db_ref, $id, $f)
        };
    }
    let (err_client, err_log) =
        scripted_kube_client(|_| kube_status(StatusCode::INTERNAL_SERVER_ERROR, "Err"));
    let ctrl = mk_ctrl(err_client);

    for (lc, exec_pod, bad_att, exp_rem, exp_lc) in [
        ("creating", None, false, true, ""),
        ("stopped", None, false, false, "stopped"),
        ("creating", Some("sbx-teardown-err"), false, false, "failed"),
        ("creating", Some("sbx-other-att"), true, false, "creating"),
    ] {
        let (id, _, mut f) = seed_k8s(lc, exec_pod).await?;
        if bad_att {
            f.activation_attempt_id = Some(AttId::new());
        }
        assert!(rb_f!(ctrl, id, f).await == exp_rem && (!exp_rem || rb_f!(ctrl, id, f).await));
        let got = get_sbx(db_ref, id).await?;
        assert_eq!(
            got.as_ref().map(|r| r.lifecycle.as_str()),
            (!exp_rem).then_some(exp_lc)
        );
    }
    let no_other = err_log
        .lock()
        .unwrap()
        .iter()
        .all(|r| !r.path.ends_with("sbx-other-att"));
    assert!(no_other);

    async fn poll_until<Fut: std::future::Future<Output = TestResult<bool>>>(
        mut pred: impl FnMut() -> Fut,
    ) -> TestResult {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !pred().await? {
            assert!(tokio::time::Instant::now() < deadline, "timed out");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Ok(())
    }
    let assert_lc = |id: SandboxId, exp: &'static str| async move {
        assert_eq!(get_sbx(db_ref, id).await?.expect("row").lifecycle, exp);
        TestResult::Ok(())
    };
    let wait_for_lc = |id: SandboxId, exp: Option<&'static str>| {
        poll_until(move || async move {
            let cur = get_sbx(db_ref, id).await?;
            Ok(cur.as_ref().map(|r| r.lifecycle.as_str()) == exp)
        })
    };
    let mk_notify = || Arc::new(tokio::sync::Notify::new());
    let (delete_entered, del_entered, del_release) = (mk_notify(), mk_notify(), mk_notify());
    let notify_entered = Arc::clone(&delete_entered);
    let (hang_client, _) = scripted_kube_client(move |_| {
        notify_entered.notify_one();
        KubeReply::Hang
    });
    let hang_ctrl = mk_ctrl(hang_client);
    let (sbx_cancel, _, cancel_f) = seed_k8s("creating", Some("sbx-cancel-pod")).await?;
    {
        let rb = rb_f!(hang_ctrl, sbx_cancel, cancel_f);
        tokio::pin!(rb);
        tokio::select! { () = delete_entered.notified() => {}, _ = &mut rb => panic!("early") }
        assert_lc(sbx_cancel, "deleting").await?;
    }
    wait_for_lc(sbx_cancel, Some("failed")).await?;

    let obs_node = pplx_space_accounts::NodeId::new();
    insert_ready_worker_node(&pool, obs_node).await?;
    let (sbx_post, _, post_f) = seed_k8s("creating", None).await?;
    let exec_sql =
        |q: &'static str, id: SandboxId| sqlx::query(q).bind(id.as_uuid()).execute(pool_ref);
    sqlx::query(sql!("INSERT INTO sandbox_observed_states (sandbox_id, node_id, status) VALUES ($1, $2, 'running')"))
        .bind(sbx_post.as_uuid())
        .bind(obs_node.as_uuid())
        .execute(&pool)
        .await?;
    let mut lock_tx = pool.begin().await?;
    let wait_blocked_pid = |holder_pid: i32| {
        poll_until(move || async move {
            Ok(sqlx::query_scalar::<_, bool>(sql!(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))"
            ))
            .bind(holder_pid)
            .fetch_one(pool_ref)
            .await?)
        })
    };
    let holder_pid: i32 = sqlx::query_scalar(sql!(
        "SELECT pg_backend_pid() FROM sandbox_observed_states WHERE sandbox_id = $1 FOR UPDATE"
    ))
    .bind(sbx_post.as_uuid())
    .fetch_one(&mut *lock_tx)
    .await?;
    {
        let post_rb = rb_f!(ctrl, sbx_post, post_f);
        tokio::pin!(post_rb);
        tokio::select! { res = wait_blocked_pid(holder_pid) => res?, _ = &mut post_rb => panic!("early") }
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

    let (sbx_def, def_row, def_f) = seed_k8s("creating", None).await?;
    let slot = Slot::new();
    let mut claim_tx = pool.begin().await?;
    let def_claim = c::claim_failed_create_for_delete(&mut *claim_tx, sbx_def, def_f, None)
        .await?
        .expect("claim");
    claim_tx.commit().await?;
    slot.confirm(def_claim);
    let op_id = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state) VALUES ($1, $2, 'delete_sandbox', 'sandbox', $3, 'running')"
    ))
    .bind(op_id)
    .bind(def_row.org_id)
    .bind(sbx_def.to_string())
    .execute(&pool)
    .await?;
    exec_sql(
        sql!("UPDATE sandboxes SET lifecycle = 'deleting' WHERE id = $1"),
        sbx_def,
    )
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
    assert!(!rel_claim(db_ref, sbx_def, def_f, &slot).await && !slot.is_empty());
    assert_lc(sbx_def, "deleting").await?;
    fail_op(op_id).await?;
    assert!(rel_claim(db_ref, sbx_def, def_f, &slot).await && slot.is_empty());
    wait_for_lc(sbx_def, Some("failed")).await?;

    let (live_att, sup_att) = (AttId::new(), AttId::new());
    let (sbx_live, _, mut live_f) = seed_k8s("creating", Some("sbx-live-pod")).await?;
    let (sbx_sup, _, mut sup_f) = seed_k8s("creating", Some("sbx-sup-pod")).await?;
    let (sbx_gone, _, gone_f) = seed_k8s("creating", Some("sbx-gone-pod")).await?;
    let (sbx_ret, _, ret_f) = seed_k8s("creating", Some("sbx-ret-pod")).await?;
    live_f.activation_attempt_id = Some(live_att);
    sup_f.activation_attempt_id = Some(sup_att);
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
         BEGIN IF OLD.active AND NOT NEW.active THEN CASE nextval('_retire_seq') WHEN 1, 3 THEN RAISE EXCEPTION 'fail';
             WHEN 4 THEN INSERT INTO public_operations (operation_id, org_id, kind, target_type, target_id, state) SELECT '01950000-0000-7000-8000-000000000099'::uuid, org_id, 'delete_sandbox', 'sandbox', OLD.sandbox_id::text, 'running' FROM sandboxes WHERE id = OLD.sandbox_id;
             ELSE NULL; END CASE; END IF; RETURN NEW; END; $$;
         CREATE TRIGGER trg_fail_k8s_exec_retire_once BEFORE UPDATE ON sandbox_k8s_executions FOR EACH ROW EXECUTE FUNCTION fail_k8s_exec_retire_once();
         CREATE FUNCTION complete_att_on_settle() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN IF (SELECT is_called FROM _retire_seq) AND NEW.lifecycle = 'deleting' THEN UPDATE sandbox_k8s_executions SET activation_attempt_id = NULL, route_activation_id = CASE WHEN pod_name = 'sbx-sup-pod' THEN '01950000-0000-7000-8000-000000000088'::uuid ELSE route_activation_id END WHERE sandbox_id = NEW.id AND activation_attempt_id IS NOT NULL; END IF; RETURN NULL; END; $$;
         CREATE CONSTRAINT TRIGGER trg_complete_att_on_settle AFTER UPDATE ON sandboxes DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION complete_att_on_settle();"
    ))
    .execute(&pool)
    .await?;
    let (del_entered_k, del_release_k) = (Arc::clone(&del_entered), Arc::clone(&del_release));
    let deleted_pods = Arc::new(Mutex::new(std::collections::HashSet::<String>::new()));
    let deleted_pods_k = Arc::clone(&deleted_pods);
    let pods_map = [
        ("sbx-live-pod", Some("uid-live")),
        ("sbx-sup-pod", Some("uid-sup")),
        ("sbx-gone-pod", Some("uid-gone")),
        ("sbx-ret-pod", Some("uid-ret")),
        ("sbx-unv-pod", None),
    ];
    let (ret_client, _) = scripted_kube_client_async(move |req| {
        let (en, rel, del) = (
            Arc::clone(&del_entered_k),
            Arc::clone(&del_release_k),
            Arc::clone(&deleted_pods_k),
        );
        async move {
            let pod = pods_map.into_iter().find(|(n, _)| req.path.ends_with(n));
            match (req.method, pod) {
                (Method::GET, Some((n, uid))) if !del.lock().unwrap().contains(n) => {
                    let body = serde_json::json!({"apiVersion": "v1", "kind": "Pod", "metadata": {"name": n, "namespace": "space", "uid": uid}});
                    KubeReply::Json(StatusCode::OK, body)
                }
                (Method::DELETE, Some((n, _))) if del.lock().unwrap().insert(n.into()) => {
                    if n != "sbx-live-pod" {
                        en.notify_one();
                        rel.notified().await;
                    }
                    kube_status(StatusCode::OK, "Success")
                }
                _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
            }
        }
    });
    let ret_ctrl = mk_ctrl(ret_client);
    assert!(rb_f!(ret_ctrl, sbx_live, live_f).await && get_sbx(db_ref, sbx_live).await?.is_none());
    macro_rules! prep {
        ($s:expr, $id:expr, $f:expr, $sl:expr) => {
            $s.prepare_confirmed_create_rollback(db_ref, $id, $f, $sl)
        };
    }
    let ret_sub = &ret_ctrl.lifecycle.substrate;
    let sup_slot = Slot::new();
    sup_slot.mark_worker_delete_admitted();
    let sup_prep = prep!(ret_sub, sbx_sup, sup_f, &sup_slot).await?;
    assert!(sup_prep == Superseded && !deleted_pods.lock().unwrap().contains("sbx-sup-pod"));
    let conf_sub = &ctrl.lifecycle.substrate;
    let (sbx_unv, _, unv_f) = seed_k8s("creating", Some("sbx-unv-pod")).await?;
    let unv_slot = Slot::new();
    ret_sub
        .delete_created_exec(db_ref, sbx_unv, unv_f, &unv_slot)
        .await
        .unwrap_err();
    assert_lc(sbx_unv, "failed").await?;
    unv_slot.mark_worker_delete_admitted();
    prep!(ret_sub, sbx_unv, unv_f, &unv_slot).await.unwrap_err();
    assert_lc(sbx_unv, "deleting").await?;
    sup_slot.mark_teardown_confirmed();
    assert_eq!(prep!(conf_sub, sbx_sup, sup_f, &sup_slot).await?, Prepared);
    let mut sup_tx = dbh.begin().await?;
    let sup_v = conf_sub
        .verify_create_rollback_settlement_in(&mut sup_tx, sbx_sup, sup_f)
        .await?;
    assert!(!sup_v);
    sup_tx.rollback().await?;

    {
        let gone_rb = rb_f!(ret_ctrl, sbx_gone, gone_f);
        tokio::pin!(gone_rb);
        tokio::select! { () = del_entered.notified() => {}, _ = &mut gone_rb => panic!("early") }
        exec_sql(sql!("DELETE FROM sandboxes WHERE id = $1"), sbx_gone).await?;
        del_release.notify_one();
        assert!(gone_rb.await);
    }

    {
        let rb = rb_f!(ret_ctrl, sbx_ret, ret_f);
        tokio::pin!(rb);
        tokio::select! { () = del_entered.notified() => {}, _ = &mut rb => panic!("early") }
    }
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_lc(sbx_ret, "deleting").await?;
    del_release.notify_one();
    let trig_op = uuid::Uuid::parse_str("01950000-0000-7000-8000-000000000099")?;
    poll_until(|| async {
        Ok(sqlx::query_scalar::<_, bool>(sql!(
            "SELECT EXISTS (SELECT 1 FROM public_operations WHERE operation_id = $1 AND state = 'running')"
        ))
        .bind(trig_op)
        .fetch_one(pool_ref)
        .await?)
    })
    .await?;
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

    {
        use crate::controllers::substrate::{Substrate, direct::DirectSubstrate};
        use pplx_space_node_api_sim::scripted_worker::{
            CallObserver, ScriptedReply as SR, ScriptedWorkerConfig as SWC, start_scripted_worker,
        };
        use pplx_space_sbx_mgr_client::proto::StateResponse;
        let sbx_dir = SandboxId::new();
        let dir_node = pplx_space_accounts::NodeId::new();
        let dir_entered = mk_notify();
        let dir_entered_obs = Arc::clone(&dir_entered);
        let miss = SR::message(&StateResponse {
            sandboxes: vec![],
            missing_ids: vec![sbx_dir.to_string()],
        });
        let probe_err = || SR::Status(tonic::Status::unavailable("probe down"));
        let st_seq = SR::Sequence(Arc::from([
            probe_err(),
            probe_err(),
            probe_err(),
            probe_err(),
            probe_err(),
            probe_err(),
            probe_err(),
            probe_err(),
            probe_err(),
            miss,
        ]));
        let del_seq = SR::Sequence(Arc::from([
            SR::Hang,
            SR::message(&pplx_space_sbx_mgr_client::proto::DeleteResponse::default()),
        ]));
        let mut dir_cfg = SWC::new([
            ("WorkerApi/DeleteSandbox", del_seq),
            ("WorkerApi/SandboxState", st_seq),
        ]);
        let obs: CallObserver = Arc::new(move || {
            let n = Arc::clone(&dir_entered_obs);
            Box::pin(async move { n.notify_one() })
        });
        dir_cfg.observers.insert("WorkerApi/DeleteSandbox", obs);
        let w_dir = start_scripted_worker(dir_cfg).await?;
        let dir_ep = format!("http://127.0.0.1:{}", w_dir.port);
        pplx_space_direct_coordinator::create_node(
            db_ref,
            &pplx_space_direct_coordinator::DirectNodeRegistration {
                node_id: dir_node,
                name: None,
                address: Some("127.0.0.1"),
                node_api_endpoint: &dir_ep,
                role: pplx_space_node_model::NodeRole::Worker,
                managed_by: pplx_space_node_model::SubstrateKind::Space,
                state: None,
                metadata: &serde_json::json!({}),
                stamp_heartbeat: false,
            },
        )
        .await?;
        insert_pooled_sandbox(&pool, sbx_dir, "space", Some(dir_node), None, None).await?;
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = 'creating' WHERE id = $1"
        ))
        .bind(sbx_dir.as_uuid())
        .execute(&pool)
        .await?;
        let dir_row = get_sbx(db_ref, sbx_dir).await?.expect("dir row");
        let dir_f = CreateRollbackFence {
            created_at: dir_row.created_at,
            active_node_id: Some(dir_node),
            restore_lease_token: None,
            execution_generation: None,
            activation_attempt_id: None,
            only_failed: false,
        };
        let dir_sub = Substrate::from_direct(
            DirectSubstrate::new(dbh.clone())
                .with_rollback_delete_timeout(Duration::from_millis(20)),
        );
        let dir_ctrl = SandboxController::new(dir_sub)
            .with_rollback_settle_base_delay(Duration::from_millis(1));
        {
            let dir_rb = rb_f!(dir_ctrl, sbx_dir, dir_f);
            tokio::pin!(dir_rb);
            tokio::select! { () = dir_entered.notified() => {}, _ = &mut dir_rb => panic!("early") }
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while get_sbx(db_ref, sbx_dir).await?.is_some() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "direct recovery timed out"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(w_dir.received("WorkerApi/DeleteSandbox").len(), 2);
        assert_eq!(w_dir.received("WorkerApi/SandboxState").len(), 10);
    }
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
