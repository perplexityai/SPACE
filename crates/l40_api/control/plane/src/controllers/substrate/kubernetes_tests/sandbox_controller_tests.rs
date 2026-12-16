//! Tests that drive the adapter through `SandboxController` or its helpers.

// This file is loaded through `#[path]`, so a bare `mod` would resolve beside
// it rather than under `sandbox_controller/`.
#[path = "sandbox_controller/k8s_store_postgres_tests.rs"]
mod k8s_store_postgres_tests;
#[path = "sandbox_controller/pooled_adoption_tests.rs"]
mod pooled_adoption;

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use pplx_space_api_route::{
    ed25519::SPACE_API_ROUTE_ED25519_ISSUER_ENV,
    ed25519::SPACE_API_ROUTE_ED25519_SIGNING_KEY_ID_ENV,
    ed25519::SPACE_API_ROUTE_ED25519_SIGNING_KEY_PATH_ENV, ed25519::SpaceApiRouteEd25519Authority,
};
use pplx_space_node_api_sim::test_worker_node_id;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sbx_mgr_client::{
    operations as spaced_ops,
    proto::{SpacedStartProcessRequest, spaced_process_event},
};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::controllers::sandbox::lifecycle::SandboxAction;
use crate::controllers::sandbox::{SandboxController, fetch_sandbox};
use crate::controllers::substrate::Substrate;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    BoxError, active_execution_count, active_execution_row, blocking_running_pod_kubernetes_client,
    execution_rows, executions_by_generation, insert_creating_execution, place_test_sandbox,
    publish_completed_restore, register_test_worker_node, running_pod_kubernetes_client,
    sandbox_lifecycle, substrate_with_failed_pod_creates,
    substrate_with_store_client_and_proxy_port, tear_down_for_delete,
};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::test_support::kubernetes::insert_ready_full_snapshot_relative_to_lifecycle;
use pplx_space_node_api_sim::start_sim_worker;
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;

fn start_process_request(sandbox_id: SandboxId) -> SpacedStartProcessRequest {
    SpacedStartProcessRequest {
        sandbox_id: sandbox_id.to_string(),
        operation: Some(spaced_ops::StartRequest {
            command: vec!["true".to_string()],
            ..Default::default()
        }),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn process_start_requires_sandbox_connect_to_create_k8s_execution() -> Result<(), BoxError> {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "paused").await?;
    let active_node_id = test_worker_node_id();
    register_test_worker_node(&pool, active_node_id, "10.0.0.10", "ready").await?;
    place_test_sandbox(&pool, sandbox_id, active_node_id).await?;

    let sim_worker = start_sim_worker().await?;
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let controller = SandboxController::new(Substrate::from_kubernetes(
        substrate_with_store_client_and_proxy_port(
            pool.clone(),
            running_pod_kubernetes_client(Arc::clone(&captured_pod_creates), "127.0.0.1"),
            sim_worker.port(),
        ),
    ))
    .with_route_ed25519_authority(Some(test_route_ed25519_authority()));
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");

    let start_before_connect = match controller
        .spaced_start_process(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            &sandbox,
            SandboxApiMetricIdentity::ecw("spaced"),
            start_process_request(sandbox_id),
            Duration::from_secs(1),
        )
        .await
    {
        Ok(_) => panic!("missing runtime must not start a process"),
        Err(err) => err,
    };
    assert_eq!(
        start_before_connect.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    assert_eq!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .len(),
        0,
        "Process/Start must not create a sandbox pod"
    );
    let execution_count = execution_rows(&pool, sandbox_id).await?.len();
    assert_eq!(
        execution_count, 0,
        "Process/Start must not create a sandbox_k8s_executions row"
    );

    controller
        .action(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            sandbox_id,
            Some(&sandbox),
            SandboxApiMetricIdentity::ecw("connect"),
            SandboxAction::Wake,
            None,
            crate::controllers::substrate::ActivationClient::Native,
        )
        .await?;

    assert_eq!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .len(),
        1,
        "sandbox connect must create the sandbox pod"
    );
    let execution_count = execution_rows(&pool, sandbox_id).await?.len();
    assert_eq!(
        execution_count, 1,
        "sandbox connect must create a sandbox_k8s_executions row"
    );
    let e = active_execution_row(&pool, sandbox_id).await?;
    let (state, pod_ip): (String, Option<String>) = (e.state, e.pod_ip);
    assert_eq!(state, "running");
    assert_eq!(pod_ip.as_deref(), Some("127.0.0.1"));

    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("woken sandbox must remain visible");
    let mut start_stream = controller
        .spaced_start_process(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            &sandbox,
            SandboxApiMetricIdentity::ecw("spaced"),
            start_process_request(sandbox_id),
            Duration::from_secs(1),
        )
        .await?;
    let start_event = start_stream
        .message()
        .await?
        .expect("start stream should emit a started event");
    assert!(
        matches!(
            start_event.event,
            Some(spaced_process_event::Event::Started(_))
        ),
        "unexpected start event: {start_event:?}"
    );
    assert_eq!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .len(),
        1,
        "Process/Start must use the execution created by sandbox connect"
    );

    Ok(())
}

fn test_route_ed25519_authority() -> Arc<SpaceApiRouteEd25519Authority> {
    {
        let mut env = pplx_space_test_env::TestEnv::default();
        env.set("SPACE_CLUSTER_ID", "testing");
        env.set(
            SPACE_API_ROUTE_ED25519_SIGNING_KEY_PATH_ENV,
            pplx_space_api_route::ed25519::test_signing_key_path()
                .to_str()
                .unwrap(),
        );
        env.set(
            SPACE_API_ROUTE_ED25519_SIGNING_KEY_ID_ENV,
            "kubernetes-controller-test-key",
        );
        env.set(SPACE_API_ROUTE_ED25519_ISSUER_ENV, "space-api");
        Arc::new(SpaceApiRouteEd25519Authority::load_required_from_environment(&env).unwrap())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn joined_restore_does_not_resurrect_concurrent_delete() -> Result<(), BoxError> {
    // Arrange: the caller holds a stale restoring snapshot after the owner
    // has already published a routable started execution.
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "restoring").await?;
    let stale_sandbox = Arc::new(
        fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("inserted sandbox must be visible"),
    );
    publish_completed_restore(&pool, sandbox_id).await?;
    let (substrate, request_count) = substrate_with_failed_pod_creates(pool.clone());
    let controller = SandboxController::new(Substrate::from_kubernetes(substrate));

    // Hold the row lock so the joined follower pauses after observing the
    // owner's binding but before its controller completion write lands.
    let mut teardown = pplx_space_postgres_pool::Db::from(pool.clone())
        .begin()
        .await?;
    pplx_space_sandbox_store::row_locks::lock_id(&mut teardown, sandbox_id)
        .await?
        .ok_or("sandbox row must exist")?;

    // Act: start the stale follower and wait until its post-restore UPDATE
    // is blocked behind the teardown transaction.
    let follower_pool = pool.clone();
    let follower_sandbox = Arc::clone(&stale_sandbox);
    let follower = tokio::spawn(async move {
        controller
            .action(
                &pplx_space_postgres_pool::Db::from(follower_pool.clone()),
                sandbox_id,
                Some(&follower_sandbox),
                SandboxApiMetricIdentity::ecw("restore"),
                SandboxAction::Restore,
                None,
                crate::controllers::substrate::ActivationClient::Native,
            )
            .await
    });
    let completion_write_blocked = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if follower.is_finished() {
                return Ok::<_, sqlx::Error>(false);
            }
            let completion_waiting_on_lock = sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (
                         SELECT 1
                         FROM pg_stat_activity
                         WHERE datname = current_database()
                           AND wait_event_type = 'Lock'
                           AND query LIKE '%SET lifecycle = ''started'', placement = ''on_node''%'
                     )",
            )
            .fetch_one(&pool)
            .await?;
            if completion_waiting_on_lock {
                return Ok::<_, sqlx::Error>(true);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;

    tear_down_for_delete(&mut teardown, sandbox_id, false).await?;
    teardown.commit().await?;
    follower.await??;

    // Assert: the joined follower is not an owner and must not overwrite
    // the later teardown state or create another pod.
    let lifecycle = sandbox_lifecycle(&pool, sandbox_id).await?;
    assert_eq!(lifecycle, "deleting");
    assert!(
        !completion_write_blocked,
        "a joined follower must not attempt a controller lifecycle completion write"
    );
    assert_eq!(request_count.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn owned_restore_does_not_resurrect_concurrent_delete() -> Result<(), BoxError> {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    // Arrange: pause an owned Restore after its lifecycle claim and Pod
    // request, then let Delete hold the sandbox row through completion.
    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "suspended").await?;
    insert_ready_full_snapshot_relative_to_lifecycle(
        &pool,
        sandbox_id,
        "s3://space-test/suspend-snapshots/owned-race?region=us-east-1",
        -1,
        Uuid::now_v7(),
    )
    .await?;
    let sandbox = Arc::new(
        fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("inserted sandbox must be visible"),
    );
    let request_started = Arc::new(Semaphore::new(0));
    let release_request = Arc::new(Semaphore::new(0));
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let sim_worker = start_sim_worker().await?;
    let controller = SandboxController::new(Substrate::from_kubernetes(
        substrate_with_store_client_and_proxy_port(
            pool.clone(),
            blocking_running_pod_kubernetes_client(
                Arc::clone(&captured_pod_creates),
                "127.0.0.1",
                Arc::clone(&request_started),
                Arc::clone(&release_request),
            ),
            sim_worker.port(),
        ),
    ));

    // Act: once Restore has claimed ownership and reached Pod creation,
    // queue Delete behind the materialization fence, then let it retire
    // the execution before Restore can finalize.
    let restore_pool = pool.clone();
    let restore_sandbox = Arc::clone(&sandbox);
    let restore = tokio::spawn(async move {
        controller
            .action(
                &pplx_space_postgres_pool::Db::from(restore_pool.clone()),
                sandbox_id,
                Some(&restore_sandbox),
                SandboxApiMetricIdentity::ecw("restore"),
                SandboxAction::Restore,
                None,
                crate::controllers::substrate::ActivationClient::Native,
            )
            .await
    });
    let pod_create = tokio::time::timeout(Duration::from_secs(10), request_started.acquire()).await;
    let pod_create = match pod_create {
        Ok(pod_create) => pod_create?,
        Err(_) if restore.is_finished() => {
            panic!(
                "owned Restore failed before Pod creation: {:?}",
                restore.await?
            )
        }
        Err(error) => return Err(error.into()),
    };
    pod_create.forget();
    let teardown_locked = Arc::new(Semaphore::new(0));
    let release_teardown = Arc::new(Semaphore::new(0));
    let teardown_pool = pool.clone();
    let teardown_locked_signal = Arc::clone(&teardown_locked);
    let release_teardown_signal = Arc::clone(&release_teardown);
    let teardown = tokio::spawn(async move {
        let mut tx = pplx_space_postgres_pool::Db::from(teardown_pool)
            .begin()
            .await?;
        tear_down_for_delete(&mut tx, sandbox_id, true).await?;
        teardown_locked_signal.add_permits(1);
        release_teardown_signal.acquire().await?.forget();
        tx.commit().await?;
        Ok::<_, BoxError>(())
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !teardown.is_finished(),
        "Delete must wait while the Kubernetes Pod create is in flight"
    );
    release_request.add_permits(1);
    tokio::time::timeout(Duration::from_secs(10), teardown_locked.acquire())
        .await??
        .forget();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !restore.is_finished(),
        "owned Restore must wait while Delete retires its execution"
    );
    release_teardown.add_permits(1);
    teardown.await??;
    restore
        .await?
        .expect_err("owned Restore must lose finalization to committed teardown");

    // Assert.
    let lifecycle = sandbox_lifecycle(&pool, sandbox_id).await?;
    assert_eq!(lifecycle, "deleting");
    let active_executions = active_execution_count(&pool, sandbox_id).await?;
    assert_eq!(active_executions, 0);
    assert_eq!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .len(),
        1
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn process_start_does_not_replace_stale_k8s_execution() -> Result<(), BoxError> {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "started").await?;
    insert_creating_execution(&pool, sandbox_id, 1, "space-sbx-old-g1").await?;
    // The claim was made ten minutes ago.
    pplx_space_sandbox_test_fixtures::aged::active_execution_claimed_ten_minutes_ago(
        &pool, sandbox_id,
    )
    .await?;

    let sim_worker = start_sim_worker().await?;
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    let controller = SandboxController::new(Substrate::from_kubernetes(
        substrate_with_store_client_and_proxy_port(
            pool.clone(),
            running_pod_kubernetes_client(Arc::clone(&captured_pod_creates), "127.0.0.1"),
            sim_worker.port(),
        ),
    ));
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("inserted sandbox must be visible");

    let start = match controller
        .spaced_start_process(
            &pplx_space_postgres_pool::Db::from(pool.clone()),
            &sandbox,
            SandboxApiMetricIdentity::ecw("spaced"),
            start_process_request(sandbox_id),
            Duration::from_secs(1),
        )
        .await
    {
        Ok(_) => panic!("stale execution must not be recovered by Process.Start"),
        Err(err) => err,
    };
    assert_eq!(start.status(), StatusCode::SERVICE_UNAVAILABLE);

    assert_eq!(
        captured_pod_creates
            .lock()
            .expect("capture mutex poisoned")
            .len(),
        0,
        "Process/Start must not create a replacement sandbox pod"
    );
    let rows: Vec<(i64, String, bool, bool)> = executions_by_generation(&pool, sandbox_id)
        .await?
        .iter()
        .map(|e| {
            (
                e.generation,
                e.state.clone(),
                e.active,
                e.terminated_at.is_none(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        vec![(1, "creating".to_string(), true, true)],
        "Process/Start must not deactivate or replace the active execution"
    );

    Ok(())
}
