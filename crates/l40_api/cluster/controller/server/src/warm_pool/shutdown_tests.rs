//! Unit and DB-backed tests for warm-pool `SIGTERM` cancellation and
//! interrupted pod-delete row fencing.

use std::ffi::OsStr;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use futures_util::future::try_join_all;
use k8s_openapi::api::core::v1::Pod;
use kube::client::{Body as KubeBody, ClientBuilder};
use pplx_space_byte_size::MemorySize;
use pplx_space_cluster_pool::NewPoolSlot;
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_db_test_fixtures::{pg_test_db, pg_test_db_with_max_connections};
use pplx_space_execution_spec::VcpuCount;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use sqlx::PgPool;
use time::OffsetDateTime;
use tokio::{
    net::TcpListener,
    sync::{Notify, oneshot},
    task::JoinHandle,
};
use tonic::codegen::http::{Method, Request, Response, StatusCode};
use uuid::Uuid;

use super::probe::{WarmSlotProbeResult, WarmSlotReadyProbe};
use super::tests::{
    BoxError, TestResult, kubernetes_json_response, pool_slot_created_at,
    reconcile_test_reconciler, seed_pool_config, seeded_pool_config,
};
use super::*;

const SHORT_SHUTDOWN_GRACE: Duration = Duration::from_millis(25);

fn shutdown_test_reconciler(
    kube: Client,
    pool: &PgPool,
    store: WarmPoolStore,
    claimed_slot_timeout: Duration,
    k8s_timeout: Duration,
    shutdown_grace: Option<Duration>,
    shutdown_token: CancellationToken,
) -> Reconciler {
    let base = reconcile_test_reconciler(kube, store, pool.clone());
    Reconciler {
        claimed_slot_timeout,
        io_timeouts: ReconcileIoTimeouts {
            k8s: k8s_timeout,
            ..base.io_timeouts
        },
        shutdown_grace,
        shutdown_token,
        ..base
    }
}

pub(super) fn default_reconciler(
    kube: Client,
    pool: &PgPool,
    store: &WarmPoolStore,
    shutdown_token: CancellationToken,
) -> Reconciler {
    shutdown_test_reconciler(
        kube,
        pool,
        store.clone(),
        DEFAULT_CLAIMED_SLOT_TIMEOUT,
        DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
        None,
        shutdown_token,
    )
}

async fn wait_for_pool_slot_lock_waiter<T>(pool: &PgPool, task: &JoinHandle<T>) -> TestResult<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1
                   FROM pg_locks l
                   JOIN pg_class c ON c.oid = l.relation
                  WHERE NOT l.granted
                    AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
                    AND c.relname = 'kubernetes_pool_slots'
             )"
        ))
        .fetch_one(pool)
        .await?;
        if waiting {
            return Ok(());
        }
        if task.is_finished() || Instant::now() >= deadline {
            return Err("task never waited on kubernetes_pool_slots lock".into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn mock_kube_client<F, Fut>(handler: F) -> Client
where
    F: FnMut(Request<KubeBody>) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<Response<KubeBody>, BoxError>> + Send + 'static,
{
    ClientBuilder::new(tower::service_fn(handler), "space").build()
}

fn pod_delete_kube_client<F, Fut>(pod_name: &str, on_delete: F) -> Client
where
    F: Fn() -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Response<KubeBody>, BoxError>> + Send + 'static,
{
    let expected = format!("/api/v1/namespaces/space/pods/{pod_name}");
    mock_kube_client(move |request: Request<KubeBody>| {
        let expected = expected.clone();
        let on_delete = on_delete.clone();
        async move {
            match (request.method().clone(), request.uri().path()) {
                (Method::DELETE, path) if path == expected => on_delete().await,
                (method, path) => Err(format!("unexpected K8s call: {method} {path}").into()),
            }
        }
    })
}

fn kubernetes_failure_response(
    status: StatusCode,
    reason: &str,
) -> Result<Response<KubeBody>, BoxError> {
    kubernetes_json_response(
        status,
        &serde_json::json!({
            "kind": "Status",
            "apiVersion": "v1",
            "status": "Failure",
            "reason": reason,
            "code": status.as_u16(),
        }),
    )
}

fn spawn_delete_slot_pod(
    reconciler: &Arc<Reconciler>,
    slot: &PoolSlot,
) -> JoinHandle<Result<bool, WarmPoolError>> {
    let reconciler = Arc::clone(reconciler);
    let slot = slot.clone();
    tokio::spawn(async move { reconciler.delete_slot_pod(&slot).await })
}

async fn seed_config_and_open_slot(
    pool: &PgPool,
    store: &WarmPoolStore,
    hash_byte: u8,
    pod_name: &str,
    ready_node: Option<&str>,
) -> TestResult<PoolSlot> {
    let template_name = TemplateName::parse(format!("app-runtime-{hash_byte:x}"))?;
    let template_release_id = Uuid::now_v7();
    let config_id = Uuid::now_v7();
    let content_hash = ContentHash::new(Digest::sha256([hash_byte; 32]));
    seed_pool_config(
        pool,
        &template_name,
        template_release_id,
        config_id,
        content_hash,
    )
    .await?;
    let inserted = store
        .insert_warming_slot(NewPoolSlot {
            config_id,
            template_release_id,
            reserved_sandbox_id: SandboxId::new(),
            template_name: &template_name,
            content_hash,
            vcpu: VcpuCount::try_from_u32(2)?,
            memory: MemorySize::mib(1024)?,
            pod_name,
            pod_namespace: "space",
        })
        .await?;
    let Some(node_name) = ready_node else {
        return Ok(inserted);
    };
    store
        .mark_slot_ready(inserted.id, "uid-ready", "10.0.0.9", node_name)
        .await?;
    Ok(store
        .open_slots(config_id)
        .await?
        .into_iter()
        .find(|slot| slot.id == inserted.id)
        .expect("seeded ready slot present"))
}

async fn try_claim_ready_slot_dry_run(pool: &PgPool, slot: &PoolSlot) -> TestResult<Option<Uuid>> {
    let mut tx = pool.begin().await?;
    let claimed = WarmPoolStore::claim_ready_slot(
        &mut *tx,
        slot.template_release_id,
        slot.vcpu,
        slot.memory,
        "space",
        Uuid::now_v7(),
        false,
    )
    .await?;
    tx.rollback().await?;
    Ok(claimed.map(|row| row.id))
}

#[tokio::test]
async fn sigterm_cancels_blocked_warm_slot_probe_without_waiting_for_timeout_or_retries()
-> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_TOKEN",
            Some(OsStr::new("warm-pool-probe-test-token")),
        ),
        ("SPACE_INTERNAL_RPC_INSECURE_DEV", Some(OsStr::new("true"))),
    ]) {
        return Ok(());
    }
    // Accept TCP connections without replying and cancel `shutdown_token`.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let shutdown_token = CancellationToken::new();
    let cancel_on_connect = shutdown_token.clone();
    let hold_open = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            cancel_on_connect.cancel();
            sockets.push(socket);
        }
    });

    let probe = SbxManagerWarmSlotReadyProbe {
        sandbox_proxy_port: port,
        probe_timeout: Duration::from_secs(5),
    };
    let slot = pool_slot_created_at(OffsetDateTime::now_utc());
    let metadata = crate::pod::ReadyPodMetadata {
        uid: "pod-uid".to_string(),
        pod_ip: "127.0.0.1".to_string(),
        node_name: "worker-1".to_string(),
    };

    let started = Instant::now();
    let outcome = probe
        .slot_started(&slot, &metadata, "sha256:test", &shutdown_token)
        .await;
    let elapsed = started.elapsed();
    hold_open.abort();

    assert_eq!(outcome, WarmSlotProbeResult::Cancelled);
    assert!(
        elapsed < Duration::from_secs(2),
        "probe should cancel promptly on SIGTERM, took {elapsed:?}"
    );
    Ok(())
}

#[tokio::test]
async fn create_warming_slot_cleans_up_db_row_and_pod_when_sigterm_interrupts_pod_create()
-> TestResult {
    #[derive(Clone, Copy, Debug)]
    enum CleanupRowOutcome {
        Deleted,
        FencedClaimed,
    }

    // Size the pool for the five concurrent POST-drain sub-cases below (plus
    // the three-connection table-lock sub-case that follows) so no post-SIGTERM
    // finalize query queues behind pool checkout under CI load.
    let db = pg_test_db_with_max_connections(6).await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));

    let cases = [
        (200_u16, "", CleanupRowOutcome::Deleted, 0x51_u8),
        (404, "NotFound", CleanupRowOutcome::Deleted, 0x52),
        (403, "Forbidden", CleanupRowOutcome::FencedClaimed, 0x53),
        (500, "InternalError", CleanupRowOutcome::FencedClaimed, 0x56),
        (504, "ServerTimeout", CleanupRowOutcome::FencedClaimed, 0x55),
    ];
    // Run all five post-SIGTERM POST drain cases concurrently so they share one
    // 500ms POST drain window while retaining the full production finalize budget.
    let outcomes = try_join_all(
        cases
            .into_iter()
            .map(|(code, reason, expected, hash_byte)| {
                let pool = &db.pool;
                let store = &store;
                async move {
                    let delete_status = StatusCode::from_u16(code)?;
                    let template_name = TemplateName::parse(format!("app-runtime-{hash_byte:x}"))?;
                    let config_id = Uuid::now_v7();
                    seed_pool_config(
                        pool,
                        &template_name,
                        Uuid::now_v7(),
                        config_id,
                        ContentHash::new(Digest::sha256([hash_byte; 32])),
                    )
                    .await?;

                    let shutdown_token = CancellationToken::new();
                    let cancel_on_post = shutdown_token.clone();
                    let delete_calls = Arc::new(AtomicUsize::new(0));
                    let delete_calls_svc = Arc::clone(&delete_calls);
                    let saw_fenced = Arc::new(AtomicBool::new(false));
                    let saw_fenced_svc = Arc::clone(&saw_fenced);
                    let store_svc = store.clone();
                    let kube = mock_kube_client(move |request: Request<KubeBody>| {
                        let cancel_on_post = cancel_on_post.clone();
                        let delete_calls_svc = Arc::clone(&delete_calls_svc);
                        let saw_fenced_svc = Arc::clone(&saw_fenced_svc);
                        let store_svc = store_svc.clone();
                        async move {
                            match (request.method().clone(), request.uri().path()) {
                                (Method::POST, "/api/v1/namespaces/space/pods") => {
                                    cancel_on_post.cancel();
                                    std::future::pending::<Result<_, BoxError>>().await
                                }
                                (Method::DELETE, path)
                                    if path.starts_with("/api/v1/namespaces/space/pods/") =>
                                {
                                    let call = delete_calls_svc.fetch_add(1, Ordering::SeqCst);
                                    if code == 504 && call == 0 {
                                        saw_fenced_svc.store(
                                            store_svc.open_slots(config_id).await?.is_empty(),
                                            Ordering::SeqCst,
                                        );
                                    }
                                    if delete_status == StatusCode::OK {
                                        kubernetes_json_response(StatusCode::OK, &Pod::default())
                                    } else {
                                        kubernetes_failure_response(delete_status, reason)
                                    }
                                }
                                (method, path) => {
                                    Err(format!("unexpected K8s call: {method} {path}").into())
                                }
                            }
                        }
                    });

                    let reconciler = default_reconciler(kube.clone(), pool, store, shutdown_token);
                    let config = seeded_pool_config(store, config_id).await;
                    let pods: Api<Pod> = Api::namespaced(kube, "space");
                    let err = reconciler
                        .create_warming_slot(&config, &pods, &reconciler.pod_config, None, None)
                        .await
                        .expect_err("create should abort on shutdown");

                    assert!(err.is_shutdown(), "code={code} err={err:?}");
                    assert_eq!(delete_calls.load(Ordering::SeqCst), 1, "code={code}");
                    if code == 504 {
                        assert!(
                            saw_fenced.load(Ordering::SeqCst),
                            "warming row must be committed fenced before DELETE starts"
                        );
                    }
                    Ok::<_, BoxError>((code, expected, config_id))
                }
            }),
    )
    .await?;

    let fenced = store
        .stale_unbound_claimed_slots(Duration::ZERO, 10)
        .await?;
    let mut fenced_ids = Vec::new();
    for (code, expected, config_id) in outcomes {
        assert!(store.open_slots(config_id).await?.is_empty(), "code={code}");
        match expected {
            CleanupRowOutcome::Deleted => {
                assert!(
                    !fenced.iter().any(|slot| slot.config_id == config_id),
                    "code={code}"
                );
            }
            CleanupRowOutcome::FencedClaimed => {
                let slot = fenced
                    .iter()
                    .find(|slot| slot.config_id == config_id)
                    .expect("indeterminate shutdown cleanup must fence slot into unbound claimed");
                assert!(
                    store
                        .mark_slot_ready(slot.id, "uid-late", "10.0.0.9", "worker-1")
                        .await
                        .is_err(),
                    "fenced warming slot must not be promotable by a successor leader"
                );
                fenced_ids.push(slot.id);
            }
        }
    }
    assert_eq!(fenced.len(), 3);
    assert_eq!(fenced_ids.len(), 3);

    let successor_delete_calls = Arc::new(AtomicUsize::new(0));
    let successor_delete_calls_svc = Arc::clone(&successor_delete_calls);
    let successor_kube = mock_kube_client(move |request: Request<KubeBody>| {
        let successor_delete_calls_svc = Arc::clone(&successor_delete_calls_svc);
        async move {
            match (request.method().clone(), request.uri().path()) {
                (Method::DELETE, path) if path.starts_with("/api/v1/namespaces/space/pods/") => {
                    successor_delete_calls_svc.fetch_add(1, Ordering::SeqCst);
                    kubernetes_json_response(StatusCode::OK, &Pod::default())
                }
                (method, path) => Err(format!("unexpected K8s call: {method} {path}").into()),
            }
        }
    });
    let successor = shutdown_test_reconciler(
        successor_kube,
        &db.pool,
        store.clone(),
        Duration::ZERO,
        DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
        None,
        CancellationToken::new(),
    );
    let swept = successor.delete_stale_claimed_slots().await?;
    assert_eq!(swept.deleted_stale_claimed_slots, 3);
    assert_eq!(successor_delete_calls.load(Ordering::SeqCst), 3);
    assert!(store.live_slot_ids(&fenced_ids).await?.is_empty());
    assert!(
        store
            .stale_unbound_claimed_slots(Duration::ZERO, 10)
            .await?
            .is_empty()
    );

    // Also verify SIGTERM while insert_warming_slot_tx is blocked on a table
    // lock aborts create_warming_slot without calling K8s or committing a row.
    let template_name = TemplateName::parse("app-runtime-54")?;
    let config_id = Uuid::now_v7();
    seed_pool_config(
        &db.pool,
        &template_name,
        Uuid::now_v7(),
        config_id,
        ContentHash::new(Digest::sha256([0x54; 32])),
    )
    .await?;
    let mut blocker = db.pool.begin().await?;
    sqlx::query(sql!("LOCK TABLE kubernetes_pool_slots IN EXCLUSIVE MODE"))
        .execute(&mut *blocker)
        .await?;
    let shutdown_token = CancellationToken::new();
    let kube = mock_kube_client(|req: Request<KubeBody>| async move {
        Err(format!("unexpected K8s call: {} {}", req.method(), req.uri().path()).into())
    });
    let reconciler = default_reconciler(kube.clone(), &db.pool, &store, shutdown_token.clone());
    let config = seeded_pool_config(&store, config_id).await;
    let pods: Api<Pod> = Api::namespaced(kube, "space");
    let create_task = tokio::spawn(async move {
        reconciler
            .create_warming_slot(&config, &pods, &reconciler.pod_config, None, None)
            .await
    });
    wait_for_pool_slot_lock_waiter(&db.pool, &create_task).await?;
    shutdown_token.cancel();
    let err = tokio::time::timeout(Duration::from_secs(5), create_task)
        .await
        .expect("create_warming_slot must abort promptly on SIGTERM")?
        .expect_err("blocked DB insert must abort on shutdown");
    assert!(err.is_shutdown());
    blocker.rollback().await?;
    assert!(store.open_slots(config_id).await?.is_empty());
    assert!(
        store
            .stale_unbound_claimed_slots(Duration::ZERO, 10)
            .await?
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn delete_slot_pod_keeps_ready_slot_locked_and_deletes_row_when_sigterm_arrives_mid_delete()
-> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let pod_name = "space-sbx-ready-mid-delete-g1";
    let ready_slot =
        seed_config_and_open_slot(&db.pool, &store, 0x71, pod_name, Some("worker-degraded"))
            .await?;
    assert_eq!(
        try_claim_ready_slot_dry_run(&db.pool, &ready_slot).await?,
        Some(ready_slot.id)
    );

    let delete_started = Arc::new(Notify::new());
    let delete_started_svc = Arc::clone(&delete_started);
    let release_delete = Arc::new(Notify::new());
    let release_delete_svc = Arc::clone(&release_delete);
    let delete_calls = Arc::new(AtomicUsize::new(0));
    let delete_calls_svc = Arc::clone(&delete_calls);
    let kube = pod_delete_kube_client(pod_name, move || {
        let delete_started_svc = Arc::clone(&delete_started_svc);
        let release_delete_svc = Arc::clone(&release_delete_svc);
        let delete_calls_svc = Arc::clone(&delete_calls_svc);
        async move {
            delete_calls_svc.fetch_add(1, Ordering::SeqCst);
            delete_started_svc.notify_one();
            release_delete_svc.notified().await;
            kubernetes_json_response(StatusCode::OK, &Pod::default())
        }
    });

    let shutdown_token = CancellationToken::new();
    let reconciler = Arc::new(default_reconciler(
        kube,
        &db.pool,
        &store,
        shutdown_token.clone(),
    ));
    let delete_task = spawn_delete_slot_pod(&reconciler, &ready_slot);

    tokio::time::timeout(Duration::from_secs(5), delete_started.notified())
        .await
        .expect("delete_slot_pod must reach kube DELETE promptly");
    shutdown_token.cancel();
    tokio::task::yield_now().await;

    assert!(
        try_claim_ready_slot_dry_run(&db.pool, &ready_slot)
            .await?
            .is_none(),
        "concurrent claim must skip a ready slot whose pod DELETE is still completing under SIGTERM"
    );

    release_delete.notify_one();
    assert!(delete_task.await??);
    assert!(store.open_slots(ready_slot.config_id).await?.is_empty());
    assert_eq!(delete_calls.load(Ordering::SeqCst), 1);

    let err = reconciler
        .delete_slot_pod(&ready_slot)
        .await
        .expect_err("post-shutdown delete_slot_pod should return Shutdown");
    assert!(err.is_shutdown());
    assert_eq!(delete_calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[tokio::test]
async fn delete_slot_pod_fences_ready_slot_when_sigterm_finalize_grace_expires() -> TestResult {
    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    let pod_name = "space-sbx-ready-stalled-delete-g1";
    let ready_slot =
        seed_config_and_open_slot(&db.pool, &store, 0x72, pod_name, Some("worker-degraded"))
            .await?;

    let delete_started = Arc::new(Notify::new());
    let delete_started_svc = Arc::clone(&delete_started);
    let successor_deleted = Arc::new(AtomicUsize::new(0));
    let successor_deleted_svc = Arc::clone(&successor_deleted);
    let kube = pod_delete_kube_client(pod_name, move || {
        let delete_started_svc = Arc::clone(&delete_started_svc);
        let successor_deleted_svc = Arc::clone(&successor_deleted_svc);
        async move {
            if successor_deleted_svc.fetch_add(1, Ordering::SeqCst) == 0 {
                delete_started_svc.notify_one();
                std::future::pending::<()>().await;
            }
            kubernetes_json_response(StatusCode::OK, &Pod::default())
        }
    });

    let shutdown_token = CancellationToken::new();
    let reconciler = Arc::new(shutdown_test_reconciler(
        kube.clone(),
        &db.pool,
        store.clone(),
        Duration::ZERO,
        Duration::from_secs(30),
        Some(SHORT_SHUTDOWN_GRACE),
        shutdown_token.clone(),
    ));
    let delete_task = spawn_delete_slot_pod(&reconciler, &ready_slot);

    tokio::time::timeout(Duration::from_secs(5), delete_started.notified())
        .await
        .expect("delete_slot_pod must reach kube DELETE promptly");
    shutdown_token.cancel();

    let err = tokio::time::timeout(Duration::from_secs(5), delete_task)
        .await
        .expect("delete_slot_pod must return promptly once post-SIGTERM grace expires")?
        .expect_err("stalled pod DELETE under SIGTERM must return Shutdown");
    assert!(err.is_shutdown());
    assert!(store.open_slots(ready_slot.config_id).await?.is_empty());
    assert!(
        try_claim_ready_slot_dry_run(&db.pool, &ready_slot)
            .await?
            .is_none(),
        "ready slot whose pod DELETE was interrupted must remain unclaimable after step-down"
    );

    let successor = shutdown_test_reconciler(
        kube,
        &db.pool,
        store.clone(),
        Duration::ZERO,
        DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
        None,
        CancellationToken::new(),
    );
    let swept = successor.delete_stale_claimed_slots().await?;
    assert_eq!(swept.deleted_stale_claimed_slots, 1);
    assert!(store.live_slot_ids(&[ready_slot.id]).await?.is_empty());
    assert_eq!(successor_deleted.load(Ordering::SeqCst), 2);

    // A `409 Conflict` on a UID-preconditioned stale-claim pod DELETE must
    // retain the fenced row while the pod still reports the same (or missing)
    // UID, and finalize once the pod reports a replacement UID.
    let conflict_pod = "space-sbx-ready-conflict-delete-g1";
    let conflict_slot = seed_config_and_open_slot(
        &db.pool,
        &store,
        0x73,
        conflict_pod,
        Some("worker-degraded"),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'claimed', claimed_at = NOW() - INTERVAL '10 minutes'
         WHERE id = $1"
    ))
    .bind(conflict_slot.id)
    .execute(&db.pool)
    .await?;
    let expected_path = format!("/api/v1/namespaces/space/pods/{conflict_pod}");
    let expected_uid = conflict_slot.pod_uid.expect("ready slot records pod_uid");
    let get_step = Arc::new(AtomicUsize::new(0));
    let uid_preconditioned_deletes = Arc::new(AtomicUsize::new(0));
    let (get_step_svc, deletes_svc) = (
        Arc::clone(&get_step),
        Arc::clone(&uid_preconditioned_deletes),
    );
    let conflict_kube = mock_kube_client(move |req: Request<KubeBody>| {
        let (expected_path, expected_uid) = (expected_path.clone(), expected_uid.clone());
        let (get_step, deletes) = (Arc::clone(&get_step_svc), Arc::clone(&deletes_svc));
        async move {
            match (req.method().clone(), req.uri().path()) {
                (Method::DELETE, path) if path == expected_path => {
                    let body = http_body_util::BodyExt::collect(req.into_body())
                        .await?
                        .to_bytes();
                    let json: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
                    if json["preconditions"]["uid"].as_str() == Some(expected_uid.as_str()) {
                        deletes.fetch_add(1, Ordering::SeqCst);
                    }
                    kubernetes_failure_response(StatusCode::CONFLICT, "Conflict")
                }
                (Method::GET, path) if path == expected_path => {
                    match get_step.fetch_add(1, Ordering::SeqCst) {
                        0 => {
                            let mut pod = Pod::default();
                            pod.metadata.uid = Some(expected_uid);
                            kubernetes_json_response(StatusCode::OK, &pod)
                        }
                        1 => kubernetes_json_response(StatusCode::OK, &Pod::default()),
                        2 => {
                            let mut pod = Pod::default();
                            pod.metadata.uid = Some("uid-replacement".to_owned());
                            kubernetes_json_response(StatusCode::OK, &pod)
                        }
                        _ => kubernetes_failure_response(StatusCode::NOT_FOUND, "NotFound"),
                    }
                }
                (method, path) => Err(format!("unexpected K8s call: {method} {path}").into()),
            }
        }
    });
    let conflict_reconciler = shutdown_test_reconciler(
        conflict_kube,
        &db.pool,
        store.clone(),
        Duration::ZERO,
        DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
        None,
        CancellationToken::new(),
    );
    // Same UID, then a UID-less pod, retain the row; a replacement UID finalizes it.
    for expected_deleted in [0, 0, 1] {
        let swept = conflict_reconciler.delete_stale_claimed_slots().await?;
        assert_eq!(swept.deleted_stale_claimed_slots, expected_deleted);
        let gone = store.live_slot_ids(&[conflict_slot.id]).await?.is_empty();
        assert_eq!(gone, expected_deleted == 1);
    }
    // Structured 404 NotFound on the post-409 GET (`pods.get_opt -> None`) also finalizes.
    let not_found_slot = seed_config_and_open_slot(
        &db.pool,
        &store,
        0x74,
        conflict_pod,
        Some("worker-degraded"),
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE kubernetes_pool_slots
         SET state = 'claimed', claimed_at = NOW() - INTERVAL '10 minutes'
         WHERE id = $1"
    ))
    .bind(not_found_slot.id)
    .execute(&db.pool)
    .await?;
    let swept = conflict_reconciler.delete_stale_claimed_slots().await?;
    assert_eq!(swept.deleted_stale_claimed_slots, 1);
    assert!(store.live_slot_ids(&[not_found_slot.id]).await?.is_empty());
    assert_eq!(get_step.load(Ordering::SeqCst), 4);
    assert_eq!(uid_preconditioned_deletes.load(Ordering::SeqCst), 4);
    Ok(())
}

#[tokio::test]
async fn delete_slot_pod_fences_open_slot_on_timeout_or_unstructured_proxy_error_only() -> TestResult
{
    type HeldTableLock = (oneshot::Sender<()>, JoinHandle<sqlx::Result<()>>);

    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));

    for (code, structured_reason, ready_node, expect_fenced, hash_byte) in [
        (504, Some("ServerTimeout"), None, true, 0x80),
        (504, Some("ServerTimeout"), Some("worker-1"), true, 0x81),
        (408, Some("InternalError"), Some("worker-1"), true, 0x82),
        (502, None, Some("worker-1"), true, 0x83),
        (403, None, Some("worker-1"), true, 0x84),
        (403, Some("Forbidden"), Some("worker-1"), true, 0x85),
        (500, Some("InternalError"), Some("worker-1"), true, 0x86),
        (200, None, Some("worker-1"), true, 0x87),
    ] {
        let status = StatusCode::from_u16(code)?;
        let pod_name = format!("space-sbx-open-api-err-{hash_byte:x}");
        let slot =
            seed_config_and_open_slot(&db.pool, &store, hash_byte, &pod_name, ready_node).await?;
        let tok = CancellationToken::new();
        let held_lock: Arc<Mutex<Option<HeldTableLock>>> = Arc::new(Mutex::new(None));
        let (c, p, held_lock_svc) = (tok.clone(), db.pool.clone(), Arc::clone(&held_lock));
        let kube = pod_delete_kube_client(&pod_name, move || {
            let response = match structured_reason {
                Some(reason) => kubernetes_failure_response(status, reason),
                None => Response::builder()
                    .status(status)
                    .header("content-type", "text/plain")
                    .body(KubeBody::from(b"upstream proxy error".to_vec()))
                    .map_err(BoxError::from),
            };
            let (c, p, held_lock_svc) = (c.clone(), p.clone(), Arc::clone(&held_lock_svc));
            async move {
                if status == StatusCode::OK {
                    let mut tx = p.begin().await?;
                    let q = sql!("LOCK TABLE kubernetes_pool_slots IN EXCLUSIVE MODE");
                    sqlx::query(q).execute(&mut *tx).await?;
                    let (release_tx, release_rx) = oneshot::channel();
                    let rollback_task = tokio::spawn(async move {
                        let _ = release_rx.await;
                        tx.rollback().await
                    });
                    *held_lock_svc.lock().expect("held lock mutex poisoned") =
                        Some((release_tx, rollback_task));
                    c.cancel();
                    return kubernetes_json_response(StatusCode::OK, &Pod::default());
                }
                response
            }
        });
        let shutdown_grace = (status == StatusCode::OK).then_some(SHORT_SHUTDOWN_GRACE);
        let reconciler = shutdown_test_reconciler(
            kube,
            &db.pool,
            store.clone(),
            DEFAULT_CLAIMED_SLOT_TIMEOUT,
            DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
            shutdown_grace,
            tok,
        );

        let err = reconciler
            .delete_slot_pod(&slot)
            .await
            .expect_err("non-404 DELETE failure must surface an error");
        if status == StatusCode::OK {
            let timed_out_finalize = matches!(
                &err,
                WarmPoolError::Io(inner)
                    if matches!(
                        inner.downcast_ref::<ReconcileIoTimeout>(),
                        Some(ReconcileIoTimeout {
                            operation: "delete-slot-finalize",
                            ..
                        })
                    )
            );
            assert!(
                timed_out_finalize,
                "expected delete-slot-finalize timeout, got {err:?}"
            );
        }
        let pending_lock = held_lock.lock().expect("held lock mutex poisoned").take();
        if let Some((release_tx, rollback_task)) = pending_lock {
            let _ = release_tx.send(());
            rollback_task.await??;
        }
        assert_eq!(try_claim_ready_slot_dry_run(&db.pool, &slot).await?, None);
        assert_eq!(
            store.open_slots(slot.config_id).await?.is_empty(),
            expect_fenced,
            "status={status} ready={ready_node:?} structured={structured_reason:?}"
        );
        assert_eq!(
            store
                .fence_stale_unbound_claimed_slot_for_delete(slot.id, Duration::ZERO)
                .await?,
            expect_fenced,
            "fenced slot must remain tracked as a stale unbound claim for sweep retry"
        );
    }
    Ok(())
}
