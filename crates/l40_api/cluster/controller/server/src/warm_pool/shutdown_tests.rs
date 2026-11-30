//! Unit and DB-backed tests for warm-pool `SIGTERM` cancellation and
//! interrupted pod-delete row fencing.

use std::ffi::OsStr;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

use k8s_openapi::api::core::v1::Pod;
use kube::client::{Body as KubeBody, ClientBuilder};
use pplx_space_byte_size::MemorySize;
use pplx_space_cluster_pool::NewPoolSlot;
use pplx_space_content_digest::{ContentHash, Digest};
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_execution_spec::VcpuCount;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::TemplateName;
use time::OffsetDateTime;
use tokio::{net::TcpListener, sync::Notify, task::JoinHandle};
use tonic::codegen::http::{Method, Request, Response, StatusCode};
use uuid::Uuid;

use super::probe::{WarmSlotProbeResult, WarmSlotReadyProbe};
use super::tests::{
    BoxError, TestResult, kubernetes_json_response, pool_slot_created_at,
    reconcile_test_reconciler, seed_pool_config, seeded_pool_config,
};
use super::*;

fn shutdown_test_reconciler(
    kube: Client,
    pool: &PgPool,
    store: WarmPoolStore,
    claimed_slot_timeout: Duration,
    k8s_timeout: Duration,
    shutdown_token: CancellationToken,
) -> Reconciler {
    let base = reconcile_test_reconciler(kube, store, pool.clone());
    Reconciler {
        claimed_slot_timeout,
        io_timeouts: ReconcileIoTimeouts {
            k8s: k8s_timeout,
            ..base.io_timeouts
        },
        shutdown_grace: Some(Duration::from_millis(25)),
        shutdown_token,
        ..base
    }
}

fn default_reconciler(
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
        shutdown_token,
    )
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
    let _hold_open = tokio::spawn(async move {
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

    assert_eq!(outcome, WarmSlotProbeResult::Cancelled);
    assert!(
        elapsed < Duration::from_secs(1),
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

    let db = pg_test_db().await?;
    let store = WarmPoolStore::new(Db::from(db.pool.clone()));
    for (code, reason, expected, hash_byte) in [
        (200, "", CleanupRowOutcome::Deleted, 0x51),
        (404, "NotFound", CleanupRowOutcome::Deleted, 0x52),
        (403, "Forbidden", CleanupRowOutcome::FencedClaimed, 0x53),
        (500, "InternalError", CleanupRowOutcome::FencedClaimed, 0x56),
        (504, "ServerTimeout", CleanupRowOutcome::FencedClaimed, 0x55),
    ] {
        let delete_status = StatusCode::from_u16(code)?;
        let template_name = TemplateName::parse(format!("app-runtime-{hash_byte:x}"))?;
        let config_id = Uuid::now_v7();
        seed_pool_config(
            &db.pool,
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
        let store_svc = store.clone();
        let kube = mock_kube_client(move |request: Request<KubeBody>| {
            let cancel_on_post = cancel_on_post.clone();
            let delete_calls_svc = Arc::clone(&delete_calls_svc);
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
                            assert!(
                                store_svc.open_slots(config_id).await.unwrap().is_empty(),
                                "warming row must be committed fenced before DELETE starts"
                            );
                        }
                        if delete_status == StatusCode::OK || call > 0 {
                            kubernetes_json_response(StatusCode::OK, &Pod::default())
                        } else {
                            kubernetes_failure_response(delete_status, reason)
                        }
                    }
                    (method, path) => Err(format!("unexpected K8s call: {method} {path}").into()),
                }
            }
        });

        let reconciler = default_reconciler(kube.clone(), &db.pool, &store, shutdown_token);
        let config = seeded_pool_config(&store, config_id).await;
        let pods: Api<Pod> = Api::namespaced(kube.clone(), "space");

        let err = reconciler
            .create_warming_slot(&config, &pods, None, None)
            .await
            .expect_err("create should abort on shutdown");

        assert!(err.is_shutdown());
        assert_eq!(delete_calls.load(Ordering::SeqCst), 1);
        match expected {
            CleanupRowOutcome::Deleted => {
                assert!(store.open_slots(config_id).await?.is_empty());
                assert!(
                    store
                        .stale_unbound_claimed_slots(Duration::ZERO, 10)
                        .await?
                        .is_empty()
                );
            }
            CleanupRowOutcome::FencedClaimed => {
                assert!(store.open_slots(config_id).await?.is_empty());
                let fenced = store
                    .stale_unbound_claimed_slots(Duration::ZERO, 10)
                    .await?;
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
                let successor = shutdown_test_reconciler(
                    kube,
                    &db.pool,
                    store.clone(),
                    Duration::ZERO,
                    DEFAULT_RECONCILE_K8S_IO_TIMEOUT,
                    CancellationToken::new(),
                );
                let swept = successor.delete_stale_claimed_slots().await?;
                assert_eq!(swept.deleted_stale_claimed_slots, 1);
                assert!(store.live_slot_ids(&[slot.id]).await?.is_empty());
            }
        }
    }

    // Also verify SIGTERM arriving as an in-flight DB insert unblocks rolls back
    // the uncommitted warming row instead of stranding podless inventory.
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
    sqlx::query(pplx_space_sql_locator::sql!(
        "LOCK TABLE kubernetes_pool_slots IN EXCLUSIVE MODE"
    ))
    .execute(&mut *blocker)
    .await?;
    let shutdown_token = CancellationToken::new();
    let cancel_trigger = shutdown_token.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        let _ = blocker.rollback().await;
        cancel_trigger.cancel();
    });
    let kube = mock_kube_client(|req: Request<KubeBody>| async move {
        Err(format!("unexpected K8s call: {} {}", req.method(), req.uri().path()).into())
    });
    let reconciler = default_reconciler(kube.clone(), &db.pool, &store, shutdown_token);
    let config = seeded_pool_config(&store, config_id).await;
    let pods: Api<Pod> = Api::namespaced(kube, "space");
    let err = reconciler
        .create_warming_slot(&config, &pods, None, None)
        .await
        .expect_err("raced DB insert must abort on shutdown");
    assert!(err.is_shutdown());
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(store.open_slots(config_id).await?.is_empty());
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
        CancellationToken::new(),
    );
    let swept = successor.delete_stale_claimed_slots().await?;
    assert_eq!(swept.deleted_stale_claimed_slots, 1);
    assert!(store.live_slot_ids(&[ready_slot.id]).await?.is_empty());
    assert_eq!(successor_deleted.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn delete_slot_pod_fences_open_slot_on_timeout_or_unstructured_proxy_error_only() -> TestResult
{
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
        let (tok, rel) = (CancellationToken::new(), Arc::new(Notify::new()));
        let (c, p, r) = (tok.clone(), db.pool.clone(), Arc::clone(&rel));
        let kube = pod_delete_kube_client(&pod_name, move || {
            let response = match structured_reason {
                Some(reason) => kubernetes_failure_response(status, reason),
                None => Response::builder()
                    .status(status)
                    .header("content-type", "text/plain")
                    .body(KubeBody::from(b"upstream proxy error".to_vec()))
                    .map_err(BoxError::from),
            };
            let (c, p, r) = (c.clone(), p.clone(), Arc::clone(&r));
            async move {
                if status == StatusCode::OK {
                    let mut tx = p.begin().await?;
                    let q = sql!("LOCK TABLE kubernetes_pool_slots IN EXCLUSIVE MODE");
                    sqlx::query(q).execute(&mut *tx).await?;
                    tokio::spawn(async move {
                        r.notified().await;
                        let _ = tx.rollback().await;
                    });
                    c.cancel();
                    return kubernetes_json_response(StatusCode::OK, &Pod::default());
                }
                response
            }
        });
        let reconciler = default_reconciler(kube, &db.pool, &store, tok);

        reconciler
            .delete_slot_pod(&slot)
            .await
            .expect_err("non-404 DELETE failure must surface an error");
        rel.notify_one();
        assert_eq!(try_claim_ready_slot_dry_run(&db.pool, &slot).await?, None);
        assert_eq!(
            store.open_slots(slot.config_id).await?.is_empty(),
            expect_fenced,
            "status={status} ready={ready_node:?} structured={structured_reason:?}"
        );
        assert_eq!(
            store
                .stale_unbound_claimed_slot_exists(slot.id, Duration::ZERO)
                .await?,
            expect_fenced,
            "fenced slot must remain tracked as a stale unbound claim for sweep retry"
        );
    }
    Ok(())
}
