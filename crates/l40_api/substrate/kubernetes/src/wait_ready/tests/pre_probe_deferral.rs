//! Regression tests for deferred pre-probe pod metadata persistence,
//! published-address active-ownership confirmation, wake UID pinning, and
//! narrowed `ReadinessFallbackPermit` lifetime.

use super::proxy_reresolve::{PostIpProxyState, PreIpHandoff};
use super::*;
use crate::test_fixtures::scripted_kube_client_async;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_api_sim::ScriptedReply;
use pplx_space_sbx_mgr_client::proto::{SandboxInfo, StateResponse};
use pplx_space_sql_locator::sql;

#[tokio::test(flavor = "current_thread")]
async fn unpinned_pre_probe_metadata_is_deferred_and_rejects_concurrent_uid_replacement()
-> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let pod_name = "space-sbx-defer-pre-probe-g1";
    let ip_a = Some("10.0.9.10");
    seed_exec(&db.pool, sbx, "started", pod_name, "pod-a", ip_a).await?;

    let pod_b = sandbox_pod(pod_name, "pod-b", sbx, 1, "Running", Some("10.0.9.20"));
    let reply = Arc::new(Mutex::new(pod_b.clone()));
    let served = Arc::clone(&reply);
    let (client, _log) = scripted_kube_client(move |_| pod_reply(&served.lock().unwrap()));
    let (sub, writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    apply_pod(&writer, &events_tx, pod_name, pod_b);

    let target = wait_target(pod_name, None);
    let handoff = PreIpHandoff::default();
    let (obs_tx, _) = tokio::sync::watch::channel(None);
    let dl = Instant::now() + Duration::from_secs(2);
    let ReflectPodIpOutcome::Assigned((ip, src), _) = sub
        .reflect_until_pod_ip_assigned(
            sbx,
            &target,
            dl,
            &obs_tx,
            PreIpWaitOptions {
                handoff: Some(&handoff),
                ..Default::default()
            },
        )
        .await?
    else {
        panic!("unpinned wait resolves candidate IP");
    };
    assert_eq!(
        (ip, src),
        (PodIp::parse("10.0.9.20")?, PodIpSource::Published)
    );

    // Pre-probe: PostgreSQL must still hold the prior pod until confirmation.
    assert_active_pod(&sub, sbx, Some("pod-a"), Some("10.0.9.10")).await?;

    // Concurrent replacement to pod-c while probing pod-b must reject stale adoption.
    let mut stale_post = PostIpProxyState::new(&sub, &target, (ip, src), &handoff);
    sub.store
        .persist_pod_metadata(sbx, 1, Some("pod-c"), Some("10.0.9.30"), None)
        .await?;
    assert!(
        !sub.record_confirmed(sbx, ip, src, &target, &mut stale_post)
            .await?
    );
    assert_active_pod(&sub, sbx, Some("pod-c"), Some("10.0.9.30")).await?;

    // Re-observing after ownership settles lets confirmation commit pod-b with a matching fence.
    sub.store
        .persist_pod_metadata(sbx, 1, Some("pod-a"), Some("10.0.9.10"), None)
        .await?;
    let handoff2 = PreIpHandoff::default();
    let ReflectPodIpOutcome::Assigned((ip2, src2), _) = sub
        .reflect_until_pod_ip_assigned(
            sbx,
            &target,
            dl,
            &obs_tx,
            PreIpWaitOptions {
                handoff: Some(&handoff2),
                ..Default::default()
            },
        )
        .await?
    else {
        panic!("re-observed unpinned wait resolves candidate IP");
    };
    let mut fresh_post = PostIpProxyState::new(&sub, &target, (ip2, src2), &handoff2);
    assert!(
        sub.record_confirmed(sbx, ip2, src2, &target, &mut fresh_post)
            .await?
    );
    assert_active_pod(&sub, sbx, Some("pod-b"), Some("10.0.9.20")).await?;
    Ok(())
}

#[derive(Clone, Copy)]
enum PublishedOwnershipCase {
    ActiveMatch,
    Retired,
    SuccessorGeneration,
    Suspended,
    Deleting,
    DifferentPodIp,
    ClearedPodIp,
    PinnedUidMismatch,
}

#[rstest::rstest]
#[case::active_match(PublishedOwnershipCase::ActiveMatch, true)]
#[case::retired(PublishedOwnershipCase::Retired, false)]
#[case::successor_generation(PublishedOwnershipCase::SuccessorGeneration, false)]
#[case::suspended(PublishedOwnershipCase::Suspended, false)]
#[case::deleting(PublishedOwnershipCase::Deleting, false)]
#[case::different_pod_ip(PublishedOwnershipCase::DifferentPodIp, false)]
#[case::cleared_pod_ip(PublishedOwnershipCase::ClearedPodIp, false)]
#[case::pinned_uid_mismatch(PublishedOwnershipCase::PinnedUidMismatch, false)]
#[tokio::test(flavor = "current_thread")]
async fn record_confirmed_published_rechecks_active_ownership(
    #[case] case: PublishedOwnershipCase,
    #[case] expected: bool,
) -> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let pod_name = "space-sbx-confirm-own-g1";
    let uid = "own-uid-1";
    let ip = PodIp::parse("10.0.10.5")?;
    seed_exec(&db.pool, sbx, "started", pod_name, uid, Some("10.0.10.5")).await?;

    let (client, _log) = scripted_kube_client(|_| kube_status(StatusCode::NOT_FOUND, "NotFound"));
    let (sub, _writer, _tx) = build_reflector_substrate(db.pool.clone(), client, None);

    match case {
        PublishedOwnershipCase::ActiveMatch => {}
        PublishedOwnershipCase::Retired => {
            assert!(
                pplx_space_sandbox_store::k8s_executions::retire::finish_active(
                    &db.pool,
                    sbx,
                    "forgotten"
                )
                .await?
            );
        }
        PublishedOwnershipCase::SuccessorGeneration => {
            assert!(
                pplx_space_sandbox_store::k8s_executions::retire::finish_active(
                    &db.pool, sbx, "replaced"
                )
                .await?
            );
            insert_running_k8s_execution(
                &db.pool,
                sbx,
                2,
                "space-sbx-confirm-own-g2",
                "own-uid-2",
                Some("10.0.10.5"),
                true,
            )
            .await?;
        }
        PublishedOwnershipCase::Suspended => {
            pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(&db.pool, sbx, "suspended")
                .await?;
        }
        PublishedOwnershipCase::Deleting => {
            pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(&db.pool, sbx, "deleting")
                .await?;
        }
        PublishedOwnershipCase::DifferentPodIp => {
            sub.store
                .persist_pod_metadata(sbx, 1, Some(uid), Some("10.0.10.99"), None)
                .await?;
        }
        PublishedOwnershipCase::ClearedPodIp => {
            sqlx::query(sql!(
                "UPDATE sandbox_k8s_executions SET pod_ip = NULL WHERE sandbox_id = $1 AND generation = 1"
            ))
            .bind(sbx)
            .execute(&db.pool)
            .await?;
        }
        PublishedOwnershipCase::PinnedUidMismatch => {
            sub.store
                .persist_pod_metadata(sbx, 1, Some("other-uid"), Some("10.0.10.5"), None)
                .await?;
        }
    }

    let target_uid = (!matches!(case, PublishedOwnershipCase::SuccessorGeneration)).then_some(uid);
    let target = wait_target(pod_name, target_uid);
    let handoff = PreIpHandoff::default();
    let mut state = PostIpProxyState::new(&sub, &target, (ip, PodIpSource::Published), &handoff);
    let confirmed = sub
        .record_confirmed(sbx, ip, PodIpSource::Published, &target, &mut state)
        .await?;
    assert_eq!(confirmed, expected);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn wake_readiness_pins_recorded_pod_uid_against_same_name_mismatch() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let pod_name = "space-sbx-wake-pin-g1";
    seed_exec(&db.pool, sbx, "started", pod_name, "tracked-uid", None).await?;
    let (worker, probes) =
        start_counting_worker(sbx, Some("foreign-uid"), "127.0.0.1", false, None).await?;
    let foreign = sandbox_pod(
        pod_name,
        "foreign-uid",
        sbx,
        1,
        "Running",
        Some("127.0.0.1"),
    );
    let client = static_pod_client(foreign.clone());
    let (mut sub, writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    sub.k8s.sandbox_proxy_port = worker.port;
    sub.budgets.readiness_unseen_pod_fallback = Duration::from_millis(20);
    sub.budgets.readiness_pod_get = Duration::from_millis(40);
    apply_pod(&writer, &events_tx, pod_name, foreign);
    let dl = Instant::now() + Duration::from_millis(120);
    let ecw = SandboxApiMetricIdentity::ecw("resume");
    let err = sub
        .ensure_active_execution_pod_proxy_reachable(ecw, sbx, dl)
        .await
        .unwrap_err();
    assert_timeout_phase(&err, WaitReadyTimeoutPhase::PodNeverReady);
    assert_eq!(probes.load(Ordering::SeqCst), 0);
    assert_active_pod(&sub, sbx, Some("tracked-uid"), None).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fallback_resolve_releases_permit_before_store_writes() -> Result<(), BoxError> {
    use sqlx::Connection as _;

    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let pod_name = "space-sbx-permit-narrow-g1";
    let uid = "permit-uid-1";
    seed_exec(&db.pool, sbx, "creating", pod_name, uid, None).await?;

    let get_done = Arc::new(tokio::sync::Notify::new());
    let get_done_tx = Arc::clone(&get_done);
    let release_reply = Arc::new(tokio::sync::Notify::new());
    let release_rx = Arc::clone(&release_reply);
    let reply_pod = sandbox_pod(pod_name, uid, sbx, 1, "Running", Some("10.0.12.8"));
    let (client, _log) = scripted_kube_client_async(move |req| {
        let reply_pod = reply_pod.clone();
        let get_done_tx = Arc::clone(&get_done_tx);
        let release_rx = Arc::clone(&release_rx);
        async move {
            assert_eq!(req.method, Method::GET);
            get_done_tx.notify_waiters();
            release_rx.notified().await;
            pod_reply(&reply_pod)
        }
    });
    let (mut sub, writer, _tx) = build_reflector_substrate(db.pool.clone(), client, None);
    sub.budgets.readiness_quiet_reflector = Duration::ZERO;
    writer.lock().unwrap().mark_watch_error();
    let gate = sub.readiness_fallback_gate.clone();
    let far = Instant::now() + Duration::from_secs(10);
    let permit = gate.acquire_until(far).await.expect("fallback permit");
    assert_eq!(gate.available_permits(), 3);

    let target = wait_target(pod_name, Some(uid));
    let (obs_tx, _) = tokio::sync::watch::channel(None);
    let (mut fs, mut ud) = (None, false);

    // Lock executions after GET starts; verify permit released before store work.
    let mut lock_conn = sqlx::PgConnection::connect_with(&db.pool.connect_options()).await?;
    let mut lock_tx = lock_conn.begin().await?;
    let fut = sub.fallback_resolve_pod_ip_for_readiness_owned(
        sbx,
        &target,
        crate::pod_ops::ReadinessFallbackLookup {
            deadline: far,
            bypass_settled_cache: true,
            for_terminal_or_absent: false,
            skipped_cached: None,
            refused_kueue_rvs: None,
        },
        permit,
        &obs_tx,
        (&mut fs, &mut ud),
    );
    tokio::pin!(fut);

    let notified = get_done.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    tokio::select! {
        res = &mut fut => panic!("fallback finished before lock: {res:?}"),
        () = &mut notified => {}
    }
    assert_eq!(gate.available_permits(), 3);
    sqlx::query(sql!(
        "LOCK TABLE sandbox_k8s_executions IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *lock_tx)
    .await?;
    release_reply.notify_one();

    let wait_q = sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation = 'sandbox_k8s_executions'::regclass AND NOT granted)"
    );
    let blocked = wait_lock(&db.pool, wait_q);
    tokio::select! {
        res = &mut fut => panic!("fallback finished while table locked: {res:?}"),
        () = blocked => {}
    }
    assert_eq!(gate.available_permits(), 4);
    lock_tx.rollback().await?;

    let (fb, _, _) = fut.await.expect("fallback succeeds after unlock");
    assert!(matches!(
        fb,
        ReadinessFallback::Ip((ip, PodIpSource::Published), _) if ip == PodIp::parse("10.0.12.8")?
    ));
    Ok(())
}

/// Concurrent route update mid-probe changes the fence; stale confirmation must be rejected.
#[tokio::test(flavor = "current_thread")]
async fn deferred_confirmation_rejects_stale_fence_after_concurrent_ip_update()
-> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let (pod_name, uid) = ("space-sbx-stale-fence-g1", "uid-stale-fence");
    seed_exec(&db.pool, sbx, "creating", pod_name, uid, None).await?;

    let (client, _) = scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (sub, _, _) = build_reflector_substrate(db.pool.clone(), client, None);
    let initial = sub.store.active_execution_status(sbx).await?.unwrap();

    let stale_ip = PodIp::parse("10.0.12.1")?;
    let pod = Arc::new(SandboxPodView::from(sandbox_pod(
        pod_name,
        uid,
        sbx,
        1,
        "Running",
        Some("10.0.12.1"),
    )));
    let target = wait_target(pod_name, None);
    let handoff = deferred_handoff(pod, stale_ip, &initial);
    let mut state =
        PostIpProxyState::new(&sub, &target, (stale_ip, PodIpSource::Published), &handoff);

    let uq = sql!(
        "UPDATE sandbox_k8s_executions SET pod_ip = '10.0.12.2', updated_at = updated_at + INTERVAL '1 second' WHERE sandbox_id = $1 AND generation = 1"
    );
    sqlx::query(uq).bind(sbx).execute(&db.pool).await?;

    let confirmed = sub
        .record_confirmed(sbx, stale_ip, PodIpSource::Published, &target, &mut state)
        .await?;
    assert!(!confirmed);
    assert_active_pod(&sub, sbx, Some(uid), Some("10.0.12.2")).await?;
    Ok(())
}

/// Fast-path confirmation (matching metadata) must still repair lagging `activating_client_id`.
#[tokio::test(flavor = "current_thread")]
async fn deferred_confirmation_fast_path_repairs_lagging_runtime_attribution()
-> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let (pod_name, uid) = ("space-sbx-attr-repair-g1", "uid-attr-repair");
    seed_exec(&db.pool, sbx, "started", pod_name, uid, Some("10.0.12.9")).await?;

    let (client, _) = scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (sub, _, _) = build_reflector_substrate(db.pool.clone(), client, None);
    let initial = sub.store.active_execution_status(sbx).await?.unwrap();
    assert_eq!(initial.activating_client_id, None);

    let mut raw_pod = sandbox_pod(pod_name, uid, sbx, 1, "Running", Some("10.0.12.9"));
    raw_pod.spec.as_mut().unwrap().node_name = None;
    raw_pod.metadata.labels.get_or_insert_default().insert(
        SandboxPodKey::ClientId.as_str().to_owned(),
        "client-alpha".to_owned(),
    );
    let pod = Arc::new(SandboxPodView::from(raw_pod));
    let ip = PodIp::parse("10.0.12.9")?;
    let target = wait_target(pod_name, None);
    let handoff = deferred_handoff(pod, ip, &initial);
    let mut state = PostIpProxyState::new(&sub, &target, (ip, PodIpSource::Published), &handoff);

    let confirmed = sub
        .record_confirmed(sbx, ip, PodIpSource::Published, &target, &mut state)
        .await?;
    assert!(confirmed, "matching deferred confirmation should succeed");
    let row = sub.store.active_execution_status(sbx).await?.unwrap();
    assert_eq!(
        row.activating_client_id.as_ref().map(|c| c.as_str()),
        Some("client-alpha")
    );
    Ok(())
}

/// Stale sealed refusal after same-name replacement returns retryable `Unavailable`, not orphaned.
#[tokio::test(flavor = "current_thread")]
async fn stale_sealed_refusal_does_not_classify_replacement_node_as_orphaned()
-> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let pod_name = "space-sbx-sealed-moved-g1";
    let old_uid = "sealed-old-uid";
    let new_uid = "sealed-new-uid";
    let replacement_node_id = pplx_space_accounts::NodeId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sbx, "restoring").await?;
    crate::test_fixtures::insert_creating_execution(&db.pool, sbx, 1, pod_name).await?;
    set_exec_uid(&db.pool, sbx, old_uid).await?;
    pplx_space_node_test_fixtures::insert_ready_worker_node(&db.pool, replacement_node_id).await?;

    let replacement_pod = sandbox_pod(pod_name, new_uid, sbx, 1, "Running", Some("10.0.12.99"));
    let client = static_pod_client(replacement_pod.clone());
    let (sub, _writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    let base_receivers = events_tx.receiver_count();

    let fut = sub.ensure_active_execution_pod_proxy_reachable(
        SandboxApiMetricIdentity::ecw("resume"),
        sbx,
        Instant::now() + Duration::from_secs(5),
    );
    tokio::pin!(fut);

    // Wait until wake reads `old_uid`, registers its seal waiter, and subscribes.
    let wait_deadline = Instant::now() + Duration::from_secs(2);
    while events_tx.receiver_count() <= base_receivers {
        assert!(
            Instant::now() < wait_deadline,
            "wake wait did not subscribe to pod events before deadline"
        );
        tokio::select! {
            res = &mut fut => panic!("wake returned before ownership moved: {res:?}"),
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }

    // Move ownership to replacement on undrained node.
    pplx_space_sandbox_store::create::record_created_placement(&db.pool, sbx, replacement_node_id)
        .await?;
    let uq = sql!(
        "UPDATE sandbox_k8s_executions SET pod_uid = $2, pod_ip = '10.0.12.99' WHERE sandbox_id = $1"
    );
    sqlx::query(uq)
        .bind(sbx)
        .bind(new_uid)
        .execute(&db.pool)
        .await?;

    let event = sealed_event("sealed-old-uid.refusal", pod_name, old_uid, 3)?;
    sub.pod_sandbox_rejections
        .observe(&event, jiff::Timestamp::now(), Instant::now());

    let err = fut.await.expect_err("stale sealed refusal");
    assert!(matches!(err, SubstrateError::Timeout { phase: None, .. }));
    for (g, uid, exp) in [
        (1, new_uid, Some(true)),
        (1, old_uid, None),
        (2, new_uid, None),
    ] {
        let got = sub
            .store
            .note_sealed_refusal_for_execution(sbx, g, Some(uid), "node activations are sealed")
            .await?;
        assert_eq!(got, exp);
    }
    Ok(())
}

type SnapCounts = std::sync::Mutex<std::collections::HashMap<SandboxId, Arc<AtomicUsize>>>;
static SNAP_COUNTS: std::sync::OnceLock<SnapCounts> = std::sync::OnceLock::new();

pub(crate) fn note_live_execution_snapshot(id: SandboxId) {
    let m = SNAP_COUNTS.get_or_init(Default::default).lock().unwrap();
    if let Some(c) = m.get(&id) {
        c.fetch_add(1, Ordering::SeqCst);
    }
}

fn watch_snapshots(id: SandboxId) -> Arc<AtomicUsize> {
    let mut m = SNAP_COUNTS.get_or_init(Default::default).lock().unwrap();
    m.entry(id).or_default().clone()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplacementOrder {
    DbFirst,
    EventFirst,
    CachedTerminal,
    RecoveringCachedTerminal,
}

#[rstest::rstest]
#[case::db_first(ReplacementOrder::DbFirst)]
#[case::event_first(ReplacementOrder::EventFirst)]
#[case::cached_terminal(ReplacementOrder::CachedTerminal)]
#[case::recovering_cached_terminal(ReplacementOrder::RecoveringCachedTerminal)]
#[tokio::test(flavor = "current_thread")]
async fn pinned_wait_exits_promptly_when_same_generation_replacement_owns_row(
    #[case] order: ReplacementOrder,
) -> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let (pre_pod, post_pod) = ("space-sbx-wake-rep-pre", "space-sbx-wake-rep-post");
    let (sbx_pre, sbx_post) = (SandboxId::new(), SandboxId::new());
    for (sbx, pod, uid) in [
        (sbx_pre, pre_pod, "orig-pre"),
        (sbx_post, post_pod, "orig-post"),
    ] {
        seed_exec(&db.pool, sbx, "started", pod, uid, None).await?;
    }
    let rep_pre = sandbox_pod(pre_pod, "new-pre", sbx_pre, 1, "Running", Some("10.0.13.2"));
    let c_pre = static_pod_client(rep_pre.clone());
    let (mut sub_pre, w_pre, tx_pre) = build_reflector_substrate(db.pool.clone(), c_pre, None);
    sub_pre.k8s.create_data_plane_ready_timeout = Duration::from_secs(5);
    let base_rx = tx_pre.receiver_count();
    let t0 = Instant::now();
    let fut = sub_pre.ensure_active_execution_pod_proxy_reachable(
        SandboxApiMetricIdentity::ecw("resume"),
        sbx_pre,
        t0 + Duration::from_secs(5),
    );
    tokio::pin!(fut);
    while tx_pre.receiver_count() <= base_rx {
        tokio::select! {
            res = &mut fut => panic!("pre-IP exited early: {res:?}"),
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }
    match order {
        ReplacementOrder::DbFirst => {
            set_exec_uid(&db.pool, sbx_pre, "new-pre").await?;
            apply_pod(&w_pre, &tx_pre, pre_pod, rep_pre);
        }
        _ => {
            let snap_pre = watch_snapshots(sbx_pre);
            apply_pod(&w_pre, &tx_pre, pre_pod, rep_pre);
            while snap_pre.load(Ordering::SeqCst) == 0 {
                tokio::select! {
                    res = &mut fut => panic!("pre-IP exited while old UID owned row: {res:?}"),
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
            set_exec_uid(&db.pool, sbx_pre, "new-pre").await?;
        }
    }
    let err = fut.await.expect_err("pre-IP must fail once replaced");
    assert_timeout_phase(&err, WaitReadyTimeoutPhase::PodNeverReady);
    assert!(
        t0.elapsed() < Duration::from_secs(1),
        "pre-IP ({order:?}): {:?}",
        t0.elapsed()
    );

    let orig = sandbox_pod(
        post_pod,
        "orig-post",
        sbx_post,
        1,
        "Running",
        Some("127.0.0.1"),
    );
    let rep_post = sandbox_pod(
        post_pod,
        "new-post",
        sbx_post,
        1,
        "Running",
        Some("10.0.13.3"),
    );
    let reflector_post = match order {
        ReplacementOrder::DbFirst | ReplacementOrder::EventFirst => rep_post.clone(),
        _ => sandbox_pod(
            post_pod,
            "orig-post",
            sbx_post,
            1,
            "Failed",
            Some("127.0.0.1"),
        ),
    };
    let post_gets = Arc::new(AtomicUsize::new(0));
    let (c_post, _) = scripted_kube_client({
        let p = if order == ReplacementOrder::RecoveringCachedTerminal {
            reflector_post.clone()
        } else {
            rep_post.clone()
        };
        let gets = Arc::clone(&post_gets);
        move |req| {
            if req.method == "GET" {
                gets.fetch_add(1, Ordering::SeqCst);
            }
            pod_reply(&p)
        }
    });
    let (mut sub_post, w_post, tx_post) = build_reflector_substrate(db.pool.clone(), c_post, None);
    sub_post.k8s.create_data_plane_ready_timeout = Duration::from_secs(5);
    sub_post.k8s.sandbox_proxy_port = 1;
    apply_pod(&w_post, &tx_post, post_pod, orig);
    let t1 = Instant::now();
    let target = wait_target(post_pod, Some("orig-post"));
    let post_fut = sub_post.wait_for_pod_proxy_reachable(
        SandboxApiMetricIdentity::ecw("resume"),
        sbx_post,
        target,
        "wake",
        t1 + Duration::from_secs(5),
    );
    tokio::pin!(post_fut);
    while sub_post
        .store
        .active_execution_status(sbx_post)
        .await?
        .and_then(|r| r.pod_ip)
        .is_none()
    {
        tokio::select! {
            res = &mut post_fut => panic!("post-IP exited before IP persisted: {res:?}"),
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }
    match order {
        ReplacementOrder::DbFirst => {
            set_exec_uid(&db.pool, sbx_post, "new-post").await?;
            apply_pod(&w_post, &tx_post, post_pod, reflector_post);
        }
        _ => {
            if order == ReplacementOrder::RecoveringCachedTerminal {
                sqlx::query(sql!(
                    "UPDATE sandbox_k8s_executions SET state = 'recovering' WHERE sandbox_id = $1"
                ))
                .bind(sbx_post)
                .execute(&db.pool)
                .await?;
            }
            let snap_post = watch_snapshots(sbx_post);
            apply_pod(&w_post, &tx_post, post_pod, reflector_post);
            while post_gets.load(Ordering::SeqCst) == 0 || snap_post.load(Ordering::SeqCst) == 0 {
                tokio::select! {
                    res = &mut post_fut => panic!("post-IP exited before first ownership check: {res:?}"),
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
            if order == ReplacementOrder::RecoveringCachedTerminal {
                assert_eq!(
                    sub_post
                        .store
                        .active_execution_status(sbx_post)
                        .await?
                        .map(|r| r.state),
                    Some(ActiveExecutionState::Recovering)
                );
            }
            set_exec_uid(&db.pool, sbx_post, "new-post").await?;
        }
    }
    let err = post_fut.await.expect_err("post-IP must fail once replaced");
    assert_proxy_unreachable(&err);
    assert!(
        t1.elapsed() < Duration::from_secs(1),
        "post-IP ({order:?}): {:?}",
        t1.elapsed()
    );
    assert!(
        post_gets.load(Ordering::SeqCst) <= 1,
        "gets={}",
        post_gets.load(Ordering::SeqCst)
    );
    Ok(())
}

/// Covers early and retry-after-fence-mismatch `Recovering` deferral paths.
#[rstest::rstest]
#[case::same_ip_published_upgrade(false)]
#[case::retry_after_fence_mismatch(true)]
#[tokio::test(flavor = "current_thread")]
async fn proxy_reresolve_retry_defers_metadata_when_row_enters_recovering(
    #[case] race_fenced_write: bool,
) -> Result<(), BoxError> {
    use sqlx::Connection as _;

    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let (pod_name, uid, ip_s) = ("space-sbx-rec-retry-g1", "rec-retry-uid", "10.0.14.2");
    seed_exec(&db.pool, sbx, "started", pod_name, uid, None).await?;
    let pod = sandbox_pod(pod_name, uid, sbx, 1, "Running", Some(ip_s));
    let client = static_pod_client(pod.clone());
    let (sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, None);
    apply_pod(&writer, &tx, pod_name, pod);
    let rq = sql!(
        "UPDATE sandbox_k8s_executions SET state = 'recovering', updated_at = updated_at + INTERVAL '1 second' WHERE sandbox_id = $1"
    );
    if !race_fenced_write {
        sqlx::query(rq).bind(sbx).execute(&db.pool).await?;
    }
    let row_ts = sub
        .store
        .active_execution_status(sbx)
        .await?
        .unwrap()
        .updated_at;
    let ip = PodIp::parse(ip_s)?;
    let target = wait_target(pod_name, Some(uid));
    let handoff = PreIpHandoff::default();
    handoff.set_persisted(ReadinessPersistedState(
        Some("worker-1".to_string()),
        Some(uid.to_string()),
        Some(row_ts),
        false,
    ));
    let mut state = PostIpProxyState::new(&sub, &target, (ip, PodIpSource::NodeReported), &handoff);
    let now = Instant::now();
    if race_fenced_write {
        let mut conn = sqlx::PgConnection::connect_with(&db.pool.connect_options()).await?;
        let mut lock_tx = conn.begin().await?;
        let lq = sql!("SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 FOR UPDATE");
        sqlx::query(lq).bind(sbx).execute(&mut *lock_tx).await?;
        let fut = sub.reresolve_post_ip_proxy_candidate(
            sbx,
            &target,
            now + Duration::from_secs(2),
            now,
            &mut state,
        );
        tokio::pin!(fut);
        let wq = sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE a.datname = current_database() AND l.locktype = 'transactionid' AND NOT l.granted)"
        );
        let blocked = wait_lock(&db.pool, wq);
        tokio::select! {
            res = &mut fut => panic!("reresolve finished before fenced write blocked: {res:?}"),
            () = blocked => {}
        }
        sqlx::query(rq).bind(sbx).execute(&mut *lock_tx).await?;
        lock_tx.commit().await?;
        fut.await?;
    } else {
        sub.reresolve_post_ip_proxy_candidate(
            sbx,
            &target,
            now + Duration::from_secs(2),
            now,
            &mut state,
        )
        .await?;
    }
    assert_eq!(state.candidate, Some((ip, PodIpSource::Published)));
    assert!(state.take_deferred_for(ip).is_some());
    assert_active_pod(&sub, sbx, Some(uid), None).await?;
    Ok(())
}

#[rstest::rstest]
#[case::conflicting_uid(Some("old-uid"), false)]
#[case::omitted_uid(None, true)]
#[tokio::test(flavor = "current_thread")]
async fn unpinned_probe_rejects_conflicting_worker_pod_uid_and_allows_omitted_uid(
    #[case] worker_uid: Option<&str>,
    #[case] expect_ready: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let (pod_name, new_uid, ip_s) = ("space-sbx-unpinned-uid-g1", "new-uid", "127.0.0.1");
    insert_unplaced_k8s_sandbox(&db.pool, sbx, "started").await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions \
         (sandbox_id, generation, pod_name, pod_namespace, pod_uid, pod_ip, state, active) \
         VALUES ($1, 1, $2, 'space', NULL, NULL, 'creating', TRUE)"
    ))
    .bind(sbx)
    .bind(pod_name)
    .execute(&db.pool)
    .await?;

    let (worker, probe_calls) = start_counting_worker(sbx, worker_uid, ip_s, false, None).await?;
    let pod = sandbox_pod(pod_name, new_uid, sbx, 1, "Running", Some(ip_s));
    let client = static_pod_client(pod.clone());
    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, None);
    sub.k8s.sandbox_proxy_port = worker.port;
    apply_pod(&writer, &tx, pod_name, pod);
    let target = wait_target(pod_name, None);
    let result = sub
        .wait_for_pod_proxy_reachable(
            SandboxApiMetricIdentity::ecw("create"),
            sbx,
            target,
            "create",
            Instant::now() + Duration::from_millis(350),
        )
        .await;
    assert!(probe_calls.load(Ordering::SeqCst) >= 1);
    if expect_ready {
        assert!(result.is_ok(), "{result:?}");
        assert_active_pod(&sub, sbx, Some(new_uid), Some(ip_s)).await?;
    } else {
        assert_proxy_unreachable(&result.expect_err("conflicting worker pod_uid must reject"));
        assert_active_pod(&sub, sbx, None, None).await?;
    }
    Ok(())
}

#[rstest::rstest]
#[case::running(false)]
#[case::recovering(true)]
#[tokio::test(flavor = "current_thread")]
async fn wake_probes_populated_execution_pod_ip_and_times_out_when_unreachable(
    #[case] recovering: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let (pod_name, uid, ip_s) = ("space-sbx-wake-pop-g1", "wake-pop-uid", "127.0.0.1");
    seed_exec(&db.pool, sbx, "started", pod_name, uid, Some(ip_s)).await?;
    if recovering {
        let q =
            sql!("UPDATE sandbox_k8s_executions SET state = 'recovering' WHERE sandbox_id = $1");
        sqlx::query(q).bind(sbx).execute(&db.pool).await?;
    }
    let pod = sandbox_pod(pod_name, uid, sbx, 1, "Running", Some(ip_s));
    let (client, log) = scripted_kube_client(move |_| pod_reply(&pod));
    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, None);
    sub.k8s.sandbox_proxy_port = 1;
    // Retained seal refusal must not preempt probing populated `execution.pod_ip`.
    let seal_event = sealed_event("wake-pop.seal", pod_name, uid, 1)?;
    sub.pod_sandbox_rejections
        .observe(&seal_event, jiff::Timestamp::now(), Instant::now());
    let ecw = SandboxApiMetricIdentity::ecw("resume");
    let dl = Instant::now() + Duration::from_millis(200);
    let err = sub
        .ensure_active_execution_pod_proxy_reachable(ecw, sbx, dl)
        .await
        .unwrap_err();
    assert_proxy_unreachable(&err);
    // Cache miss -> pod enters reflector without status.podIP on first failed probe -> retry succeeds.
    let (w2, tx2, no_ip) = (
        Arc::clone(&writer),
        tx.clone(),
        sandbox_pod(pod_name, uid, sbx, 1, "Running", None),
    );
    let on_first: Arc<dyn Fn() + Send + Sync> =
        Arc::new(move || apply_pod(&w2, &tx2, pod_name, no_ip.clone()));
    let (worker, probes) = start_counting_worker(sbx, None, ip_s, true, Some(on_first)).await?;
    sub.k8s.sandbox_proxy_port = worker.port;
    let dl2 = Instant::now() + Duration::from_secs(2);
    sub.ensure_active_execution_pod_proxy_reachable(ecw, sbx, dl2)
        .await?;
    assert!(probes.load(Ordering::SeqCst) >= 2);
    assert!(requests_matching(&log, &Method::GET).is_empty());
    Ok(())
}

async fn start_counting_worker(
    sbx: SandboxId,
    pod_uid: Option<&str>,
    ip: &str,
    fail_first: bool,
    on_first: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Result<(ScriptedWorker, Arc<AtomicUsize>), BoxError> {
    let msg = StateResponse {
        sandboxes: vec![SandboxInfo {
            sandbox_id: sbx.to_string(),
            execution_generation: Some(1),
            pod_uid: pod_uid.map(str::to_owned),
            external_address: Some(ip.to_string()),
            ..Default::default()
        }],
        missing_ids: Vec::new(),
    };
    let reply = if fail_first {
        ScriptedReply::Sequence(Arc::from([
            ScriptedReply::Status(tonic::Status::unavailable("booting")),
            ScriptedReply::message(&msg),
        ]))
    } else {
        ScriptedReply::message(&msg)
    };
    let (calls, mut cfg) = (
        Arc::new(AtomicUsize::new(0)),
        ScriptedWorkerConfig::new(Some(("WorkerApi/SandboxState", reply))),
    );
    let seen = Arc::clone(&calls);
    cfg.observers = std::collections::HashMap::from([(
        "WorkerApi/SandboxState",
        Arc::new(move || {
            if seen.fetch_add(1, Ordering::SeqCst) == 0
                && let Some(f) = &on_first
            {
                f();
            }
            Box::pin(async {}) as std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        }) as pplx_space_node_api_sim::CallObserver,
    )]);
    Ok((start_scripted_worker(cfg).await?, calls))
}

async fn seed_exec(
    pool: &sqlx::PgPool,
    sbx: SandboxId,
    lifecycle: &str,
    pod_name: &str,
    uid: &str,
    ip: Option<&str>,
) -> Result<(), BoxError> {
    insert_unplaced_k8s_sandbox(pool, sbx, lifecycle).await?;
    insert_running_k8s_execution(pool, sbx, 1, pod_name, uid, ip, true).await?;
    Ok(())
}

async fn set_exec_uid(pool: &sqlx::PgPool, sbx: SandboxId, uid: &str) -> Result<(), BoxError> {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET pod_uid = $2 WHERE sandbox_id = $1"
    ))
    .bind(sbx)
    .bind(uid)
    .execute(pool)
    .await?;
    Ok(())
}

async fn assert_active_pod(
    sub: &KubernetesSubstrate,
    sbx: SandboxId,
    uid: Option<&str>,
    ip: Option<&str>,
) -> Result<(), BoxError> {
    let row = sub.store.active_execution_status(sbx).await?.unwrap();
    assert_eq!(row.pod_uid.as_ref().map(PodUid::as_str), uid);
    assert_eq!(row.pod_ip.as_deref(), ip);
    Ok(())
}

fn sealed_event(
    name: &str,
    pod: &str,
    uid: &str,
    gen_n: i64,
) -> Result<k8s_openapi::api::core::v1::Event, BoxError> {
    let msg = format!(
        "Failed to create pod sandbox: sbx-manager Start [space-err=FailedPrecondition]: node activations are sealed (generation {gen_n}); refusing the restore activation of sandbox s"
    );
    Ok(serde_json::from_value(serde_json::json!({
        "apiVersion": "v1", "kind": "Event", "type": "Warning",
        "metadata": { "name": name, "namespace": "space" },
        "involvedObject": { "kind": "Pod", "name": pod, "uid": uid },
        "reason": "FailedCreatePodSandBox", "message": msg,
    }))?)
}

fn deferred_handoff(
    pod: Arc<SandboxPodView>,
    pod_ip: PodIp,
    row: &crate::store::ActiveExecutionStatusRow,
) -> PreIpHandoff {
    let h = PreIpHandoff::default();
    h.set_deferred_metadata(Some(super::DeferredPodMetadata {
        pod,
        pod_ip,
        observed_row_uid: row.pod_uid.as_ref().map(|u| u.to_string()),
        observed_row_updated_at: row.updated_at,
        observed_row_recovering: false,
    }));
    h
}

async fn wait_lock(pool: &PgPool, q: &'static str) {
    while !sqlx::query_scalar::<_, bool>(q)
        .fetch_one(pool)
        .await
        .unwrap()
    {
        tokio::task::yield_now().await;
    }
}

fn static_pod_client(pod: Pod) -> kube::Client {
    scripted_kube_client(move |_| pod_reply(&pod)).0
}

fn wait_target<'a>(pod_name: &'a str, pod_uid: Option<&'a str>) -> PodProxyWaitTarget<'a> {
    PodProxyWaitTarget {
        pod_name,
        pod_uid,
        generation: 1,
    }
}

fn assert_proxy_unreachable(err: &SubstrateError) {
    assert_timeout_phase(err, WaitReadyTimeoutPhase::ProxyUnreachable);
}

fn assert_timeout_phase(err: &SubstrateError, expected: WaitReadyTimeoutPhase) {
    assert!(
        matches!(err, SubstrateError::Timeout { phase: Some(p), .. } if *p == expected),
        "{err:?}"
    );
}
