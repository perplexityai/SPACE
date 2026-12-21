//! Regression tests for deferred pre-probe pod metadata, ownership confirmation, and permit release.

use super::proxy_reresolve::{PostIpProxyState, PreIpHandoff};
use super::*;
use crate::test_fixtures::scripted_kube_client_async;
use SandboxApiMetricIdentity as Id;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_api_sim::{
    ScriptedReply, enter_sim_worker_process_with_owned_token_files as enter_sim_worker,
};
use pplx_space_sbx_mgr_client::proto::{SandboxInfo, StateResponse};
use pplx_space_sql_locator::sql;

#[tokio::test(flavor = "current_thread")]
async fn unpinned_pre_probe_metadata_is_deferred_and_rejects_concurrent_uid_replacement() -> Res {
    let db = pg_test_db().await?;
    let (sbx, pod) = (SandboxId::new(), "space-sbx-defer-pre-probe-g1");
    seed_exec(&db.pool, sbx, "started", pod, "pod-a", Some("10.0.9.10")).await?;
    let pod_b = run_pod(pod, "pod-b", sbx, Some("10.0.9.20"));
    let served = Arc::new(Mutex::new(pod_b.clone()));
    let (client, _) = scripted_kube_client(move |_| pod_reply(&served.lock().unwrap()));
    let (sub, writer, events_tx) = build_reflector_substrate(db.pool.clone(), client, None);
    apply_pod(&writer, &events_tx, pod, pod_b);
    let (target, (obs_tx, _), dl) = (
        wait_target(pod, None),
        tokio::sync::watch::channel(None),
        Instant::now() + Duration::from_secs(2),
    );
    let reflect_ip = |h| {
        let opts = PreIpWaitOptions {
            handoff: Some(h),
            ..Default::default()
        };
        sub.reflect_until_pod_ip_assigned(sbx, &target, dl, &obs_tx, opts)
    };
    let handoff = PreIpHandoff::default();
    let ReflectPodIpOutcome::Assigned((ip, src), _) = reflect_ip(&handoff).await? else {
        panic!("unpinned wait resolves candidate IP");
    };
    assert_eq!(
        (ip, src),
        (PodIp::parse("10.0.9.20")?, PodIpSource::Published)
    );
    assert_active_pod(&sub, sbx, Some("pod-a"), Some("10.0.9.10")).await?;
    let mut stale = PostIpProxyState::new(&sub, &target, (ip, src), &handoff);
    let st = &sub.store;
    st.persist_pod_metadata(sbx, 1, Some("pod-c"), Some("10.0.9.30"), None)
        .await?;
    assert!(
        !sub.record_confirmed(sbx, ip, src, &target, &mut stale)
            .await?
    );
    assert_active_pod(&sub, sbx, Some("pod-c"), Some("10.0.9.30")).await?;
    st.persist_pod_metadata(sbx, 1, Some("pod-a"), Some("10.0.9.10"), None)
        .await?;
    let h2 = PreIpHandoff::default();
    let ReflectPodIpOutcome::Assigned((ip2, src2), _) = reflect_ip(&h2).await? else {
        panic!("re-observed unpinned wait resolves candidate IP");
    };
    let mut fresh = PostIpProxyState::new(&sub, &target, (ip2, src2), &h2);
    assert!(
        sub.record_confirmed(sbx, ip2, src2, &target, &mut fresh)
            .await?
    );
    assert_active_pod(&sub, sbx, Some("pod-b"), Some("10.0.9.20")).await?;
    Ok(())
}

#[derive(Clone, Copy)]
enum OwnCase {
    Match,
    Retired,
    SuccGen,
    Suspended,
    SuspendCommitted,
    Deleting,
    DiffIp,
    ClearedIp,
    UidMismatch,
}

#[rstest::rstest]
#[case::active_match(OwnCase::Match, true)]
#[case::retired(OwnCase::Retired, false)]
#[case::successor_generation(OwnCase::SuccGen, false)]
#[case::suspended(OwnCase::Suspended, false)]
#[case::suspend_committed(OwnCase::SuspendCommitted, false)]
#[case::deleting(OwnCase::Deleting, false)]
#[case::different_pod_ip(OwnCase::DiffIp, false)]
#[case::cleared_pod_ip(OwnCase::ClearedIp, false)]
#[case::pinned_uid_mismatch(OwnCase::UidMismatch, false)]
#[tokio::test(flavor = "current_thread")]
async fn record_confirmed_published_rechecks_active_ownership(
    #[case] case: OwnCase,
    #[case] expected: bool,
) -> Res {
    use OwnCase as C;
    use pplx_space_sandbox_store::k8s_executions::retire::finish_active;
    use pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle;
    let db = pg_test_db().await?;
    let (sbx, pod, uid, ip) = (
        SandboxId::new(),
        "space-sbx-confirm-own-g1",
        "own-uid-1",
        PodIp::parse("10.0.10.5")?,
    );
    seed_exec(&db.pool, sbx, "started", pod, uid, Some("10.0.10.5")).await?;
    let (c, _) = scripted_kube_client(|_| kube_status(StatusCode::NOT_FOUND, "NotFound"));
    let (sub, _, _) = build_reflector_substrate(db.pool.clone(), c, None);
    let p = &db.pool;
    match case {
        C::Match => {}
        C::Retired => assert!(finish_active(p, sbx, "forgotten").await?),
        C::SuccGen => {
            assert!(finish_active(p, sbx, "replaced").await?);
            let p2 = "space-sbx-confirm-own-g2";
            insert_running_k8s_execution(p, sbx, 2, p2, "own-uid-2", Some("10.0.10.5"), true)
                .await?;
        }
        C::Suspended => stored_lifecycle(p, sbx, "suspended").await?,
        C::SuspendCommitted => {
            stored_lifecycle(p, sbx, "suspending").await?;
            let q = sql!(
                "UPDATE sandbox_k8s_executions SET state = 'suspended' WHERE sandbox_id = $1 AND generation = 1"
            );
            sqlx::query(q).bind(sbx).execute(p).await?;
        }
        C::Deleting => stored_lifecycle(p, sbx, "deleting").await?,
        C::DiffIp => {
            let st = &sub.store;
            let _ = st
                .persist_pod_metadata(sbx, 1, Some(uid), Some("10.0.10.99"), None)
                .await?;
        }
        C::ClearedIp => {
            let q = sql!(
                "UPDATE sandbox_k8s_executions SET pod_ip = NULL WHERE sandbox_id = $1 AND generation = 1"
            );
            sqlx::query(q).bind(sbx).execute(p).await?;
        }
        C::UidMismatch => {
            let st = &sub.store;
            let _ = st
                .persist_pod_metadata(sbx, 1, Some("other-uid"), Some("10.0.10.5"), None)
                .await?;
        }
    }
    let target = wait_target(pod, (!matches!(case, C::SuccGen)).then_some(uid));
    let handoff = PreIpHandoff::default();
    let mut state = PostIpProxyState::new(&sub, &target, (ip, PodIpSource::Published), &handoff);
    let ok = sub
        .record_confirmed(sbx, ip, PodIpSource::Published, &target, &mut state)
        .await?;
    assert_eq!(ok, expected);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn wake_readiness_pins_recorded_pod_uid_against_same_name_mismatch() -> Res {
    if !enter_sim_worker() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let (sbx, pod) = (SandboxId::new(), "space-sbx-wake-pin-g1");
    seed_exec(&db.pool, sbx, "started", pod, "tracked-uid", None).await?;
    let (w, probes) =
        start_counting_worker(sbx, Some("foreign-uid"), "127.0.0.1", false, None).await?;
    let foreign = run_pod(pod, "foreign-uid", sbx, Some("127.0.0.1"));
    let c = static_pod_client(foreign.clone());
    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), c, None);
    sub.k8s.sandbox_proxy_port = w.port;
    sub.budgets.readiness_unseen_pod_fallback = Duration::from_millis(20);
    sub.budgets.readiness_pod_get = Duration::from_millis(40);
    apply_pod(&writer, &tx, pod, foreign);
    let dl = Instant::now() + Duration::from_millis(120);
    let err = sub
        .ensure_active_execution_pod_proxy_reachable(Id::ecw("resume"), sbx, dl)
        .await
        .unwrap_err();
    assert_timeout_phase(&err, WaitReadyTimeoutPhase::PodNeverReady);
    assert_eq!(probes.load(Ordering::SeqCst), 0);
    assert_active_pod(&sub, sbx, Some("tracked-uid"), None).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fallback_resolve_releases_permit_before_store_writes() -> Res {
    use sqlx::Connection as _;
    let db = pg_test_db().await?;
    let (sbx, pod, uid) = (
        SandboxId::new(),
        "space-sbx-permit-narrow-g1",
        "permit-uid-1",
    );
    seed_exec(&db.pool, sbx, "creating", pod, uid, None).await?;
    let (got, rel) = (
        Arc::new(tokio::sync::Notify::new()),
        Arc::new(tokio::sync::Notify::new()),
    );
    let (got_tx, rel_rx, rp) = (
        Arc::clone(&got),
        Arc::clone(&rel),
        run_pod(pod, uid, sbx, Some("10.0.12.8")),
    );
    let (client, _) = scripted_kube_client_async(move |req| {
        let (rp, got_tx, rel_rx) = (rp.clone(), Arc::clone(&got_tx), Arc::clone(&rel_rx));
        async move {
            assert_eq!(req.method, Method::GET);
            got_tx.notify_waiters();
            rel_rx.notified().await;
            pod_reply(&rp)
        }
    });
    let (mut sub, writer, _) = build_reflector_substrate(db.pool.clone(), client, None);
    sub.budgets.readiness_quiet_reflector = Duration::ZERO;
    writer.lock().unwrap().mark_watch_error();
    let (gate, far) = (
        sub.readiness_fallback_gate.clone(),
        Instant::now() + Duration::from_secs(10),
    );
    let permit = gate.acquire_until(far).await.expect("fallback permit");
    assert_eq!(gate.available_permits(), 3);
    let (target, (obs_tx, _), (mut fs, mut ud)) = (
        wait_target(pod, Some(uid)),
        tokio::sync::watch::channel(None),
        (None, false),
    );
    // Lock executions after GET starts; verify permit released before store work.
    let mut lock_conn = sqlx::PgConnection::connect_with(&db.pool.connect_options()).await?;
    let mut lock_tx = lock_conn.begin().await?;
    let lkp = crate::pod_ops::ReadinessFallbackLookup {
        deadline: far,
        bypass_settled_cache: true,
        for_terminal_or_absent: false,
        skipped_cached: None,
        refused_kueue_rvs: None,
    };
    let fut = sub.fallback_resolve_pod_ip_for_readiness_owned(
        sbx,
        &target,
        lkp,
        permit,
        &obs_tx,
        (&mut fs, &mut ud),
    );
    tokio::pin!(fut);
    let notified = got.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    tokio::select! {
        res = &mut fut => panic!("fallback finished before lock: {res:?}"),
        () = &mut notified => {}
    }
    assert_eq!(gate.available_permits(), 3);
    let lq = sql!("LOCK TABLE sandbox_k8s_executions IN ACCESS EXCLUSIVE MODE");
    sqlx::query(lq).execute(&mut *lock_tx).await?;
    rel.notify_one();
    let wait_q = sql!(
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND relation = 'sandbox_k8s_executions'::regclass AND NOT granted)"
    );
    tokio::select! {
        res = &mut fut => panic!("fallback finished while table locked: {res:?}"),
        () = wait_lock(&db.pool, wait_q) => {}
    }
    assert_eq!(gate.available_permits(), 4);
    lock_tx.rollback().await?;
    let (fb, _, _) = fut.await.expect("fallback succeeds after unlock");
    let exp = PodIp::parse("10.0.12.8")?;
    assert!(matches!(fb, ReadinessFallback::Ip((ip, PodIpSource::Published), _) if ip == exp));
    Ok(())
}

#[rstest::rstest]
#[case::direct_confirm(false)]
#[case::fallback_after_fence_advance(true)]
#[tokio::test(flavor = "current_thread")]
async fn deferred_confirmation_rejects_stale_fence_after_concurrent_ip_update(
    #[case] via_fallback: bool,
) -> Res {
    let db = pg_test_db().await?;
    let (sbx, pod, uid) = (
        SandboxId::new(),
        "space-sbx-stale-fence-g1",
        "uid-stale-fence",
    );
    if via_fallback {
        insert_unplaced_k8s_sandbox(&db.pool, sbx, "creating").await?;
        crate::test_fixtures::insert_creating_execution(&db.pool, sbx, 1, pod).await?;
        set_recovering(&db.pool, sbx).await?;
    } else {
        seed_exec(&db.pool, sbx, "creating", pod, uid, None).await?;
    }
    let raw = run_pod(pod, uid, sbx, Some("10.0.12.1"));
    let (mut sub, _, _tx) =
        build_reflector_substrate(db.pool.clone(), static_pod_client(raw.clone()), None);
    sub.budgets.readiness_unseen_pod_fallback = Duration::ZERO;
    let (init, ip, target) = (
        exec_row(&sub, sbx).await?,
        PodIp::parse("10.0.12.1")?,
        wait_target(pod, None),
    );
    let handoff = deferred_handoff(Arc::new(SandboxPodView::from(raw)), ip, &init);
    let mut state = PostIpProxyState::new(&sub, &target, (ip, PodIpSource::Published), &handoff);
    if via_fallback {
        let (dl, start) = (Instant::now() + Duration::from_secs(2), Instant::now());
        // Control: same fence keeps the staged deferred candidate.
        sub.reresolve_post_ip_proxy_candidate(sbx, &target, dl, start, &mut state)
            .await?;
        assert_eq!(state.candidate, Some((ip, PodIpSource::Published)));
        // Cross-replica fence advance clears the staged candidate on fallback.
        let uq = sql!(
            "UPDATE sandbox_k8s_executions SET updated_at = updated_at + INTERVAL '1 second' WHERE sandbox_id = $1 AND generation = 1"
        );
        sqlx::query(uq).bind(sbx).execute(&db.pool).await?;
        let mut stale =
            PostIpProxyState::new(&sub, &target, (ip, PodIpSource::Published), &handoff);
        sub.reresolve_post_ip_proxy_candidate(sbx, &target, dl, start, &mut stale)
            .await?;
        assert!(stale.candidate.is_none() && stale.take_deferred_for(ip).is_none());
        assert_active_pod(&sub, sbx, None, None).await?;
    } else {
        let uq = sql!(
            "UPDATE sandbox_k8s_executions SET pod_ip = '10.0.12.2', updated_at = updated_at + INTERVAL '1 second' WHERE sandbox_id = $1 AND generation = 1"
        );
        sqlx::query(uq).bind(sbx).execute(&db.pool).await?;
        let ok = sub
            .record_confirmed(sbx, ip, PodIpSource::Published, &target, &mut state)
            .await?;
        assert!(!ok);
        assert_active_pod(&sub, sbx, Some(uid), Some("10.0.12.2")).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn deferred_confirmation_fast_path_repairs_lagging_runtime_attribution() -> Res {
    let db = pg_test_db().await?;
    let (sbx, pod, uid) = (
        SandboxId::new(),
        "space-sbx-attr-repair-g1",
        "uid-attr-repair",
    );
    seed_exec(&db.pool, sbx, "started", pod, uid, Some("10.0.12.9")).await?;
    let (c, _) = scripted_kube_client(|_| kube_status(StatusCode::BAD_REQUEST, "BadRequest"));
    let (sub, _, _) = build_reflector_substrate(db.pool.clone(), c, None);
    let init = exec_row(&sub, sbx).await?;
    assert_eq!(init.activating_client_id, None);
    let mut raw = run_pod(pod, uid, sbx, Some("10.0.12.9"));
    raw.spec.as_mut().unwrap().node_name = None;
    raw.metadata.labels.get_or_insert_default().insert(
        SandboxPodKey::ClientId.as_str().into(),
        "client-alpha".into(),
    );
    let (pv, ip, target) = (
        Arc::new(SandboxPodView::from(raw)),
        PodIp::parse("10.0.12.9")?,
        wait_target(pod, None),
    );
    let handoff = deferred_handoff(pv, ip, &init);
    let mut state = PostIpProxyState::new(&sub, &target, (ip, PodIpSource::Published), &handoff);
    let ok = sub
        .record_confirmed(sbx, ip, PodIpSource::Published, &target, &mut state)
        .await?;
    assert!(ok);
    let row = exec_row(&sub, sbx).await?;
    assert_eq!(
        row.activating_client_id.as_ref().map(|c| c.as_str()),
        Some("client-alpha")
    );
    Ok(())
}

#[rstest::rstest]
#[case::db_first(false)]
#[case::reflector_first(true)]
#[tokio::test(flavor = "current_thread")]
async fn stale_sealed_refusal_does_not_classify_replacement_node_as_orphaned(
    #[case] reflector_first: bool,
) -> Res {
    let db = pg_test_db().await?;
    let (sbx, pod, old_uid, new_uid) = (
        SandboxId::new(),
        "space-sbx-sealed-moved-g1",
        "sealed-old-uid",
        "sealed-new-uid",
    );
    let rep_node = pplx_space_accounts::NodeId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sbx, "restoring").await?;
    crate::test_fixtures::insert_creating_execution(&db.pool, sbx, 1, pod).await?;
    set_exec_uid(&db.pool, sbx, old_uid).await?;
    pplx_space_node_test_fixtures::insert_ready_worker_node(&db.pool, rep_node).await?;
    let rep_pod = run_pod(pod, new_uid, sbx, Some("10.0.12.99"));
    let (mut sub, writer, tx) =
        build_reflector_substrate(db.pool.clone(), static_pod_client(rep_pod.clone()), None);
    sub.k8s.create_data_plane_ready_timeout = Duration::from_secs(5);
    let base_rx = tx.receiver_count();
    let dl = Instant::now() + Duration::from_secs(5);
    let fut = sub.ensure_active_execution_pod_proxy_reachable(Id::ecw("resume"), sbx, dl);
    tokio::pin!(fut);
    let wait_dl = Instant::now() + Duration::from_secs(2);
    while tx.receiver_count() <= base_rx {
        assert!(Instant::now() < wait_dl, "wake wait did not subscribe");
        tokio::select! {
            res = &mut fut => panic!("wake returned before ownership moved: {res:?}"),
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }
    let event = sealed_event("sealed-old-uid.refusal", pod, old_uid, 3)?;
    let move_owner = async {
        pplx_space_sandbox_store::create::record_created_placement(&db.pool, sbx, rep_node).await?;
        let uq = sql!(
            "UPDATE sandbox_k8s_executions SET pod_uid = $2, pod_ip = '10.0.12.99' WHERE sandbox_id = $1"
        );
        sqlx::query(uq)
            .bind(sbx)
            .bind(new_uid)
            .execute(&db.pool)
            .await?;
        Ok::<_, BoxError>(())
    };
    if reflector_first {
        let snap = watch_snapshots(sbx);
        apply_pod(&writer, &tx, pod, rep_pod);
        sub.pod_sandbox_rejections
            .observe(&event, jiff::Timestamp::now(), Instant::now());
        while snap.load(Ordering::SeqCst) == 0 {
            tokio::select! {
                res = &mut fut => panic!("reflector-first wake ended on stale seal: {res:?}"),
                () = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
        move_owner.await?;
        let at = Instant::now();
        let err = fut.await.expect_err("replacement timeout");
        assert_timeout_phase(&err, WaitReadyTimeoutPhase::PodNeverReady);
        assert!(at.elapsed() < Duration::from_secs(1), "{:?}", at.elapsed());
    } else {
        move_owner.await?;
        let rej = &sub.pod_sandbox_rejections;
        rej.observe(&event, jiff::Timestamp::now(), Instant::now());
        let err = fut.await.expect_err("stale sealed refusal");
        assert!(matches!(err, SubstrateError::Timeout { phase: None, .. }));
    }
    let (st, msg) = (&sub.store, "node activations are sealed");
    for (g, u, exp) in [
        (1, new_uid, Some(true)),
        (1, old_uid, None),
        (2, new_uid, None),
    ] {
        assert_eq!(
            st.note_sealed_refusal_for_execution(sbx, g, Some(u), msg)
                .await?,
            exp
        );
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
) -> Res {
    let db = pg_test_db().await?;
    let (pre_pod, post_pod) = ("space-sbx-wake-rep-pre", "space-sbx-wake-rep-post");
    let (sbx_pre, sbx_post) = (SandboxId::new(), SandboxId::new());
    for (sbx, pod, uid) in [
        (sbx_pre, pre_pod, "orig-pre"),
        (sbx_post, post_pod, "orig-post"),
    ] {
        seed_exec(&db.pool, sbx, "started", pod, uid, None).await?;
    }
    let rep_pre = run_pod(pre_pod, "new-pre", sbx_pre, Some("10.0.13.2"));
    let c_pre = static_pod_client(rep_pre.clone());
    let (mut sub_pre, w_pre, tx_pre) = build_reflector_substrate(db.pool.clone(), c_pre, None);
    sub_pre.k8s.create_data_plane_ready_timeout = Duration::from_secs(5);
    let base_rx = tx_pre.receiver_count();
    let (ecw, far) = (Id::ecw("resume"), Instant::now() + Duration::from_secs(5));
    let fut = sub_pre.ensure_active_execution_pod_proxy_reachable(ecw, sbx_pre, far);
    tokio::pin!(fut);
    while tx_pre.receiver_count() <= base_rx {
        tokio::select! {
            res = &mut fut => panic!("pre-IP exited early: {res:?}"),
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }
    let changed_pre = match order {
        ReplacementOrder::DbFirst => {
            set_exec_uid(&db.pool, sbx_pre, "new-pre").await?;
            apply_pod(&w_pre, &tx_pre, pre_pod, rep_pre);
            Instant::now()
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
            Instant::now()
        }
    };
    let err = fut.await.expect_err("pre-IP must fail once replaced");
    assert_timeout_phase(&err, WaitReadyTimeoutPhase::PodNeverReady);
    let e0 = changed_pre.elapsed();
    assert!(e0 < Duration::from_secs(1), "pre-IP ({order:?}): {e0:?}");
    let orig = run_pod(post_pod, "orig-post", sbx_post, Some("127.0.0.1"));
    let rep_post = run_pod(post_pod, "new-post", sbx_post, Some("10.0.13.3"));
    let rec = order == ReplacementOrder::RecoveringCachedTerminal;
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
    let served = if rec {
        reflector_post.clone()
    } else {
        rep_post
    };
    let gets = Arc::clone(&post_gets);
    let (c_post, _) = scripted_kube_client(move |req| {
        if req.method == "GET" {
            gets.fetch_add(1, Ordering::SeqCst);
        }
        pod_reply(&served)
    });
    let (mut sub_post, w_post, tx_post) = build_reflector_substrate(db.pool.clone(), c_post, None);
    sub_post.k8s.create_data_plane_ready_timeout = Duration::from_secs(5);
    sub_post.k8s.sandbox_proxy_port = 1;
    apply_pod(&w_post, &tx_post, post_pod, orig);
    let (target, dl1) = (
        wait_target(post_pod, Some("orig-post")),
        Instant::now() + Duration::from_secs(5),
    );
    let post_fut = sub_post.wait_for_pod_proxy_reachable(ecw, sbx_post, target, "wake", dl1);
    tokio::pin!(post_fut);
    while exec_row(&sub_post, sbx_post).await?.pod_ip.is_none() {
        tokio::select! {
            res = &mut post_fut => panic!("post-IP exited before IP persisted: {res:?}"),
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
    }
    let changed_post = match order {
        ReplacementOrder::DbFirst => {
            set_exec_uid(&db.pool, sbx_post, "new-post").await?;
            apply_pod(&w_post, &tx_post, post_pod, reflector_post);
            Instant::now()
        }
        _ => {
            if rec {
                set_recovering(&db.pool, sbx_post).await?;
            }
            let snap_post = watch_snapshots(sbx_post);
            apply_pod(&w_post, &tx_post, post_pod, reflector_post);
            while post_gets.load(Ordering::SeqCst) == 0 || snap_post.load(Ordering::SeqCst) == 0 {
                tokio::select! {
                    res = &mut post_fut => panic!("post-IP exited before first ownership check: {res:?}"),
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
            if rec {
                let st = exec_row(&sub_post, sbx_post).await?.state;
                assert_eq!(st, ActiveExecutionState::Recovering);
            }
            set_exec_uid(&db.pool, sbx_post, "new-post").await?;
            Instant::now()
        }
    };
    let err = post_fut.await.expect_err("post-IP must fail once replaced");
    assert_proxy_unreachable(&err);
    let e1 = changed_post.elapsed();
    assert!(e1 < Duration::from_secs(1), "post-IP ({order:?}): {e1:?}");
    let g = post_gets.load(Ordering::SeqCst);
    assert!(g <= 1, "gets={g}");
    Ok(())
}

#[rstest::rstest]
#[case::same_ip_published_upgrade(false)]
#[case::retry_after_fence_mismatch(true)]
#[tokio::test(flavor = "current_thread")]
async fn proxy_reresolve_retry_defers_metadata_when_row_enters_recovering(
    #[case] race_fenced_write: bool,
) -> Res {
    use sqlx::Connection as _;
    let db = pg_test_db().await?;
    let (sbx, pod_name, uid, ip_s) = (
        SandboxId::new(),
        "space-sbx-rec-retry-g1",
        "rec-retry-uid",
        "10.0.14.2",
    );
    seed_exec(&db.pool, sbx, "started", pod_name, uid, None).await?;
    let pod = run_pod(pod_name, uid, sbx, Some(ip_s));
    let (sub, writer, tx) =
        build_reflector_substrate(db.pool.clone(), static_pod_client(pod.clone()), None);
    apply_pod(&writer, &tx, pod_name, pod);
    let rq = sql!(
        "UPDATE sandbox_k8s_executions SET state = 'recovering', updated_at = updated_at + INTERVAL '1 second' WHERE sandbox_id = $1"
    );
    if !race_fenced_write {
        sqlx::query(rq).bind(sbx).execute(&db.pool).await?;
    }
    let row_ts = exec_row(&sub, sbx).await?.updated_at;
    let (ip, target, handoff) = (
        PodIp::parse(ip_s)?,
        wait_target(pod_name, Some(uid)),
        PreIpHandoff::default(),
    );
    handoff.set_persisted(ReadinessPersistedState(
        Some("worker-1".into()),
        Some(uid.into()),
        Some(row_ts),
        false,
    ));
    let mut state = PostIpProxyState::new(&sub, &target, (ip, PodIpSource::NodeReported), &handoff);
    let (now, dl) = (Instant::now(), Instant::now() + Duration::from_secs(2));
    if race_fenced_write {
        let mut conn = sqlx::PgConnection::connect_with(&db.pool.connect_options()).await?;
        let mut lock_tx = conn.begin().await?;
        let lq = sql!("SELECT 1 FROM sandbox_k8s_executions WHERE sandbox_id = $1 FOR UPDATE");
        sqlx::query(lq).bind(sbx).execute(&mut *lock_tx).await?;
        let fut = sub.reresolve_post_ip_proxy_candidate(sbx, &target, dl, now, &mut state);
        tokio::pin!(fut);
        let wq = sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE a.datname = current_database() AND l.locktype = 'transactionid' AND NOT l.granted)"
        );
        tokio::select! {
            res = &mut fut => panic!("reresolve finished before fenced write blocked: {res:?}"),
            () = wait_lock(&db.pool, wq) => {}
        }
        sqlx::query(rq).bind(sbx).execute(&mut *lock_tx).await?;
        lock_tx.commit().await?;
        fut.await?;
    } else {
        sub.reresolve_post_ip_proxy_candidate(sbx, &target, dl, now, &mut state)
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
) -> Res {
    if !enter_sim_worker() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let (sbx, pod_name, new_uid, ip_s) = (
        SandboxId::new(),
        "space-sbx-unpinned-uid-g1",
        "new-uid",
        "127.0.0.1",
    );
    insert_unplaced_k8s_sandbox(&db.pool, sbx, "started").await?;
    crate::test_fixtures::insert_creating_execution(&db.pool, sbx, 1, pod_name).await?;
    let (worker, probe_calls) = start_counting_worker(sbx, worker_uid, ip_s, false, None).await?;
    let pod = run_pod(pod_name, new_uid, sbx, Some(ip_s));
    let (mut sub, writer, tx) =
        build_reflector_substrate(db.pool.clone(), static_pod_client(pod.clone()), None);
    sub.k8s.sandbox_proxy_port = worker.port;
    apply_pod(&writer, &tx, pod_name, pod);
    let (target, dl) = (
        wait_target(pod_name, None),
        Instant::now() + Duration::from_millis(350),
    );
    let res = sub
        .wait_for_pod_proxy_reachable(Id::ecw("create"), sbx, target, "create", dl)
        .await;
    assert!(probe_calls.load(Ordering::SeqCst) >= 1);
    if expect_ready {
        assert!(res.is_ok(), "{res:?}");
        assert_active_pod(&sub, sbx, Some(new_uid), Some(ip_s)).await?;
    } else {
        assert_proxy_unreachable(&res.expect_err("conflicting worker pod_uid must reject"));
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
) -> Res {
    if !enter_sim_worker() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let sbx = SandboxId::new();
    let (pod_name, uid, ip_s) = ("space-sbx-wake-pop-g1", "wake-pop-uid", "127.0.0.1");
    seed_exec(&db.pool, sbx, "started", pod_name, uid, Some(ip_s)).await?;
    if recovering {
        set_recovering(&db.pool, sbx).await?;
    }
    let pod = run_pod(pod_name, uid, sbx, Some(ip_s));
    let (client, log) = scripted_kube_client(move |_| pod_reply(&pod));
    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, None);
    sub.k8s.sandbox_proxy_port = 1;
    sub.k8s.create_data_plane_ready_timeout = Duration::from_millis(150);
    // Retained seal refusal must not preempt probing populated `execution.pod_ip`.
    let seal_event = sealed_event("wake-pop.seal", pod_name, uid, 1)?;
    sub.pod_sandbox_rejections
        .observe(&seal_event, jiff::Timestamp::now(), Instant::now());
    let (ecw, t0) = (Id::ecw("resume"), Instant::now());
    let err = sub
        .ensure_active_execution_pod_proxy_reachable(ecw, sbx, t0 + Duration::from_secs(5))
        .await
        .unwrap_err();
    assert_proxy_unreachable(&err);
    assert!(t0.elapsed() < Duration::from_secs(1), "{:?}", t0.elapsed());
    sub.k8s.create_data_plane_ready_timeout = Duration::from_secs(2);
    // Cache miss -> pod enters reflector without status.podIP on first failed probe -> retry succeeds.
    let (w2, tx2, no_ip) = (
        Arc::clone(&writer),
        tx.clone(),
        run_pod(pod_name, uid, sbx, None),
    );
    let on_first: Arc<dyn Fn() + Send + Sync> =
        Arc::new(move || apply_pod(&w2, &tx2, pod_name, no_ip.clone()));
    let (worker, probes) = start_counting_worker(sbx, None, ip_s, true, Some(on_first)).await?;
    sub.k8s.sandbox_proxy_port = worker.port;
    sub.ensure_active_execution_pod_proxy_reachable(
        ecw,
        sbx,
        Instant::now() + Duration::from_secs(2),
    )
    .await?;
    assert!(probes.load(Ordering::SeqCst) >= 2 && requests_matching(&log, &Method::GET).is_empty());
    Ok(())
}

async fn start_counting_worker(
    sbx: SandboxId,
    pod_uid: Option<&str>,
    ip: &str,
    fail_first: bool,
    on_first: Option<Arc<dyn Fn() + Send + Sync>>,
) -> Res<(ScriptedWorker, Arc<AtomicUsize>)> {
    let info = SandboxInfo {
        sandbox_id: sbx.to_string(),
        execution_generation: Some(1),
        pod_uid: pod_uid.map(str::to_owned),
        external_address: Some(ip.to_string()),
        ..Default::default()
    };
    let msg = StateResponse {
        sandboxes: vec![info],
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
    let obs: pplx_space_node_api_sim::CallObserver = Arc::new(move || {
        if seen.fetch_add(1, Ordering::SeqCst) == 0
            && let Some(f) = &on_first
        {
            f();
        }
        Box::pin(async {})
    });
    cfg.observers = std::collections::HashMap::from([("WorkerApi/SandboxState", obs)]);
    Ok((start_scripted_worker(cfg).await?, calls))
}

type Res<T = ()> = Result<T, BoxError>;
type Sub = KubernetesSubstrate;
type ExecRow = crate::store::ActiveExecutionStatusRow;

async fn seed_exec(
    p: &PgPool,
    s: SandboxId,
    lc: &str,
    pod: &str,
    u: &str,
    ip: Option<&str>,
) -> Res {
    insert_unplaced_k8s_sandbox(p, s, lc).await?;
    insert_running_k8s_execution(p, s, 1, pod, u, ip, true).await?;
    Ok(())
}

async fn set_exec_uid(pool: &PgPool, sbx: SandboxId, uid: &str) -> Res {
    let q = sql!("UPDATE sandbox_k8s_executions SET pod_uid = $2 WHERE sandbox_id = $1");
    sqlx::query(q).bind(sbx).bind(uid).execute(pool).await?;
    Ok(())
}

async fn set_recovering(pool: &PgPool, sbx: SandboxId) -> Res {
    let q = sql!("UPDATE sandbox_k8s_executions SET state = 'recovering' WHERE sandbox_id = $1");
    sqlx::query(q).bind(sbx).execute(pool).await?;
    Ok(())
}

async fn exec_row(sub: &Sub, sbx: SandboxId) -> Res<ExecRow> {
    Ok(sub.store.active_execution_status(sbx).await?.unwrap())
}

async fn assert_active_pod(sub: &Sub, s: SandboxId, u: Option<&str>, ip: Option<&str>) -> Res {
    let r = exec_row(sub, s).await?;
    assert_eq!(
        (r.pod_uid.as_ref().map(PodUid::as_str), r.pod_ip.as_deref()),
        (u, ip)
    );
    Ok(())
}

fn sealed_event(
    name: &str,
    pod: &str,
    uid: &str,
    g: i64,
) -> Res<k8s_openapi::api::core::v1::Event> {
    let msg = format!(
        "Failed to create pod sandbox: sbx-manager Start [space-err=FailedPrecondition]: node activations are sealed (generation {g}); refusing the restore activation of sandbox s"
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
    r: &crate::store::ActiveExecutionStatusRow,
) -> PreIpHandoff {
    let h = PreIpHandoff::default();
    h.set_deferred_metadata(Some(super::DeferredPodMetadata {
        pod,
        pod_ip,
        observed_row_uid: r.pod_uid.as_ref().map(ToString::to_string),
        observed_row_updated_at: r.updated_at,
        observed_row_recovering: r.state == ActiveExecutionState::Recovering,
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

fn run_pod(n: &str, u: &str, s: SandboxId, ip: Option<&str>) -> Pod {
    sandbox_pod(n, u, s, 1, "Running", ip)
}
