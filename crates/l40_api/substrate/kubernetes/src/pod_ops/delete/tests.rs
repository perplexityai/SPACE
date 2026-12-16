use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use axum::http::{Method, Request, Response, StatusCode};
use kube::client::Body;
use kube::runtime::watcher::Event;
use pplx_space_test_env::TestResult;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;
use tower::service_fn;

use super::*;
use crate::test_fixtures::substrate_with_store_client_proxy_port_and_pod;

fn pod_with_uid(name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": "space", "uid": uid, "resourceVersion": "1" },
        "status": { "phase": "Running" }
    }))
    .expect("valid pod fixture")
}

fn json_response(status: StatusCode, body: serde_json::Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).expect("json body")))
        .expect("http response")
}

struct DeleteHarness {
    substrate: KubernetesSubstrate,
    writer: sandbox_pod_view::SandboxPodWriter,
    publisher: pod_reflector::PodEventPublisher,
    delete_seen: Arc<Notify>,
    first_get_seen: Arc<Notify>,
    gets: Arc<AtomicUsize>,
}

#[derive(Clone)]
struct DeleteServerState {
    delete_seen: Arc<Notify>,
    first_get_seen: Arc<Notify>,
    gets: Arc<AtomicUsize>,
    queue: Arc<Mutex<Vec<(StatusCode, serde_json::Value)>>>,
    delete_pod: Pod,
}

fn build_harness(
    seeded: Vec<Pod>,
    delete_pod: Pod,
    get_replies: Vec<(StatusCode, serde_json::Value)>,
) -> Result<DeleteHarness, Box<dyn std::error::Error + Send + Sync>> {
    let state = DeleteServerState {
        delete_seen: Arc::new(Notify::new()),
        first_get_seen: Arc::new(Notify::new()),
        gets: Arc::new(AtomicUsize::new(0)),
        queue: Arc::new(Mutex::new(get_replies)),
        delete_pod,
    };
    let svc_state = state.clone();
    let svc = service_fn(move |req: Request<Body>| {
        let st = svc_state.clone();
        async move {
            match *req.method() {
                Method::DELETE => {
                    st.delete_seen.notify_one();
                    Ok::<_, std::convert::Infallible>(json_response(
                        StatusCode::OK,
                        serde_json::to_value(&st.delete_pod).expect("pod json"),
                    ))
                }
                Method::GET => {
                    if st.gets.fetch_add(1, Ordering::Relaxed) == 0 {
                        st.first_get_seen.notify_one();
                    }
                    let (status, body) = st.queue.lock().expect("response queue").remove(0);
                    Ok(json_response(status, body))
                }
                ref other => panic!("unexpected method {other}"),
            }
        }
    });
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(1))
        .connect_lazy("postgres://postgres@127.0.0.1:1/postgres")?;
    let mut substrate = substrate_with_store_client_proxy_port_and_pod(
        pool,
        Client::new(svc, "space"),
        DEFAULT_SANDBOX_PROXY_PORT,
        None,
    );
    let (pod_store, _, writer) = sandbox_pod_view::seeded_sandbox_pod_cache(seeded);
    let (pod_events, publisher) = pod_reflector::PodEvents::new();
    substrate.pod_store = pod_store;
    substrate.pod_events = pod_events;
    substrate.k8s.k8s_blocking_delete_timeout = Duration::from_secs(30);
    Ok(DeleteHarness {
        substrate,
        writer,
        publisher,
        delete_seen: state.delete_seen,
        first_get_seen: state.first_get_seen,
        gets: state.gets,
    })
}

async fn wait_subscriber(publisher: &pod_reflector::PodEventPublisher) {
    while publisher.receiver_count() == 0 {
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
}

fn emit(
    writer: &mut sandbox_pod_view::SandboxPodWriter,
    publisher: &pod_reflector::PodEventPublisher,
    ev: Event<SandboxPodView>,
) {
    writer.apply_watcher_event(&ev);
    publisher.record_watcher_event(&ev);
}

#[tokio::test(start_paused = true)]
async fn suspend_waits_for_slow_teardown_after_an_accepted_delete() -> TestResult {
    let name = "space-sbx-slow-retirement-g1";
    let uid = PodUid::parse("retiring-uid")?;
    let pod = pod_with_uid(name, uid.as_str());
    let present = (StatusCode::OK, serde_json::to_value(&pod)?);
    let gone = (
        StatusCode::NOT_FOUND,
        serde_json::json!({
            "kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": 404
        }),
    );
    for (reply, expected) in [
        (gone, K8sBlockingDeleteOutcome::Deleted),
        (present.clone(), K8sBlockingDeleteOutcome::TimedOut),
    ] {
        let mut h = build_harness(
            vec![pod.clone()],
            pod.clone(),
            vec![present.clone(), reply, present.clone()],
        )?;
        h.substrate.k8s.k8s_blocking_delete_timeout = DEFAULT_K8S_BLOCKING_DELETE_TIMEOUT;
        let start = Instant::now();
        let delete = async {
            let result = h
                .substrate
                .k8s_blocking_delete_sandbox_pod_if_uid(name, &uid)
                .await;
            (result, start.elapsed())
        };
        let teardown = async {
            h.delete_seen.notified().await;
            tokio::time::sleep(Duration::from_secs(35)).await;
            // A terminal pod can disappear from the reflector before the apiserver.
            emit(
                &mut h.writer,
                &h.publisher,
                Event::Delete(pod.clone().into()),
            );
        };
        let ((outcome, elapsed), ()) = tokio::join!(delete, teardown);
        assert_eq!(outcome?, expected);
        let seconds = if expected == K8sBlockingDeleteOutcome::Deleted {
            35..36
        } else {
            40..41
        };
        assert!(
            seconds.contains(&elapsed.as_secs()),
            "{expected:?} after {elapsed:?}"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn blocking_delete_if_uid_confirms_early_when_same_name_successor_replaces_uid() -> TestResult
{
    let pod_name = "space-sbx-same-name-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let successor = pod_with_uid(pod_name, "successor-uid-2");
    let mut h = build_harness(
        vec![pod_with_uid(pod_name, expected_uid.as_str())],
        successor.clone(),
        vec![(StatusCode::OK, serde_json::to_value(&successor)?)],
    )?;

    let started = Instant::now();
    let del = h
        .substrate
        .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
    let drv = async {
        h.delete_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        emit(&mut h.writer, &h.publisher, Event::Apply(successor.into()));
    };
    let (outcome, ()) = tokio::join!(del, drv);
    assert_eq!(outcome?, K8sBlockingDeleteOutcome::Deleted);
    assert_eq!(h.gets.load(Ordering::Relaxed), 1);
    assert!(Instant::now() < started + Duration::from_secs(5));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn blocking_delete_if_uid_disambiguates_stale_predecessor_cached_before_delete() -> TestResult
{
    let pod_name = "space-sbx-lagging-cache-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let stale = pod_with_uid(pod_name, "stale-uid-0");
    let target = pod_with_uid(pod_name, expected_uid.as_str());
    let not_found = serde_json::json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": 404});
    let mut h = build_harness(
        vec![stale.clone()],
        target.clone(),
        vec![
            (StatusCode::OK, serde_json::to_value(&target)?),
            (StatusCode::NOT_FOUND, not_found),
        ],
    )?;

    let started = Instant::now();
    let del = h
        .substrate
        .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
    let drv = async {
        h.delete_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        emit(&mut h.writer, &h.publisher, Event::Delete(stale.into()));
        h.first_get_seen.notified().await;
        wait_subscriber(&h.publisher).await;
        emit(
            &mut h.writer,
            &h.publisher,
            Event::Apply(target.clone().into()),
        );
        while !h.publisher.is_empty() {
            tokio::task::yield_now().await;
        }
        tokio::task::yield_now().await;
        emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
    };
    let (outcome, ()) = tokio::join!(del, drv);
    assert_eq!(outcome?, K8sBlockingDeleteOutcome::Deleted);
    assert_eq!(h.gets.load(Ordering::Relaxed), 2);
    assert!(Instant::now() < started + Duration::from_secs(5));
    Ok(())
}
#[tokio::test]
async fn terminal_pod_cleanup_fences_uid_and_preserves_replaced_or_updated_executions() -> TestResult
{
    use crate::store::{ExpectedExecutionPod, PlacementRetryDisposition, PodNodePlacement};
    use pplx_space_sandbox_test_fixtures::{insert_unplaced_k8s_sandbox, matrix::stored_lifecycle};
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let attr = pplx_space_substrate::ActivationClientAttribution::Disabled;
    let store = crate::store::K8sStore::new(db.pool.clone(), "space".to_string(), attr);
    let seed_sbx = || async {
        let sbx = SandboxId::new();
        insert_unplaced_k8s_sandbox(&db.pool, sbx, "started").await?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(sbx)
    };
    let sbx_c = seed_sbx().await?;
    store.ensure_active_execution_claim(sbx_c).await?;
    let mut stale_row = store.active_execution_status(sbx_c).await?.unwrap();
    let placed = PodNodePlacement {
        sandbox_id: sbx_c,
        node_name: "worker-a",
        node_uid: "worker-a-uid",
        node_id: pplx_space_k8s_node_id::space_k8s_node_id("worker-a", "worker"),
        role: pplx_space_node_model::NodeRole::Worker,
        address: Some("10.0.1.10"),
        instance_id: None,
    };
    let g_c = stale_row.generation;
    let exp = ExpectedExecutionPod(g_c, stale_row.pod_fence(), Some("adopted-creating-uid"));
    let disp = PlacementRetryDisposition::RetryDuplicatesExecution;
    let did_p = store
        .persist_fenced_pod_node_placement(placed, Some(exp), None, disp)
        .await?;
    let cur_c = store.active_execution_status(sbx_c).await?.unwrap();
    let cu = cur_c.pod_uid.as_ref().map(|u| u.as_str());
    assert_eq!((did_p, cu), (true, Some("adopted-creating-uid")));
    let (dels, del_st) = (AtomicUsize::new(0).into(), AtomicUsize::new(409).into());
    let (d_seen, s_seen): (Arc<_>, Arc<_>) = (Arc::clone(&dels), Arc::clone(&del_st));
    let (k8s_c, _) = crate::test_fixtures::scripted_kube_client(move |req| {
        if req.method == Method::DELETE {
            d_seen.fetch_add(1, Ordering::SeqCst);
        }
        let code = StatusCode::from_u16(s_seen.load(Ordering::SeqCst) as u16).unwrap();
        crate::test_fixtures::kube_status(code, "Failure")
    });
    let sub = substrate_with_store_client_proxy_port_and_pod(db.pool.clone(), k8s_c, 8080, None);
    let vf = |name: &str, uid: &str| SandboxPodView::from(pod_with_uid(name, uid));
    let has_r =
        async |s| Ok::<_, SubstrateError>(store.active_execution_status(s).await?.is_some());
    let mut uidless = pod_with_uid(&stale_row.pod_name, "ignored");
    uidless.metadata.uid = None;
    let uv = SandboxPodView::from(uidless);
    macro_rules! del_m {
        ($s:expr, $r:expr, $p:expr, $td:expr) => {
            sub.delete_terminal_pod_and_forget_missing_tracking($s, $r, $p, $td, None)
        };
    }
    let is_cont =
        |r: Result<_, SubstrateError>| matches!(r, Err(SubstrateError::LockContention { .. }));
    let del_cnt = || dels.load(Ordering::SeqCst);
    assert!(is_cont(del_m!(sbx_c, &stale_row, None, false).await));
    assert!(!del_m!(sbx_c, &stale_row, Some(&uv), false).await?);
    assert!(is_cont(del_m!(sbx_c, &stale_row, Some(&uv), true).await));
    stale_row.state = crate::store::ActiveExecutionState::RecoveryFailed;
    assert!(is_cont(del_m!(sbx_c, &stale_row, None, true).await));
    assert_eq!((del_cnt(), has_r(sbx_c).await?), (0, true));
    let sbx_r = seed_sbx().await?;
    let g_r = store.ensure_active_execution_row(sbx_r).await?.generation;
    let set_m = |s, g, u, ip| store.persist_pod_metadata(s, g, u, Some(ip), None);
    set_m(sbx_r, g_r, Some("terminal-uid-1"), "10.244.0.5").await?;
    let tr = store.active_execution_status(sbx_r).await?.unwrap();
    let tv1 = vf(&tr.pod_name, "terminal-uid-1");
    assert!(del_m!(sbx_r, &tr, Some(&tv1), false).await?);
    assert!(is_cont(del_m!(sbx_r, &tr, Some(&tv1), true).await));
    del_st.store(404, Ordering::SeqCst);
    let mut upg_p = pod_with_uid(&tr.pod_name, "terminal-uid-1");
    let upg_k = SandboxPodKey::RuntimeUpgradeOperationId.as_str().to_owned();
    let ann = upg_p.metadata.annotations.get_or_insert_default();
    ann.insert(upg_k, "op-1".into());
    stored_lifecycle(&db.pool, sbx_r, "stopped").await?;
    let upg_v = SandboxPodView::from(upg_p);
    assert!(!del_m!(sbx_r, &tr, Some(&upg_v), false).await?);
    assert_eq!((del_cnt(), has_r(sbx_r).await?), (2, true));
    stored_lifecycle(&db.pool, sbx_r, "started").await?;
    let tv2 = vf(&tr.pod_name, "terminal-uid-2");
    assert!(!del_m!(sbx_r, &tr, Some(&tv2), false).await?);
    assert_eq!((del_cnt(), has_r(sbx_r).await?), (2, false));
    // Verify DELETE 404 retires both a plain stopped execution and a restoring
    // execution whose row is Suspended.
    for (lc, set_suspended) in [("stopped", false), ("restoring", true)] {
        let sbx_d = seed_sbx().await?;
        let g_d = store.ensure_active_execution_row(sbx_d).await?.generation;
        set_m(sbx_d, g_d, Some("del404-uid"), "10.244.0.9").await?;
        if set_suspended {
            pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state(
                &db.pool,
                sbx_d,
                g_d,
                "suspended",
                "running",
            )
            .await?;
        }
        stored_lifecycle(&db.pool, sbx_d, lc).await?;
        let dr = store.active_execution_status(sbx_d).await?.unwrap();
        let dv = vf(&dr.pod_name, "del404-uid");
        assert!(!del_m!(sbx_d, &dr, Some(&dv), false).await?);
        assert!(!has_r(sbx_d).await?, "expected {lc} row retired on 404");
    }
    // Adopting the candidate UID after revoked_pre and before the delete
    // authorization check must suppress DELETE and keep the adopted row active.
    let sbx_ad = seed_sbx().await?;
    let r_ad = store.ensure_active_execution_row(sbx_ad).await?;
    let ts_ad = store
        .claim_active_execution_pod_materialization_at(
            sbx_ad,
            r_ad.generation,
            SandboxLifecycle::Started,
        )
        .await?
        .unwrap();
    let (pre_tx, _) = tokio::sync::oneshot::channel();
    let ft_ad = sub
        .store
        .revoked_pre(
            (
                (sbx_ad, r_ad.generation),
                (Some("mid-adopt-uid"), ts_ad),
                (None, r_ad.activation_attempt_id),
            ),
            pre_tx,
        )
        .await?
        .unwrap();
    store
        .persist_pod_metadata(sbx_ad, r_ad.generation, Some("mid-adopt-uid"), None, None)
        .await?;
    let before_ad = del_cnt();
    assert!(
        sub.try_delete_fenced_revoked_pod(
            (
                (sbx_ad, r_ad.generation, ft_ad),
                (None, r_ad.activation_attempt_id)
            ),
            (&r_ad.pod_name, "op", "mid-adopt-uid"),
        )
        .await?
        .is_none()
    );
    assert_eq!((del_cnt(), has_r(sbx_ad).await?), (before_ad, true));
    dels.store(2, Ordering::SeqCst);
    let sbx_rep = seed_sbx().await?;
    let g_rep = store.ensure_active_execution_row(sbx_rep).await?.generation;
    set_m(sbx_rep, g_rep, Some("uid-old"), "10.244.0.5").await?;
    let old_r = store.active_execution_status(sbx_rep).await?.unwrap();
    set_m(sbx_rep, g_rep, Some("uid-new"), "10.244.0.6").await?;
    let rep_v = vf(&old_r.pod_name, "uid-new");
    assert!(is_cont(del_m!(sbx_rep, &old_r, Some(&rep_v), false).await));
    assert_eq!((del_cnt(), has_r(sbx_rep).await?), (2, true));
    for (bf, ret) in [("uid-bf", true), ("live-other", false)] {
        let sbx = seed_sbx().await?;
        let ex = store.ensure_active_execution_row(sbx).await?;
        set_m(sbx, ex.generation, None, "10.244.0.9").await?;
        let pre = store.active_execution_status(sbx).await?.unwrap();
        set_m(sbx, ex.generation, Some(bf), "10.244.0.9").await?;
        let v_bf = vf(&pre.pod_name, "uid-bf");
        let ok = del_m!(sbx, &pre, Some(&v_bf), false).await.is_ok();
        assert_eq!(
            (ok, !has_r(sbx).await?, del_cnt()),
            (ret, ret, 2 + usize::from(ret))
        );
        dels.store(2, Ordering::SeqCst);
    }
    Ok(())
}

fn pod_ip(name: &str, uid: &str, phase: &str, ip: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": "space", "uid": uid, "resourceVersion": "1" },
        "status": { "phase": phase, "podIP": ip }
    }))
    .expect("valid pod with ip")
}

#[tokio::test]
async fn revoked_pod_cleanup_recovers_after_cancellation_and_extended_retries() -> TestResult {
    use crate::store::K8sStore;
    use crate::test_fixtures as rev_sd;
    use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
    use pplx_space_substrate::ActivationClientAttribution;

    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let mut st = K8sStore::new(
        db.pool.clone(),
        "space".into(),
        ActivationClientAttribution::Enabled,
    );
    st.revoked_cleanup_max_delay = Some(Duration::from_millis(1));
    let delete_entered = Arc::new(Notify::new());
    let (seen_uids, delete_calls) = (
        Arc::new(Mutex::new(Vec::<Option<String>>::new())),
        Arc::new(AtomicUsize::new(0)),
    );
    let tgt_pod = pod_with_uid("placeholder", "revoked-cancel-uid");
    let shared = Arc::new((
        Arc::clone(&delete_entered),
        Arc::clone(&seen_uids),
        Arc::clone(&delete_calls),
        tgt_pod,
    ));
    let (client, _) = rev_sd::scripted_kube_client_async(move |req| {
        let shared = Arc::clone(&shared);
        async move {
            let (de, su, dc, tgt) = shared.as_ref();
            match req.method {
                Method::DELETE => {
                    let idx = dc.fetch_add(1, Ordering::SeqCst);
                    su.lock().unwrap().push(
                        req.body
                            .as_ref()
                            .and_then(|b| b.pointer("/preconditions/uid"))
                            .and_then(|v| v.as_str())
                            .map(str::to_owned),
                    );
                    if idx == 0 {
                        de.notify_one();
                        std::future::pending::<()>().await;
                    }
                    if (1..=6).contains(&idx) {
                        return rev_sd::kube_status(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "ServiceUnavailable",
                        );
                    }
                    rev_sd::pod_reply(tgt)
                }
                Method::GET => rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound"),
                ref other => panic!("unexpected method {other}"),
            }
        }
    });
    let mut substrate =
        substrate_with_store_client_proxy_port_and_pod(db.pool.clone(), client, 9090, None);
    substrate.store = st.clone();

    let sid = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid, "starting").await?;
    let row = st.ensure_active_execution_row(sid).await?;
    let claim_ts = st
        .claim_active_execution_pod_materialization_at(
            sid,
            row.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    let revoked_view = SandboxPodView::from(pod_with_uid(&row.pod_name, "revoked-cancel-uid"));
    let cleanup_done = st.revoked_cleanup_notify.notified();
    tokio::pin!(cleanup_done);
    cleanup_done.as_mut().enable();
    {
        let own = (None, row.activation_attempt_id);
        let hd = ((sid, row.pod_name.as_str(), row.generation), None);
        let del_fut = substrate.del_revoked_pod((hd, &revoked_view, claim_ts, own));
        tokio::pin!(del_fut);
        tokio::select! {
            res = &mut del_fut => panic!("expected delete to stay blocked, got {res:?}"),
            () = delete_entered.notified() => {}
        }
    }
    let uc = Some("revoked-cancel-uid");
    assert!(!substrate.task_tracker.is_empty() && st.is_revoked_pod(sid, row.generation, uc));
    tokio::time::timeout(Duration::from_secs(5), cleanup_done).await?;
    substrate.task_tracker.close();
    substrate.task_tracker.wait().await;
    assert_eq!(delete_calls.load(Ordering::SeqCst), 8);
    {
        let uids = seen_uids.lock().unwrap();
        assert_eq!(uids.len(), 8);
        assert!(uids.iter().all(|u| u.as_deref() == uc));
    }
    assert!(
        st.active_execution_status(sid).await?.is_none()
            && !st.is_revoked_pod(sid, row.generation, uc)
    );

    let ago = std::time::Instant::now() - Duration::from_secs(3601);
    st.revoked_pods.lock().unwrap().insert(
        (sid, row.generation, "expired-u".into()),
        (claim_ts, claim_ts, ago),
    );
    assert!(!st.is_revoked_pod(sid, row.generation, Some("expired-u")));

    let r2 = st.ensure_active_execution_row(sid).await?;
    let ts2 = st
        .claim_active_execution_pod_materialization_at(
            sid,
            r2.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    let v2 = SandboxPodView::from(pod_with_uid(&r2.pod_name, "drain-fin-uid"));
    let (u2, _, _, g2) = substrate
        .fence_del_created(
            (
                ((sid, r2.generation, ts2), (None, r2.activation_attempt_id)),
                ((&r2.pod_name, "op", ""), &v2),
            ),
            super::RevokedFinalizer::AbandonClaim,
        )
        .await?
        .unwrap();
    substrate.shutdown_token.cancel();
    substrate.task_tracker.close();
    drop(g2);
    substrate.task_tracker.wait().await;
    assert!(
        st.active_execution_status(sid).await?.is_none()
            && !st.is_revoked_pod(sid, r2.generation, Some(u2.as_str()))
    );
    Ok(())
}

#[tokio::test]
async fn revoked_pod_preserves_adopted_successor_and_rotated_restore_lease() -> TestResult {
    use crate::store::K8sStore;
    use crate::test_fixtures as rev_sd;
    use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
    use pplx_space_sql_locator::sql;
    use pplx_space_substrate::ActivationClientAttribution;
    use uuid::Uuid;

    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let st = K8sStore::new(
        db.pool.clone(),
        "space".into(),
        ActivationClientAttribution::Enabled,
    );
    let sid = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid, "starting").await?;
    let row = st.ensure_active_execution_row(sid).await?;
    let ts1 = st
        .claim_active_execution_pod_materialization_at(
            sid,
            row.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    st.persist_pod_metadata(
        sid,
        row.generation,
        Some("successor-uid"),
        Some("10.244.0.9"),
        None,
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'started' WHERE id = $1"
    ))
    .bind(sid)
    .execute(&db.pool)
    .await?;
    let del_cnt = Arc::new(AtomicUsize::new(0));
    let dc = Arc::clone(&del_cnt);
    let pn = row.pod_name.clone();
    let (client, _) = rev_sd::scripted_kube_client(move |req| match req.method {
        Method::GET => rev_sd::pod_reply(&pod_ip(&pn, "successor-uid", "Running", "10.244.0.9")),
        Method::DELETE => {
            dc.fetch_add(1, Ordering::SeqCst);
            rev_sd::kube_status(StatusCode::OK, "Success")
        }
        _ => rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound"),
    });
    let mut sub =
        substrate_with_store_client_proxy_port_and_pod(db.pool.clone(), client, 9090, None);
    sub.store = st.clone();
    let adopted = SandboxPodView::from(pod_ip(
        &row.pod_name,
        "successor-uid",
        "Running",
        "10.244.0.9",
    ));
    let hd = (
        (sid, row.pod_name.as_str(), row.generation),
        Some(SandboxLifecycle::Starting),
    );
    sub.del_revoked_pod((hd, &adopted, ts1, (None, None)))
        .await?;
    st.revoked_pods.lock().unwrap().insert(
        (sid, row.generation, "successor-uid".into()),
        (ts1, ts1, std::time::Instant::now()),
    );
    let mut r_mid = row.clone();
    r_mid.updated_at = ts1;
    let mid_ok = sub
        .del_revoked_if_match((sid, &r_mid, "op"), (None, None), &adopted, false)
        .await?;
    assert_eq!((del_cnt.load(Ordering::SeqCst), mid_ok), (0, Some(false)));
    assert!(!st.is_revoked_pod(sid, row.generation, Some("successor-uid")));

    let sid_l = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid_l, "suspended").await?;
    let old_lease = rev_sd::claim_test_user_restore(&db.pool, sid_l, 60).await?;
    let row_l = st.ensure_active_execution_row(sid_l).await?;
    let old_own = (Some(old_lease), row_l.activation_attempt_id);
    let claim_l = st
        .claim_active_execution_pod_materialization_owned(
            sid_l,
            row_l.generation,
            SandboxLifecycle::Restoring,
            old_own,
        )
        .await?
        .unwrap();
    let (pool_svc, new_lease) = (db.pool.clone(), Uuid::now_v7());
    let g_l = row_l.generation;
    let (client_l, _) = rev_sd::scripted_kube_client_async(move |req| {
        let pool_svc = pool_svc.clone();
        async move {
            if req.method == Method::DELETE {
                sqlx::query(sql!(
                    "UPDATE sandboxes SET restore_lease_token = $2 WHERE id = $1"
                ))
                .bind(sid_l)
                .bind(new_lease)
                .execute(&pool_svc)
                .await
                .unwrap();
            }
            rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
    });
    let mut sub_l =
        substrate_with_store_client_proxy_port_and_pod(db.pool.clone(), client_l, 9090, None);
    sub_l.store = st.clone();
    sub_l.k8s.k8s_blocking_delete_timeout = Duration::from_secs(30);
    let view_l = SandboxPodView::from(pod_with_uid(&row_l.pod_name, "revoked-lease-uid"));
    sub_l
        .del_revoked_pod((
            ((sid_l, row_l.pod_name.as_str(), g_l), None),
            &view_l,
            claim_l,
            old_own,
        ))
        .await?;
    let cur_l = st.active_execution_status(sid_l).await?.unwrap();
    assert!(cur_l.pod_uid.is_none());
    assert!(cur_l.pod_ip.is_none());
    assert_eq!(
        st.revoked_step((
            (sid_l, g_l),
            (Some("revoked-lease-uid"), cur_l.updated_at),
            old_own,
        ))
        .await?,
        crate::store::PodTrackingCleanup::ExecutionChanged
    );
    assert!(
        st.replace_claim_fenced(
            sid_l,
            g_l,
            "replaced",
            None,
            None,
            Some(((Some("revoked-lease-uid"), cur_l.updated_at), old_own)),
        )
        .await?
        .is_none()
    );
    let cur_own = (Some(new_lease), row_l.activation_attempt_id);
    let g_l = st
        .replace_claim_fenced(
            sid_l,
            g_l,
            "replaced",
            None,
            None,
            Some(((Some("revoked-lease-uid"), cur_l.updated_at), cur_own)),
        )
        .await?
        .expect("current restore lease replaces the same unmaterialized row")
        .row
        .generation;
    st.persist_pod_metadata(sid_l, g_l, Some("revoked-lease-uid"), None, None)
        .await?;
    let cur_l = st.active_execution_status(sid_l).await?.unwrap();
    assert_eq!(
        st.revoked_step((
            (sid_l, g_l),
            (Some("revoked-lease-uid"), cur_l.updated_at),
            (Some(new_lease), None),
        ))
        .await?,
        crate::store::PodTrackingCleanup::ExecutionChanged
    );
    assert_eq!(
        st.active_execution_status(sid_l)
            .await?
            .unwrap()
            .pod_uid
            .as_ref()
            .map(|u| u.as_str()),
        Some("revoked-lease-uid")
    );
    pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state(
        &db.pool,
        sid,
        row.generation,
        "suspended",
        "running",
    )
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'suspending' WHERE id = $1"
    ))
    .bind(sid)
    .execute(&db.pool)
    .await?;
    assert!(
        sub.try_delete_fenced_revoked_pod(
            ((sid, row.generation, ts1), (None, None)),
            (&row.pod_name, "op", "successor-uid"),
        )
        .await?
        .is_none()
    );
    assert_eq!(del_cnt.load(Ordering::SeqCst), 0);
    Ok(())
}

#[tokio::test]
async fn redrive_cross_node_fences_predecessor_upgrade_mismatch_and_refused_metadata() -> TestResult
{
    use crate::metrics::sandbox::restore::RedrivePath::Retry;
    use crate::pod_ops::redrive::{RedriveClaimGuard, RedriveGuardPod, RedriveOutcome};
    use crate::store::K8sStore;
    use crate::test_fixtures as rev_sd;
    use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
    use pplx_space_sql_locator::sql;
    use pplx_space_substrate::ActivationClientAttribution;
    use uuid::Uuid;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let st = K8sStore::new(
        db.pool.clone(),
        "space".into(),
        ActivationClientAttribution::Enabled,
    );
    let sid = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid, "restoring").await?;
    let mut sbx = rev_sd::test_sandbox_with_lifecycle("restoring");
    sbx.id = sid;
    let cl = st.ensure_active_execution_claim(sid).await?;
    let (g, att) = (cl.row.generation, cl.row.activation_attempt_id);
    st.persist_pod_metadata(sid, g, Some("pred-old"), None, None)
        .await?;
    let ts_guard = st
        .reset_active_execution_to_creating_at(sid, g, None, att, Some("pred-old"), None)
        .await?
        .unwrap();
    let old_ts = Some(cl.row.updated_at);
    let stale_reset = st
        .reset_active_execution_to_creating_at(sid, g, None, att, Some("pred-old"), old_ts)
        .await?;
    assert!(stale_reset.is_none());
    fn with_upg_ann(mut p: Pod, op: uuid::Uuid) -> Pod {
        let k = SandboxPodKey::RuntimeUpgradeOperationId.as_str().into();
        p.metadata
            .annotations
            .get_or_insert_default()
            .insert(k, op.to_string());
        p
    }
    let (g_del, g_upg_live) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    let (gd, gul, pn_guard) = (
        Arc::clone(&g_del),
        Arc::clone(&g_upg_live),
        cl.row.pod_name.clone(),
    );
    let (gc_client, gc_log) = rev_sd::scripted_kube_client(move |req| {
        if req.method == Method::DELETE {
            if gd.fetch_add(1, Ordering::SeqCst) == 0 {
                return rev_sd::kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests");
            }
            return rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound");
        }
        if gul.load(Ordering::SeqCst) {
            let p = with_upg_ann(pod_with_uid(&pn_guard, "upg-carrier-uid"), Uuid::now_v7());
            return rev_sd::pod_reply(&p);
        }
        rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound")
    });
    let make_sub = |c| {
        let mut s = substrate_with_store_client_proxy_port_and_pod(db.pool.clone(), c, 9090, None);
        s.store = st.clone();
        s
    };
    let gsub = make_sub(gc_client);
    let arm_guard = |ts, pod| {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut g = RedriveClaimGuard::armed(&gsub, sid, &cl, ts, (None, att));
        g.pod = pod;
        g.cleanup_done = Some(tx);
        (g, rx)
    };
    let (guard_stale, rx1) = arm_guard(ts_guard, RedriveGuardPod::NotSent);
    let ts_newer = st
        .reset_active_execution_to_creating_at(sid, g, None, att, None, None)
        .await?
        .unwrap();
    drop(guard_stale);
    let _ = tokio::time::timeout(Duration::from_secs(5), rx1).await?;
    assert_eq!(g_del.load(Ordering::SeqCst), 0);
    g_upg_live.store(true, Ordering::SeqCst);
    let (guard_upg, rxu) = arm_guard(ts_newer, RedriveGuardPod::InFlight);
    drop(guard_upg);
    let _ = tokio::time::timeout(Duration::from_secs(5), rxu).await?;
    assert!(g_del.load(Ordering::SeqCst) == 0 && st.active_execution_status(sid).await?.is_some());
    g_upg_live.store(false, Ordering::SeqCst);
    let (guard_cur, rx2) = arm_guard(
        ts_newer,
        RedriveGuardPod::Created(Some("succ-created-uid".parse()?)),
    );
    drop(guard_cur);
    let _ = tokio::time::timeout(Duration::from_secs(5), rx2).await?;
    gsub.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(5), gsub.task_tracker.wait()).await?;
    let gc_dels = rev_sd::requests_matching(&gc_log, &Method::DELETE);
    let last_uid = gc_dels
        .last()
        .and_then(|d| d.body.as_ref()?.pointer("/preconditions/uid")?.as_str());
    let cleared = st.active_execution_status(sid).await?.is_none();
    assert_eq!(
        (gc_dels.len(), last_uid, cleared),
        (2, Some("succ-created-uid"), true)
    );

    let mut cl_lag = st.ensure_active_execution_claim(sid).await?;
    st.persist_pod_metadata(sid, cl_lag.row.generation, Some("succ-live"), None, None)
        .await?;
    cl_lag.row.pod_uid = None;
    let pn_lag = cl_lag.row.pod_name.clone();
    let (lag_dels, lag_gets) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let lag_unsched = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let (ld, lg, lu) = (
        Arc::clone(&lag_dels),
        Arc::clone(&lag_gets),
        Arc::clone(&lag_unsched),
    );
    let (c_lag, _) = rev_sd::scripted_kube_client(move |req| match req.method {
        Method::DELETE => {
            ld.fetch_add(1, Ordering::SeqCst);
            rev_sd::kube_status(StatusCode::OK, "Success")
        }
        Method::POST => rev_sd::pod_reply(&pod_with_uid(&pn_lag, "redriven-uid")),
        _ => match lg.fetch_add(1, Ordering::SeqCst) {
            0 => {
                let conds = if lu.load(Ordering::SeqCst) {
                    serde_json::json!([{ "type": "PodScheduled", "status": "False", "reason": "Unschedulable" }])
                } else {
                    serde_json::json!([])
                };
                let p: Pod = serde_json::from_value(serde_json::json!({
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "metadata": { "name": pn_lag, "namespace": "space", "uid": "succ-live", "resourceVersion": "1" },
                    "spec": { "affinity": { "nodeAffinity": { "requiredDuringSchedulingIgnoredDuringExecution": {
                        "nodeSelectorTerms": [{ "matchFields": [{ "key": "metadata.name", "operator": "In", "values": ["src"] }] }]
                    } } } },
                    "status": { "phase": "Pending", "conditions": conds }
                }))
                .expect("pinned unschedulable pod");
                rev_sd::pod_reply(&p)
            }
            1 => rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound"),
            _ => {
                let mut p =
                    (*rev_sd::sandbox_pod_on_node(&pn_lag, "dest-node", 1, "Running")).clone();
                p.metadata.uid = Some("redriven-uid".into());
                p.status.get_or_insert_default().pod_ip = Some("10.244.0.88".into());
                rev_sd::pod_reply(&p)
            }
        },
    });
    let sub_lag = make_sub(c_lag);
    async fn redrive_rec(
        s: &KubernetesSubstrate,
        sb: &Sandbox,
        c: &SandboxExecutionClaim,
        u: Option<&crate::pod_runtime_upgrade::PodUpgrade>,
    ) -> Result<crate::pod_ops::redrive::RedriveOutcome, SubstrateError> {
        s.redrive_unschedulable_restore_cross_node_recorded(
            crate::metrics::sandbox::restore::RedrivePath::Retry,
            sb,
            c,
            SandboxLifecycle::Restoring,
            Some("src"),
            Some("s3://b/s"),
            None,
            None,
            u,
        )
        .await
    }
    for (uid, unsched, want_ok, want_dels) in [
        (None, true, Some(false), 0),
        (Some("succ-live"), false, None, 0),
        (Some("succ-live"), true, Some(true), 1),
    ] {
        cl_lag.row.pod_uid = uid.map(|u| u.parse()).transpose()?;
        lag_unsched.store(unsched, Ordering::SeqCst);
        lag_gets.store(0, Ordering::SeqCst);
        let out = sub_lag
            .redrive_unschedulable_restore_cross_node_with_predecessor(
                Retry,
                &sbx,
                &cl_lag,
                SandboxLifecycle::Restoring,
                (Some("src"), Some("pred-old"), Some("s3://b/s")),
                (None, None, None, None),
            )
            .await;
        match want_ok {
            Some(false) => assert!(matches!(out?, RedriveOutcome::OwnershipLost)),
            Some(true) => assert!(matches!(out?, RedriveOutcome::Redriven(_))),
            None => assert!(matches!(out, Err(SubstrateError::Unavailable { .. }))),
        }
        assert_eq!(lag_dels.load(Ordering::SeqCst), want_dels);
    }
    let unplaced = SandboxPodView::from(pod_with_uid(&cl_lag.row.pod_name, "redriven-uid"));
    let rarg = (
        (
            sid,
            cl_lag.row.generation,
            cl_lag.row.updated_at,
            SandboxLifecycle::Restoring,
        ),
        (None, cl_lag.row.activation_attempt_id),
    );
    let refreshed = sub_lag
        .persist_redrive_pod((true, rarg, (&cl_lag.row.pod_name, &unplaced)))
        .await?
        .expect("refreshed redrive pod");
    assert_eq!(assigned_pod_node_name(&refreshed), Some("dest-node"));
    use pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state as cas_st;
    cas_st(&db.pool, sid, cl_lag.row.generation, "running", "created")
        .await
        .unwrap();
    lag_gets.store(1, Ordering::SeqCst);
    assert!(
        sub_lag
            .persist_redrive_pod((true, rarg, (&cl_lag.row.pod_name, &refreshed)))
            .await?
            .is_none()
    );

    let reset_creating = || async {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET pod_uid = NULL, pod_ip = NULL, state = 'creating' WHERE sandbox_id = $1 AND active"
        ))
        .bind(sid)
        .execute(&db.pool)
        .await
        .unwrap();
        st.ensure_active_execution_claim(sid).await
    };
    let cl_ref = reset_creating().await?;
    let ref_st = Arc::new((
        cl_ref.row.generation,
        cl_ref.row.pod_name.clone(),
        db.pool.clone(),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    ));
    let rs = Arc::clone(&ref_st);
    let (c_ref, _) = rev_sd::scripted_kube_client_async(move |req| {
        let rs = Arc::clone(&rs);
        async move {
            match req.method {
                Method::POST => {
                    pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state(
                        &rs.2, sid, rs.0, "recovery_failed", "creating",
                    )
                    .await
                    .unwrap();
                    rev_sd::pod_reply(&pod_ip(&rs.1, "refused-uid", "Running", "10.244.0.99"))
                }
                Method::DELETE => {
                    rs.3.fetch_add(1, Ordering::SeqCst);
                    rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound")
                }
                _ if req.method == Method::GET && rs.4.fetch_add(1, Ordering::SeqCst) > 0 => {
                    rev_sd::pod_reply(&pod_ip(&rs.1, "refused-uid", "Running", "10.244.0.99"))
                }
                _ => rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound"),
            }
        }
    });
    let out_ref = redrive_rec(&make_sub(c_ref), &sbx, &cl_ref, None).await?;
    assert!(
        matches!(out_ref, RedriveOutcome::OwnershipLost) && ref_st.3.load(Ordering::SeqCst) == 1
    );

    let cl_upg = reset_creating().await?;
    let pn_upg = cl_upg.row.pod_name.clone();
    let (op_a, op_b) = (Uuid::now_v7(), Uuid::now_v7());
    let upg_a = crate::pod_runtime_upgrade::PodUpgrade {
        operation_id: op_a,
        target: "sha256:1111111111111111111111111111111111111111111111111111111111111111"
            .parse()?,
        authorization_id: "auth-a".into(),
        authorization_reason: "test".into(),
        memory_loss: true,
        target_state: pplx_space_sandbox_pod::PodRuntimeUpgradeTargetState::Started,
        checkpoint_local_artifact_id: None,
    };
    let ug = AtomicUsize::new(0);
    let (c_upg, _) = rev_sd::scripted_kube_client(move |req| match req.method {
        Method::POST => rev_sd::kube_status(StatusCode::CONFLICT, "AlreadyExists"),
        _ => match ug.fetch_add(1, Ordering::SeqCst) {
            0 => rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound"),
            n => {
                let mut p = if n == 1 {
                    (*rev_sd::sandbox_pod_on_node(&pn_upg, "other-node", 1, "Failed")).clone()
                } else {
                    pod_with_uid(&pn_upg, "retained-succ-uid")
                };
                if n == 1 {
                    p.metadata.uid = Some("other-op-uid".into());
                }
                rev_sd::pod_reply(&with_upg_ann(p, op_b))
            }
        },
    });
    let sub_upg = make_sub(c_upg);
    for expected_uid in [None, Some("retained-succ-uid")] {
        let out = redrive_rec(&sub_upg, &sbx, &cl_upg, Some(&upg_a)).await;
        if expected_uid.is_none() {
            assert!(matches!(out, Err(SubstrateError::RestoreInFlight { .. })));
        } else {
            assert!(matches!(
                out?,
                RedriveOutcome::PodRetained {
                    cross_node: true,
                    ..
                }
            ));
        }
        let cur_u = st.active_execution_status(sid).await?;
        assert_eq!(
            cur_u
                .as_ref()
                .and_then(|r| r.pod_uid.as_ref())
                .map(|u| u.as_str()),
            expected_uid
        );
    }

    let cl_a0 = reset_creating().await?;
    for committed in [false, true] {
        let cl_a = st.ensure_active_execution_claim(sid).await?;
        assert_eq!(cl_a.row.generation, cl_a0.row.generation);
        let (pn_a, agc) = (cl_a.row.pod_name.clone(), AtomicUsize::new(0));
        let (c_amb, _) = rev_sd::scripted_kube_client(move |req| match req.method {
            Method::POST => rev_sd::kube_status(StatusCode::INTERNAL_SERVER_ERROR, "InternalError"),
            _ if agc.fetch_add(1, Ordering::SeqCst) == 0 || !committed => {
                rev_sd::kube_status(StatusCode::NOT_FOUND, "NotFound")
            }
            _ => rev_sd::pod_reply(&pod_with_uid(&pn_a, "committed-succ-uid")),
        });
        let out_a = redrive_rec(&make_sub(c_amb), &sbx, &cl_a, None).await;
        let cur_a = st.active_execution_status(sid).await?;
        let got_uid = cur_a.as_ref().and_then(|r| r.pod_uid.as_ref());
        if committed {
            let retained = matches!(
                out_a?,
                RedriveOutcome::PodRetained {
                    cross_node: true,
                    ..
                }
            );
            assert!(retained && got_uid.map(|u| u.as_str()) == Some("committed-succ-uid"));
        } else {
            assert!(matches!(out_a, Err(SubstrateError::RestoreInFlight { .. })));
            assert_eq!(
                cur_a.map(|r| (r.generation, r.pod_uid)),
                Some((cl_a.row.generation, None))
            );
        }
    }

    let sid_e = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid_e, "started").await?;
    let (sbx_e, pn_e, f_ts) = (
        st.require_sandbox(sid_e).await?,
        K8sStore::execution_pod_name(sid_e, 1),
        time::OffsetDateTime::now_utc() + time::Duration::hours(1),
    );
    st.revoked_pods.lock().unwrap().insert(
        (sid_e, 1, "rev-e".into()),
        (f_ts, f_ts, std::time::Instant::now()),
    );
    let (c_e, _) = rev_sd::scripted_kube_client(move |req| match req.method {
        Method::POST | Method::DELETE => rev_sd::kube_status(StatusCode::CONFLICT, "Conflict"),
        _ => rev_sd::pod_reply(&pod_with_uid(&pn_e, "rev-e")),
    });
    let err_e = make_sub(c_e)
        .ensure_pod_exists(&sbx_e, None, None, None, Default::default())
        .await;
    assert!(matches!(
        err_e.map_err(|e| e.into_error()),
        Err(SubstrateError::RestoreInFlight { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn revoked_pod_postgres_fences_hold_across_replica_restart_and_bound_map() -> TestResult {
    use crate::store::{K8sStore, PodTrackingCleanup};
    use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
    use pplx_space_substrate::ActivationClientAttribution;

    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let replica_a = K8sStore::new(
        db.pool.clone(),
        "space".into(),
        ActivationClientAttribution::Enabled,
    );
    let replica_b = K8sStore::new(
        db.pool.clone(),
        "space".into(),
        ActivationClientAttribution::Enabled,
    );

    let sid = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid, "starting").await?;
    let row = replica_a.ensure_active_execution_row(sid).await?;
    let claim_ts = replica_a
        .claim_active_execution_pod_materialization_at(
            sid,
            row.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    let own = (None, row.activation_attempt_id);
    let (commit_tx, _commit_rx) = tokio::sync::oneshot::channel();
    let fenced_ts = replica_a
        .revoked_pre(
            ((sid, row.generation), (Some("revoked-uid"), claim_ts), own),
            commit_tx,
        )
        .await?
        .expect("revoked_pre should advance claim fence");
    assert!(fenced_ts > claim_ts);
    assert!(replica_a.is_revoked_pod(sid, row.generation, Some("revoked-uid")));
    assert!(!replica_b.is_revoked_pod(sid, row.generation, Some("revoked-uid")));

    // Peer replica / post-restart process has an empty in-memory revoked_pods map,
    // so Postgres CAS fences alone must reject stale pre-revocation writes.
    assert!(
        replica_b
            .persist_materialized_pod_metadata_owned(
                sid,
                (row.generation, claim_ts),
                SandboxLifecycle::Starting,
                own,
                (Some("revoked-uid"), Some("10.244.0.77"), None),
            )
            .await?
            .is_none()
    );
    let identity = ExecutionIdentity {
        pod_name: PodName::parse(&row.pod_name)?,
        generation: Some(row.generation),
        activation_attempt_id: row.activation_attempt_id,
        recorded: RecordedExecution::Read {
            pod_uid: None,
            route_activation_id: row.route_activation_id,
        },
        pod: ObservedPod::Unobserved,
    };
    assert!(
        !replica_b
            .backfill_missing_pod_uid_at(sid, &identity, "revoked-uid", None, Some(claim_ts))
            .await?
    );
    let after_stale = replica_b.active_execution_status(sid).await?.unwrap();
    assert!(after_stale.pod_uid.is_none() && after_stale.pod_ip.is_none());

    // Delete check with the fenced timestamp is still allowed before a successor claims.
    assert!(
        replica_b
            .can_delete_revoked_pod((sid, row.generation), "revoked-uid", fenced_ts, own)
            .await?
    );
    // Once a legitimate successor claims on replica_b (before persisting its UID),
    // stale revoked delete/finalization steps using the old fenced_ts must be rejected
    // by the timestamp CAS fence while pod_uid is still NULL.
    let succ_ts = replica_b
        .claim_active_execution_pod_materialization_at(
            sid,
            row.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    assert!(succ_ts > fenced_ts);
    assert!(
        !replica_b
            .can_delete_revoked_pod((sid, row.generation), "revoked-uid", fenced_ts, own)
            .await?
    );
    assert_eq!(
        replica_b
            .revoked_step(((sid, row.generation), (Some("revoked-uid"), fenced_ts), own))
            .await?,
        PodTrackingCleanup::ExecutionChanged
    );
    assert!(
        replica_b
            .persist_materialized_pod_metadata_owned(
                sid,
                (row.generation, succ_ts),
                SandboxLifecycle::Starting,
                own,
                (Some("successor-uid"), Some("10.244.0.88"), None),
            )
            .await?
            .is_some()
    );
    // Orphaned revoked-uid is still eligible for UID-preconditioned delete, while
    // the adopted successor-uid is protected and revoked_step preserves the row.
    assert!(
        replica_b
            .can_delete_revoked_pod((sid, row.generation), "revoked-uid", fenced_ts, own)
            .await?
    );
    assert!(
        !replica_b
            .can_delete_revoked_pod((sid, row.generation), "successor-uid", fenced_ts, own)
            .await?
    );
    assert_eq!(
        replica_b
            .revoked_step(((sid, row.generation), (Some("revoked-uid"), fenced_ts), own))
            .await?,
        PodTrackingCleanup::ExecutionChanged
    );
    assert_eq!(
        replica_b
            .active_execution_status(sid)
            .await?
            .unwrap()
            .pod_uid
            .as_ref()
            .map(|u| u.as_str()),
        Some("successor-uid")
    );

    // Memory bounding under outage churn: reaching 16,384 entries must not evict
    // an unexpired marker, and inserting past 16,384 must evict the oldest entry.
    let now = std::time::Instant::now();
    let (oldest_at, newer_at) = match now.checked_sub(Duration::from_millis(1)) {
        Some(past) => (past, now),
        None => {
            tokio::time::sleep(Duration::from_millis(1)).await;
            (now, std::time::Instant::now())
        }
    };
    let oldest_sid = SandboxId::new();
    {
        let mut map = replica_a.revoked_pods.lock().unwrap();
        map.clear();
        map.insert(
            (oldest_sid, 1, "oldest-uid".to_owned()),
            (claim_ts, fenced_ts, oldest_at),
        );
        for i in 1..16_383usize {
            map.insert(
                (SandboxId::new(), 1, format!("uid-{i}")),
                (claim_ts, fenced_ts, newer_at),
            );
        }
        assert_eq!(map.len(), 16_383);
    }
    let sid2 = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid2, "starting").await?;
    let row2 = replica_a.ensure_active_execution_row(sid2).await?;
    let claim_ts2 = replica_a
        .claim_active_execution_pod_materialization_at(
            sid2,
            row2.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    let (tx2, _rx2) = tokio::sync::oneshot::channel();
    assert!(
        replica_a
            .revoked_pre(
                (
                    (sid2, row2.generation),
                    (Some("revoked-cap-uid"), claim_ts2),
                    (None, row2.activation_attempt_id)
                ),
                tx2,
            )
            .await?
            .is_some()
    );
    assert_eq!(replica_a.revoked_pods.lock().unwrap().len(), 16_384);
    assert!(replica_a.is_revoked_pod(oldest_sid, 1, Some("oldest-uid")));
    assert!(replica_a.is_revoked_pod(sid2, row2.generation, Some("revoked-cap-uid")));

    let sid3 = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid3, "starting").await?;
    let row3 = replica_a.ensure_active_execution_row(sid3).await?;
    let claim_ts3 = replica_a
        .claim_active_execution_pod_materialization_at(
            sid3,
            row3.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    let (tx3, _rx3) = tokio::sync::oneshot::channel();
    assert!(
        replica_a
            .revoked_pre(
                (
                    (sid3, row3.generation),
                    (Some("revoked-cap-uid-2"), claim_ts3),
                    (None, row3.activation_attempt_id)
                ),
                tx3,
            )
            .await?
            .is_some()
    );
    assert_eq!(replica_a.revoked_pods.lock().unwrap().len(), 16_384);
    assert!(!replica_a.is_revoked_pod(oldest_sid, 1, Some("oldest-uid")));
    assert!(replica_a.is_revoked_pod(sid2, row2.generation, Some("revoked-cap-uid")));
    assert!(replica_a.is_revoked_pod(sid3, row3.generation, Some("revoked-cap-uid-2")));
    Ok(())
}

#[tokio::test]
async fn revoked_pod_cleanup_exits_promptly_on_shutdown_cancellation() -> TestResult {
    use crate::store::K8sStore;
    use crate::test_fixtures as rev_sd;
    use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;
    use pplx_space_substrate::ActivationClientAttribution;

    let db = pplx_space_db_test_fixtures::pg_test_db_with_max_connections(4).await?;
    let mut st = K8sStore::new(
        db.pool.clone(),
        "space".into(),
        ActivationClientAttribution::Enabled,
    );
    st.revoked_cleanup_max_delay = Some(Duration::from_millis(1));
    let delete_entered = Arc::new(Notify::new());
    let bg_delete_entered = Arc::new(Notify::new());
    let delete_calls = Arc::new(AtomicUsize::new(0));
    let shared = Arc::new((
        Arc::clone(&delete_entered),
        Arc::clone(&bg_delete_entered),
        Arc::clone(&delete_calls),
    ));
    let (client, _) = rev_sd::scripted_kube_client_async(move |req| {
        let shared = Arc::clone(&shared);
        async move {
            let (de, bg_de, dc) = shared.as_ref();
            match req.method {
                Method::DELETE => {
                    let idx = dc.fetch_add(1, Ordering::SeqCst);
                    match idx {
                        0 => {
                            de.notify_one();
                            std::future::pending::<()>().await;
                            unreachable!()
                        }
                        1 => {
                            bg_de.notify_one();
                            std::future::pending::<()>().await;
                            unreachable!()
                        }
                        other => panic!("unexpected DELETE attempt {other}"),
                    }
                }
                ref other => panic!("unexpected method {other}"),
            }
        }
    });
    let mut substrate =
        substrate_with_store_client_proxy_port_and_pod(db.pool.clone(), client, 9090, None);
    substrate.k8s.k8s_blocking_delete_timeout = Duration::from_secs(30);
    substrate.store = st.clone();

    let sid = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sid, "starting").await?;
    let row = st.ensure_active_execution_row(sid).await?;
    let claim_ts = st
        .claim_active_execution_pod_materialization_at(
            sid,
            row.generation,
            SandboxLifecycle::Starting,
        )
        .await?
        .unwrap();
    let revoked_view = SandboxPodView::from(pod_with_uid(&row.pod_name, "revoked-shutdown-uid"));
    {
        let own = (None, row.activation_attempt_id);
        let hd = ((sid, row.pod_name.as_str(), row.generation), None);
        let del_fut = substrate.del_revoked_pod((hd, &revoked_view, claim_ts, own));
        tokio::pin!(del_fut);
        tokio::select! {
            res = &mut del_fut => panic!("expected delete to stay blocked, got {res:?}"),
            () = delete_entered.notified() => {}
        }
    }
    assert!(!substrate.task_tracker.is_empty());
    tokio::time::timeout(Duration::from_secs(2), bg_delete_entered.notified()).await?;
    substrate.shutdown_token.cancel();
    substrate.task_tracker.close();
    tokio::time::timeout(Duration::from_secs(2), substrate.task_tracker.wait()).await?;
    assert_eq!(delete_calls.load(Ordering::SeqCst), 2);
    assert!(st.is_revoked_pod(sid, row.generation, Some("revoked-shutdown-uid")));
    assert!(st.active_execution_status(sid).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn cold_boot_fenced_delete_retries_429_and_yields_on_uid_or_rv_conflict() -> TestResult {
    type SeenPrecondition = (Option<String>, Option<String>);
    let seen_preconditions: Arc<Mutex<Vec<SeenPrecondition>>> = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let seen_for_svc = Arc::clone(&seen_preconditions);
    let calls_for_svc = Arc::clone(&calls);

    let svc = service_fn(move |req: Request<Body>| {
        let seen = Arc::clone(&seen_for_svc);
        let calls = Arc::clone(&calls_for_svc);
        async move {
            assert_eq!(req.method(), Method::DELETE);
            let body_bytes = http_body_util::BodyExt::collect(req.into_body())
                .await
                .expect("collect delete body")
                .to_bytes();
            let parsed: serde_json::Value =
                serde_json::from_slice(&body_bytes).expect("delete options json");
            let uid = parsed
                .pointer("/preconditions/uid")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let rv = parsed
                .pointer("/preconditions/resourceVersion")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            seen.lock().expect("lock").push((uid, rv));

            let n = calls.fetch_add(1, Ordering::SeqCst);
            let resp = if n == 0 {
                json_response(
                    StatusCode::TOO_MANY_REQUESTS,
                    serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": "throttled",
                        "reason": "TooManyRequests",
                        "code": 429
                    }),
                )
            } else {
                json_response(
                    StatusCode::CONFLICT,
                    serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": "the UID or resourceVersion in the precondition does not match",
                        "reason": "Conflict",
                        "code": 409
                    }),
                )
            };
            Ok::<_, std::convert::Infallible>(resp)
        }
    });

    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(1))
        .connect_lazy("postgres://postgres@127.0.0.1:1/postgres")?;
    let substrate = substrate_with_store_client_proxy_port_and_pod(
        pool,
        Client::new(svc, "space"),
        DEFAULT_SANDBOX_PROXY_PORT,
        None,
    );

    let uid = PodUid::parse("stale-pod-uid").expect("valid uid");
    let rv = PodResourceVersion::parse("42").expect("valid rv");
    let outcome = delete_sandbox_pod_fenced_with_throttle_retry(
        &substrate.k8s,
        "sbx-pod-1",
        &uid,
        Some(&rv),
        "test_cold_boot_fenced_delete",
    )
    .await?;

    assert_eq!(outcome, FencedPodDeleteOutcome::PreconditionFailed);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let recorded = seen_preconditions.lock().expect("lock");
    assert_eq!(recorded.len(), 2);
    for (seen_uid, seen_rv) in recorded.iter() {
        assert_eq!(seen_uid.as_deref(), Some("stale-pod-uid"));
        assert_eq!(seen_rv.as_deref(), Some("42"));
    }
    Ok(())
}
