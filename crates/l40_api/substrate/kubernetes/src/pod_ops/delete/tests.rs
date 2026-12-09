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
    use crate::store::{
        ExpectedExecutionPod, PlacementRetryDisposition, PodNodePlacement, PodTrackingCleanupCause,
    };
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
    let get_p = Arc::new(std::sync::Mutex::new(None::<Pod>));
    let adopt_on_get = Arc::new(std::sync::Mutex::new(None::<(SandboxId, i64, String)>));
    let (d_seen, s_seen, g_seen, a_seen): (Arc<_>, Arc<_>, Arc<_>, Arc<_>) = (
        Arc::clone(&dels),
        Arc::clone(&del_st),
        Arc::clone(&get_p),
        Arc::clone(&adopt_on_get),
    );
    let st_get = store.clone();
    let svc = service_fn(move |req: Request<Body>| {
        let gp = (*req.method() == Method::GET)
            .then(|| g_seen.lock().unwrap().take())
            .flatten();
        let ad = gp
            .is_some()
            .then(|| a_seen.lock().unwrap().take())
            .flatten();
        if *req.method() == Method::DELETE {
            d_seen.fetch_add(1, Ordering::SeqCst);
        }
        let code = StatusCode::from_u16(s_seen.load(Ordering::SeqCst) as u16).unwrap();
        let st_get = st_get.clone();
        async move {
            if let Some(p) = gp {
                if let Some((s, g, u)) = ad {
                    st_get
                        .persist_pod_metadata(s, g, Some(&u), Some("10.244.0.8"), None)
                        .await
                        .unwrap();
                }
                let v = serde_json::to_value(p).unwrap();
                return Ok::<_, std::convert::Infallible>(json_response(StatusCode::OK, v));
            }
            let body = serde_json::json!({"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": code.as_u16()});
            Ok(json_response(code, body))
        }
    });
    let k8s_c = Client::new(svc, "space");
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
    let cause = PodTrackingCleanupCause::ExplicitTeardown;
    macro_rules! del_f {
        ($s:expr, $n:expr, $g:expr) => {
            sub.delete_pod_and_forget_tracking($s, $n, $g, cause)
        };
    }
    *get_p.lock().unwrap() = Some(pod_with_uid(&tr.pod_name, "terminal-uid-1"));
    del_f!(sbx_r, &tr.pod_name, g_r).await?;
    let rf = store
        .forget_pod_tracking_after_revoked_materialization(sbx_r, g_r, cause)
        .await?;
    assert_eq!((rf, del_cnt(), has_r(sbx_r).await?), (false, 2, true));
    del_st.store(404, Ordering::SeqCst);
    *get_p.lock().unwrap() = Some(pod_with_uid(&tr.pod_name, "revoked-new-uid"));
    del_f!(sbx_r, &tr.pod_name, g_r).await?;
    assert_eq!((del_cnt(), has_r(sbx_r).await?), (3, true));
    *get_p.lock().unwrap() = Some(pod_with_uid(&tr.pod_name, "adopted-mid-get"));
    *adopt_on_get.lock().unwrap() = Some((sbx_r, g_r, "adopted-mid-get".into()));
    del_f!(sbx_r, &tr.pod_name, g_r).await?;
    stored_lifecycle(&db.pool, sbx_r, "suspending").await?;
    *get_p.lock().unwrap() = Some(pod_with_uid(&tr.pod_name, "adopted-mid-get"));
    del_f!(sbx_r, &tr.pod_name, g_r).await?;
    set_m(sbx_r, g_r, Some("terminal-uid-1"), "10.244.0.5").await?;
    assert_eq!((del_cnt(), has_r(sbx_r).await?), (3, true));
    let mut upg_p = pod_with_uid(&tr.pod_name, "terminal-uid-1");
    let upg_k = SandboxPodKey::RuntimeUpgradeOperationId.as_str().to_owned();
    let ann = upg_p.metadata.annotations.get_or_insert_default();
    ann.insert(upg_k, "op-1".into());
    stored_lifecycle(&db.pool, sbx_r, "stopped").await?;
    let upg_v = SandboxPodView::from(upg_p);
    assert!(!del_m!(sbx_r, &tr, Some(&upg_v), false).await?);
    assert_eq!((del_cnt(), has_r(sbx_r).await?), (3, true));
    stored_lifecycle(&db.pool, sbx_r, "started").await?;
    let tv2 = vf(&tr.pod_name, "terminal-uid-2");
    assert!(!del_m!(sbx_r, &tr, Some(&tv2), false).await?);
    assert_eq!((del_cnt(), has_r(sbx_r).await?), (3, false));
    let cs = [("stopped", false, 4, false), ("suspending", true, 5, true)];
    for (lc, susp, exp_d, exp_r) in cs.into_iter().chain([("restoring", true, 6, false)]) {
        let g = store.ensure_active_execution_row(sbx_r).await?.generation;
        let pn = K8sStore::execution_pod_name(sbx_r, g);
        set_m(sbx_r, g, Some("reused-uid"), "10.244.0.7").await?;
        if susp {
            use pplx_space_sandbox_store::k8s_executions::transition::compare_and_set_active_state as cas;
            cas(&db.pool, sbx_r, g, "suspended", "running").await?;
        }
        stored_lifecycle(&db.pool, sbx_r, lc).await?;
        del_f!(sbx_r, &pn, g).await?;
        assert_eq!((del_cnt(), has_r(sbx_r).await?), (exp_d, exp_r));
    }
    let sbx_rep = seed_sbx().await?;
    let g_rep = store.ensure_active_execution_row(sbx_rep).await?.generation;
    set_m(sbx_rep, g_rep, Some("uid-old"), "10.244.0.5").await?;
    let old_r = store.active_execution_status(sbx_rep).await?.unwrap();
    set_m(sbx_rep, g_rep, Some("uid-new"), "10.244.0.6").await?;
    let rep_v = vf(&old_r.pod_name, "uid-new");
    assert!(is_cont(del_m!(sbx_rep, &old_r, Some(&rep_v), false).await));
    assert_eq!((del_cnt(), has_r(sbx_rep).await?), (6, true));
    for (bf, ret) in [("uid-bf", true), ("live-other", false)] {
        let sbx = seed_sbx().await?;
        let ex = store.ensure_active_execution_row(sbx).await?;
        set_m(sbx, ex.generation, None, "10.244.0.9").await?;
        del_f!(sbx, &ex.pod_name, ex.generation).await?;
        let pre = store.active_execution_status(sbx).await?.unwrap();
        set_m(sbx, ex.generation, Some(bf), "10.244.0.9").await?;
        let v_bf = vf(&pre.pod_name, "uid-bf");
        let ok = del_m!(sbx, &pre, Some(&v_bf), false).await.is_ok();
        assert_eq!((ok, !has_r(sbx).await?, del_cnt()), (ret, ret, 7));
    }
    Ok(())
}
