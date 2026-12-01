use std::collections::HashMap;
use std::time::Duration;

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_api_sim::SandboxRecord;
use pplx_space_sbx_mgr_client::proto::{SandboxInfo, StateResponse};
use tokio::sync::Notify;
use tokio::time::Instant;

use super::super::budgets::SubstrateBudgets;
use super::super::scripted_test_doubles::{CallObserver, ScriptedReply};
use super::fallback_gate::ReadinessFallbackGate;
use super::*;

async fn seed_exec(pool: &PgPool, name: &str, uid: &str) -> Result<SandboxId, BoxError> {
    let id = SandboxId::new();
    insert_test_sandbox_row(pool, id, "creating").await?;
    insert_k8s_execution(pool, id, 1, name, uid, None, true).await?;
    Ok(id)
}

fn tgt<'a>(pod_name: &'a str, uid: &'a str) -> PodProxyWaitTarget<'a> {
    PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(uid),
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn fallback_gate_caps_in_flight_concurrency_spaces_admissions_and_times_out() {
    assert_eq!(
        (
            SubstrateBudgets::DEFAULT.readiness_quiet_reflector,
            SubstrateBudgets::DEFAULT.readiness_unseen_pod_fallback,
        ),
        (Duration::from_secs(5), Duration::from_secs(5))
    );
    let gate = ReadinessFallbackGate::new(4, Duration::from_millis(100));
    let (t0, dl) = (Instant::now(), Instant::now() + Duration::from_secs(5));
    let (active, peak, starts) = (
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        Mutex::new(Vec::new()),
    );
    futures_util::future::join_all((0..8).map(|_| {
        let (gate, active, peak, starts) = (gate.clone(), &active, &peak, &starts);
        async move {
            let _permit = gate.acquire_until(dl).await.unwrap();
            starts.lock().unwrap().push(Instant::now() - t0);
            peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(350)).await;
            active.fetch_sub(1, Ordering::SeqCst);
        }
    }))
    .await;
    let recorded = starts.into_inner().unwrap();
    assert_eq!((recorded.len(), peak.into_inner()), (8, 4));
    assert!(
        recorded
            .windows(2)
            .all(|w| w[1] - w[0] >= Duration::from_millis(100))
    );

    let one = ReadinessFallbackGate::new(1, Duration::from_millis(100));
    let _held = one
        .acquire_until(Instant::now() + Duration::from_secs(1))
        .await
        .unwrap();
    let timed_out = one
        .acquire_until(Instant::now() + Duration::from_millis(40))
        .await;
    assert!(timed_out.is_none());
}

#[rstest::rstest]
#[case::recovers_within_grace(0u8)]
#[case::degrades_after_grace(1u8)]
#[case::unseen_polls_once(2u8)]
#[tokio::test(flavor = "current_thread")]
async fn pre_ip_readiness_respects_quiet_reflector_grace_and_single_unseen_get(
    #[case] mode: u8,
) -> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let (name, uid) = ("space-sbx-grace-g1", "grace-uid");
    let id = seed_exec(&db.pool, name, uid).await?;

    let (hits, notify) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
    let (rhits, rnotify) = (Arc::clone(&hits), Arc::clone(&notify));
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == pod_path(name) {
            rhits.fetch_add(1, Ordering::SeqCst);
            rnotify.notify_one();
            let (ph, ip) = if mode == 1 {
                ("Running", Some("10.0.4.9"))
            } else {
                ("Pending", None)
            };
            pod_reply(&sandbox_pod(name, uid, id, 1, ph, ip))
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });

    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, None);
    sub.budgets.readiness_quiet_reflector = Duration::from_millis(120);
    sub.budgets.readiness_unseen_pod_fallback = Duration::from_millis(60);

    let ready = sandbox_pod(name, uid, id, 1, "Running", Some("10.0.4.9"));
    let driver = tokio::spawn({
        let (writer, hits) = (Arc::clone(&writer), Arc::clone(&hits));
        async move {
            tokio::task::yield_now().await;
            if mode < 2 {
                writer.lock().unwrap().mark_watch_error();
                let _ = tx.send(PodEventSignal::CacheDegraded);
                tokio::time::sleep(Duration::from_millis(40)).await;
                assert_eq!(hits.load(Ordering::SeqCst), 0);
                if mode == 0 {
                    apply_pod(&writer, &tx, name, ready);
                }
            } else {
                notify.notified().await;
                tokio::time::sleep(Duration::from_millis(180)).await;
                assert_eq!(hits.load(Ordering::SeqCst), 1);
                apply_pod(&writer, &tx, name, ready);
            }
        }
    });

    let res = wait_create_ip(&sub, id, &tgt(name, uid), Duration::from_secs(2)).await?;
    driver.await?;
    let expected = Some((PodIp::parse("10.0.4.9")?, PodIpSource::Published));
    assert_eq!(
        (res, requests_matching(&log, &Method::GET).len()),
        (expected, usize::from(mode != 0))
    );
    Ok(())
}

#[rstest::rstest]
#[case::node_reported_zero_gets(false)]
#[case::degraded_503_tolerated(true)]
#[tokio::test(flavor = "current_thread")]
async fn post_ip_proxy_reresolve_prefers_reflector_and_tolerates_transient_apiserver_503(
    #[case] degraded_503: bool,
) -> Result<(), BoxError> {
    if !crate::test_support::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let (name, uid) = ("space-sbx-post-ip-g1", "post-ip-uid");
    let id = seed_exec(&db.pool, name, uid).await?;

    let mk_rec = |alloc: bool| {
        let s = String::from;
        let r = SandboxRecord::new_creating(id.to_string(), s("s"), s("fc"), s("t"), None, false);
        let mut r = if alloc {
            r.with_allocation(1, uid, "127.0.0.1")
        } else {
            r
        };
        r.status = s("running");
        r
    };
    let node_w = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    node_w.sim.insert_new(mk_rec(true)).await?;

    let probe_notify = Arc::new(Notify::new());
    let obs_p = Arc::clone(&probe_notify);
    let obs: CallObserver = Arc::new(move || {
        obs_p.notify_one();
        Box::pin(async {})
    });
    let info = SandboxInfo {
        sandbox_id: id.to_string(),
        ..Default::default()
    };
    let state_msg = StateResponse {
        sandboxes: vec![info],
        missing_ids: Vec::new(),
    };
    let down = ScriptedReply::Status(tonic::Status::unavailable("proxy booting"));
    let seq = ScriptedReply::Sequence(Arc::from([down, ScriptedReply::message(&state_msg)]));
    let mut pcfg =
        ScriptedWorkerConfig::new(degraded_503.then_some(("WorkerApi/SandboxState", seq)));
    pcfg.observers = HashMap::from([("WorkerApi/SandboxState", obs)]);
    let proxy_w = start_scripted_worker(pcfg).await?;
    if !degraded_503 {
        proxy_w.sim.insert_new(mk_rec(false)).await?;
    }

    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == pod_path(name) {
            kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });

    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, Some(&node_w));
    sub.k8s.sandbox_proxy_port = proxy_w.port;
    sub.budgets.readiness_quiet_reflector = Duration::from_millis(20);

    let ready = sandbox_pod(name, uid, id, 1, "Running", Some("127.0.0.1"));
    if degraded_503 {
        apply_pod(&writer, &tx, name, ready.clone());
        writer.lock().unwrap().mark_watch_error();
        tokio::time::sleep(Duration::from_millis(30)).await;
    } else {
        apply_pod(
            &writer,
            &tx,
            name,
            sandbox_pod(name, uid, id, 1, "Pending", None),
        );
    }
    let driver = tokio::spawn(async move {
        if !degraded_503 {
            probe_notify.notified().await;
            apply_pod(&writer, &tx, name, ready);
        }
    });

    let mid = SandboxApiMetricIdentity::native("create");
    let dl = Instant::now() + Duration::from_secs(4);
    let fut = sub.wait_for_pod_proxy_reachable(mid, id, tgt(name, uid), "create", dl);
    assert!(std::mem::size_of_val(&fut) <= 64);
    let (ip, binding) = fut.await?;
    driver.await?;
    assert_eq!(
        (ip, &*binding.execution_object_id),
        (PodIp::parse("127.0.0.1")?, uid)
    );
    assert_eq!(
        requests_matching(&log, &Method::GET).is_empty(),
        !degraded_503
    );
    if !degraded_503 {
        assert_no_kube_gets_or_watches(&log);
    }
    Ok(())
}
