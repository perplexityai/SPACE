use std::collections::HashMap;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_api_sim::{CallObserver, SandboxRecord, ScriptedReply};
use pplx_space_sbx_mgr_client::proto::{SandboxInfo, StateResponse};
use pplx_space_sql_locator::sql;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::super::budgets::SubstrateBudgets;
use super::super::test_fixtures::scripted_kube_client_async;
use super::fallback_gate::ReadinessFallbackGate;
use super::proxy_reresolve::{PostIpProxyState, PreIpHandoff};
use super::*;

async fn seed_exec(pool: &PgPool, name: &str, uid: &str) -> Result<SandboxId, BoxError> {
    let id = SandboxId::new();
    insert_unplaced_k8s_sandbox(pool, id, "creating").await?;
    insert_running_k8s_execution(pool, id, 1, name, uid, None, true).await?;
    Ok(id)
}

fn tgt<'a>(pod_name: &'a str, pod_uid: &'a str) -> PodProxyWaitTarget<'a> {
    PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: Some(pod_uid),
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn fallback_gate_caps_in_flight_concurrency_spaces_admissions_and_times_out() {
    let (b, five_s) = (SubstrateBudgets::DEFAULT, Duration::from_secs(5));
    assert_eq!(b.readiness_quiet_reflector, five_s);
    assert_eq!(b.readiness_unseen_pod_fallback, five_s);
    let gate = ReadinessFallbackGate::new(4, Duration::from_millis(100));
    let (t0, dl) = (Instant::now(), Instant::now() + five_s);
    let (active, peak, starts) = (AtomicUsize::new(0), AtomicUsize::new(0), Mutex::new(vec![]));
    futures_util::future::join_all((0..8).map(|_| {
        let (gate, active, peak, starts) = (gate.clone(), &active, &peak, &starts);
        async move {
            let _permit = gate.acquire_until(dl).await.unwrap();
            let now = gate.pace_until(dl).await.unwrap().commit();
            starts.lock().unwrap().push(now - t0);
            peak.fetch_max(active.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(500)).await;
            active.fetch_sub(1, Ordering::SeqCst);
        }
    }))
    .await;
    let rec = starts.into_inner().unwrap();
    assert_eq!((rec.len(), peak.into_inner()), (8, 4));
    assert!(rec[4] >= Duration::from_millis(500));
    assert!(
        rec.windows(2)
            .all(|w| w[1] - w[0] >= Duration::from_millis(100))
    );

    let (one, sec) = (
        ReadinessFallbackGate::new(1, Duration::from_millis(100)),
        Instant::now() + Duration::from_secs(1),
    );
    let _held = one.acquire_until(sec).await.unwrap();
    let p1 = one.pace_until(sec).await.unwrap().commit();
    let p2 = one.pace_until(sec).await.unwrap().commit();
    assert!(p2 - p1 >= Duration::from_millis(100));
    let short = Instant::now() + Duration::from_millis(40);
    assert!(one.acquire_until(short).await.is_none());
}

#[rstest::rstest]
#[case::recovers_within_grace(0u8)]
#[case::degrades_after_grace(1u8)]
#[case::unseen_polls_once(2u8)]
#[case::unseen_dispatched_timeout_polls_once(3u8)]
#[case::queued_unseen_respects_grace_after_watch_fault(4u8)]
#[case::row_lookup_watch_fault_respects_grace(5u8)]
#[case::pacing_reflector_ip_skips_get(6u8)]
#[case::unpinned_cached_terminal_pending_replacement_polls_once(7u8)]
#[tokio::test(flavor = "current_thread")]
async fn pre_ip_readiness_respects_quiet_reflector_grace_and_single_unseen_get(
    #[case] mode: u8,
) -> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let (name, uid) = ("space-sbx-grace-g1", "grace-uid");
    let id = seed_exec(&db.pool, name, uid).await?;

    let (hits, notify) = (Arc::new(AtomicUsize::new(0)), Arc::new(Notify::new()));
    let (rhits, rnotify) = (Arc::clone(&hits), Arc::clone(&notify));
    let (client, log) = scripted_kube_client_async(move |req| {
        let (rhits, rnotify) = (Arc::clone(&rhits), Arc::clone(&rnotify));
        async move {
            if req.method == Method::GET && req.path == pod_path(name) {
                rhits.fetch_add(1, Ordering::SeqCst);
                rnotify.notify_one();
                if mode == 3 {
                    tokio::time::sleep(Duration::from_millis(120)).await;
                }
                let ph = if mode == 1 { "Running" } else { "Pending" };
                let p = sandbox_pod(name, uid, id, 1, ph, (mode == 1).then_some("10.0.4.9"));
                pod_reply(&p)
            } else {
                kube_status(StatusCode::BAD_REQUEST, "BadRequest")
            }
        }
    });

    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, None);
    let gated = matches!(mode, 4..=6);
    sub.budgets.readiness_quiet_reflector = Duration::from_millis(if gated { 240 } else { 120 });
    sub.budgets.readiness_unseen_pod_fallback = Duration::from_millis(if gated { 30 } else { 60 });
    let (mut held, mut pace_hold) = (None, None);
    let far = Instant::now() + Duration::from_secs(5);
    if mode == 6 {
        sub.readiness_fallback_gate = ReadinessFallbackGate::new(1, Duration::ZERO);
        pace_hold = Some(sub.readiness_fallback_gate.hold_pacing().await);
    } else if gated {
        sub.readiness_fallback_gate = ReadinessFallbackGate::new(1, Duration::ZERO);
        held = sub.readiness_fallback_gate.acquire_until(far).await;
    }
    if mode == 3 {
        sub.budgets.readiness_pod_get = Duration::from_millis(35);
    }
    if mode == 7 {
        let old = sandbox_pod(name, "old-uid", id, 1, "Failed", None);
        apply_pod(&writer, &tx, name, old);
    }
    let sub = Arc::new(sub);

    let ready = sandbox_pod(name, uid, id, 1, "Running", Some("10.0.4.9"));
    let pool = db.pool.clone();
    let driver = tokio::spawn({
        let (dsub, writer, hits) = (Arc::clone(&sub), Arc::clone(&writer), Arc::clone(&hits));
        async move {
            let step = Duration::from_secs(1);
            macro_rules! must {
                (until $cond:expr, $msg:literal) => {
                    tokio::time::timeout(step, async {
                        while !($cond) {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect($msg)
                };
                ($fut:expr, $msg:literal) => {
                    tokio::time::timeout(step, $fut).await.expect($msg)
                };
            }
            let gate = &dsub.readiness_fallback_gate;
            tokio::task::yield_now().await;
            if mode < 2 {
                writer.lock().unwrap().mark_watch_error();
                let _ = tx.send(PodEventSignal::CacheDegraded);
                tokio::time::sleep(Duration::from_millis(40)).await;
                assert_eq!(hits.load(Ordering::SeqCst), 0);
            } else if mode == 6 {
                must!(gate.wait_pacing(true), "waiter did not enter pacing");
                apply_pod(&writer, &tx, name, ready);
                must!(gate.wait_pacing(false), "waiter did not leave pacing");
                must!(until gate.available_permits() > 0, "permit was not released");
                return;
            } else if gated {
                must!(gate.wait_queued(true), "waiter did not enter admission");
                if mode == 5 {
                    use sqlx::Connection as _;
                    let opts = pool.connect_options();
                    let mut lock_c = sqlx::PgConnection::connect_with(&opts).await.unwrap();
                    let mut lock_tx = lock_c.begin().await.unwrap();
                    let lock_q = sql!("LOCK TABLE sandbox_k8s_executions IN ACCESS EXCLUSIVE MODE");
                    sqlx::query(lock_q).execute(&mut *lock_tx).await.unwrap();
                    drop(held.take());
                    must!(gate.wait_queued(false), "waiter did not acquire permit");
                    let wait_q = sql!(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'sandbox_k8s_executions'::regclass AND NOT granted)"
                    );
                    must!(
                        until sqlx::query_scalar::<_, bool>(wait_q).fetch_one(&pool).await.unwrap(),
                        "execution-row lookup did not block on table lock"
                    );
                    writer.lock().unwrap().mark_watch_error();
                    lock_tx.rollback().await.unwrap();
                } else {
                    writer.lock().unwrap().mark_watch_error();
                    drop(held.take());
                    must!(gate.wait_queued(false), "waiter did not leave admission");
                }
                must!(until gate.available_permits() > 0, "permit was not released");
                assert_eq!(hits.load(Ordering::SeqCst), 0);
            } else {
                must!(notify.notified(), "expected first fallback GET");
                let _ = tx.send(PodEventSignal::Pod(name.into()));
                tokio::time::sleep(Duration::from_millis(160)).await;
                assert_eq!(hits.load(Ordering::SeqCst), 1);
            }
            if mode != 1 {
                apply_pod(&writer, &tx, name, ready);
            }
        }
    });

    let wait_t = PodProxyWaitTarget {
        generation: 1,
        pod_name: name,
        pod_uid: (mode != 7).then_some(uid),
    };
    let res = wait_create_ip(&sub, id, &wait_t, Duration::from_secs(2)).await;
    if !matches!(res, Ok(Some(_))) {
        driver.abort();
    } else {
        driver.await?;
    }
    drop(pace_hold.take());
    let res = res?;
    let expected = Some((PodIp::parse("10.0.4.9")?, PodIpSource::Published));
    assert_eq!(
        (res, requests_matching(&log, &Method::GET).len()),
        (expected, usize::from(!matches!(mode, 0 | 4 | 5 | 6)))
    );
    Ok(())
}

#[rstest::rstest]
#[case::node_reported_zero_gets(0u8)]
#[case::degraded_503_tolerated(1u8)]
#[case::unseen_allowance_carried_into_proxy_phase(2u8)]
#[tokio::test(flavor = "current_thread")]
async fn post_ip_proxy_reresolve_prefers_reflector_and_tolerates_transient_apiserver_503(
    #[case] mode: u8,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process_with_owned_token_files() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let (name, uid) = ("space-sbx-post-ip-g1", "post-ip-uid");
    let id = seed_exec(&db.pool, name, uid).await?;

    let mk_rec = |alloc: bool| {
        let s = String::from;
        let mut r =
            SandboxRecord::new_creating(id.to_string(), s("s"), s("fc"), s("t"), None, false);
        if alloc {
            r = r.with_allocation(1, uid, "127.0.0.1");
        }
        r.status = s("running");
        r
    };
    let node_w = start_scripted_worker(ScriptedWorkerConfig::new([])).await?;
    if mode == 0 {
        node_w.sim.insert_new(mk_rec(true)).await?;
    }

    let ready = sandbox_pod(name, uid, id, 1, "Running", Some("127.0.0.1"));
    let ready_obs = ready.clone();
    let first_probe = Arc::new(AtomicBool::new(false));
    let shared_dl: Arc<OnceLock<Instant>> = Arc::new(OnceLock::new());
    let shared_writer: Arc<OnceLock<Arc<Mutex<SandboxPodWriter>>>> = Arc::new(OnceLock::new());
    let (obs_fp, obs_dl, obs_w) = (
        Arc::clone(&first_probe),
        Arc::clone(&shared_dl),
        Arc::clone(&shared_writer),
    );
    let obs: CallObserver = Arc::new(move || {
        if mode == 2
            && let Some(w) = obs_w.get()
        {
            let mut guard = w.lock().unwrap();
            guard.apply_watcher_event(&Event::Init);
            guard.apply_watcher_event(&Event::InitDone);
        } else if mode == 0
            && !obs_fp.swap(true, Ordering::SeqCst)
            && let (Some(w), Some(&dl)) = (obs_w.get(), obs_dl.get())
        {
            let w = Arc::clone(w);
            let ready = ready_obs.clone();
            return Box::pin(async move {
                if let Some(d) =
                    dl.checked_duration_since(Instant::now() + Duration::from_millis(180))
                {
                    tokio::time::pause();
                    tokio::time::advance(d).await;
                    tokio::time::resume();
                }
                w.lock()
                    .unwrap()
                    .apply_watcher_event(&Event::Apply(ready.into()));
            });
        }
        Box::pin(async {})
    });
    let state_msg = StateResponse {
        sandboxes: vec![SandboxInfo {
            sandbox_id: id.to_string(),
            ..Default::default()
        }],
        missing_ids: Vec::new(),
    };
    let down = || ScriptedReply::Status(tonic::Status::unavailable("proxy booting"));
    let seq = ScriptedReply::Sequence(if mode == 2 {
        Arc::from([down(), down(), ScriptedReply::message(&state_msg)])
    } else {
        Arc::from([down(), ScriptedReply::message(&state_msg)])
    });
    let mut pcfg =
        ScriptedWorkerConfig::new((mode != 0).then_some(("WorkerApi/SandboxState", seq)));
    pcfg.observers = HashMap::from([("WorkerApi/SandboxState", obs)]);
    let proxy_w = start_scripted_worker(pcfg).await?;
    if mode == 0 {
        proxy_w.sim.insert_new(mk_rec(false)).await?;
    }

    let ready_get = ready.clone();
    let get_w = Arc::clone(&shared_writer);
    let (client, log) = scripted_kube_client(move |req| {
        if req.method == Method::GET && req.path == pod_path(name) {
            if mode == 2 {
                if let Some(w) = get_w.get() {
                    w.lock().unwrap().mark_watch_error();
                }
                pod_reply(&ready_get)
            } else {
                kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable")
            }
        } else {
            kube_status(StatusCode::BAD_REQUEST, "BadRequest")
        }
    });

    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, Some(&node_w));
    let _ = shared_writer.set(Arc::clone(&writer));
    sub.k8s.sandbox_proxy_port = proxy_w.port;
    sub.budgets.readiness_quiet_reflector = Duration::from_millis(20);
    sub.budgets.readiness_unseen_pod_fallback = Duration::from_millis(30);

    if mode == 1 {
        apply_pod(&writer, &tx, name, ready);
        writer.lock().unwrap().mark_watch_error();
        tokio::time::sleep(Duration::from_millis(30)).await;
    } else if mode == 0 {
        let pending = sandbox_pod(name, uid, id, 1, "Pending", None);
        apply_pod(&writer, &tx, name, pending);
    }

    let mid = SandboxApiMetricIdentity::native("create");
    let dl = Instant::now()
        + if mode == 0 {
            Duration::from_millis(550)
        } else {
            Duration::from_secs(4)
        };
    let _ = shared_dl.set(dl);
    let fut = sub.wait_for_pod_proxy_reachable(mid, id, tgt(name, uid), "create", dl);
    assert!(std::mem::size_of_val(&fut) <= 64);
    let (ip, binding) = fut.await?;
    drop(tx);
    assert_eq!(
        (ip, &*binding.execution_object_id),
        (PodIp::parse("127.0.0.1")?, uid)
    );
    match mode {
        0 => assert_no_kube_gets_or_watches(&log),
        1 => assert!(!requests_matching(&log, &Method::GET).is_empty()),
        _ => assert_eq!(requests_matching(&log, &Method::GET).len(), 1),
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn precheck_admission_and_post_ip_reresolve_guards_hold() -> Result<(), BoxError> {
    let db = pg_test_db().await?;
    let (name, uid) = ("space-sbx-guards-g1", "guards-uid");
    let id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, id, "creating").await?;
    insert_running_k8s_execution(&db.pool, id, 1, name, uid, Some("10.0.4.3"), true).await?;

    let pod_with_rv = move |ip: Option<&str>, rv: &str, unsched: bool| {
        let mut p = sandbox_pod(name, uid, id, 1, "Pending", ip);
        p.metadata.resource_version = Some(rv.to_string());
        if unsched {
            p.spec.as_mut().unwrap().node_name = None;
            p.status.as_mut().unwrap().conditions = Some(vec![PodCondition {
                type_: "PodScheduled".to_string(),
                status: "False".to_string(),
                reason: Some("Unschedulable".to_string()),
                message: Some("0/1 nodes".to_string()),
                ..Default::default()
            }]);
        }
        p
    };
    let failed = sandbox_pod(name, uid, id, 1, "Failed", Some("10.0.4.1"));
    let (mode, get_ts) = (Arc::new(AtomicUsize::new(4)), Arc::new(Mutex::new(vec![])));
    let (rmode, rts, rfailed) = (Arc::clone(&mode), Arc::clone(&get_ts), failed.clone());
    let (client, log) = scripted_kube_client_async(move |req| {
        let (rmode, rts, rfailed) = (Arc::clone(&rmode), Arc::clone(&rts), rfailed.clone());
        async move {
            if req.method == Method::DELETE && req.path == pod_path(name) {
                rmode.store(3, Ordering::SeqCst);
                return pod_reply(&rfailed);
            }
            if req.method != Method::GET || req.path != pod_path(name) {
                return kube_status(StatusCode::BAD_REQUEST, "BadRequest");
            }
            rts.lock().unwrap().push(Instant::now());
            match rmode.load(Ordering::SeqCst) {
                1 => {
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    pod_reply(&pod_with_rv(Some("10.0.4.1"), "10", false))
                }
                2 => pod_reply(&pod_with_rv(Some("10.0.4.2"), "20", false)),
                3 => kube_status(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable"),
                4 => pod_reply(&pod_with_rv(None, "5", false)),
                5 => pod_reply(&rfailed),
                6 => {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    pod_reply(&rfailed)
                }
                _ => pod_reply(&pod_with_rv(Some("10.0.4.3"), "200", false)),
            }
        }
    });
    let (mut sub, writer, tx) = build_reflector_substrate(db.pool.clone(), client, None);
    sub.k8s.k8s_blocking_delete_timeout = Duration::from_millis(20);
    sub.budgets.readiness_quiet_reflector = Duration::from_millis(20);
    sub.budgets.readiness_unseen_pod_fallback = Duration::from_millis(20);
    sub.budgets.readiness_pod_get = Duration::from_millis(35);

    let (target, far) = (tgt(name, uid), Instant::now() + Duration::from_secs(5));
    let [ip1, ip2, ip3] = ["10.0.4.1", "10.0.4.2", "10.0.4.3"].map(|s| PodIp::parse(s).unwrap());
    let gets = || requests_matching(&log, &Method::GET).len();
    let (nr_h, handoff) = (PreIpHandoff::default(), PreIpHandoff::default());
    macro_rules! precheck {
        ($dl:expr, $h:expr) => {
            sub.resolve_cached_pod_ip_for_readiness(id, &target, $dl, Some($h))
                .await?
        };
    }
    macro_rules! step {
        ($dl:expr, $s:expr, $st:expr) => {
            sub.reresolve_post_ip_proxy_candidate(id, &target, $dl, $s, &mut $st)
                .await?
        };
    }
    macro_rules! apply {
        ($ip:expr, $rv:expr, $u:expr) => {
            apply_pod(&writer, &tx, name, pod_with_rv($ip, $rv, $u))
        };
    }
    let gate = sub.readiness_fallback_gate.clone();
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(gate.acquire_until(far).await.unwrap());
    }
    let blocked = precheck!(Instant::now() + Duration::from_millis(40), &handoff);
    assert_eq!((blocked, gets()), (None, 0));
    {
        let mut pfut =
            Box::pin(sub.resolve_cached_pod_ip_for_readiness(id, &target, far, Some(&handoff)));
        tokio::select! { r = &mut pfut => panic!("early: {r:?}"), () = gate.wait_queued(true) => {} }
        {
            let mut g = writer.lock().unwrap();
            g.apply_watcher_event(&Event::Apply(
                pod_with_rv(Some("10.0.4.1"), "150", false).into(),
            ));
            g.mark_watch_error();
        }
        let _ = tx.send(PodEventSignal::Pod(name.into()));
        tokio::task::yield_now().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut pfut)
                .await
                .is_err(),
            "queued precheck must not cancel on an unhealthy reflector"
        );
        apply!(Some("10.0.4.3"), "200", false);
        let got = tokio::time::timeout(Duration::from_millis(200), &mut pfut).await??;
        assert_eq!((got, gets()), (Some((ip3, PodIpSource::Published)), 0));
        let mut g = writer.lock().unwrap();
        g.apply_watcher_event(&Event::Init);
        g.apply_watcher_event(&Event::InitDone);
    }
    held.pop();
    assert_eq!(
        precheck!(far, &nr_h),
        Some((ip3, PodIpSource::NodeReported))
    );
    mode.store(0, Ordering::SeqCst);
    assert_eq!(
        (precheck!(far, &handoff), gets()),
        (Some((ip3, PodIpSource::Published)), 2)
    );

    // Precheck unseen GET returning NodeReported consumes the healthy-unseen GET allowance.
    let started = Instant::now() - Duration::from_secs(1);
    let mut from_nr = PostIpProxyState::new(&sub, &target, (ip3, PodIpSource::NodeReported), &nr_h);
    step!(far, started, from_nr);
    assert_eq!(gets(), 2);

    // Post-IP unseen GET (empty store): gate timeout retries; dispatched timeout and 503 each consume allowance.
    let def_h = PreIpHandoff::default();
    held.push(gate.acquire_until(far).await.unwrap());
    let mut unseen = PostIpProxyState::new(&sub, &target, (ip1, PodIpSource::NodeReported), &def_h);
    step!(Instant::now() + Duration::from_millis(30), started, unseen);
    assert_eq!(gets(), 2);
    held.clear();
    mode.store(1, Ordering::SeqCst);
    step!(far, started, unseen);
    step!(far, started, unseen);
    assert_eq!(gets(), 3);
    mode.store(3, Ordering::SeqCst);
    let mut u503 = PostIpProxyState::new(&sub, &target, (ip1, PodIpSource::NodeReported), &def_h);
    step!(far, started, u503);
    step!(far, started, u503);
    assert_eq!(gets(), 4);
    sub.budgets.readiness_pod_get = Duration::from_millis(500);
    for _ in 0..4 {
        held.push(gate.acquire_until(far).await.unwrap());
    }
    let clr_ip = sql!("UPDATE sandbox_k8s_executions SET pod_ip = NULL WHERE sandbox_id = $1");
    sqlx::query(clr_ip).bind(id).execute(&db.pool).await?;
    let mut queued = PostIpProxyState::new(&sub, &target, (ip1, PodIpSource::NodeReported), &def_h);
    {
        let mut qfut =
            sub.reresolve_post_ip_proxy_candidate(id, &target, far, started, &mut queued);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                res = &mut qfut => panic!("reresolve finished before queueing: {res:?}"),
                () = gate.wait_queued(true) => {}
            }
        })
        .await?;
        apply!(Some("10.0.4.1"), "100", false);
        tokio::time::timeout(Duration::from_millis(200), &mut qfut).await??;
    }
    assert_eq!(
        (queued.candidate, gets(), gate.available_permits()),
        (Some((ip1, PodIpSource::Published)), 4, 0)
    );
    drop(held);
    sub.budgets.readiness_pod_get = Duration::from_millis(35);

    // Carried pre-IP live GET rev 200 rejects reflector rev 110 (> initial 100) & stale/faulted Unschedulable.
    let mut carried = PostIpProxyState::new(&sub, &target, (ip3, PodIpSource::Published), &handoff);
    apply!(Some("10.0.4.2"), "110", false);
    step!(far, Instant::now(), carried);
    assert_eq!(carried.candidate, Some((ip3, PodIpSource::Published)));
    apply!(None, "150", true);
    step!(far, Instant::now(), carried);
    assert_eq!(carried.candidate, Some((ip3, PodIpSource::Published)));
    apply!(None, "250", true);
    writer.lock().unwrap().mark_watch_error();
    step!(far, Instant::now(), carried);
    assert_eq!(carried.candidate, Some((ip3, PodIpSource::Published)));
    apply!(None, "250", true);
    let unsched = sub
        .reresolve_post_ip_proxy_candidate(id, &target, far, Instant::now(), &mut carried)
        .await;
    assert!(matches!(unsched, Err(SubstrateError::Unschedulable { .. })));

    // Unhealthy cache keeps NodeReported (including watch fault during placement await); X -> Y -> X reflector catch-up works; terminal cleanup failure propagates; retired row clears.
    writer.lock().unwrap().apply_watcher_event(&Event::Init);
    writer.lock().unwrap().apply_watcher_event(&Event::InitDone);
    let mut state = PostIpProxyState::new(&sub, &target, (ip1, PodIpSource::NodeReported), &def_h);
    apply!(Some("10.0.4.1"), "10", false);
    {
        use sqlx::Connection as _;
        let mut c = sqlx::PgConnection::connect_with(&db.pool.connect_options()).await?;
        let mut ltx = c.begin().await?;
        let lock_q = sql!("LOCK TABLE sandbox_k8s_executions IN ACCESS EXCLUSIVE MODE");
        sqlx::query(lock_q).execute(&mut *ltx).await?;
        let mut sfut =
            sub.reresolve_post_ip_proxy_candidate(id, &target, far, Instant::now(), &mut state);
        let wait_q = sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'sandbox_k8s_executions'::regclass AND NOT granted)"
        );
        let blocked = async {
            while !sqlx::query_scalar::<_, bool>(wait_q)
                .fetch_one(&db.pool)
                .await
                .unwrap()
            {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! { r = &mut sfut => panic!("early: {r:?}"), () = blocked => {} }
        writer.lock().unwrap().mark_watch_error();
        ltx.rollback().await?;
        sfut.await?;
    }
    assert_eq!(state.candidate, Some((ip1, PodIpSource::NodeReported)));
    apply!(Some("10.0.4.1"), "10", false);
    step!(far, Instant::now(), state);
    assert_eq!(state.candidate, Some((ip1, PodIpSource::Published)));
    writer.lock().unwrap().mark_watch_error();
    mode.store(2, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(30)).await;
    step!(far, Instant::now(), state);
    assert_eq!(state.candidate, Some((ip2, PodIpSource::Published)));
    apply!(Some("10.0.4.1"), "10", false);
    step!(far, Instant::now(), state);
    assert_eq!(state.candidate, Some((ip2, PodIpSource::Published)));
    apply!(Some("10.0.4.1"), "21", false);
    step!(far, Instant::now(), state);
    assert_eq!(state.candidate, Some((ip1, PodIpSource::Published)));

    get_ts.lock().unwrap().clear();
    mode.store(5, Ordering::SeqCst);
    apply_pod(&writer, &tx, name, failed);
    let term_err = sub
        .reresolve_post_ip_proxy_candidate(id, &target, far, Instant::now(), &mut state)
        .await;
    assert!(matches!(term_err, Err(SubstrateError::Unavailable { .. })));
    let ts = get_ts.lock().unwrap().clone();
    assert!(ts.len() >= 2 && ts[1] - ts[0] >= Duration::from_millis(90));

    apply!(Some("10.0.4.3"), "22", false);
    step!(far, Instant::now(), state);
    assert_eq!(state.candidate, Some((ip3, PodIpSource::Published)));
    let mut refl_init = PostIpProxyState::new(&sub, &target, (ip1, PodIpSource::Published), &def_h);
    step!(far, Instant::now(), refl_init);
    assert_eq!(refl_init.candidate, Some((ip3, PodIpSource::Published)));

    // Terminal pod A resolved as live pod B via GET keeps A's key, while terminal B triggers confirmation
    // with per-GET timeout windows; pacing cancellation releases the GET permit before Postgres persistence.
    let term_pod = |rv: &str| {
        let mut p = sandbox_pod(name, uid, id, 1, "Failed", Some("10.0.4.2"));
        p.metadata.resource_version = Some(rv.to_string());
        p
    };
    mode.store(2, Ordering::SeqCst);
    apply_pod(&writer, &tx, name, term_pod("30"));
    let g_before = gets();
    step!(far, Instant::now(), state);
    assert_eq!(
        (state.candidate, gets()),
        (Some((ip2, PodIpSource::Published)), g_before + 1)
    );
    step!(far, Instant::now(), state);
    assert_eq!(gets(), g_before + 1);
    mode.store(6, Ordering::SeqCst);
    apply_pod(&writer, &tx, name, term_pod("31"));
    let term_b = sub
        .reresolve_post_ip_proxy_candidate(id, &target, far, Instant::now(), &mut state)
        .await;
    assert!(matches!(term_b, Err(SubstrateError::Unavailable { .. })) && gets() >= g_before + 3);

    apply!(None, "215", false);
    sqlx::query(clr_ip).bind(id).execute(&db.pool).await?;
    let mut state = PostIpProxyState::new(&sub, &target, (ip1, PodIpSource::NodeReported), &def_h);
    writer.lock().unwrap().mark_watch_error();
    tokio::time::sleep(Duration::from_millis(30)).await;
    {
        use sqlx::Connection as _;
        let pace_guard = gate.hold_pacing().await;
        let mut rfut =
            sub.reresolve_post_ip_proxy_candidate(id, &target, far, Instant::now(), &mut state);
        tokio::select! { r = &mut rfut => panic!("early: {r:?}"), () = gate.wait_pacing(true) => {} }
        assert_eq!(gate.available_permits(), 3);
        let mut c = sqlx::PgConnection::connect_with(&db.pool.connect_options()).await?;
        let mut ltx = c.begin().await?;
        let lock_q = sql!("LOCK TABLE sandbox_k8s_executions IN ACCESS EXCLUSIVE MODE");
        sqlx::query(lock_q).execute(&mut *ltx).await?;
        apply!(Some("10.0.4.3"), "220", false);
        let wait_q = sql!(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'sandbox_k8s_executions'::regclass AND NOT granted)"
        );
        let blocked = async {
            while !sqlx::query_scalar::<_, bool>(wait_q)
                .fetch_one(&db.pool)
                .await
                .unwrap()
            {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! { r = &mut rfut => panic!("early: {r:?}"), () = blocked => {} }
        assert_eq!(gate.available_permits(), 4);
        ltx.rollback().await?;
        rfut.await?;
        drop(pace_guard);
    }
    assert_eq!(state.candidate, Some((ip3, PodIpSource::Published)));

    {
        writer.lock().unwrap().apply_watcher_event(&Event::Init);
        writer.lock().unwrap().apply_watcher_event(&Event::InitDone);
        mode.store(0, Ordering::SeqCst);
        let mut h4 = Vec::new();
        for _ in 0..4 {
            h4.push(gate.acquire_until(far).await.unwrap());
        }
        let unpinned = PodProxyWaitTarget {
            pod_uid: None,
            ..target
        };
        let mut ufut = Box::pin(sub.resolve_cached_pod_ip_for_readiness(id, &unpinned, far, None));
        tokio::select! { r = &mut ufut => panic!("early: {r:?}"), () = gate.wait_queued(true) => {} }
        let mut stale_u = pod_with_rv(None, "225", true);
        stale_u.metadata.uid = Some("uid-stale".to_string());
        apply_pod(&writer, &tx, name, stale_u);
        tokio::task::yield_now().await;
        h4.pop();
        assert_eq!(ufut.await?, Some((ip3, PodIpSource::Published)));
    }

    use pplx_space_sandbox_store::k8s_executions::retire::finish_active;
    assert!(finish_active(&db.pool, id, "forgotten").await?);
    apply!(Some("10.0.4.4"), "230", false);
    step!(far, Instant::now(), state);
    assert_eq!(state.candidate, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn creating_joins_and_unpersisted_metadata_converge_without_spin_or_retirement()
-> Result<(), BoxError> {
    use pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata;

    let db = pg_test_db().await?;
    let [(n1, u1), (n2, u2), (n3, u3), (n4, u4)] = [
        ("space-sbx-cj1-g1", "cj1-uid"),
        ("space-sbx-cj2-g1", "cj2-uid"),
        ("space-sbx-cj3-g1", "cj3-uid"),
        ("space-sbx-cj4-g1", "cj4-uid"),
    ];
    let [id1, id2, id3, id4] = [
        SandboxId::new(),
        SandboxId::new(),
        SandboxId::new(),
        SandboxId::new(),
    ];
    for (id, name) in [(id1, n1), (id2, n2), (id3, n3)] {
        insert_unplaced_k8s_sandbox(&db.pool, id, "creating").await?;
        insert_execution_state(&db.pool, id, name, None, "creating").await?;
    }
    insert_unplaced_k8s_sandbox(&db.pool, id4, "creating").await?;
    insert_running_k8s_execution(&db.pool, id4, 1, n4, u4, None, true).await?;

    let (client, log) = scripted_kube_client_async(move |req| async move {
        for (name, uid, id) in [(n1, u1, id1), (n2, u2, id2), (n4, u4, id4)] {
            if req.method == Method::GET && req.path == pod_path(name) {
                return pod_reply(&sandbox_pod(name, uid, id, 1, "Running", Some("10.0.4.9")));
            }
        }
        kube_status(StatusCode::BAD_REQUEST, "BadRequest")
    });
    let acquires = Arc::new(AtomicUsize::new(0));
    let released = Arc::new(AtomicUsize::new(0));
    let rel_notify = Arc::new(Notify::new());
    let counted_pool = {
        let (acquires, released, rel_notify) = (
            Arc::clone(&acquires),
            Arc::clone(&released),
            Arc::clone(&rel_notify),
        );
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .before_acquire(move |_, _| {
                acquires.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(true) })
            })
            .after_release(move |_, _| {
                released.fetch_add(1, Ordering::SeqCst);
                rel_notify.notify_waiters();
                Box::pin(async { Ok(true) })
            })
            .connect_lazy_with((*db.pool.connect_options()).clone())
    };
    sqlx::query("SELECT 1").execute(&counted_pool).await?;
    let (mut sub, writer, tx) = build_reflector_substrate(counted_pool.clone(), client, None);
    sub.budgets.readiness_quiet_reflector = Duration::from_millis(20);
    sub.budgets.readiness_unseen_pod_fallback = Duration::from_millis(20);
    sub.budgets.readiness_pod_get = Duration::from_millis(40);
    let sub = Arc::new(sub);
    let ip9 = PodIp::parse("10.0.4.9").unwrap();
    let join_tgt = |pod_name| PodProxyWaitTarget {
        generation: 1,
        pod_name,
        pod_uid: None,
    };

    // 1. Degraded-watch Creating joiner stays PendingAlive and resolves via fallback GET once materialized.
    writer.lock().unwrap().mark_watch_error();
    let _ = tx.send(PodEventSignal::CacheDegraded);
    let deg_join = {
        let sub = Arc::clone(&sub);
        tokio::spawn(async move {
            wait_create_ip(&sub, id1, &join_tgt(n1), Duration::from_secs(10)).await
        })
    };
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert!(record_pod_metadata(&db.pool, id1, 1, Some(u1), None).await?);
    assert_eq!(deg_join.await??, Some((ip9, PodIpSource::Published)));

    // 2. Healthy-watch Creating joiner backs off past unseen threshold and preserves its single unseen GET.
    writer.lock().unwrap().apply_watcher_event(&Event::Init);
    writer.lock().unwrap().apply_watcher_event(&Event::InitDone);
    let wait_released = |want: usize| {
        let (released, rel_notify) = (Arc::clone(&released), Arc::clone(&rel_notify));
        async move {
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let notified = rel_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if released.load(Ordering::SeqCst) >= want {
                        return;
                    }
                    notified.await;
                }
            })
            .await
            .expect("Creating joiner did not complete expected execution-row query");
        }
    };
    let jump = |d: Duration| async move {
        tokio::time::pause();
        tokio::time::advance(d).await;
        tokio::time::resume();
    };
    let (mut hsub, _hwriter, htx) =
        build_reflector_substrate(counted_pool.clone(), sub.k8s.client.clone(), None);
    hsub.budgets.readiness_unseen_pod_fallback = Duration::from_secs(15);
    hsub.budgets.readiness_pod_get = Duration::from_millis(200);
    assert!(!hsub.pod_events.is_closed());
    let hsub = Arc::new(hsub);
    let (q0, r0) = (
        acquires.load(Ordering::SeqCst),
        released.load(Ordering::SeqCst),
    );
    let healthy_join = {
        let hsub = Arc::clone(&hsub);
        tokio::spawn(async move {
            wait_create_ip(&hsub, id2, &join_tgt(n2), Duration::from_secs(60)).await
        })
    };
    wait_released(r0 + 1).await;
    tokio::task::yield_now().await;
    let after_r1 = Instant::now();
    jump(Duration::from_secs(8)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(acquires.load(Ordering::SeqCst) - q0, 1);
    jump((after_r1 + Duration::from_secs(16)).saturating_duration_since(Instant::now())).await;
    wait_released(r0 + 2).await;
    tokio::task::yield_now().await;
    jump(Duration::from_millis(250)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(acquires.load(Ordering::SeqCst) - q0, 2);
    jump(Duration::from_millis(900)).await;
    wait_released(r0 + 3).await;
    assert!(record_pod_metadata(&db.pool, id2, 1, Some(u2), None).await?);
    jump(Duration::from_millis(1100)).await;
    assert_eq!(healthy_join.await??, Some((ip9, PodIpSource::Published)));
    drop(htx);
    assert_eq!(
        requests_matching(&log, &Method::GET)
            .iter()
            .filter(|r| r.path == pod_path(n2))
            .count(),
        1
    );

    // 3. Non-dispatched pacing timeout before deadline parks at deadline instead of spinning.
    let (mut paced_sub, _pwriter, ptx) =
        build_reflector_substrate(counted_pool, sub.k8s.client.clone(), None);
    paced_sub.budgets.readiness_unseen_pod_fallback = Duration::from_millis(15);
    paced_sub.readiness_fallback_gate = ReadinessFallbackGate::new(4, Duration::from_secs(30));
    assert!(!paced_sub.pod_events.is_closed());
    let gate_far = Instant::now() + Duration::from_secs(60);
    assert!(
        paced_sub
            .readiness_fallback_gate
            .pace_until(gate_far)
            .await
            .map(|s| s.commit())
            .is_some()
    );
    let (q1, r1) = (
        acquires.load(Ordering::SeqCst),
        released.load(Ordering::SeqCst),
    );
    let paced_wait = tokio::spawn(async move {
        let (obs_tx, _) = tokio::sync::watch::channel(None);
        paced_sub
            .reflect_until_pod_ip_assigned(
                id4,
                &tgt(n4, u4),
                Instant::now() + Duration::from_secs(10),
                &obs_tx,
                PreIpWaitOptions::default(),
            )
            .await
    });
    wait_released(r1 + 1).await;
    tokio::task::yield_now().await;
    jump(Duration::from_secs(2)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(acquires.load(Ordering::SeqCst) - q1, 1);
    jump(Duration::from_secs(9)).await;
    let timed_out = paced_wait.await??;
    drop(ptx);
    let delta_paced = acquires.load(Ordering::SeqCst) - q1;
    assert!(matches!(timed_out, ReflectPodIpOutcome::TimedOut));
    assert_eq!(delta_paced, 1);

    // 4. Post-IP Creating row with pod_uid == None backfills metadata and worker placement atomically.
    let far = Instant::now() + Duration::from_secs(30);
    let t3 = tgt(n3, u3);
    let mut post = PostIpProxyState::new(
        &sub,
        &t3,
        (ip9, PodIpSource::Published),
        &PreIpHandoff::default(),
    );
    apply_pod(
        &writer,
        &tx,
        n3,
        sandbox_pod(n3, u3, id3, 1, "Running", Some("10.0.4.9")),
    );
    sub.reresolve_post_ip_proxy_candidate(id3, &t3, far, Instant::now(), &mut post)
        .await?;
    assert_eq!(post.candidate, Some((ip9, PodIpSource::Published)));
    let row_after_first = sub.store.active_execution_status(id3).await?.unwrap();
    assert_eq!(
        (
            row_after_first.pod_uid.as_ref().map(PodUid::as_str),
            row_after_first.pod_ip.as_deref(),
            row_after_first.k8s_node_name.as_deref(),
            row_after_first.pod_node_placed,
        ),
        (Some(u3), Some("10.0.4.9"), Some(WORKER_NODE), true)
    );

    // 5. Already-recorded UID/IP without worker placement converges via placement-only post-IP branch.
    assert!(record_pod_metadata(&db.pool, id4, 1, Some(u4), Some("10.0.4.9")).await?);
    let row4_before = sub.store.active_execution_status(id4).await?.unwrap();
    assert_eq!(
        (
            row4_before.k8s_node_name.as_deref(),
            row4_before.pod_node_placed
        ),
        (None, false)
    );
    let t4 = tgt(n4, u4);
    let mut post4 = PostIpProxyState::new(
        &sub,
        &t4,
        (ip9, PodIpSource::Published),
        &PreIpHandoff::default(),
    );
    apply_pod(
        &writer,
        &tx,
        n4,
        sandbox_pod(n4, u4, id4, 1, "Running", Some("10.0.4.9")),
    );
    sub.reresolve_post_ip_proxy_candidate(id4, &t4, far, Instant::now(), &mut post4)
        .await?;
    let row4_after = sub.store.active_execution_status(id4).await?.unwrap();
    assert_eq!(
        (
            row4_after.k8s_node_name.as_deref(),
            row4_after.pod_node_placed
        ),
        (Some(WORKER_NODE), true)
    );
    Ok(())
}
