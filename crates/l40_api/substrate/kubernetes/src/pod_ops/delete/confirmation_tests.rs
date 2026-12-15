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
    serde_json::from_value(serde_json::json!({ "apiVersion": "v1", "kind": "Pod", "metadata": { "name": name, "namespace": "space", "uid": uid, "resourceVersion": "1" }, "status": { "phase": "Running" } })).expect("valid pod fixture")
}
fn json_response(status: StatusCode, body: serde_json::Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).expect("json body")))
        .expect("http response")
}
fn status_json(code: u16, reason: &str) -> serde_json::Value {
    serde_json::json!({ "kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": reason, "code": code })
}

enum ScriptedGet {
    Reply(StatusCode, serde_json::Value),
    Hang,
}

struct DeleteConfirmHarness {
    substrate: KubernetesSubstrate,
    writer: sandbox_pod_view::SandboxPodWriter,
    publisher: pod_reflector::PodEventPublisher,
    delete_seen: Arc<Notify>,
    gets: Arc<AtomicUsize>,
    get_notifies: Arc<Mutex<Vec<Arc<Notify>>>>,
}

fn build_confirm_harness(
    seeded: Vec<Pod>,
    delete_pod: Pod,
    get_replies: Vec<ScriptedGet>,
    blocking_delete_timeout: Duration,
) -> Result<DeleteConfirmHarness, Box<dyn std::error::Error + Send + Sync>> {
    let delete_seen = Arc::new(Notify::new());
    let gets = Arc::new(AtomicUsize::new(0));
    let get_notifies: Arc<Mutex<Vec<Arc<Notify>>>> = Arc::new(Mutex::new(Vec::new()));
    let queue = Arc::new(Mutex::new(get_replies));

    let delete_seen_svc = Arc::clone(&delete_seen);
    let gets_svc = Arc::clone(&gets);
    let get_notifies_svc = Arc::clone(&get_notifies);
    let svc = service_fn(move |req: Request<Body>| {
        let delete_seen = Arc::clone(&delete_seen_svc);
        let gets = Arc::clone(&gets_svc);
        let get_notifies = Arc::clone(&get_notifies_svc);
        let queue = Arc::clone(&queue);
        let delete_pod = delete_pod.clone();
        async move {
            match *req.method() {
                Method::DELETE => {
                    delete_seen.notify_one();
                    Ok::<_, std::convert::Infallible>(json_response(
                        StatusCode::OK,
                        serde_json::to_value(&delete_pod).expect("pod json"),
                    ))
                }
                Method::GET => {
                    let idx = gets.fetch_add(1, Ordering::SeqCst);
                    if let Some(n) = get_notifies.lock().expect("notifies").get(idx).cloned() {
                        n.notify_one();
                    }
                    let next = queue.lock().expect("response queue").remove(0);
                    match next {
                        ScriptedGet::Reply(status, body) => Ok(json_response(status, body)),
                        ScriptedGet::Hang => std::future::pending().await,
                    }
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
    substrate.k8s.k8s_blocking_delete_timeout = blocking_delete_timeout;
    Ok(DeleteConfirmHarness {
        substrate,
        writer,
        publisher,
        delete_seen,
        gets,
        get_notifies,
    })
}

async fn wait_subscriber(publisher: &pod_reflector::PodEventPublisher) {
    const MAX_YIELDS: usize = 1_000;
    for _ in 0..MAX_YIELDS {
        if publisher.receiver_count() > 0 {
            tokio::task::yield_now().await;
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("reflector subscriber did not register within {MAX_YIELDS} yields");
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
async fn early_reflector_wakeup_near_deadline_clamps_get_and_does_not_stack_deadline_get()
-> TestResult {
    // Case 1: Wake up 500ms before the 3s deadline (>= 200ms RTT floor, < 2s fallback GET):
    // clamps early GET to 500ms and does not stack a second deadline GET.
    let pod_name = "space-sbx-near-deadline-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    for (wake_ms, replies, expected_outcome, expected_gets, expected_elapsed) in [
        (
            // Remaining = 500ms (< 2s): shortened early GET times out at deadline, so the single
            // full-budget 2s deadline GET still runs and observes 404.
            2500,
            vec![
                ScriptedGet::Hang,
                ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
            ],
            K8sBlockingDeleteOutcome::Deleted,
            2,
            Duration::from_secs(3),
        ),
        (
            // Remaining = 500ms: fast 404 on the shortened early GET returns immediately.
            2500,
            vec![ScriptedGet::Reply(
                StatusCode::NOT_FOUND,
                status_json(404, "NotFound"),
            )],
            K8sBlockingDeleteOutcome::Deleted,
            1,
            Duration::from_millis(2500),
        ),
        (
            // Remaining = 50ms (< 200ms RTT floor): skips early GET and issues only the deadline GET.
            2950,
            vec![ScriptedGet::Reply(
                StatusCode::NOT_FOUND,
                status_json(404, "NotFound"),
            )],
            K8sBlockingDeleteOutcome::Deleted,
            1,
            Duration::from_secs(3),
        ),
        (
            // Remaining = 2000ms (full 2s fallback budget): early GET times out right at deadline
            // and must not stack a second 2s deadline GET.
            1000,
            vec![ScriptedGet::Hang],
            K8sBlockingDeleteOutcome::TimedOut,
            1,
            Duration::from_secs(3),
        ),
    ] {
        let target = pod_with_uid(pod_name, expected_uid.as_str());
        let mut h = build_confirm_harness(
            vec![target.clone()],
            target.clone(),
            replies,
            Duration::from_secs(3),
        )?;
        let started = Instant::now();
        let del = h
            .substrate
            .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
        let drv = async {
            h.delete_seen.notified().await;
            wait_subscriber(&h.publisher).await;
            tokio::time::sleep(Duration::from_millis(wake_ms)).await;
            emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
        };
        let (outcome, ()) =
            tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(del, drv) })
                .await
                .expect("delete confirmation timed out");
        assert_eq!(outcome?, expected_outcome, "wake_ms={wake_ms}");
        assert_eq!(
            h.gets.load(Ordering::SeqCst),
            expected_gets,
            "wake_ms={wake_ms}"
        );
        assert_eq!(started.elapsed(), expected_elapsed, "wake_ms={wake_ms}");
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn inconclusive_early_get_retries_once_after_backoff_then_caps_to_deadline() -> TestResult {
    enum Case {
        Transient429Recovers,
        TransientTimeoutRecovers,
        Sustained429SleepsToDeadline,
        BackoffCrossesDeadlineStillRunsFinalGet,
    }
    for case in [
        Case::Transient429Recovers,
        Case::TransientTimeoutRecovers,
        Case::Sustained429SleepsToDeadline,
        Case::BackoffCrossesDeadlineStillRunsFinalGet,
    ] {
        let pod_name = "space-sbx-inconclusive-g1";
        let expected_uid = PodUid::parse("target-uid-1")?;
        let target = pod_with_uid(pod_name, expected_uid.as_str());
        let (timeout, replies, expected_outcome, expected_gets, max_elapsed, min_elapsed) =
            match case {
                Case::Transient429Recovers => (
                    Duration::from_secs(30),
                    vec![
                        ScriptedGet::Reply(
                            StatusCode::TOO_MANY_REQUESTS,
                            status_json(429, "TooManyRequests"),
                        ),
                        ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                    ],
                    K8sBlockingDeleteOutcome::Deleted,
                    2,
                    Duration::from_secs(2),
                    Duration::from_millis(500),
                ),
                Case::TransientTimeoutRecovers => (
                    Duration::from_secs(30),
                    vec![
                        ScriptedGet::Hang,
                        ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                    ],
                    K8sBlockingDeleteOutcome::Deleted,
                    2,
                    Duration::from_secs(4),
                    K8S_BLOCKING_DELETE_FALLBACK_GET_TIMEOUT + Duration::from_millis(500),
                ),
                Case::Sustained429SleepsToDeadline => (
                    Duration::from_secs(30),
                    vec![
                        ScriptedGet::Reply(
                            StatusCode::TOO_MANY_REQUESTS,
                            status_json(429, "TooManyRequests"),
                        ),
                        ScriptedGet::Reply(
                            StatusCode::TOO_MANY_REQUESTS,
                            status_json(429, "TooManyRequests"),
                        ),
                        ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                    ],
                    K8sBlockingDeleteOutcome::Deleted,
                    3,
                    Duration::from_secs(31),
                    Duration::from_secs(30),
                ),
                // Wake immediately with 3s remaining (>= 500ms backoff + 2s GET budget) so the
                // 429 enters retry backoff; advancing paused time past the 3s deadline during
                // backoff skips the retry (`return None`) while still running the final deadline GET.
                Case::BackoffCrossesDeadlineStillRunsFinalGet => (
                    Duration::from_secs(3),
                    vec![
                        ScriptedGet::Reply(
                            StatusCode::TOO_MANY_REQUESTS,
                            status_json(429, "TooManyRequests"),
                        ),
                        ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
                    ],
                    K8sBlockingDeleteOutcome::Deleted,
                    2,
                    Duration::from_secs(4),
                    Duration::from_secs(3),
                ),
            };
        let mut h = build_confirm_harness(vec![target.clone()], target.clone(), replies, timeout)?;
        let first_get = Arc::new(Notify::new());
        if matches!(case, Case::BackoffCrossesDeadlineStillRunsFinalGet) {
            *h.get_notifies.lock().expect("notifies") = vec![Arc::clone(&first_get)];
        }

        let started = Instant::now();
        let del = h
            .substrate
            .k8s_blocking_delete_sandbox_pod_if_uid(pod_name, &expected_uid);
        let drv = async {
            h.delete_seen.notified().await;
            wait_subscriber(&h.publisher).await;
            emit(&mut h.writer, &h.publisher, Event::Delete(target.into()));
            if matches!(case, Case::BackoffCrossesDeadlineStillRunsFinalGet) {
                first_get.notified().await;
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                tokio::time::advance(Duration::from_secs(3)).await;
            }
        };
        let (outcome, ()) =
            tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(del, drv) })
                .await
                .expect("delete confirmation timed out");
        assert_eq!(outcome?, expected_outcome);
        assert_eq!(h.gets.load(Ordering::SeqCst), expected_gets);
        let elapsed = started.elapsed();
        assert!(
            elapsed >= min_elapsed && elapsed <= max_elapsed,
            "elapsed {elapsed:?} outside [{min_elapsed:?}, {max_elapsed:?}]"
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn flapping_stale_uids_stop_at_early_get_cap_and_sleep_to_deadline() -> TestResult {
    let pod_name = "space-sbx-flap-g1";
    let expected_uid = PodUid::parse("target-uid-1")?;
    let target = pod_with_uid(pod_name, expected_uid.as_str());
    let target_val = serde_json::to_value(&target)?;
    let mut h = build_confirm_harness(
        vec![],
        target.clone(),
        vec![
            ScriptedGet::Reply(
                StatusCode::TOO_MANY_REQUESTS,
                status_json(429, "TooManyRequests"),
            ),
            ScriptedGet::Reply(StatusCode::OK, target_val.clone()),
            ScriptedGet::Reply(StatusCode::OK, target_val.clone()),
            ScriptedGet::Reply(StatusCode::OK, target_val),
            ScriptedGet::Reply(StatusCode::NOT_FOUND, status_json(404, "NotFound")),
        ],
        Duration::from_secs(30),
    )?;
    let notifies: Vec<Arc<Notify>> = (0..K8S_BLOCKING_DELETE_MAX_EARLY_GETS + 1)
        .map(|_| Arc::new(Notify::new()))
        .collect();
    *h.get_notifies.lock().expect("notifies") = notifies.clone();

    let started = Instant::now();
    let deadline = started + Duration::from_secs(30);
    let teardown_deadline = deadline + Duration::from_secs(30);
    let del = h.substrate.k8s_blocking_delete_sandbox_pod_until_detailed(
        pod_name,
        "suspend",
        Some((expected_uid.as_str(), None)),
        deadline,
        Some(teardown_deadline),
    );
    let drv = async {
        h.delete_seen.notified().await;
        for (idx, notify_idx) in [(0, 1), (1, 2)] {
            wait_subscriber(&h.publisher).await;
            let stale = pod_with_uid(pod_name, &format!("stale-uid-{idx}"));
            emit(&mut h.writer, &h.publisher, Event::Apply(stale.into()));
            notifies[notify_idx].notified().await;
        }
        notifies[3].notified().await;
        let extra = pod_with_uid(pod_name, "stale-uid-overflow");
        emit(&mut h.writer, &h.publisher, Event::Apply(extra.into()));
    };
    let (outcome, ()) =
        tokio::time::timeout(Duration::from_secs(90), async { tokio::join!(del, drv) })
            .await
            .expect("delete confirmation timed out");
    assert_eq!(outcome?.into_public(), K8sBlockingDeleteOutcome::Deleted);
    assert_eq!(
        h.gets.load(Ordering::SeqCst),
        K8S_BLOCKING_DELETE_MAX_EARLY_GETS + 2,
        "combined early GETs across both suspend windows must stop at K8S_BLOCKING_DELETE_MAX_EARLY_GETS before each window's deadline GET"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(60));
    Ok(())
}
