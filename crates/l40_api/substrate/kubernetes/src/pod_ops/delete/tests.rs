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
use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_client_proxy_port_and_pod;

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
