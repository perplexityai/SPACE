use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use axum::http::{Method, Request, Response, StatusCode};
use kube::client::Body;
use kube::runtime::watcher::Event;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;
use tower::service_fn;

use super::*;
use crate::test_fixtures::substrate_with_store_client_proxy_port_and_pod;

pub(super) fn pod_with_uid(name: &str, uid: &str) -> Pod {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": name, "namespace": "space", "uid": uid, "resourceVersion": "1" },
        "status": { "phase": "Running" }
    }))
    .expect("valid pod fixture")
}

pub(super) fn json_response(status: StatusCode, body: serde_json::Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).expect("json body")))
        .expect("http response")
}

pub(super) fn status_json(code: u16, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": reason, "code": code
    })
}

pub(super) enum ScriptedGet {
    Reply(StatusCode, serde_json::Value),
    Hang,
}

pub(super) struct DeleteHarness {
    pub(super) substrate: KubernetesSubstrate,
    pub(super) writer: sandbox_pod_view::SandboxPodWriter,
    pub(super) publisher: pod_reflector::PodEventPublisher,
    pub(super) delete_seen: Arc<Notify>,
    pub(super) gets: Arc<AtomicUsize>,
    pub(super) get_notifies: Arc<Mutex<Vec<Arc<Notify>>>>,
}

pub(super) fn build_harness(
    seeded: Vec<Pod>,
    delete_pod: Pod,
    get_replies: Vec<ScriptedGet>,
    blocking_delete_timeout: Duration,
) -> Result<DeleteHarness, Box<dyn std::error::Error + Send + Sync>> {
    let delete_seen = Arc::new(Notify::new());
    let gets = Arc::new(AtomicUsize::new(0));
    let get_notifies: Arc<Mutex<Vec<Arc<Notify>>>> = Arc::new(Mutex::new(Vec::new()));
    let queue = Arc::new(Mutex::new(get_replies));
    let (delete_seen_svc, gets_svc, get_notifies_svc) = (
        Arc::clone(&delete_seen),
        Arc::clone(&gets),
        Arc::clone(&get_notifies),
    );
    let svc = service_fn(move |req: Request<Body>| {
        let (delete_seen, gets, get_notifies, queue, delete_pod) = (
            Arc::clone(&delete_seen_svc),
            Arc::clone(&gets_svc),
            Arc::clone(&get_notifies_svc),
            Arc::clone(&queue),
            delete_pod.clone(),
        );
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
    Ok(DeleteHarness {
        substrate,
        writer,
        publisher,
        delete_seen,
        gets,
        get_notifies,
    })
}

pub(super) async fn wait_subscriber(publisher: &pod_reflector::PodEventPublisher) {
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

pub(super) fn emit(
    writer: &mut sandbox_pod_view::SandboxPodWriter,
    publisher: &pod_reflector::PodEventPublisher,
    ev: Event<SandboxPodView>,
) {
    writer.apply_watcher_event(&ev);
    publisher.record_watcher_event(&ev);
}
