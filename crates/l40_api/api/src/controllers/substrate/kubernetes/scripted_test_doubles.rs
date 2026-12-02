//! Scripted Kubernetes apiserver double for substrate tests.
//!
//! It answers each request from a test-supplied closure and records it. The
//! scripted node-api double is `pplx_space_node_api_sim::scripted_worker`.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use axum::http::{self, Method, StatusCode};
use http_body_util::BodyExt;
use hyper::body::{Bytes, Frame};
use kube::client::{Body as KubeBody, ClientBuilder};

use super::*;

pub(super) type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

// ── Scripted Kubernetes apiserver ───────────────────────────────────────────

#[derive(Debug, Clone)]
pub(crate) struct KubeRequest {
    pub(crate) method: Method,
    pub(crate) path: String,
    /// The query string, when the request has one.
    pub(crate) query: Option<String>,
    pub(crate) body: Option<serde_json::Value>,
}

pub(crate) enum KubeReply {
    Json(StatusCode, serde_json::Value),
    /// A watch that sends these `{"type": ..., "object": ...}` events, then
    /// ends.
    WatchEvents(Vec<serde_json::Value>),
    /// An HTTP 200 watch stream that stays open and yields newline-delimited
    /// watch frames as the test sends them, ending when the sender drops.
    WatchStream(tokio::sync::mpsc::UnboundedReceiver<serde_json::Value>),
    /// Never answer, for callers that bound the read with their own budget.
    Hang,
}

pub(crate) type KubeLog = Arc<Mutex<Vec<KubeRequest>>>;

/// A kube client whose every request is recorded and answered by `reply`.
pub(crate) fn scripted_kube_client(
    reply: impl Fn(&KubeRequest) -> KubeReply + Send + Sync + 'static,
) -> (Client, KubeLog) {
    scripted_kube_client_async(move |request| std::future::ready(reply(&request)))
}

/// [`scripted_kube_client`] for replies that must first observe or change
/// other test state, such as the database, at the moment a request arrives.
pub(crate) fn scripted_kube_client_async<F, Fut>(reply: F) -> (Client, KubeLog)
where
    F: Fn(KubeRequest) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = KubeReply> + Send + 'static,
{
    let log: KubeLog = Arc::default();
    let reply = Arc::new(reply);
    let service_log = Arc::clone(&log);
    let service = tower::service_fn(move |req: http::Request<KubeBody>| {
        let log = Arc::clone(&service_log);
        let reply = Arc::clone(&reply);
        async move {
            let method = req.method().clone();
            let path = req.uri().path().to_string();
            let query = req.uri().query().map(str::to_owned);
            let bytes = req.into_body().collect().await?.to_bytes();
            let body = (!bytes.is_empty())
                .then(|| serde_json::from_slice(&bytes))
                .transpose()?;
            let request = KubeRequest {
                method,
                path,
                query,
                body,
            };
            log.lock().unwrap().push(request.clone());
            let once_body = |bytes: Vec<u8>| {
                http_body_util::Full::new(Bytes::from(bytes))
                    .map_err(|never: Infallible| -> BoxError { match never {} })
                    .boxed_unsync()
            };
            match reply(request).await {
                KubeReply::Json(status, body) => Ok::<_, BoxError>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(once_body(serde_json::to_vec(&body)?))?,
                ),
                KubeReply::WatchEvents(events) => {
                    let mut lines = Vec::new();
                    for event in &events {
                        serde_json::to_writer(&mut lines, event)?;
                        lines.push(b'\n');
                    }
                    Ok(http::Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(once_body(lines))?)
                }
                KubeReply::WatchStream(rx) => {
                    let stream = futures_util::stream::unfold(rx, |mut rx| async move {
                        let event = rx.recv().await?;
                        let frame = serde_json::to_vec(&event)
                            .map(|mut line| {
                                line.push(b'\n');
                                Frame::data(Bytes::from(line))
                            })
                            .map_err(Into::<BoxError>::into);
                        Some((frame, rx))
                    });
                    Ok(http::Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(http_body_util::StreamBody::new(stream).boxed_unsync())?)
                }
                KubeReply::Hang => std::future::pending().await,
            }
        }
    });
    (ClientBuilder::new(service, "space").build(), log)
}

pub(crate) fn kube_status(code: StatusCode, reason: &str) -> KubeReply {
    KubeReply::Json(
        code,
        serde_json::json!({
            "kind": "Status",
            "apiVersion": "v1",
            "status": if code.is_success() { "Success" } else { "Failure" },
            "message": reason,
            "reason": reason,
            "code": code.as_u16(),
        }),
    )
}

pub(crate) fn pod_reply(pod: &Pod) -> KubeReply {
    KubeReply::Json(
        StatusCode::OK,
        serde_json::to_value(pod).expect("pod serializes"),
    )
}

pub(super) fn pod_path(pod_name: &str) -> String {
    format!("/api/v1/namespaces/space/pods/{pod_name}")
}

pub(super) fn requests_matching(log: &KubeLog, method: &Method) -> Vec<KubeRequest> {
    log.lock()
        .unwrap()
        .iter()
        .filter(|request| request.method == *method)
        .cloned()
        .collect()
}

/// Decoded `fieldSelector` values from a Kubernetes query string.
pub(crate) fn query_field_selectors(query: Option<&str>) -> Vec<String> {
    query
        .unwrap_or_default()
        .split('&')
        .filter(|pair| !pair.is_empty())
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_encoding::percent_decode_str(key).decode_utf8_lossy();
            (key == "fieldSelector").then(|| {
                percent_encoding::percent_decode_str(value)
                    .decode_utf8_lossy()
                    .into_owned()
            })
        })
        .collect()
}
