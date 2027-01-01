//! The files routes against a scripted lifecycle API and sandbox runtime.
//! Every expected answer is the one the API's own route gives; the rows of
//! [`each_failure_answers_as_the_api_answers_it`] say where it comes from.

mod activation_connection;
mod drain;
mod fakes;
mod mutations;
mod proxy;
mod stale_connection;
mod transport_failure;
mod write;

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, Request, StatusCode, header},
    response::Response,
};
use fakes::{Answer, FakeApi, FakeWorker, ROUTE_TOKEN, Reply, WorkerRequest};
use http_body_util::BodyExt as _;
use pplx_space_node_api_client::proto::{
    NativeFileOperation, NativeHttpHeader, NativeHttpResponse,
};
use pplx_space_public_api::{PublicErrorEnvelope, PublicSandboxId};
use pplx_space_sbx_mgr_client::operations::{FileChunk, FileInfo, StatResponse};
use serde_json::{Value, json};
use tonic::Status;

use super::{NativeFileAccessClient, NativeFiles};
use crate::DataPlaneState;

const CLIENT_KEY: &str = "Bearer client-key";

/// The fakes listen on plain TCP, and the data plane authenticates its calls
/// with the static internal token.
fn test_process() -> bool {
    pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("test-token")),
        ),
    ])
}

struct Harness {
    state: DataPlaneState,
    api: FakeApi,
    worker: FakeWorker,
}

impl Harness {
    async fn start() -> Self {
        Self::start_with(None).await
    }

    /// With the data plane's Native upload admission set to
    /// `upload_admission`.
    async fn start_with(upload_admission: Option<crate::NativeUploadAdmissionConfig>) -> Self {
        let (worker, worker_addr) = FakeWorker::start().await;
        Self::build(worker, worker_addr, upload_admission).await
    }

    /// One whose API grants `runtime` as the sandbox's runtime: a proxy in
    /// front of `worker`, or a runtime of its own that misbehaves.
    async fn with_runtime(worker: FakeWorker, runtime: std::net::SocketAddr) -> Self {
        Self::build(worker, runtime, None).await
    }

    async fn build(
        worker: FakeWorker,
        runtime: std::net::SocketAddr,
        upload_admission: Option<crate::NativeUploadAdmissionConfig>,
    ) -> Self {
        let (api, api_addr) = FakeApi::start(runtime).await;
        let mut state = crate::tests::test_data_plane_state().await;
        let channel = tonic::transport::Endpoint::from_shared(format!("http://{api_addr}"))
            .unwrap()
            .connect_lazy();
        state.native_files = Some(Arc::new(NativeFiles::new(
            NativeFileAccessClient::new(channel),
            upload_admission.as_ref(),
        )));
        Self { state, api, worker }
    }

    fn path(&self, action: &str) -> String {
        format!(
            "/v1/sandboxes/{}/files:{action}",
            PublicSandboxId::from(self.api.sandbox_id)
        )
    }

    fn post(&self, action: &str, body: Value) -> Request<Body> {
        Request::post(self.path(action))
            .header(header::AUTHORIZATION, CLIENT_KEY)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    /// A POST under `Idempotency-Key: key`.
    fn post_keyed(&self, action: &str, key: &str, body: Value) -> Request<Body> {
        self.post_keyed_json(action, key, body.to_string())
    }

    /// A POST under `Idempotency-Key: key` of JSON already serialized.
    fn post_keyed_json(&self, action: &str, key: &str, json: String) -> Request<Body> {
        Request::post(self.path(action))
            .header(header::AUTHORIZATION, CLIENT_KEY)
            .header(header::CONTENT_TYPE, "application/json")
            .header("idempotency-key", key)
            .body(Body::from(json))
            .unwrap()
    }

    async fn send(&self, request: Request<Body>) -> Response {
        tower::ServiceExt::oneshot(crate::router(self.state.clone()), request)
            .await
            .unwrap()
    }
}

async fn read_body(response: Response) -> (StatusCode, HeaderMap, Bytes) {
    let (parts, body) = response.into_parts();
    (
        parts.status,
        parts.headers,
        body.collect().await.unwrap().to_bytes(),
    )
}

fn file_info(path: &str, size_bytes: u64) -> FileInfo {
    FileInfo {
        path: path.to_owned(),
        file_type: pplx_space_sbx_mgr_client::proto::SpacedFileType::File as i32,
        size_bytes,
        mode: 0o644,
        ..FileInfo::default()
    }
}

/// The answer the API gives for `info`: its public shape, as JSON.
fn public_entry(info: FileInfo) -> Value {
    serde_json::to_value(pplx_space_native_files::public_file_info(info)).unwrap()
}

// A resolved stat is forwarded as one and takes only a resolved answer: a
// runtime that predates resolution describes the link, which must not read
// as the target.
#[tokio::test]
async fn a_resolved_stat_takes_only_a_resolved_answer() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    let target = file_info("/workspace/real.txt", 5);
    for resolved in [true, false] {
        harness.worker.reply(Reply::Stat(Ok(StatResponse {
            resolved,
            info: Some(target.clone()),
        })));
        let (status, _, body) = read_body(
            harness
                .send(harness.post("stat", json!({"path": "/workspace/link", "resolve": true})))
                .await,
        )
        .await;
        let body = serde_json::from_slice::<Value>(&body).unwrap();
        if resolved {
            assert_eq!(status, StatusCode::OK);
            let entry = public_entry(target.clone());
            assert_eq!(body, json!({ "entry": entry, "resolved": true }));
        } else {
            assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
        }
    }
    for call in harness.worker.calls() {
        match call.request {
            WorkerRequest::Stat(request) => assert!(request.operation.unwrap().resolve),
            other => panic!("expected a stat, got {other:?}"),
        }
    }
}

// A walk answers with its entries and the summary that completes it, within
// the entries one answer may carry. A walk cut off before its summary is no
// answer, and a runtime without the walk is a failed precondition.
#[tokio::test]
async fn a_walk_answers_only_when_it_completed() {
    use pplx_space_sbx_mgr_client::operations::{WalkEvent, WalkSummary, walk_event::Event};

    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    let entry = file_info("/workspace/src/main.rs", 5);
    let event = |event| Ok(WalkEvent { event: Some(event) });
    let summary = Event::Summary(WalkSummary {
        truncated: true,
        scanned: 7,
        unreadable: 1,
    });
    let walk = || {
        harness.post(
            "walk",
            json!({
                "path": "/workspace",
                "include_globs": ["**/*.rs"],
                "exclude_globs": ["target"],
                "types": ["file"],
                "max_results": 50_000,
            }),
        )
    };
    for (events, expected) in [
        (
            Some(vec![event(Event::Entry(entry.clone())), event(summary)]),
            StatusCode::OK,
        ),
        (
            Some(vec![event(Event::Entry(entry.clone()))]),
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
        (None, StatusCode::PRECONDITION_FAILED),
    ] {
        if let Some(events) = events {
            harness.worker.reply(Reply::Walk(Ok(events)));
        }
        let (status, _, body) = read_body(harness.send(walk()).await).await;
        let body = serde_json::from_slice::<Value>(&body).unwrap();
        assert_eq!(status, expected, "{body}");
        if status == StatusCode::OK {
            assert_eq!(
                body,
                json!({
                    "entries": [public_entry(entry.clone())],
                    "truncated": true,
                    "scanned": 7,
                    "unreadable": 1,
                })
            );
        }
    }
    let calls = harness.worker.calls();
    let WorkerRequest::Walk(request) = &calls[0].request else {
        panic!("expected a walk, got {:?}", calls[0].request);
    };
    let asked = request.operation.as_ref().unwrap();
    assert_eq!(asked.root, "/workspace");
    assert_eq!(asked.include_globs, ["**/*.rs"]);
    assert_eq!(asked.exclude_globs, ["target"]);
    assert_eq!(asked.types, [entry.file_type]);
    assert_eq!(asked.max_results, Some(10_000));
}

#[tokio::test]
async fn reads_answer_through_the_granted_route_in_the_apis_shapes() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    let a = file_info("/workspace/a.txt", 5);
    let b = file_info("/workspace/b.txt", 7);
    harness.worker.reply(Reply::Stat(Ok(StatResponse {
        resolved: false,
        info: Some(a.clone()),
    })));
    harness
        .worker
        .reply(Reply::List(Ok(vec![Ok(a.clone()), Ok(b.clone())])));
    harness.worker.reply(Reply::Read(Ok(vec![
        Ok(FileChunk {
            data: Bytes::from_static(b"hel"),
        }),
        Ok(FileChunk {
            data: Bytes::from_static(b"lo"),
        }),
    ])));

    let (status, headers, body) = read_body(
        harness
            .send(harness.post(
                "stat",
                json!({"path": "/workspace/a.txt", "user": "sandbox"}),
            ))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "entry": public_entry(a.clone()) })
    );
    let stat_request_id = headers
        .get("x-request-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();

    let (status, _, body) = read_body(
        harness
            .send(harness.post("list", json!({"path": "/workspace", "depth": 2})))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "entries": [public_entry(a), public_entry(b)] })
    );

    let (status, headers, body) = read_body(
        harness
            .send(harness.post(
                "read",
                json!({"path": "/workspace/a.txt", "offset": 1, "length": 4}),
            ))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_TYPE], "application/octet-stream");
    assert_eq!(body.as_ref(), b"hello");

    // Each call went to the granted runtime, for the sandbox the grant
    // names, with its route token.
    let calls = harness.worker.calls();
    assert_eq!(calls.len(), 3);
    for call in &calls {
        assert_eq!(call.route_token.as_deref(), Some(ROUTE_TOKEN));
    }
    let sandbox_id = harness.api.sandbox_id.to_string();
    match &calls[0].request {
        WorkerRequest::Stat(request) => {
            assert_eq!(request.sandbox_id, sandbox_id);
            let operation = request.operation.as_ref().unwrap();
            assert_eq!(operation.path, "/workspace/a.txt");
            assert_eq!(operation.user.as_deref(), Some("sandbox"));
        }
        other => panic!("expected a stat, got {other:?}"),
    }
    match &calls[1].request {
        WorkerRequest::List(request) => {
            assert_eq!(request.sandbox_id, sandbox_id);
            assert_eq!(request.operation.as_ref().unwrap().depth, Some(2));
        }
        other => panic!("expected a list, got {other:?}"),
    }
    match &calls[2].request {
        WorkerRequest::Read(request) => {
            assert_eq!(request.sandbox_id, sandbox_id);
            let operation = request.operation.as_ref().unwrap();
            assert_eq!((operation.offset, operation.length), (1, Some(4)));
        }
        other => panic!("expected a read, got {other:?}"),
    }

    // The API was asked once for each request, to prepare it, which
    // authorizes it too: about the operation, the path's sandbox segment and
    // the client's headers, with the request id the client is answered with.
    let access = harness.api.calls();
    let asked: Vec<_> = access
        .iter()
        .map(|call| (call.rpc, call.request.operation))
        .collect();
    let (stat, list, read) = (
        NativeFileOperation::Stat as i32,
        NativeFileOperation::List as i32,
        NativeFileOperation::Read as i32,
    );
    assert_eq!(
        asked,
        [("prepare", stat), ("prepare", list), ("prepare", read)]
    );
    for call in &access {
        assert_eq!(
            call.request.sandbox_id,
            PublicSandboxId::from(harness.api.sandbox_id).to_string()
        );
        assert_eq!(call.header("authorization"), Some(CLIENT_KEY.as_bytes()));
        assert_eq!(call.bearer.as_deref(), Some("Bearer test-token"));
        assert_eq!(call.fingerprint, None);
    }
    assert_eq!(access[0].request.request_id, stat_request_id);
}

#[tokio::test]
async fn a_small_body_is_checked_before_the_api_is_asked_and_its_refusal_still_comes_first() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    let unauthorized = br#"{"code":"unauthorized","message":"invalid API key","request_id":"req_1","retryable":false,"details":[]}"#;
    let not_json = || {
        Request::post(harness.path("stat"))
            .header(header::AUTHORIZATION, CLIENT_KEY)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{"))
            .unwrap()
    };

    // A body that fails its checks is not answered until the API has
    // authorized the request: its refusal is the answer, as on the API's
    // route, where credentials are checked before the body is read.
    harness.api.authorize(Answer::Refuse(rendered(
        401,
        &[("content-type", "application/json")],
        unauthorized,
    )));
    let (status, _, body) = read_body(harness.send(not_json()).await).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body.as_ref(), unauthorized);

    // Authorized, the check's own refusal is the answer, and nothing is
    // prepared.
    assert_eq!(
        harness.send(not_json()).await.status(),
        StatusCode::BAD_REQUEST
    );
    let asked: Vec<_> = harness.api.calls().iter().map(|call| call.rpc).collect();
    assert_eq!(asked, ["authorize", "authorize"]);

    // A body that passes them is only prepared, and a refusal of its
    // credentials there is answered as the API rendered it.
    harness.api.prepare(Answer::Refuse(rendered(
        401,
        &[("content-type", "application/json")],
        unauthorized,
    )));
    let (status, _, body) = read_body(harness.send(stat(&harness)).await).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body.as_ref(), unauthorized);
    let asked: Vec<_> = harness.api.calls().iter().map(|call| call.rpc).collect();
    assert_eq!(asked, ["authorize", "authorize", "prepare"]);
    assert!(harness.worker.calls().is_empty());
}

#[tokio::test]
async fn a_body_too_large_to_check_first_is_authorized_before_it_is_read() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    let unauthorized = br#"{"code":"unauthorized","message":"invalid API key","request_id":"req_1","retryable":false,"details":[]}"#;
    let stat_body = json!({"path": "/workspace/a.txt"}).to_string();
    // Valid, and one byte over the bound once padded.
    let mut padded = stat_body.clone();
    padded.insert_str(1, &" ".repeat(16 * 1024 + 1 - padded.len()));
    // Each body declares its exact size, as one with a `Content-Length` does:
    // one past the bound, and one within it from a client that waits for
    // `100 Continue` before it sends it.
    let request = |body: &str, waits_to_send: bool, read: &Arc<AtomicBool>| {
        let mut request = Request::post(harness.path("stat"))
            .header(header::AUTHORIZATION, CLIENT_KEY)
            .header(header::CONTENT_TYPE, "application/json");
        if waits_to_send {
            request = request.header(header::EXPECT, "100-continue");
        }
        request.body(sized_watched_body(body, read)).unwrap()
    };
    for (body, waits_to_send) in [(padded.as_str(), false), (stat_body.as_str(), true)] {
        // Refused from its headers, before anything read its body.
        harness.api.authorize(Answer::Refuse(rendered(
            401,
            &[("content-type", "application/json")],
            unauthorized,
        )));
        let read = Arc::new(AtomicBool::new(false));
        let response = harness.send(request(body, waits_to_send, &read)).await;
        assert_eq!(
            response.status(),
            StatusCode::UNAUTHORIZED,
            "{waits_to_send}"
        );
        assert!(!read.load(Ordering::SeqCst), "{waits_to_send}");

        // Authorized, it is read and answered.
        harness.worker.reply(Reply::Stat(Ok(StatResponse {
            resolved: false,
            info: Some(file_info("/workspace/a.txt", 5)),
        })));
        let read = Arc::new(AtomicBool::new(false));
        let response = harness.send(request(body, waits_to_send, &read)).await;
        assert_eq!(response.status(), StatusCode::OK, "{waits_to_send}");
        assert!(read.load(Ordering::SeqCst), "{waits_to_send}");
    }
    let asked: Vec<_> = harness.api.calls().iter().map(|call| call.rpc).collect();
    assert_eq!(
        asked,
        [
            "authorize",
            "authorize",
            "prepare",
            "authorize",
            "authorize",
            "prepare"
        ]
    );
}

#[tokio::test]
async fn a_small_body_that_stalls_is_authorized_from_its_headers_before_the_rest_is_awaited() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    let unauthorized = br#"{"code":"unauthorized","message":"invalid API key","request_id":"req_1","retryable":false,"details":[]}"#;
    let request = |body: Body| {
        Request::post(harness.path("stat"))
            .header(header::AUTHORIZATION, CLIENT_KEY)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .unwrap()
    };
    let asked = || -> Vec<_> { harness.api.calls().iter().map(|call| call.rpc).collect() };
    // Well past the deadline for the rest of a small body, and well short of
    // forever, which is how long a request waits for a body that never ends.
    fn promptly<F: Future>(response: F) -> tokio::time::Timeout<F> {
        tokio::time::timeout(std::time::Duration::from_secs(5), response)
    }
    let stat_body = json!({"path": "/workspace/a.txt"}).to_string();
    let (first, rest) = stat_body.split_at(1);

    // Refused: the client gets the API's refusal while it still withholds
    // the rest of its body, and nothing is prepared or called.
    harness.api.authorize(Answer::Refuse(rendered(
        401,
        &[("content-type", "application/json")],
        unauthorized,
    )));
    let (body, sender) = stalled_body(first, stat_body.len());
    let response = promptly(harness.send(request(body)))
        .await
        .expect("refused before the rest of the body is sent");
    let (status, _, body) = read_body(response).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body.as_ref(), unauthorized);
    drop(sender);
    assert_eq!(asked(), ["authorize"]);
    assert!(harness.worker.calls().is_empty());

    // Authorized, it is answered once the rest arrives, from all of it.
    let a = file_info("/workspace/a.txt", 5);
    harness.worker.reply(Reply::Stat(Ok(StatResponse {
        resolved: false,
        info: Some(a.clone()),
    })));
    let (body, sender) = stalled_body(first, stat_body.len());
    let finish = async {
        while asked().len() < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        sender
            .send(Bytes::copy_from_slice(rest.as_bytes()))
            .unwrap();
        drop(sender);
    };
    let (response, ()) = promptly(async { tokio::join!(harness.send(request(body)), finish) })
        .await
        .unwrap();
    let (status, _, body) = read_body(response).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({ "entry": public_entry(a) })
    );
    assert_eq!(asked(), ["authorize", "authorize", "prepare"]);
    assert_eq!(harness.worker.calls().len(), 1);

    // Authorized, a body whose rest fails its checks is refused for them,
    // and nothing is prepared.
    let malformed = r#"{"path": 1}"#;
    let (first, rest) = malformed.split_at(1);
    let (body, sender) = stalled_body(first, malformed.len());
    let finish = async {
        while asked().len() < 4 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        sender
            .send(Bytes::copy_from_slice(rest.as_bytes()))
            .unwrap();
        drop(sender);
    };
    let (response, ()) = promptly(async { tokio::join!(harness.send(request(body)), finish) })
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(asked(), ["authorize", "authorize", "prepare", "authorize"]);
    assert_eq!(harness.worker.calls().len(), 1);
}

/// A body that declares its exact size, `len`, sends `first`, and then
/// sends what the returned sender sends until it is dropped.
fn stalled_body(first: &str, len: usize) -> (Body, tokio::sync::mpsc::UnboundedSender<Bytes>) {
    struct Stalled {
        chunks: tokio::sync::mpsc::UnboundedReceiver<Bytes>,
        len: u64,
    }
    impl http_body::Body for Stalled {
        type Data = Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
            self.chunks
                .poll_recv(cx)
                .map(|chunk| chunk.map(|chunk| Ok(http_body::Frame::data(chunk))))
        }

        fn size_hint(&self) -> http_body::SizeHint {
            http_body::SizeHint::with_exact(self.len)
        }
    }
    let (sender, chunks) = tokio::sync::mpsc::unbounded_channel();
    sender
        .send(Bytes::copy_from_slice(first.as_bytes()))
        .unwrap();
    let body = Body::new(Stalled {
        chunks,
        len: len as u64,
    });
    (body, sender)
}

/// `bytes` as a body that declares its exact size and records whether
/// anything read it.
fn sized_watched_body(bytes: &str, read: &Arc<AtomicBool>) -> Body {
    struct SizedWatched {
        bytes: Option<Bytes>,
        len: u64,
        read: Arc<AtomicBool>,
    }
    impl http_body::Body for SizedWatched {
        type Data = Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
            self.read.store(true, Ordering::SeqCst);
            std::task::Poll::Ready(
                self.bytes
                    .take()
                    .map(|bytes| Ok(http_body::Frame::data(bytes))),
            )
        }

        fn size_hint(&self) -> http_body::SizeHint {
            http_body::SizeHint::with_exact(self.len)
        }
    }
    let bytes = Bytes::copy_from_slice(bytes.as_bytes());
    Body::new(SizedWatched {
        len: bytes.len() as u64,
        bytes: Some(bytes),
        read: Arc::clone(read),
    })
}

/// A body that records whether anything read it.
fn watched_body(read: &Arc<AtomicBool>) -> Body {
    let read = Arc::clone(read);
    Body::from_stream(futures_util::stream::once(async move {
        read.store(true, Ordering::SeqCst);
        Ok::<_, std::convert::Infallible>(Bytes::from_static(b"{\"path\": \"/a\"}"))
    }))
}

fn rendered(status: u16, headers: &[(&str, &str)], body: &[u8]) -> NativeHttpResponse {
    NativeHttpResponse {
        status: status.into(),
        headers: headers
            .iter()
            .map(|(name, value)| NativeHttpHeader {
                name: (*name).to_owned(),
                value: value.as_bytes().to_vec(),
            })
            .collect(),
        body: body.to_vec(),
    }
}

#[tokio::test]
async fn a_refused_request_is_answered_as_the_api_rendered_it() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    let unauthorized = br#"{"code":"unauthorized","message":"invalid API key","request_id":"req_1","retryable":false,"details":[]}"#;
    harness.api.authorize(Answer::Refuse(rendered(
        401,
        &[
            ("content-type", "application/json"),
            ("content-length", "9999"),
            ("x-request-id", "req_1"),
            ("www-authenticate", "Bearer"),
        ],
        unauthorized,
    )));
    let read = Arc::new(AtomicBool::new(false));
    let request = Request::post(harness.path("stat"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-request-id", "req_1")
        .body(watched_body(&read))
        .unwrap();
    let (status, headers, body) = read_body(harness.send(request).await).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body.as_ref(), unauthorized);
    assert_eq!(headers[header::WWW_AUTHENTICATE], "Bearer");
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    // The client's request id, which the API was asked with and rendered.
    assert_eq!(headers["x-request-id"], "req_1");
    assert_eq!(harness.api.calls()[0].request.request_id, "req_1");
    // Refused from its headers alone: its body was never read, and nothing
    // was prepared or sent to the sandbox.
    assert!(!read.load(Ordering::SeqCst));
    assert_eq!(harness.api.calls().len(), 1);
    assert!(harness.worker.calls().is_empty());

    // The API refuses a request before the route says it takes only POST,
    // so a wrong method without credentials is still a 401.
    harness.api.authorize(Answer::Refuse(rendered(
        401,
        &[("content-type", "application/json")],
        unauthorized,
    )));
    let request = Request::get(harness.path("stat"))
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        harness.send(request).await.status(),
        StatusCode::UNAUTHORIZED
    );

    // Preparation's refusal, after the body was checked, is answered the
    // same way, and the sandbox is not called.
    let conflict = br#"{"code":"conflict","message":"sandbox is suspended, not running","request_id":"req_2","retryable":false,"details":[]}"#;
    harness.api.prepare(Answer::Refuse(rendered(
        409,
        &[("content-type", "application/json"), ("retry-after", "3")],
        conflict,
    )));
    let (status, headers, body) = read_body(
        harness
            .send(harness.post("stat", json!({"path": "/workspace"})))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body.as_ref(), conflict);
    assert_eq!(headers[header::RETRY_AFTER], "3");
    assert!(harness.worker.calls().is_empty());
}

#[tokio::test]
async fn the_routes_are_mounted_only_when_served() {
    if !test_process() {
        return;
    }
    let mut harness = Harness::start().await;
    let served = harness
        .send(harness.post("stat", json!({"path": "/workspace"})))
        .await;
    assert!(served.headers().contains_key("x-request-id"));
    assert_eq!(harness.api.calls().len(), 1);

    harness.state.native_files = None;
    let unmounted = harness
        .send(harness.post("stat", json!({"path": "/workspace"})))
        .await;
    // The request reaches the data plane's other routes, which answer it
    // as no Native route.
    assert!(!unmounted.headers().contains_key("x-request-id"));
    assert_eq!(harness.api.calls().len(), 1);
}

/// What the API's route answers for one failure.
struct Expected {
    status: u16,
    code: &'static str,
    message: &'static str,
    retryable: bool,
    retry_after: Option<&'static str>,
    details: Value,
}

const fn invalid(status: u16, message: &'static str) -> Expected {
    Expected {
        status,
        code: "invalid_request",
        message,
        retryable: false,
        retry_after: None,
        details: Value::Null,
    }
}

const fn answered(
    status: u16,
    code: &'static str,
    message: &'static str,
    retryable: bool,
) -> Expected {
    Expected {
        status,
        code,
        message,
        retryable,
        retry_after: None,
        details: Value::Null,
    }
}

/// One failure the API's route answers, and the request that meets it.
struct Row {
    name: &'static str,
    request: fn(&Harness) -> Request<Body>,
    reply: Option<fn() -> Reply>,
    expected: Expected,
    allow: Option<&'static str>,
}

/// The rows' worker failures. Statuses are not `Clone` with their metadata
/// kept, so each is built when its row is sent.
fn failed_stat(status: Status) -> Reply {
    Reply::Stat(Err(status))
}

fn guest_missing() -> Reply {
    failed_stat(pplx_space_rpc_status_protocol::mark_guest_path_not_found(
        Status::not_found("no such file or directory"),
    ))
}

fn storage_full() -> Reply {
    let mut status = Status::resource_exhausted("No space left on device (os error 28)");
    status.metadata_mut().insert(
        pplx_space_guest_process::status::ERROR_REASON_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(
            pplx_space_guest_process::status::GUEST_STORAGE_FULL,
        ),
    );
    failed_stat(status)
}

fn refused(code: tonic::Code) -> Reply {
    failed_stat(pplx_space_common_grpc::refused_before_start(
        Status::new(code, "too many concurrent filesystem file operations"),
        std::time::Duration::from_millis(1500),
    ))
}

fn stat(harness: &Harness) -> Request<Body> {
    harness.post("stat", json!({"path": "/workspace/a.txt"}))
}

/// Each class of failure the API's files routes answer, with the API's answer
/// for it: the request checks are `files.rs`'s, the router's rejections are
/// normalized by `normalize_public_error_response`, and the sandbox failures
/// are `files/tests.rs`'s mapping (`controller_error` over
/// `ControllerError::from(Status)`).
#[tokio::test]
async fn each_failure_answers_as_the_api_answers_it() {
    if !test_process() {
        return;
    }
    let rows = [
        Row {
            name: "body is not JSON",
            request: |harness| {
                Request::post(harness.path("stat"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{"))
                    .unwrap()
            },
            reply: None,
            expected: invalid(
                400,
                "request body is not valid JSON: EOF while parsing an object at line 1 column 1",
            ),
            allow: None,
        },
        Row {
            name: "body says it is not JSON",
            request: |harness| {
                Request::post(harness.path("stat"))
                    .body(Body::from(r#"{"path": "/a"}"#))
                    .unwrap()
            },
            reply: None,
            expected: invalid(415, "Content-Type must be application/json"),
            allow: None,
        },
        Row {
            name: "body misses a field",
            request: |harness| harness.post("stat", json!({})),
            reply: None,
            expected: invalid(
                422,
                "invalid request body: missing field `path` at line 1 column 2",
            ),
            allow: None,
        },
        Row {
            name: "body has a field of the wrong type",
            request: |harness| harness.post("stat", json!({"path": 5})),
            reply: None,
            expected: Expected {
                details: json!([{"key": "field", "value": "path"}]),
                ..invalid(
                    422,
                    "invalid request body: path: invalid type: integer `5`, expected a string at line 1 column 9",
                )
            },
            allow: None,
        },
        Row {
            name: "body over the 2 MiB default",
            request: |harness| harness.post("stat", json!({ "path": "a".repeat(2 * 1024 * 1024) })),
            reply: None,
            expected: invalid(413, "request body is too large"),
            allow: None,
        },
        Row {
            name: "another method",
            request: |harness| {
                Request::get(harness.path("stat"))
                    .body(Body::empty())
                    .unwrap()
            },
            reply: None,
            expected: invalid(405, "invalid request"),
            allow: Some("POST"),
        },
        Row {
            name: "path with a control character",
            request: |harness| harness.post("stat", json!({"path": "/tmp/\nfile"})),
            reply: None,
            expected: invalid(400, "guest path must be bounded and control-free"),
            allow: None,
        },
        Row {
            name: "list depth 0",
            request: |harness| harness.post("list", json!({"path": "/", "depth": 0})),
            reply: None,
            expected: invalid(400, "depth must be at least 1"),
            allow: None,
        },
        Row {
            name: "read of no bytes",
            request: |harness| harness.post("read", json!({"path": "/a", "length": 0})),
            reply: None,
            expected: invalid(400, "file read length must be at least 1 byte"),
            allow: None,
        },
        Row {
            name: "read above 16 MiB",
            request: |harness| {
                harness.post(
                    "read",
                    json!({"path": "/a", "length": 16 * 1024 * 1024 + 1}),
                )
            },
            reply: None,
            expected: invalid(400, "file read length exceeds the control-plane API limit"),
            allow: None,
        },
        Row {
            name: "guest reports the path missing",
            request: stat,
            reply: Some(guest_missing),
            expected: Expected {
                details: json!([{"key": "resource", "value": "path"}]),
                ..answered(404, "not_found", "no such file or directory", false)
            },
            allow: None,
        },
        Row {
            name: "worker not found",
            request: stat,
            reply: Some(|| failed_stat(Status::not_found("sandbox not on this node"))),
            expected: answered(404, "not_found", "sandbox not on this node", false),
            allow: None,
        },
        Row {
            name: "guest storage full",
            request: stat,
            reply: Some(storage_full),
            expected: answered(
                412,
                "failed_precondition",
                "sandbox storage is full: No space left on device (os error 28)",
                false,
            ),
            allow: None,
        },
        Row {
            name: "refused before start, over capacity",
            request: stat,
            reply: Some(|| refused(tonic::Code::ResourceExhausted)),
            expected: Expected {
                retry_after: Some("2"),
                ..answered(
                    429,
                    "rate_limited",
                    "too many concurrent filesystem file operations",
                    true,
                )
            },
            allow: None,
        },
        Row {
            name: "refused before start, unavailable",
            request: stat,
            reply: Some(|| refused(tonic::Code::Unavailable)),
            expected: Expected {
                retry_after: Some("2"),
                ..answered(
                    503,
                    "service_unavailable",
                    "too many concurrent filesystem file operations",
                    true,
                )
            },
            allow: None,
        },
        Row {
            name: "worker unavailable",
            request: stat,
            reply: Some(|| failed_stat(Status::unavailable("worker restarting"))),
            expected: answered(503, "service_unavailable", "worker restarting", true),
            allow: None,
        },
        Row {
            name: "worker deadline",
            request: stat,
            reply: Some(|| failed_stat(Status::deadline_exceeded("request deadline exceeded"))),
            expected: answered(
                503,
                "service_unavailable",
                "sandbox did not answer in time",
                true,
            ),
            allow: None,
        },
        Row {
            name: "worker cancelled",
            request: stat,
            reply: Some(|| failed_stat(Status::cancelled("cancelled"))),
            expected: answered(
                503,
                "service_unavailable",
                "sandbox did not answer in time",
                true,
            ),
            allow: None,
        },
        Row {
            name: "worker internal",
            request: stat,
            reply: Some(|| failed_stat(Status::internal("guest failed"))),
            expected: answered(500, "internal", "internal server error", true),
            allow: None,
        },
        Row {
            name: "worker unimplemented",
            request: stat,
            reply: Some(|| failed_stat(Status::unimplemented("old guest"))),
            expected: answered(500, "internal", "internal server error", true),
            allow: None,
        },
        Row {
            name: "worker unauthenticated",
            request: stat,
            reply: Some(|| failed_stat(Status::unauthenticated("bad token"))),
            expected: answered(500, "internal", "internal server error", true),
            allow: None,
        },
        Row {
            name: "worker permission denied",
            request: stat,
            reply: Some(|| failed_stat(Status::permission_denied("not yours"))),
            expected: answered(403, "forbidden", "not yours", false),
            allow: None,
        },
        Row {
            name: "worker invalid argument",
            request: stat,
            reply: Some(|| failed_stat(Status::invalid_argument("not a directory"))),
            expected: invalid(400, "not a directory"),
            allow: None,
        },
        Row {
            name: "worker out of range",
            request: stat,
            reply: Some(|| failed_stat(Status::out_of_range("past the end"))),
            expected: invalid(400, "past the end"),
            allow: None,
        },
        Row {
            name: "worker failed precondition",
            request: stat,
            reply: Some(|| failed_stat(Status::failed_precondition("is a directory"))),
            expected: answered(412, "failed_precondition", "is a directory", false),
            allow: None,
        },
        Row {
            name: "worker already exists",
            request: stat,
            reply: Some(|| failed_stat(Status::already_exists("exists"))),
            expected: answered(409, "conflict", "exists", false),
            allow: None,
        },
        Row {
            name: "worker aborted",
            request: stat,
            reply: Some(|| failed_stat(Status::aborted("raced"))),
            expected: answered(409, "conflict", "raced", false),
            allow: None,
        },
        Row {
            name: "stat answer without an entry",
            request: stat,
            reply: Some(|| {
                Reply::Stat(Ok(StatResponse {
                    info: None,
                    resolved: false,
                }))
            }),
            expected: answered(500, "internal", "internal server error", true),
            allow: None,
        },
        Row {
            name: "list past 10 000 entries",
            request: |harness| harness.post("list", json!({"path": "/"})),
            reply: Some(|| {
                Reply::List(Ok((0..=10_000)
                    .map(|index| Ok(file_info(&format!("/f{index}"), 0)))
                    .collect()))
            }),
            expected: invalid(
                400,
                "file list returned too many entries; use a smaller depth",
            ),
            allow: None,
        },
        Row {
            name: "mutation without its key",
            request: |harness| harness.post("mkdir", json!({"path": "/d"})),
            reply: None,
            expected: invalid(400, "Idempotency-Key header is required"),
            allow: None,
        },
        Row {
            name: "key checked after the body",
            request: |harness| harness.post("rename", json!({"old_path": "/a"})),
            reply: None,
            expected: invalid(
                422,
                "invalid request body: missing field `new_path` at line 1 column 17",
            ),
            allow: None,
        },
        Row {
            name: "key with a byte outside ASCII",
            request: |harness| {
                Request::post(harness.path("remove"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(
                        "idempotency-key",
                        axum::http::HeaderValue::from_bytes(b"k\xff").unwrap(),
                    )
                    .body(Body::from(r#"{"path": "/r"}"#))
                    .unwrap()
            },
            reply: None,
            expected: invalid(
                400,
                "Idempotency-Key must contain only printable ASCII characters, spaces and tabs",
            ),
            allow: None,
        },
        Row {
            name: "tracking enable that disables",
            request: |harness| harness.post_keyed("changes_enable", "k", json!({"enabled": false})),
            reply: None,
            expected: invalid(
                400,
                "file change tracking enable request must set enabled=true",
            ),
            allow: None,
        },
        Row {
            name: "modified with two filters",
            request: |harness| {
                harness.post("modified", json!({"window_seconds": 1, "cursor": "c"}))
            },
            reply: None,
            expected: invalid(
                400,
                "window_seconds, since, and cursor are mutually exclusive",
            ),
            allow: None,
        },
        Row {
            name: "modified since a non-timestamp",
            request: |harness| harness.post("modified", json!({"since": "yesterday"})),
            reply: None,
            expected: invalid(400, "since must be an RFC3339 timestamp"),
            allow: None,
        },
        Row {
            name: "mkdir that may have happened",
            request: |harness| {
                harness.post_keyed("mkdir", "k-mkdir-internal", json!({"path": "/d"}))
            },
            reply: Some(|| Reply::Mkdir(Err(Status::internal("guest failed")))),
            expected: answered(500, "internal", "internal server error", false),
            allow: None,
        },
        Row {
            name: "mkdir refused before start",
            request: |harness| {
                harness.post_keyed("mkdir", "k-mkdir-refused", json!({"path": "/d"}))
            },
            reply: Some(|| {
                Reply::Mkdir(Err(pplx_space_common_grpc::refused_before_start(
                    Status::unavailable("too many concurrent filesystem file operations"),
                    std::time::Duration::from_millis(1500),
                )))
            }),
            expected: Expected {
                retry_after: Some("2"),
                ..answered(
                    503,
                    "service_unavailable",
                    "too many concurrent filesystem file operations",
                    true,
                )
            },
            allow: None,
        },
        Row {
            name: "rename the sandbox replays by key",
            request: |harness| {
                harness.post_keyed(
                    "rename",
                    "k-rename-internal",
                    json!({"old_path": "/a", "new_path": "/b"}),
                )
            },
            reply: Some(|| Reply::Rename(Err(Status::internal("guest failed")))),
            expected: answered(500, "internal", "internal server error", true),
            allow: None,
        },
        Row {
            name: "list entry failure",
            request: |harness| harness.post("list", json!({"path": "/"})),
            reply: Some(|| {
                Reply::List(Ok(vec![
                    Ok(file_info("/a", 0)),
                    Err(Status::permission_denied("unreadable directory")),
                ]))
            }),
            expected: answered(403, "forbidden", "unreadable directory", false),
            allow: None,
        },
    ];

    let harness = Harness::start().await;
    for row in rows {
        if let Some(reply) = row.reply {
            harness.worker.reply(reply());
        }
        let (status, headers, body) = read_body(harness.send((row.request)(&harness)).await).await;
        let name = row.name;
        assert_eq!(status.as_u16(), row.expected.status, "{name}");
        let envelope: PublicErrorEnvelope = serde_json::from_slice(&body)
            .unwrap_or_else(|error| panic!("{name}: {error}: {body:?}"));
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["code"], row.expected.code, "{name}");
        assert_eq!(envelope.message, row.expected.message, "{name}");
        assert_eq!(envelope.retryable, row.expected.retryable, "{name}");
        let details = match row.expected.details {
            Value::Null => json!([]),
            ref details => details.clone(),
        };
        assert_eq!(json["details"], details, "{name}");
        assert_eq!(
            headers
                .get(header::RETRY_AFTER)
                .map(|value| value.to_str().unwrap()),
            row.expected.retry_after,
            "{name}"
        );
        assert_eq!(
            headers
                .get(header::ALLOW)
                .map(|value| value.to_str().unwrap()),
            row.allow,
            "{name}"
        );
        assert_eq!(headers[header::CONTENT_TYPE], "application/json", "{name}");
        // The envelope carries the id the response is labelled with.
        assert_eq!(
            envelope.request_id.as_deref(),
            headers
                .get("x-request-id")
                .map(|value| value.to_str().unwrap()),
            "{name}"
        );
    }
    // Every scripted reply was used, so each row met its own.
    assert_eq!(harness.worker.unanswered(), 0);
}

#[tokio::test]
async fn a_draining_runtime_is_reached_again_through_a_fresh_preparation() {
    if !test_process() {
        return;
    }
    let draining = || Status::unavailable(pplx_space_node_api_client::NODE_API_DRAINING_MESSAGE);
    let harness = Harness::start().await;
    let prepared = |harness: &Harness| {
        harness
            .api
            .calls()
            .iter()
            .filter(|call| call.rpc == "prepare")
            .count()
    };

    // A unary call reconnects once when the node-api drains.
    harness.worker.reply(Reply::Stat(Err(draining())));
    harness.worker.reply(Reply::Stat(Ok(StatResponse {
        resolved: false,
        info: Some(file_info("/a", 1)),
    })));
    let response = harness.send(stat(&harness)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(prepared(&harness), 2);
    assert_eq!(harness.worker.calls().len(), 2);

    // Only once: a second drain is the answer.
    harness.worker.reply(Reply::Stat(Err(draining())));
    harness.worker.reply(Reply::Stat(Err(draining())));
    let response = harness.send(stat(&harness)).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(prepared(&harness), 4);
    assert_eq!(harness.worker.calls().len(), 4);

    // A closed connection is no reason to send a unary call again.
    harness.worker.reply(Reply::Stat(Err(Status::unavailable(
        "transport is closing",
    ))));
    let response = harness.send(stat(&harness)).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(prepared(&harness), 5);
    assert_eq!(harness.worker.calls().len(), 5);

    // A stream that never opened is opened again after either.
    for failure in [draining(), Status::unavailable("connection reset")] {
        harness.worker.reply(Reply::Read(Err(failure)));
        harness.worker.reply(Reply::Read(Ok(vec![Ok(FileChunk {
            data: Bytes::from_static(b"x"),
        })])));
    }
    for _ in 0..2 {
        let (status, _, body) = read_body(
            harness
                .send(harness.post("read", json!({"path": "/a", "length": 1})))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), b"x");
    }
    assert_eq!(prepared(&harness), 9);

    // Preparing again is the API's decision, and its refusal is the answer.
    harness.worker.reply(Reply::Stat(Err(draining())));
    let gone = br#"{"code":"not_found","message":"sandbox not found","request_id":null,"retryable":false,"details":[]}"#;
    harness.api.prepare(Answer::Ok(harness.api.grant()));
    harness.api.prepare(Answer::Refuse(rendered(
        404,
        &[("content-type", "application/json")],
        gone,
    )));
    let (status, _, body) = read_body(harness.send(stat(&harness)).await).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body.as_ref(), gone);
}

#[tokio::test]
async fn a_read_that_fails_mid_stream_aborts_its_body() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    harness.worker.reply(Reply::Read(Ok(vec![
        Ok(FileChunk {
            data: Bytes::from_static(b"partial"),
        }),
        Err(Status::internal("guest read failed")),
    ])));
    let response = harness
        .send(harness.post("read", json!({"path": "/a", "length": 100})))
        .await;
    // The 200 is sent before the sandbox fails; the body ends in an error
    // instead of a clean end.
    assert_eq!(response.status(), StatusCode::OK);
    response.into_body().collect().await.unwrap_err();
}

// A read the sandbox refuses before its first chunk, as a guest refuses a
// directory, answers with the refusal instead of a 200 and an aborted body.
#[tokio::test]
async fn a_read_refused_before_its_first_chunk_answers_with_the_refusal() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    harness
        .worker
        .reply(Reply::Read(Ok(vec![Err(Status::failed_precondition(
            "Is a directory (os error 21)",
        ))])));
    let (status, _, body) = read_body(
        harness
            .send(harness.post("read", json!({"path": "/a", "length": 100})))
            .await,
    )
    .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["code"], "failed_precondition");
    assert_eq!(body["message"], "Is a directory (os error 21)");
}

#[tokio::test]
async fn an_api_that_cannot_answer_is_a_retryable_503() {
    if !test_process() {
        return;
    }
    let harness = Harness::start().await;
    for failure in [
        Status::unavailable("connection refused"),
        // An API from before these RPCs.
        Status::unimplemented("unknown service"),
        Status::deadline_exceeded("timed out"),
    ] {
        harness.api.prepare(Answer::Fail(failure));
        let (status, headers, body) = read_body(harness.send(stat(&harness)).await).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(headers[header::RETRY_AFTER], "1");
        let envelope: PublicErrorEnvelope = serde_json::from_slice(&body).unwrap();
        assert!(envelope.retryable);
        assert_eq!(
            envelope.message,
            "native file access is unavailable; retry the request"
        );
    }
    // A request the API could not read is this server's fault.
    harness
        .api
        .prepare(Answer::Fail(Status::invalid_argument("bad header")));
    let response = harness.send(stat(&harness)).await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(harness.worker.calls().is_empty());
}
