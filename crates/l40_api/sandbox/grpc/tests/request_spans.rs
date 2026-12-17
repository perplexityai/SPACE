//! The request spans the three trace layers create, pinned as dashboards and
//! monitors read them: each span's name, target, level and declared fields,
//! then every value recorded on it, in order, with how it arrived (when the
//! span was created or by a later `record`) and the `Visit` method that took
//! it. Each request goes through the layer as services install it. The first
//! case per layer, and the client's call from an untraced caller, end in an
//! error-class status in the response head. Further gRPC cases answer with an
//! OK status in trailers, which the test reads to the end of the body, or with
//! a guest-service refusal; a second HTTP case answers 200 through a test-local
//! span metadata. Some carry a caller's trace context. A health check or probe
//! nobody traces gets no span. A health check its caller traces, or a probe the
//! span metadata keeps traced, keeps its span.
#![cfg(test)]

use std::borrow::Cow;
use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use http_body_util::BodyExt as _;
use opentelemetry::trace::TracerProvider as _;
use pplx_space_common_grpc::{
    CLIENT_SERVICE_METADATA_KEY, ClientSpanFields, ExpectedGrpcStatus, set_current_service_name,
    trace_grpc_client_transport,
};
use pplx_space_http_server::{HttpServerMakeSpan, HttpSpanMetadata, http_trace_layer};
use pplx_space_sandbox_grpc::SandboxTraceContext;
use tower::{Layer as _, Service as _, ServiceExt as _};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing_subscriber::layer::{Context, SubscriberExt as _};

/// The span names of the three layers; spans of any other name are ignored.
const LAYER_SPANS: [&str; 3] = ["grpc.server", "grpc.client", "http.server"];
const SERVICE_NAME: &str = "span-test-service";
const CALLER_SERVICE: &str = "span-test-caller";
const REQUEST_ID: &str = "span-test-request";
/// A caller's W3C trace context; its trace id renders as `<caller-trace-id>`.
const CALLER_TRACEPARENT: &str = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
const CALLER_TRACE_ID: &str = "0123456789abcdef0123456789abcdef";

struct CapturedSpan {
    name: &'static str,
    target: &'static str,
    level: tracing::Level,
    keys: Vec<&'static str>,
    values: Vec<String>,
}

/// Records every layer span opened while it is installed.
#[derive(Clone, Default)]
struct Capture {
    spans: Arc<Mutex<Vec<CapturedSpan>>>,
    open: Arc<Mutex<HashMap<Id, usize>>>,
}

impl Capture {
    fn take(&self) -> Vec<CapturedSpan> {
        self.open.lock().unwrap().clear();
        std::mem::take(&mut *self.spans.lock().unwrap())
    }

    /// The one layer span opened since the last call, rendered.
    fn take_one(&self) -> String {
        let spans = self.take();
        assert_eq!(spans.len(), 1, "expected exactly one layer span");
        render(&spans[0])
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, _context: Context<'_, S>) {
        let metadata = attributes.metadata();
        if !LAYER_SPANS.contains(&metadata.name()) {
            return;
        }
        let mut span = CapturedSpan {
            name: metadata.name(),
            target: metadata.target(),
            level: *metadata.level(),
            keys: metadata.fields().iter().map(|field| field.name()).collect(),
            values: Vec::new(),
        };
        attributes.record(&mut ValueLog {
            arrived: "new",
            values: &mut span.values,
        });
        let mut spans = self.spans.lock().unwrap();
        self.open.lock().unwrap().insert(id.clone(), spans.len());
        spans.push(span);
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, _context: Context<'_, S>) {
        let Some(&index) = self.open.lock().unwrap().get(id) else {
            return;
        };
        values.record(&mut ValueLog {
            arrived: "record",
            values: &mut self.spans.lock().unwrap()[index].values,
        });
    }
}

struct ValueLog<'a> {
    arrived: &'static str,
    values: &'a mut Vec<String>,
}

impl ValueLog<'_> {
    fn push(&mut self, method: &str, field: &Field, value: String) {
        let value = if field.name() == "traceparent" {
            redact_traceparent(&value)
        } else {
            value
        };
        self.values.push(format!(
            "{:<6} {method:<5} {} = {value}",
            self.arrived,
            field.name()
        ));
    }
}

impl Visit for ValueLog<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.push("str", field, format!("{value:?}"));
    }
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.push("debug", field, format!("{value:?}"));
    }
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.push("u64", field, value.to_string());
    }
    fn record_i64(&mut self, field: &Field, value: i64) {
        self.push("i64", field, value.to_string());
    }
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.push("bool", field, value.to_string());
    }
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.push("f64", field, value.to_string());
    }
    fn record_u128(&mut self, field: &Field, value: u128) {
        self.push("u128", field, value.to_string());
    }
    fn record_i128(&mut self, field: &Field, value: i128) {
        self.push("i128", field, value.to_string());
    }
    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.push("error", field, value.to_string());
    }
}

/// A W3C traceparent keeps its version and flags; its ids are per run, except
/// that the caller's trace id is named, so a span shows it joined that trace.
fn redact_traceparent(value: &str) -> String {
    let unquoted = value.trim_matches('"');
    let parts: Vec<&str> = unquoted.split('-').collect();
    assert!(
        matches!(parts.as_slice(), ["00", trace, span, _] if trace.len() == 32 && span.len() == 16),
        "not a W3C traceparent: {value}"
    );
    let trace = if parts[1] == CALLER_TRACE_ID {
        "<caller-trace-id>"
    } else {
        "<trace-id>"
    };
    format!("\"00-{trace}-<span-id>-{}\"", parts[3])
}

fn render(span: &CapturedSpan) -> String {
    let mut out = String::new();
    writeln!(out, "name: {}", span.name).unwrap();
    writeln!(out, "target: {}", span.target).unwrap();
    writeln!(out, "level: {}", span.level).unwrap();
    writeln!(out, "keys ({}):", span.keys.len()).unwrap();
    for key in &span.keys {
        writeln!(out, "  {key}").unwrap();
    }
    writeln!(out, "values ({}):", span.values.len()).unwrap();
    for value in &span.values {
        writeln!(out, "  {value}").unwrap();
    }
    out
}

/// Install the capture beside an OpenTelemetry layer, as services run, so
/// trace contexts are valid and a recorded `traceparent` has a value.
fn install() -> (Capture, tracing::subscriber::DefaultGuard) {
    opentelemetry::global::set_text_map_propagator(
        opentelemetry_sdk::propagation::TraceContextPropagator::new(),
    );
    set_current_service_name(SERVICE_NAME);
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder().build();
    let capture = Capture::default();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("request-spans")))
        .with(capture.clone());
    (capture, tracing::subscriber::set_default(subscriber))
}

/// The sandbox identity a call records, every field set.
fn sandbox_trace_context() -> SandboxTraceContext {
    let mut context = SandboxTraceContext::new(
        "0193a8f0-0000-7000-8000-000000000001".parse().unwrap(),
        pplx_space_network_roles::GuestPort::new(std::num::NonZeroU16::new(8123).unwrap()),
    );
    context.route_generation = Some(pplx_space_sandbox_model::RouteGeneration::new(7).unwrap());
    context.execution_generation =
        Some(pplx_space_sandbox_model::ExecutionGeneration::new(3).unwrap());
    context.current_node_id = Some("0193a8f0-0000-7000-8000-000000000002".parse().unwrap());
    context
}

fn grpc_request(path: &str) -> http::Request<tonic::body::Body> {
    http::Request::builder()
        .uri(format!("http://[::1]{path}"))
        .header("x-request-id", REQUEST_ID)
        .header(CLIENT_SERVICE_METADATA_KEY, CALLER_SERVICE)
        .body(tonic::body::Body::empty())
        .unwrap()
}

fn internal_error() -> http::Response<tonic::body::Body> {
    tonic::Status::internal("synthetic failure").into_http()
}

#[tokio::test]
async fn grpc_server_span() {
    let (capture, _subscriber) = install();
    let handler = tower::service_fn(|_request: http::Request<tonic::body::Body>| async {
        sandbox_trace_context().record(&tracing::Span::current());
        Ok::<_, Infallible>(internal_error())
    });
    let traced = pplx_space_grpc_server::grpc_trace_layer().layer(handler);

    let response = traced
        .clone()
        .oneshot(grpc_request(
            "/space.sandbox.manager.v1.SandboxManager/Create",
        ))
        .await
        .unwrap();
    drop(response);
    let span = capture.take_one();
    insta::assert_snapshot!("grpc_server", span);

    let response = traced
        .oneshot(grpc_request("/grpc.health.v1.Health/Check"))
        .await
        .unwrap();
    drop(response);
    assert!(
        capture.take().is_empty(),
        "an untraced health check gets no span"
    );
}

#[tokio::test]
async fn grpc_client_span() {
    let (capture, _subscriber) = install();
    let callee = tower::service_fn(|_request: http::Request<tonic::body::Body>| async {
        Ok::<_, Infallible>(internal_error())
    });
    let mut client = trace_grpc_client_transport(callee);
    // SpacedRead's application statuses are expected and its NOT_FOUND alone
    // is not, so the two booleans the span sets from the path differ.
    let marked_request = || {
        let mut request = grpc_request("/space.node.api.v1.WorkerApi/SpacedRead");
        request
            .extensions_mut()
            .insert(ExpectedGrpcStatus::new(tonic::Code::PermissionDenied));
        request
            .extensions_mut()
            .insert(ClientSpanFields::new(sandbox_trace_context()));
        request
    };

    let caller = tracing::info_span!("caller");
    let call = caller.in_scope(|| client.call(marked_request()));
    drop(call.await.unwrap());
    let traced = capture.take_one();
    insta::assert_snapshot!("grpc_client", traced);

    client.ready().await.unwrap();
    drop(client.call(marked_request()).await.unwrap());
    let untraced = capture.take_one();
    insta::assert_snapshot!("grpc_client_untraced_caller", untraced);

    client.ready().await.unwrap();
    drop(
        client
            .call(grpc_request("/grpc.health.v1.Health/Check"))
            .await
            .unwrap(),
    );
    assert!(
        capture.take().is_empty(),
        "an untraced health check gets no span"
    );
}

#[tokio::test]
async fn http_server_span() {
    let (capture, _subscriber) = install();
    // The fields below are recorded with the types their production
    // recorders use: the ECW connect handler, the data plane's session id,
    // the API's wake trace and its public error responses.
    let handler = || async {
        let span = tracing::Span::current();
        sandbox_trace_context().record(&span);
        span.record("client_class", "other");
        span.record("session_id", "proc_0193a8f0000070008000000000000003");
        span.record("wake_required", true);
        span.record("wake_outcome", "completed");
        span.record("restore_kind", "in_place");
        span.record("restore_kind_basis", "placement");
        span.record("target_node", "node-a");
        span.record("restore_waiter_wait_ms", 1200_u64);
        span.record("space.response_origin", "space");
        span.record("space.response_kind", "internal");
        span.record("space.error_reason", "other");
        http::StatusCode::INTERNAL_SERVER_ERROR
    };
    let app = axum::Router::new()
        .route(
            "/v1/sandboxes/{sandbox_id}/files",
            axum::routing::post(handler),
        )
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .layer(http_trace_layer(HttpServerMakeSpan::default()));

    let request = http::Request::post("/v1/sandboxes/sbx_0193a8f0000070008000000000000001/files")
        .header("x-request-id", REQUEST_ID)
        .body(axum::body::Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), http::StatusCode::INTERNAL_SERVER_ERROR);
    drop(response);
    let span = capture.take_one();
    insta::assert_snapshot!("http_server", span);

    let probe = http::Request::get("/healthz")
        .body(axum::body::Body::empty())
        .unwrap();
    drop(app.oneshot(probe).await.unwrap());
    assert!(capture.take().is_empty(), "a probe GET gets no span");
}

/// A gRPC answer whose head carries no status: `grpc-status: 0` arrives in the
/// trailers that end its body, as a unary call's OK status does.
fn ok_in_trailers() -> http::Response<tonic::body::Body> {
    let mut trailers = http::HeaderMap::new();
    trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
    let body = http_body_util::Empty::<bytes::Bytes>::new()
        .with_trailers(async move { Some(Ok(trailers)) });
    http::Response::builder()
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .body(tonic::body::Body::new(body))
        .unwrap()
}

/// A guest-service refusal, carrying a source error.
fn guest_refusal() -> http::Response<tonic::body::Body> {
    let mut status = pplx_space_common_grpc::GuestServiceUnavailable.into_status();
    status.set_source(Arc::new(std::io::Error::other("synthetic source")));
    status.into_http()
}

fn with_caller_traceparent(
    mut request: http::Request<tonic::body::Body>,
) -> http::Request<tonic::body::Body> {
    request.headers_mut().insert(
        "traceparent",
        http::HeaderValue::from_static(CALLER_TRACEPARENT),
    );
    request
}

/// The marked `SpacedRead` call of [`grpc_client_span`].
fn marked_spaced_read() -> http::Request<tonic::body::Body> {
    let mut request = grpc_request("/space.node.api.v1.WorkerApi/SpacedRead");
    request
        .extensions_mut()
        .insert(ExpectedGrpcStatus::new(tonic::Code::PermissionDenied));
    request
        .extensions_mut()
        .insert(ClientSpanFields::new(sandbox_trace_context()));
    request
}

#[tokio::test]
async fn grpc_server_ok_span() {
    let (capture, _subscriber) = install();
    let handler = tower::service_fn(|_request: http::Request<tonic::body::Body>| async {
        sandbox_trace_context().record(&tracing::Span::current());
        Ok::<_, Infallible>(ok_in_trailers())
    });
    let traced = pplx_space_grpc_server::grpc_trace_layer().layer(handler);

    let request = with_caller_traceparent(grpc_request(
        "/space.sandbox.manager.v1.SandboxManager/Create",
    ));
    let response = traced.oneshot(request).await.unwrap();
    response.into_body().collect().await.unwrap();
    let span = capture.take_one();
    insta::assert_snapshot!("grpc_server_ok", span);
}

#[tokio::test]
async fn grpc_client_ok_span() {
    let (capture, _subscriber) = install();
    let sent_traceparent = Arc::new(Mutex::new(None::<String>));
    let callee = tower::service_fn({
        let sent_traceparent = Arc::clone(&sent_traceparent);
        move |request: http::Request<tonic::body::Body>| {
            *sent_traceparent.lock().unwrap() = request
                .headers()
                .get("traceparent")
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            async { Ok::<_, Infallible>(ok_in_trailers()) }
        }
    });
    let mut client = trace_grpc_client_transport(callee);

    // A caller in the caller's trace: the client span joins it, and the
    // traceparent the client sends names it.
    let caller = tracing::info_span!("caller");
    pplx_space_observability::trace_propagation::set_span_parent_from_traceparent(
        &caller,
        CALLER_TRACEPARENT,
    );
    let call = caller.in_scope(|| client.call(marked_spaced_read()));
    let response = call.await.unwrap();
    response.into_body().collect().await.unwrap();
    let span = capture.take_one();
    insta::assert_snapshot!("grpc_client_ok", span);
    let sent_traceparent = sent_traceparent.lock().unwrap().clone();
    assert_eq!(
        sent_traceparent
            .as_deref()
            .and_then(|traceparent| traceparent.split('-').nth(1)),
        Some(CALLER_TRACE_ID),
        "the client sends a traceparent in its caller's trace: {sent_traceparent:?}"
    );
}

#[tokio::test]
async fn grpc_server_guest_refusal_span() {
    let (capture, _subscriber) = install();
    let handler = tower::service_fn(|_request: http::Request<tonic::body::Body>| async {
        sandbox_trace_context().record(&tracing::Span::current());
        Ok::<_, Infallible>(guest_refusal())
    });
    let traced = pplx_space_grpc_server::grpc_trace_layer().layer(handler);

    let mut request = grpc_request("/space.node.api.v1.WorkerApi/ServicePortIngress");
    request
        .extensions_mut()
        .insert(pplx_space_uds_peer_auth::PeerIdentity::new(
            1001,
            1002,
            Some(1003),
        ));
    drop(traced.oneshot(request).await.unwrap());
    let span = capture.take_one();
    insta::assert_snapshot!("grpc_server_guest_refusal", span);
}

#[tokio::test]
async fn grpc_client_guest_refusal_span() {
    let (capture, _subscriber) = install();
    let callee = tower::service_fn(|_request: http::Request<tonic::body::Body>| async {
        Ok::<_, Infallible>(
            pplx_space_common_grpc::GuestServiceUnavailable
                .into_status()
                .into_http::<tonic::body::Body>(),
        )
    });
    let mut client = trace_grpc_client_transport(callee);
    let mut request = grpc_request("/space.node.api.v1.WorkerApi/ServicePortIngress");
    request
        .extensions_mut()
        .insert(ClientSpanFields::new(sandbox_trace_context()));

    let caller = tracing::info_span!("caller");
    let call = caller.in_scope(|| client.call(request));
    drop(call.await.unwrap());
    let span = capture.take_one();
    insta::assert_snapshot!("grpc_client_guest_refusal", span);
}

#[tokio::test]
async fn grpc_server_traced_health_check() {
    let (capture, _subscriber) = install();
    let handler = tower::service_fn(|_request: http::Request<tonic::body::Body>| async {
        Ok::<_, Infallible>(ok_in_trailers())
    });
    let traced = pplx_space_grpc_server::grpc_trace_layer().layer(handler);

    let request = with_caller_traceparent(grpc_request("/grpc.health.v1.Health/Check"));
    let response = traced.oneshot(request).await.unwrap();
    response.into_body().collect().await.unwrap();
    assert_eq!(
        capture.take().len(),
        1,
        "a health check its caller traces keeps its span"
    );
}

#[tokio::test]
async fn grpc_client_traced_health_check() {
    let (capture, _subscriber) = install();
    let callee = tower::service_fn(|_request: http::Request<tonic::body::Body>| async {
        Ok::<_, Infallible>(ok_in_trailers())
    });
    let mut client = trace_grpc_client_transport(callee);

    let caller = tracing::info_span!("caller");
    let call = caller.in_scope(|| client.call(grpc_request("/grpc.health.v1.Health/Check")));
    let response = call.await.unwrap();
    response.into_body().collect().await.unwrap();
    assert_eq!(
        capture.take().len(),
        1,
        "a health check its caller traces keeps its span"
    );
}

/// Names a span's path and route with markers no request has, records a
/// field from a request header, and keeps a probe traced when a header asks,
/// so the tests show the layer applies what a metadata returns and passes it
/// the request.
#[derive(Clone)]
struct MarkerSpanMetadata;

const KEEP_TRACED_HEADER: &str = "x-span-test-keep";
const SESSION_HEADER: &str = "x-span-test-session";
const SESSION_ID: &str = "proc_0193a8f0000070008000000000000003";

impl HttpSpanMetadata for MarkerSpanMetadata {
    fn span_path_and_route<'a>(
        &self,
        _method: &http::Method,
        _headers: &http::HeaderMap,
        _raw_path: &'a str,
        _matched_route: Option<&'a str>,
    ) -> (Cow<'a, str>, Cow<'a, str>) {
        (
            Cow::Borrowed("/span-test/path"),
            Cow::Borrowed("/span-test/route"),
        )
    }

    fn record_extra_fields(
        &self,
        headers: &http::HeaderMap,
        _raw_path: &str,
        _matched_route: Option<&str>,
        span: &tracing::Span,
    ) {
        if let Some(session_id) = headers
            .get(SESSION_HEADER)
            .and_then(|value| value.to_str().ok())
        {
            span.record("session_id", session_id);
        }
    }

    fn is_untraced(
        &self,
        method: &http::Method,
        headers: &http::HeaderMap,
        raw_path: &str,
    ) -> bool {
        !headers.contains_key(KEEP_TRACED_HEADER)
            && pplx_space_http_server::is_probe_request(method, raw_path)
    }
}

#[tokio::test]
async fn http_server_metadata_span() {
    let (capture, _subscriber) = install();
    let handler = || async {
        sandbox_trace_context().record(&tracing::Span::current());
        http::StatusCode::OK
    };
    let app = axum::Router::new()
        .route(
            "/v1/sandboxes/{sandbox_id}/files",
            axum::routing::post(handler),
        )
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .layer(http_trace_layer(HttpServerMakeSpan::new(
            MarkerSpanMetadata,
        )));

    let request = http::Request::post("/v1/sandboxes/sbx_0193a8f0000070008000000000000001/files")
        .header("x-request-id", REQUEST_ID)
        .header("traceparent", CALLER_TRACEPARENT)
        .header(SESSION_HEADER, SESSION_ID)
        .body(axum::body::Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    drop(response);
    let span = capture.take_one();
    insta::assert_snapshot!("http_server_metadata", span);

    let kept = http::Request::get("/healthz")
        .header(KEEP_TRACED_HEADER, "1")
        .body(axum::body::Body::empty())
        .unwrap();
    drop(app.clone().oneshot(kept).await.unwrap());
    assert_eq!(
        capture.take().len(),
        1,
        "a probe the span metadata keeps traced keeps its span"
    );
    let probe = http::Request::get("/healthz")
        .body(axum::body::Body::empty())
        .unwrap();
    drop(app.oneshot(probe).await.unwrap());
    assert!(capture.take().is_empty(), "a probe GET gets no span");
}
