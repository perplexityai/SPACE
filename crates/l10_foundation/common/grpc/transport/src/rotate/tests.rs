use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio_stream::StreamExt as _;
use tonic::transport::Endpoint;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::health_server::{Health, HealthServer};
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse, health_check_response};

use super::{RotatingChannel, max_connection_age_from_value};

/// Only an explicit positive number enables rotation. Everything else is off,
/// so a deployment that never sets this keeps the connection behavior it had.
#[test]
fn only_an_explicit_positive_env_value_enables_rotation() {
    for (value, expected) in [
        (Some("90"), Some(Duration::from_secs(90))),
        (Some(" 90 "), Some(Duration::from_secs(90))),
        (None, None),
        (Some(""), None),
        (Some("0"), None),
        (Some("abc"), None),
        (Some("-5"), None),
        (Some("5s"), None),
    ] {
        assert_eq!(
            max_connection_age_from_value(value),
            expected,
            "value {value:?}"
        );
    }
}

/// Services keep one long-lived clone and clone *it* per request. If a clone
/// carried a channel, that template would hold the process's first connection
/// open for its whole life — one connection permanently pinned to one pod,
/// surviving every rotation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unpolled_clone_holds_no_connection() {
    let (addr, _connections) = serve_health().await;
    let template = connect(addr, None).await;
    assert!(
        template.current.is_none(),
        "a freshly built channel should not hold a connection before it is polled"
    );
    assert!(
        template.clone().current.is_none(),
        "cloning must not copy the readied channel"
    );

    let mut polled = template.clone();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let _ = tower::Service::poll_ready(&mut polled, &mut cx);
    assert!(
        polled.current.is_some(),
        "poll_ready must leave the readied channel in place for call"
    );
}

/// Requests waiting on a full channel buffer must each get a slot in turn.
/// The balanced channel starts with no endpoint, so its buffer fills and the
/// rest of the requests wait for a slot. Once the endpoint arrives, every
/// waiter has to be served, including when they outnumber the buffer's slots.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_waiting_on_a_full_buffer_all_complete() {
    // tonic's balanced-channel buffer, one request held by its worker, and more
    // waiters than slots.
    const BUFFER: usize = 1024;
    const REQUESTS: usize = 1 + 2 * BUFFER + 100;

    let (addr, _connections) = serve_health().await;
    let (channel, endpoints) = tonic::transport::Channel::balance_channel(1);
    let first_polls = Arc::new(FirstPolls::default());
    let client = HealthClient::new(FirstPollCounter {
        inner: RotatingChannel::from_channel("test", channel),
        first_polls: first_polls.clone(),
        polled: false,
    });

    let requests: Vec<_> = (0..REQUESTS)
        .map(|_| {
            let mut client = client.clone();
            tokio::spawn(async move { check(&mut client).await })
        })
        .collect();

    // With no endpoint nothing frees a slot, so once every request has been
    // polled the split between ready and waiting is final.
    let polled_all = tokio::time::timeout(Duration::from_secs(10), async {
        while first_polls.total() < REQUESTS {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert!(
        polled_all.is_ok(),
        "only {} of {REQUESTS} requests polled for readiness",
        first_polls.total()
    );
    let waiting = first_polls.pending.load(Ordering::SeqCst);
    assert!(
        waiting > BUFFER,
        "expected more waiters than buffer slots, saw {waiting}"
    );

    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("endpoint");
    endpoints
        .send(tonic::transport::channel::Change::Insert(addr, endpoint))
        .await
        .expect("insert endpoint");

    let completed = tokio::time::timeout(Duration::from_secs(10), async {
        for request in requests {
            request
                .await
                .expect("request task")
                .expect("request succeeds");
        }
    })
    .await;
    assert!(
        completed.is_ok(),
        "requests waiting on the full buffer never completed"
    );
}

/// How each request's first readiness poll came out.
#[derive(Default)]
struct FirstPolls {
    ready: AtomicUsize,
    pending: AtomicUsize,
}

impl FirstPolls {
    fn total(&self) -> usize {
        self.ready.load(Ordering::SeqCst) + self.pending.load(Ordering::SeqCst)
    }
}

/// Passes requests through to a [`RotatingChannel`], recording the outcome of
/// the first `poll_ready` on each clone.
struct FirstPollCounter {
    inner: RotatingChannel,
    first_polls: Arc<FirstPolls>,
    polled: bool,
}

impl Clone for FirstPollCounter {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            first_polls: self.first_polls.clone(),
            polled: false,
        }
    }
}

type Request = http::Request<tonic::body::Body>;

impl tower::Service<Request> for FirstPollCounter {
    type Response = <RotatingChannel as tower::Service<Request>>::Response;
    type Error = <RotatingChannel as tower::Service<Request>>::Error;
    type Future = <RotatingChannel as tower::Service<Request>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let ready = tower::Service::poll_ready(&mut self.inner, cx);
        if !std::mem::replace(&mut self.polled, true) {
            let outcome = if ready.is_pending() {
                &self.first_polls.pending
            } else {
                &self.first_polls.ready
            };
            outcome.fetch_add(1, Ordering::SeqCst);
        }
        ready
    }

    fn call(&mut self, request: Request) -> Self::Future {
        tower::Service::call(&mut self.inner, request)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_channel_without_an_age_never_redials() {
    let (addr, connections) = serve_health().await;
    let mut client = HealthClient::new(connect(addr, None).await);

    for _ in 0..20 {
        check(&mut client).await.expect("request succeeds");
    }

    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "a channel with no age must stay on its first connection"
    );
}

/// The whole point of the type, and the property that makes it safe to enable:
/// it redials on the age, and does so without failing a request, because the
/// replacement is connected before traffic moves to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aged_channel_redials_without_failing_requests() {
    let (addr, connections) = serve_health().await;
    let mut client = HealthClient::new(connect(addr, Some(Duration::from_millis(100))).await);

    // The initial dial plus at least two rotations; the age is jittered, so
    // the exact count is not fixed. A rotation starts only when a request
    // finds the connection aged, so the third dial means requests crossed the
    // first replacement. The deadline only bounds a channel that never
    // rotates.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut requests = 0;
    while connections.load(Ordering::SeqCst) < 3 || requests < 20 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected repeated redials, saw {} after {requests} requests",
            connections.load(Ordering::SeqCst)
        );
        check(&mut client).await.expect("rotation failed a request");
        requests += 1;
    }
}

async fn connect(addr: SocketAddr, max_age: Option<Duration>) -> RotatingChannel {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).expect("endpoint");
    RotatingChannel::connect("test", endpoint, None, max_age)
        .await
        .expect("connect")
}

async fn check<T>(client: &mut HealthClient<T>) -> Result<(), tonic::Status>
where
    T: tonic::client::GrpcService<tonic::body::Body>,
    T::Error: Into<tonic::codegen::StdError>,
    T::ResponseBody: http_body::Body<Data = bytes::Bytes> + Send + 'static,
    <T::ResponseBody as http_body::Body>::Error: Into<tonic::codegen::StdError> + Send,
{
    let request = HealthCheckRequest {
        service: String::new(),
    };
    client.check(request).await.map(|_| ())
}

/// A health listener that counts accepted TCP connections, which is how a test
/// observes redialing. The server task ends with the test's runtime.
async fn serve_health() -> (SocketAddr, Arc<AtomicU64>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let connections = Arc::new(AtomicU64::new(0));
    let accepted = connections.clone();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener).map(move |conn| {
        if conn.is_ok() {
            accepted.fetch_add(1, Ordering::SeqCst);
        }
        conn
    });
    tokio::spawn(async move {
        let _ = crate::grpc_server_builder()
            .add_service(HealthServer::new(AlwaysServing))
            .serve_with_incoming(incoming)
            .await;
    });
    (addr, connections)
}

struct AlwaysServing;

#[tonic::async_trait]
impl Health for AlwaysServing {
    async fn check(
        &self,
        _request: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<HealthCheckResponse>, tonic::Status> {
        Ok(tonic::Response::new(HealthCheckResponse {
            status: health_check_response::ServingStatus::Serving as i32,
        }))
    }

    type WatchStream = std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<HealthCheckResponse, tonic::Status>> + Send>,
    >;

    async fn watch(
        &self,
        _request: tonic::Request<HealthCheckRequest>,
    ) -> Result<tonic::Response<Self::WatchStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("watch"))
    }
}
