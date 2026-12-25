use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

use super::*;

#[test]
fn node_api_does_not_yet_serve_s3_volumes() {
    assert_eq!(
        report(),
        ReportVolumeCapabilityRequest {
            serves_s3_volumes: false,
        }
    );
}

#[test]
fn the_report_interval_is_shorter_than_node_ctl_keeps_a_report() {
    // node-ctl forgets a report after 60 s. That limit is private to node-ctl, so it is repeated.
    assert!(REPORT_INTERVAL < Duration::from_secs(60));
    assert_eq!(REPORT_INTERVAL, Duration::from_secs(15));
}

/// Counts the reports that failed, by the one line the report loop logs for each.
struct FailedReports(Arc<AtomicUsize>);

impl Subscriber for FailedReports {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && metadata.target().ends_with("::volume_ability")
    }

    fn event(&self, _: &Event<'_>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

#[tokio::test(start_paused = true)]
async fn a_failed_report_is_sent_again_until_shutdown() {
    let failed = Arc::new(AtomicUsize::new(0));
    let _log = tracing::subscriber::set_default(FailedReports(Arc::clone(&failed)));
    let shutdown = CancellationToken::new();
    // Nothing listens at the test's own socket, so every report fails.
    let dir = tempfile::tempdir().expect("tempdir");
    let reports = tokio::spawn(report_to_node_ctl(
        pplx_space_node_api_client::node_ctl_lazy_at(&dir.path().join("node-ctl.sock")),
        shutdown.clone(),
    ));
    tokio::time::sleep(REPORT_INTERVAL * 2 + Duration::from_secs(1)).await;
    assert_eq!(failed.load(Ordering::SeqCst), 3);

    shutdown.cancel();
    tokio::time::timeout(REPORT_INTERVAL, reports)
        .await
        .expect("the report loop stops on shutdown")
        .expect("the report task");
}

/// A node-ctl that takes every report and tells the test about each.
#[derive(Clone)]
struct TakesReports(tokio::sync::mpsc::UnboundedSender<()>);

impl tonic::server::NamedService for TakesReports {
    const NAME: &'static str = "space.node.api.v1.NodeCtl";
}

impl tower::Service<http::Request<tonic::body::Body>> for TakesReports {
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future =
        std::pin::Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let reports = self.0.clone();
        Box::pin(async move {
            if request.uri().path().ends_with("/ReportVolumeCapability") {
                reports.send(()).expect("the test counts reports");
            }
            // Success, with an empty `ReportVolumeCapabilityResponse`.
            let mut trailers = http::HeaderMap::new();
            trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
            let body = tonic::body::Body::new(http_body_util::BodyExt::with_trailers(
                http_body_util::Full::new(bytes::Bytes::from_static(&[0; 5])),
                std::future::ready(Some(Ok(trailers))),
            ));
            Ok(http::Response::builder()
                .header("content-type", "application/grpc")
                .body(body)
                .expect("a response"))
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_report_that_arrives_is_sent_again() {
    let failed = Arc::new(AtomicUsize::new(0));
    let _log = tracing::subscriber::set_default(FailedReports(Arc::clone(&failed)));
    let dir = tempfile::tempdir().expect("tempdir");
    let socket = dir.path().join("node-ctl.sock");
    let listener = tokio::net::UnixListener::bind(&socket).expect("bind the node-ctl socket");
    let (reported, mut received) = tokio::sync::mpsc::unbounded_channel();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(TakesReports(reported))
            .serve_with_incoming(tokio_stream::wrappers::UnixListenerStream::new(listener)),
    );
    let shutdown = CancellationToken::new();
    let reports = tokio::spawn(report_to_node_ctl(
        pplx_space_node_api_client::node_ctl_lazy_at(&socket),
        shutdown.clone(),
    ));

    for report in ["first", "second"] {
        tokio::time::timeout(REPORT_INTERVAL * 4, received.recv())
            .await
            .unwrap_or_else(|_elapsed| panic!("no {report} report"))
            .expect("the server runs");
    }
    assert_eq!(failed.load(Ordering::SeqCst), 0);

    shutdown.cancel();
    reports.await.expect("the report task");
    server.abort();
}
