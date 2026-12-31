use super::*;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Notify;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::{Request, Response, Status};

#[test]
fn missing_health_capability_covers_unknown_and_legacy_health_servers() {
    assert!(health_capability_unsupported(tonic::Code::NotFound));
    assert!(health_capability_unsupported(tonic::Code::Unimplemented));
    assert!(!health_capability_unsupported(tonic::Code::Unavailable));
}

#[tokio::test]
async fn node_api_client_bounds_initial_connect_attempt_below_rpc_timeout() {
    let connect: NodeApiConnectFn = Box::new(|| {
        Box::pin(async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            panic!("connect attempt should time out before the future completes");
        })
    });
    let mut client = NodeApiClient::from_connect_fn("node-api", connect)
        .with_retry_policy(GrpcRetryPolicy::none());
    let started = std::time::Instant::now();

    let status = client
        .get_node_info(
            proto::GetNodeInfoRequest::default(),
            Duration::from_secs(30),
        )
        .await
        .unwrap_err();

    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert!(
        status
            .message()
            .contains("connect attempt timed out after 1s"),
        "{status}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "connect attempt took {:?}",
        started.elapsed()
    );
}

#[test]
fn recognizes_node_api_draining_status() {
    let status = tonic::Status::unavailable(NODE_API_DRAINING_MESSAGE);

    let draining = is_node_api_draining_status(&status);

    assert!(draining);
}

#[test]
fn ignores_unavailable_without_node_api_draining_message() {
    let status = tonic::Status::unavailable("node-api restarting");

    let draining = is_node_api_draining_status(&status);

    assert!(!draining);
}

#[tokio::test]
async fn node_ctl_lazy_reconnects_after_retryable_rpc_status() {
    let (_temp_dir, socket_path) = test_socket_path();
    let calls = Arc::new(AtomicUsize::new(0));
    let connect_count = Arc::new(AtomicUsize::new(0));
    let server = spawn_node_ctl_server(
        &socket_path,
        TestNodeCtl::fail_first_mark_facet_dirty(calls.clone()),
    )
    .await;
    let mut client = node_ctl_test_client(socket_path.clone(), connect_count.clone());

    let response = client
        .mark_facet_dirty(Request::new(proto::MarkFacetDirtyRequest::default()))
        .await
        .unwrap();

    assert_eq!(response.into_inner(), proto::MarkFacetDirtyResponse {});
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(connect_count.load(Ordering::SeqCst), 2);
    stop_node_ctl_server(server).await;
}

#[tokio::test]
async fn node_ctl_lazy_allows_concurrent_requests() {
    let (_temp_dir, socket_path) = test_socket_path();
    let blocked_call = Arc::new(BlockedCall::default());
    let server = spawn_node_ctl_server(
        &socket_path,
        TestNodeCtl::block_mark_facet_dirty(blocked_call.clone()),
    )
    .await;
    let mut blocked_client = node_ctl_test_client(socket_path, Arc::new(AtomicUsize::new(0)));
    let mut concurrent_client = blocked_client.clone();

    let blocked_request = tokio::spawn(async move {
        blocked_client
            .mark_facet_dirty(Request::new(proto::MarkFacetDirtyRequest::default()))
            .await
    });
    tokio::time::timeout(Duration::from_secs(1), blocked_call.started.notified())
        .await
        .expect("blocked request did not reach node-ctl");
    let concurrent_response = tokio::time::timeout(
        Duration::from_secs(1),
        concurrent_client
            .get_controller_state(Request::new(proto::GetControllerStateRequest::default())),
    )
    .await;
    blocked_call.release.notify_one();
    blocked_request.await.unwrap().unwrap();

    assert!(
        concurrent_response.is_ok(),
        "independent request was serialized behind a blocked RPC"
    );
    concurrent_response.unwrap().unwrap();
    stop_node_ctl_server(server).await;
}

/// A node-ctl built before the volume report answers UNIMPLEMENTED. The client
/// returns that status, and any other the server sends, to the caller.
#[tokio::test]
async fn node_ctl_error_statuses_reach_the_caller() {
    let report = || Request::new(proto::ReportVolumeCapabilityRequest::default());

    // A server without the NodeCtl service, as an older one is without the RPC.
    let (_older_dir, older_socket) = test_socket_path();
    let (_health, health_service) = tonic_health::server::health_reporter();
    let listener = tokio::net::UnixListener::bind(&older_socket).unwrap();
    let older = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(health_service)
            .serve_with_incoming(UnixListenerStream::new(listener)),
    );
    let mut client = node_ctl_test_client(older_socket, Arc::new(AtomicUsize::new(0)));

    let status = client.report_volume_capability(report()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);

    let status = client
        .mark_facet_dirty(Request::new(proto::MarkFacetDirtyRequest::default()))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    older.abort();

    let (_refusing_dir, refusing_socket) = test_socket_path();
    let listener = tokio::net::UnixListener::bind(&refusing_socket).unwrap();
    let refusing = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(proto::node_ctl_server::NodeCtlServer::with_interceptor(
                TestNodeCtl::block_mark_facet_dirty(Arc::default()),
                |_: Request<()>| Err(Status::internal("refused")),
            ))
            .serve_with_incoming(UnixListenerStream::new(listener)),
    );
    let mut client = node_ctl_test_client(refusing_socket, Arc::new(AtomicUsize::new(0)));

    let status = client.report_volume_capability(report()).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Internal);
    refusing.abort();
}

/// The volume report alone tells the transport that UNIMPLEMENTED is expected,
/// as a node-ctl built before that RPC answers it.
#[tokio::test]
async fn only_the_volume_report_expects_unimplemented() {
    let (_temp_dir, socket_path) = test_socket_path();
    let blocked_call = Arc::new(BlockedCall::default());
    blocked_call.release.notify_one();
    let server = spawn_node_ctl_server(
        &socket_path,
        TestNodeCtl::block_mark_facet_dirty(blocked_call),
    )
    .await;
    let mut client = node_ctl_test_client(socket_path, Arc::default());

    client
        .report_volume_capability(proto::ReportVolumeCapabilityRequest::default())
        .await
        .unwrap();
    client
        .get_reconciliation_status(proto::GetReconciliationStatusRequest::default())
        .await
        .unwrap();
    client
        .get_controller_state(proto::GetControllerStateRequest::default())
        .await
        .unwrap();
    client
        .refresh_facet_state(proto::RefreshFacetStateRequest::default())
        .await
        .unwrap();
    client
        .trigger_state_reconciliation(proto::TriggerStateReconciliationRequest::default())
        .await
        .unwrap();
    client
        .mark_facet_dirty(proto::MarkFacetDirtyRequest::default())
        .await
        .unwrap();
    client
        .set_facet_sync_disabled(proto::SetFacetSyncDisabledRequest::default())
        .await
        .unwrap();

    let unimplemented = ExpectedGrpcStatus::new(tonic::Code::Unimplemented);
    assert_eq!(
        *client.sent_expected.lock().unwrap(),
        [
            ("report_volume_capability", Some(unimplemented)),
            ("get_reconciliation_status", None),
            ("get_controller_state", None),
            ("refresh_facet_state", None),
            ("trigger_state_reconciliation", None),
            ("mark_facet_dirty", None),
            ("set_facet_sync_disabled", None),
        ]
    );
    stop_node_ctl_server(server).await;
}

async fn spawn_node_ctl_server<T>(socket_path: &Path, service: T) -> tokio::task::JoinHandle<()>
where
    T: proto::node_ctl_server::NodeCtl,
{
    let listener = tokio::net::UnixListener::bind(socket_path).unwrap();
    let incoming = UnixListenerStream::new(listener);
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(proto::node_ctl_server::NodeCtlServer::new(service))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    })
}

async fn stop_node_ctl_server(server: tokio::task::JoinHandle<()>) {
    server.abort();
    assert!(server.await.unwrap_err().is_cancelled());
}

fn node_ctl_test_client(
    socket_path: PathBuf,
    connect_count: Arc<AtomicUsize>,
) -> NodeCtlLazyClient {
    NodeCtlLazyClient::new(Box::new(move || {
        let socket_path = socket_path.clone();
        let connect_count = connect_count.clone();
        Box::pin(async move {
            connect_count.fetch_add(1, Ordering::SeqCst);
            let endpoint = configure_node_ctl_endpoint(
                Endpoint::try_from(LOCAL_ENDPOINT_URI).expect("static endpoint URI is valid"),
            );
            let channel = endpoint
                .connect_with_connector(tower::service_fn(move |_| {
                    let socket_path = socket_path.clone();
                    async move {
                        let stream = tokio::net::UnixStream::connect(&socket_path).await?;
                        Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
                    }
                }))
                .await?;
            Ok(proto::node_ctl_client::NodeCtlClient::new(
                wrap_grpc_client_channel(channel),
            ))
        })
    }))
}

fn test_socket_path() -> (tempfile::TempDir, PathBuf) {
    let temp_dir = tempfile::Builder::new()
        .prefix("nctl-")
        .tempdir_in("/tmp")
        .unwrap();
    let socket_path = temp_dir.path().join("node-ctl.sock");
    (temp_dir, socket_path)
}

#[derive(Clone)]
struct TestNodeCtl {
    mark_facet_dirty: MarkFacetDirtyBehavior,
}

impl TestNodeCtl {
    fn fail_first_mark_facet_dirty(calls: Arc<AtomicUsize>) -> Self {
        Self {
            mark_facet_dirty: MarkFacetDirtyBehavior::FailFirst(calls),
        }
    }

    fn block_mark_facet_dirty(blocked_call: Arc<BlockedCall>) -> Self {
        Self {
            mark_facet_dirty: MarkFacetDirtyBehavior::Block(blocked_call),
        }
    }
}

#[derive(Clone)]
enum MarkFacetDirtyBehavior {
    FailFirst(Arc<AtomicUsize>),
    Block(Arc<BlockedCall>),
}

#[derive(Default)]
struct BlockedCall {
    started: Notify,
    release: Notify,
}

#[tonic::async_trait]
impl proto::node_ctl_server::NodeCtl for TestNodeCtl {
    async fn get_reconciliation_status(
        &self,
        _request: Request<proto::GetReconciliationStatusRequest>,
    ) -> Result<Response<proto::GetReconciliationStatusResponse>, Status> {
        Ok(Response::new(
            proto::GetReconciliationStatusResponse::default(),
        ))
    }

    async fn get_controller_state(
        &self,
        _request: Request<proto::GetControllerStateRequest>,
    ) -> Result<Response<proto::GetControllerStateResponse>, Status> {
        Ok(Response::new(proto::GetControllerStateResponse::default()))
    }

    async fn refresh_facet_state(
        &self,
        _request: Request<proto::RefreshFacetStateRequest>,
    ) -> Result<Response<proto::RefreshFacetStateResponse>, Status> {
        Ok(Response::new(proto::RefreshFacetStateResponse::default()))
    }

    async fn report_volume_capability(
        &self,
        _request: Request<proto::ReportVolumeCapabilityRequest>,
    ) -> Result<Response<proto::ReportVolumeCapabilityResponse>, Status> {
        Ok(Response::new(proto::ReportVolumeCapabilityResponse {}))
    }

    async fn trigger_state_reconciliation(
        &self,
        _request: Request<proto::TriggerStateReconciliationRequest>,
    ) -> Result<Response<proto::TriggerStateReconciliationResponse>, Status> {
        Ok(Response::new(
            proto::TriggerStateReconciliationResponse::default(),
        ))
    }

    async fn mark_facet_dirty(
        &self,
        _request: Request<proto::MarkFacetDirtyRequest>,
    ) -> Result<Response<proto::MarkFacetDirtyResponse>, Status> {
        match &self.mark_facet_dirty {
            MarkFacetDirtyBehavior::FailFirst(calls)
                if calls.fetch_add(1, Ordering::SeqCst) == 0 =>
            {
                return Err(Status::unavailable("stale transport"));
            }
            MarkFacetDirtyBehavior::Block(blocked_call) => {
                blocked_call.started.notify_one();
                blocked_call.release.notified().await;
            }
            MarkFacetDirtyBehavior::FailFirst(_) => {}
        }
        Ok(Response::new(proto::MarkFacetDirtyResponse::default()))
    }

    async fn set_facet_sync_disabled(
        &self,
        _request: Request<proto::SetFacetSyncDisabledRequest>,
    ) -> Result<Response<proto::SetFacetSyncDisabledResponse>, Status> {
        Ok(Response::new(proto::SetFacetSyncDisabledResponse::default()))
    }
}
