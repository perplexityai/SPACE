use super::{request, sbx_proto, snapshots::CaptureError};
use std::{convert::Infallible, error::Error, net::SocketAddr, time::Duration};
use tokio::net::TcpListener;
use tonic::{Code, Status, transport::Endpoint};

const LIMIT: Duration = Duration::from_secs(1);
const SHORT: Duration = Duration::from_millis(25);

pub(super) async fn dial_failure(refused: bool) -> Status {
    let sockets = tempfile::tempdir().unwrap();
    let path = sockets.path().join("service.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let channel = pplx_space_common_grpc::connect_uds_channel_lazy(
        &path,
        Endpoint::from_static("http://[::]:50051").timeout(LIMIT),
    );
    let mut client = sbx_proto::sandbox_manager_client::SandboxManagerClient::new(
        pplx_space_common_grpc::trace_grpc_client_transport(channel),
    );
    if refused {
        drop(listener);
    } else {
        // Prove the kept channel worked before its socket disappeared.
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let handler = tower::service_fn(|_| async {
            Ok::<_, Infallible>(Status::aborted("connected").into_http::<tonic::body::Body>())
        });
        let server = tonic::transport::Server::builder().serve_with_incoming_shutdown(
            handler,
            tokio_stream::wrappers::UnixListenerStream::new(listener),
            async { stopped.await.unwrap() },
        );
        let probe = async {
            assert_eq!(
                client
                    .list(sbx_proto::ListRequest::default())
                    .await
                    .unwrap_err()
                    .code(),
                Code::Aborted
            );
            stop.send(()).unwrap();
        };
        let (result, ()) = tokio::join!(server, probe);
        result.unwrap();
        std::fs::remove_file(&path).unwrap();
    }
    let error = client.create(request()).await.unwrap_err();
    use pplx_space_common_grpc::ClientConnectFailureCause::{NotFound, Refused};
    assert_eq!(
        pplx_space_common_grpc::client_connect_failure_cause(&error),
        Some(if refused { Refused } else { NotFound })
    );
    error
}

async fn call(address: SocketAddr, timeout: Duration) -> Status {
    let channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .timeout(timeout)
        .connect_lazy();
    let mut client = sbx_proto::sandbox_manager_client::SandboxManagerClient::new(
        pplx_space_common_grpc::trace_grpc_client_transport(channel),
    );
    client.create(request()).await.unwrap_err()
}

pub(super) async fn reset(reason: h2::Reason) -> Status {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut connection = h2::server::handshake(socket).await.unwrap();
        let (_request, mut response) = connection.accept().await.unwrap().unwrap();
        response.send_reset(reason);
        // Drive the connection until the client sees the reset, not an EOF.
        connection.accept().await
    };
    let status = tokio::select! {
        status = call(address, LIMIT) => status,
        _ = peer => panic!("connection ended before the reset"),
    };
    assert!(
        std::iter::successors(status.source(), |&e| e.source()).any(|e| {
            e.downcast_ref::<h2::Error>().is_some_and(|error| {
                error.is_remote() && error.is_reset() && error.reason() == Some(reason)
            })
        })
    );
    status
}

#[rstest::rstest]
#[case::internal(h2::Reason::INTERNAL_ERROR, Code::Internal)]
#[case::overload(h2::Reason::ENHANCE_YOUR_CALM, Code::ResourceExhausted)]
#[tokio::test]
async fn reset_is_not_a_reply(#[case] reason: h2::Reason, #[case] code: Code) {
    let status = reset(reason).await;
    assert_eq!(status.code(), code);
    assert!(matches!(
        CaptureError::checkpoint(status),
        CaptureError::CheckpointUnconfirmed(_)
    ));
}

#[rstest::rstest]
#[case::deadline(Some(Code::DeadlineExceeded), LIMIT, LIMIT)]
#[case::aborted(Some(Code::Aborted), LIMIT, LIMIT)]
#[case::internal(Some(Code::Internal), LIMIT, LIMIT)]
#[case::client_timeout(None, SHORT, LIMIT)]
#[case::server_timeout(None, LIMIT, SHORT)]
#[tokio::test]
async fn only_a_reply_confirms_completion(
    #[case] reply: Option<Code>,
    #[case] client_timeout: Duration,
    #[case] server_timeout: Duration,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handler = tower::service_fn(move |_| async move {
        let Some(code) = reply else {
            return std::future::pending().await;
        };
        Ok::<_, Infallible>(Status::new(code, "refused").into_http::<tonic::body::Body>())
    });
    // Set the server's GrpcTimeout independently: a grpc-timeout request
    // header would also arm the client timer and race the server's answer.
    let server = tonic::transport::Server::builder()
        .timeout(server_timeout)
        .serve_with_incoming(
            handler,
            tokio_stream::wrappers::TcpListenerStream::new(listener),
        );
    let status = tokio::select! {
        status = call(address, client_timeout) => status,
        result = server => panic!("server exited: {result:?}"),
    };
    assert_eq!(status.code(), reply.unwrap_or(Code::Cancelled));
    if client_timeout == SHORT {
        assert!(
            std::iter::successors(status.source(), |&e| e.source())
                .any(|e| e.is::<tonic::TimeoutExpired>())
        );
    } else {
        assert!(status.source().is_none());
    }
    assert_eq!(
        matches!(CaptureError::checkpoint(status), CaptureError::Failed(_)),
        reply.is_some()
    );
}
