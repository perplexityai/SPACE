use pplx_space_host_layout::identities::users;
use pplx_space_uds_peer_auth::PeerIdentity;
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tonic::transport::Channel;

use super::*;
use crate::proto::node_manager_client::NodeManagerClient;
use crate::proto::node_manager_server::NodeManagerServer;
use crate::service::tests::service_tests::service_for_unit_tests;

struct Served {
    client: NodeManagerClient<Channel>,
    shutdown: CancellationToken,
    server: tokio::task::JoinHandle<()>,
}

/// The node's service on a socket, seeing every caller as `peer`.
async fn serve_to(peer: PeerIdentity) -> Served {
    let service = service_for_unit_tests().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let node = NodeManagerServer::with_interceptor(service, move |mut request: Request<()>| {
        request.extensions_mut().insert(peer.clone());
        Ok(request)
    });
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(node)
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stop.cancelled_owned(),
            )
            .await
            .unwrap();
    });
    let client = NodeManagerClient::connect(format!("http://{address}"))
        .await
        .unwrap();
    Served {
        client,
        shutdown,
        server,
    }
}

impl Served {
    async fn stop(self) {
        drop(self.client);
        self.shutdown.cancel();
        self.server.await.unwrap();
    }
}

// A node service that may read the node's status, but not act on a sandbox's
// snapshots.
fn node_api_peer() -> PeerIdentity {
    PeerIdentity::new(
        users::SPACE_NODEAPI.uid,
        users::SPACE_NODEAPI.primary_group.gid,
        None,
    )
}

// An empty request: the stub reads nothing of it.
#[tokio::test]
async fn test_sandbox_volume_seal_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;

    let answer = served
        .client
        .test_sandbox_volume_seal(TestSandboxVolumeSealRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        test_sandbox_volume_seal_response::Outcome::Unsupported
    );
    assert!(answer.volumes.is_empty());
    assert_eq!(answer.answered(), None);

    served.stop().await;
}

#[tokio::test]
async fn test_sandbox_volume_seal_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .test_sandbox_volume_seal(TestSandboxVolumeSealRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}

// An empty request: the stub reads nothing of it.
#[tokio::test]
async fn seal_sandbox_volumes_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;

    let answer = served
        .client
        .seal_sandbox_volumes(SealSandboxVolumesRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        seal_sandbox_volumes_response::Outcome::Unsupported
    );
    assert!(answer.volumes.is_empty());
    assert_eq!(answer.answered(), None);
    assert_eq!(answer.node_boot, "");

    served.stop().await;
}

#[tokio::test]
async fn seal_sandbox_volumes_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .seal_sandbox_volumes(SealSandboxVolumesRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}

// An empty request: the stub reads nothing of it.
#[tokio::test]
async fn read_sandbox_volume_rows_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;

    let answer = served
        .client
        .read_sandbox_volume_rows(ReadSandboxVolumeRowsRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        read_sandbox_volume_rows_response::Outcome::Unsupported
    );
    assert!(answer.volumes.is_empty());
    assert_eq!(answer.answered(), None);
    assert_eq!(answer.node_boot, "");

    served.stop().await;
}

#[tokio::test]
async fn read_sandbox_volume_rows_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .read_sandbox_volume_rows(ReadSandboxVolumeRowsRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}

// An empty request: the stub reads nothing of it.
#[tokio::test]
async fn list_unstored_sandbox_volumes_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;

    let answer = served
        .client
        .list_unstored_sandbox_volumes(ListUnstoredSandboxVolumesRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        list_unstored_sandbox_volumes_response::Outcome::Unsupported
    );
    assert!(answer.volumes.is_empty());
    assert!(!answer.complete);
    assert_eq!(answer.unreadable_records, 0);
    assert_eq!(answer.node_boot, "");

    served.stop().await;
}

#[tokio::test]
async fn list_unstored_sandbox_volumes_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .list_unstored_sandbox_volumes(ListUnstoredSandboxVolumesRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}
