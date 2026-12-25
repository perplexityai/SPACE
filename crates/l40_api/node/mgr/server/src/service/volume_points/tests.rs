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
async fn point_volume_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;

    let answer = served
        .client
        .point_volume(PointVolumeRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        point_volume_response::Outcome::PointsUnsupported
    );
    assert_eq!((answer.save_counter, answer.evidence), (None, None));
    assert_eq!(answer.taken_save_counter(), None);
    assert!(!answer.no_point_left());

    served.stop().await;
}

#[tokio::test]
async fn point_volume_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .point_volume(PointVolumeRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}

// An empty request: the stub reads nothing of it.
#[tokio::test]
async fn restore_volume_point_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;

    let answer = served
        .client
        .restore_volume_point(RestoreVolumePointRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        restore_volume_point_response::Outcome::PointsUnsupported
    );
    assert_eq!((answer.save_counter, answer.evidence), (None, None));
    assert_eq!(answer.restored_save_counter(), None);
    assert!(!answer.disk_not_replaced());

    served.stop().await;
}

#[tokio::test]
async fn restore_volume_point_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .restore_volume_point(RestoreVolumePointRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}

// An empty request: the stub reads nothing of it.
#[tokio::test]
async fn drop_volume_points_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;

    let answer = served
        .client
        .drop_volume_points(DropVolumePointsRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        drop_volume_points_response::Outcome::PointsUnsupported
    );
    assert!(!answer.points_dropped());

    served.stop().await;
}

#[tokio::test]
async fn drop_volume_points_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .drop_volume_points(DropVolumePointsRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}

// An empty request: the stub reads nothing of it.
#[tokio::test]
async fn list_sandbox_volumes_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;

    let answer = served
        .client
        .list_sandbox_volumes(ListSandboxVolumesRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        list_sandbox_volumes_response::Outcome::ListUnsupported
    );
    assert!(answer.volumes.is_empty());
    assert_eq!(answer.listed(), None);

    served.stop().await;
}

#[tokio::test]
async fn list_sandbox_volumes_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .list_sandbox_volumes(ListSandboxVolumesRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}
