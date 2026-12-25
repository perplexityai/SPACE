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

// The stub reads nothing: a request that the form check refuses, the empty one,
// gets the same answer as a good one.
#[tokio::test]
async fn empty_sandbox_volume_stub_answers_unsupported() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;
    let good = EmptySandboxVolumeRequest {
        sandbox_id: "019d84bd-280d-7331-99c6-b63377f3a3a2".into(),
        volume_id: "00000000-0000-4000-8000-000000000001".into(),
        operation_id: "00000000-0000-4000-8000-00000000000a".into(),
        counter: 1,
        execution_fence: Some(Default::default()),
    };
    assert_eq!(good.validate(), Ok(()));
    let refused_by_form = EmptySandboxVolumeRequest::default();
    assert!(refused_by_form.validate().is_err());

    for request in [good, refused_by_form] {
        let answer = served
            .client
            .empty_sandbox_volume(request)
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            answer.outcome(),
            empty_sandbox_volume_response::Outcome::EmptyUnsupported
        );
        assert!(!answer.nothing_changed);
        assert!(!answer.emptied());
    }

    served.stop().await;
}

#[tokio::test]
async fn empty_sandbox_volume_stub_refuses_a_peer_that_may_not_call() {
    let mut served = serve_to(node_api_peer()).await;

    let refused = served
        .client
        .empty_sandbox_volume(EmptySandboxVolumeRequest::default())
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);

    served.stop().await;
}

fn peer(uid: u32, gid: u32) -> PeerIdentity {
    PeerIdentity::new(uid, gid, None)
}

async fn answer_to(
    peer: Option<PeerIdentity>,
    request: EmptySandboxVolumeRequest,
) -> Result<EmptySandboxVolumeResponse, Status> {
    let service = service_for_unit_tests().await;
    let mut request = Request::new(request);
    if let Some(peer) = peer {
        request.extensions_mut().insert(peer);
    }
    service
        .empty_sandbox_volume(request)
        .await
        .map(Response::into_inner)
}

// Each caller class. The request is the empty one: a refusal must not
// depend on its form.
#[tokio::test]
async fn only_root_and_sandbox_manager_may_empty() {
    let sbxmgr = users::SPACE_SBXMGR;
    for (uid, gid) in [(0, 0), (sbxmgr.uid, sbxmgr.primary_group.gid)] {
        let answer = answer_to(Some(peer(uid, gid)), Default::default())
            .await
            .unwrap();
        assert_eq!(
            answer.outcome(),
            empty_sandbox_volume_response::Outcome::EmptyUnsupported,
            "uid {uid}"
        );
    }
    let mut refused: Vec<(u32, u32)> = [
        users::SPACE_NODEAPI,
        users::SPACE_NODECTL,
        users::SPACE_TMPLMGR,
        users::SPACE_VOLMGR,
        users::SPACE_RTMGR,
    ]
    .into_iter()
    .map(|user| (user.uid, user.primary_group.gid))
    .collect();
    // No account of this product.
    refused.push((4_000_000_000, 4_000_000_000));
    for (uid, gid) in refused {
        let error = answer_to(Some(peer(uid, gid)), Default::default())
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::PermissionDenied, "uid {uid}");
        assert!(error.message().ends_with("EmptySandboxVolume"));
    }
}

// No credentials on the request.
#[tokio::test]
async fn an_empty_without_credentials_is_unauthenticated() {
    let error = answer_to(None, Default::default()).await.unwrap_err();
    assert_eq!(error.code(), Code::Unauthenticated);
}

// A huge ID is not read. One above tonic's 4 MiB decode limit never
// reaches the method: a status and not an outcome.
#[tokio::test]
async fn a_huge_volume_id_is_answered_or_refused_by_size() {
    let mut served = serve_to(PeerIdentity::new(0, 0, None)).await;
    let huge = |len: usize| EmptySandboxVolumeRequest {
        volume_id: "a".repeat(len),
        ..Default::default()
    };
    let answer = served
        .client
        .empty_sandbox_volume(huge(1 << 20))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        answer.outcome(),
        empty_sandbox_volume_response::Outcome::EmptyUnsupported
    );
    let error = served
        .client
        .empty_sandbox_volume(huge(5 << 20))
        .await
        .unwrap_err();
    // Must not be Unimplemented: the client reads that as "nothing changed".
    assert_eq!(error.code(), Code::OutOfRange);
    served.stop().await;
}

// A node that is stopping refuses, and tells only a permitted caller so.
#[tokio::test]
async fn a_stopping_node_refuses_an_empty_as_unavailable() {
    let service = service_for_unit_tests().await;
    service.pool.shutdown_token.cancel();
    for (peer, code) in [
        (PeerIdentity::new(0, 0, None), Code::Unavailable),
        (node_api_peer(), Code::PermissionDenied),
    ] {
        let mut request = Request::new(EmptySandboxVolumeRequest::default());
        request.extensions_mut().insert(peer);
        let error = service.empty_sandbox_volume(request).await.unwrap_err();
        assert_eq!(error.code(), code);
    }
}
