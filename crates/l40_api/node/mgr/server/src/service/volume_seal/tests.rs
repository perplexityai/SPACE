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

/// As `serve_to`, with a caller that may have no peer credentials and a node
/// that may be stopping.
async fn serve_with(peer: Option<PeerIdentity>, node_is_stopping: bool) -> Served {
    let service = service_for_unit_tests().await;
    if node_is_stopping {
        service.pool.shutdown_token.cancel();
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let node = NodeManagerServer::with_interceptor(service, move |mut request: Request<()>| {
        if let Some(peer) = peer.clone() {
            request.extensions_mut().insert(peer);
        }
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

/// The outcome number, or the refusal's code, of each of the four calls, in the
/// order test, seal, rows, list.
async fn four_answers(client: &mut NodeManagerClient<Channel>) -> [Result<i32, Code>; 4] {
    let test = client
        .test_sandbox_volume_seal(TestSandboxVolumeSealRequest::default())
        .await;
    let seal = client
        .seal_sandbox_volumes(SealSandboxVolumesRequest::default())
        .await;
    let rows = client
        .read_sandbox_volume_rows(ReadSandboxVolumeRowsRequest::default())
        .await;
    let list = client
        .list_unstored_sandbox_volumes(ListUnstoredSandboxVolumesRequest::default())
        .await;
    [
        test.map(|reply| reply.into_inner().outcome)
            .map_err(|status| status.code()),
        seal.map(|reply| reply.into_inner().outcome)
            .map_err(|status| status.code()),
        rows.map(|reply| reply.into_inner().outcome)
            .map_err(|status| status.code()),
        list.map(|reply| reply.into_inner().outcome)
            .map_err(|status| status.code()),
    ]
}

/// Root and the sandbox manager may call each of the four; no other
/// local role may, and neither may a user that only shares the manager's group.
#[tokio::test]
async fn each_call_lets_in_root_and_the_sandbox_manager_and_no_other() {
    let unsupported: [Result<i32, Code>; 4] = [
        Ok(test_sandbox_volume_seal_response::Outcome::Unsupported as i32),
        Ok(seal_sandbox_volumes_response::Outcome::Unsupported as i32),
        Ok(read_sandbox_volume_rows_response::Outcome::Unsupported as i32),
        Ok(list_unstored_sandbox_volumes_response::Outcome::Unsupported as i32),
    ];
    let refused = [Err(Code::PermissionDenied); 4];
    let peer_of = |uid: u32, gid: u32| PeerIdentity::new(uid, gid, None);
    let peers = [
        ("root", peer_of(0, 0), unsupported),
        (
            "the sandbox manager",
            peer_of(
                users::SPACE_SBXMGR.uid,
                users::SPACE_SBXMGR.primary_group.gid,
            ),
            unsupported,
        ),
        ("the node API", node_api_peer(), refused),
        (
            "nodectl",
            peer_of(
                users::SPACE_NODECTL.uid,
                users::SPACE_NODECTL.primary_group.gid,
            ),
            refused,
        ),
        (
            "the template manager",
            peer_of(
                users::SPACE_TMPLMGR.uid,
                users::SPACE_TMPLMGR.primary_group.gid,
            ),
            refused,
        ),
        (
            "the volume manager",
            peer_of(
                users::SPACE_VOLMGR.uid,
                users::SPACE_VOLMGR.primary_group.gid,
            ),
            refused,
        ),
        (
            "the runtime manager",
            peer_of(users::SPACE_RTMGR.uid, users::SPACE_RTMGR.primary_group.gid),
            refused,
        ),
        (
            "a foreign user in the sandbox manager's group",
            peer_of(4_000_000_000, users::SPACE_SBXMGR.primary_group.gid),
            refused,
        ),
    ];
    for (who, peer, wanted) in peers {
        let mut served = serve_with(Some(peer), false).await;
        assert_eq!(four_answers(&mut served.client).await, wanted, "{who}");
        served.stop().await;
    }
}

/// No credentials is refused; a stopping node is "unavailable", and a
/// peer that may not call learns nothing of the node's state.
#[tokio::test]
async fn no_credentials_and_a_stopping_node() {
    for (peer, stopping, code) in [
        (None, false, Code::Unauthenticated),
        (Some(PeerIdentity::new(0, 0, None)), true, Code::Unavailable),
        (Some(node_api_peer()), true, Code::PermissionDenied),
    ] {
        let mut served = serve_with(peer, stopping).await;
        assert_eq!(
            four_answers(&mut served.client).await,
            [Err(code); 4],
            "{code:?}"
        );
        served.stop().await;
    }
}

/// Whatever root sends, the stub says no boot, no volume and no
/// "complete". The stub does not check the request.
#[tokio::test]
async fn the_stub_never_says_a_boot_a_volume_or_complete() {
    const SANDBOX: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    const BOOT: &str = "3f2b9c1e-7a4d-4e0b-9c55-0d1a2b3c4d5e";
    const VOLUME: &str = "00000000-0000-4000-8000-000000000001";

    let mut served = serve_with(Some(PeerIdentity::new(0, 0, None)), false).await;
    for sandbox_id in [SANDBOX, "not a sandbox"] {
        let test = served
            .client
            .test_sandbox_volume_seal(TestSandboxVolumeSealRequest {
                sandbox_id: sandbox_id.into(),
                flush: true,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            test.outcome(),
            test_sandbox_volume_seal_response::Outcome::Unsupported
        );
        assert!(test.volumes.is_empty());
        assert!(!test.may_seal(VOLUME));
        assert!(!test.flush_failed(VOLUME));

        let seal = served
            .client
            .seal_sandbox_volumes(SealSandboxVolumesRequest {
                sandbox_id: sandbox_id.into(),
                try_id: "try-1".into(),
                volume_ids: vec![VOLUME.into()],
                checkpoint_name: Some("point".into()),
                artifact_id: Some(SANDBOX.into()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            seal.outcome(),
            seal_sandbox_volumes_response::Outcome::Unsupported
        );
        assert!(seal.volumes.is_empty());
        assert_eq!(seal.node_boot, "");
        assert!(!seal.same_boot(BOOT));
        assert_eq!(seal.node_boot(), None);
        assert_eq!(seal.value_to_record(VOLUME), None);
        assert_eq!(seal.made_layer_size_bytes(VOLUME), None);
        assert!(!seal.flush_failed(VOLUME));

        let rows = served
            .client
            .read_sandbox_volume_rows(ReadSandboxVolumeRowsRequest {
                sandbox_id: sandbox_id.into(),
                volume_ids: vec![VOLUME.into()],
                level: 2,
                wait_ms: 30_000,
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            rows.outcome(),
            read_sandbox_volume_rows_response::Outcome::Unsupported
        );
        assert!(rows.volumes.is_empty());
        assert_eq!(rows.node_boot, "");
        assert!(!rows.same_boot(BOOT));
        assert!(!rows.nothing_owed(VOLUME, BOOT));

        let list = served
            .client
            .list_unstored_sandbox_volumes(ListUnstoredSandboxVolumesRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            list.outcome(),
            list_unstored_sandbox_volumes_response::Outcome::Unsupported
        );
        assert!(list.volumes.is_empty());
        assert_eq!(list.node_boot, "");
        assert!(!list.complete);
        assert_eq!(list.unreadable_records, 0);
        assert!(!list.same_boot(BOOT));
        assert!(!list.nothing_left(SANDBOX.parse().unwrap(), BOOT));
    }
    served.stop().await;
}
