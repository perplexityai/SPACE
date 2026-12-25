use pplx_space_host_layout::identities::{ALL_USERS, user_names};
use pplx_space_uds_peer_auth::PeerIdentity;

use super::*;
use crate::service::tests::service_tests::{root_request, service_for_unit_tests};

struct FixedVolumeDevice(Option<bool>);

#[tonic::async_trait]
impl VolumeDeviceProbe for FixedVolumeDevice {
    async fn check(&self) -> Option<bool> {
        self.0
    }
}

#[tokio::test]
async fn node_manager_does_not_yet_serve_s3_volumes() {
    let service = service_for_unit_tests().await;

    let answer = service
        .volume_capabilities_rpc(root_request(GetVolumeCapabilitiesRequest {}))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(
        answer,
        GetVolumeCapabilitiesResponse {
            serves_s3_volumes: false,
            device_check: None,
        }
    );
}

#[tokio::test]
async fn the_answer_carries_the_device_check_as_the_probe_gave_it() {
    let mut service = service_for_unit_tests().await;

    for result in [Some(true), Some(false), None] {
        service.volume_device_probe = std::sync::Arc::new(FixedVolumeDevice(result));
        let answer = service
            .volume_capabilities_rpc(root_request(GetVolumeCapabilitiesRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(answer.device_check, result);
    }
}

/// Asked through the handler by every service user the repository defines, the
/// answer goes to exactly those the node status allow list admits.
#[tokio::test]
async fn volume_capabilities_go_to_the_node_status_readers() {
    let service = service_for_unit_tests().await;
    let mut refused = Vec::new();

    for user in ALL_USERS {
        let peer = PeerIdentity::new(user.uid, user.primary_group.gid, None);
        let admitted = service
            .peer_authorizer
            .authorize_identity(peer.clone(), "GetVolumeCapabilities", ALLOW_NODE_STATUS)
            .is_ok();
        let mut request = Request::new(GetVolumeCapabilitiesRequest {});
        request.extensions_mut().insert(peer);

        let answer = service.volume_capabilities_rpc(request).await;

        if user.name == user_names::SPACE_NODECTL {
            assert!(answer.is_ok(), "node-ctl gets an answer");
        }
        assert_eq!(answer.is_ok(), admitted, "{}", user.name);
        if let Err(status) = answer {
            assert_eq!(
                status.code(),
                tonic::Code::PermissionDenied,
                "{}",
                user.name
            );
            refused.push(user.name);
        }
    }
    assert!(refused.contains(&user_names::SPACE_TMPLMGR), "{refused:?}");
}
