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
