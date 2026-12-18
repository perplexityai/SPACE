use std::time::Duration;

use futures_util::FutureExt;
use pplx_space_openshell_protocol::COMPUTE_CONTRACT_CAPABILITY;
use pplx_space_openshell_protocol::openshell::compute::v1::{
    WatchSandboxesDeletedEvent, watch_sandboxes_event::Payload,
};
use pplx_space_openshell_protocol::openshell::extension::v1::{PeerMetadata, ProtocolVersion};
use tokio::time::timeout;

use super::*;

const TIMEOUT: Duration = Duration::from_secs(2);

fn config() -> DriverConfig {
    DriverConfig::new(
        "driver.sock".into(),
        "http://127.0.0.1:8080".parse().unwrap(),
    )
}

#[tokio::test]
async fn get_capabilities_advertises_gateway_lifecycle_only_when_enabled() {
    let mut enabled = config();
    enabled.gateway_manages_lifecycle = true;
    for (config, expected) in [(config(), false), (enabled, true)] {
        let driver = SpaceComputeDriver::new(config, CancellationToken::new());
        let request = Request::new(GetCapabilitiesRequest {
            gateway: Some(PeerMetadata {
                protocol_version: Some(ProtocolVersion { major: 1, minor: 0 }),
                implementation_name: "openshell/gateway".into(),
                implementation_version: "0.1.13".into(),
                supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.into()],
                required_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.into()],
            }),
        });
        let response = timeout(TIMEOUT, driver.get_capabilities(request))
            .await
            .expect("capability handshake timed out")
            .unwrap()
            .into_inner();
        assert_eq!(response.gateway_manages_lifecycle, expected);
    }
}

#[tokio::test]
async fn workspace_rpcs_report_unimplemented() {
    let driver = SpaceComputeDriver::new(config(), CancellationToken::new());
    let ensure = driver.ensure_workspace(Request::new(EnsureWorkspaceRequest {
        workspace: "test".into(),
    }));
    let delete = driver.delete_workspace(Request::new(DeleteWorkspaceRequest {
        workspace: "test".into(),
    }));
    let (ensure, delete) = timeout(TIMEOUT, futures_util::future::join(ensure, delete))
        .await
        .expect("workspace RPCs timed out");
    assert_eq!(ensure.unwrap_err().code(), tonic::Code::Unimplemented);
    assert_eq!(delete.unwrap_err().code(), tonic::Code::Unimplemented);
}

async fn watch(
    driver: &SpaceComputeDriver,
) -> <SpaceComputeDriver as ComputeDriver>::WatchSandboxesStream {
    timeout(
        TIMEOUT,
        driver.watch_sandboxes(Request::new(WatchSandboxesRequest {})),
    )
    .await
    .expect("watch did not open")
    .unwrap()
    .into_inner()
}

#[tokio::test]
async fn dropping_idle_watches_releases_subscriptions_immediately() {
    let driver = SpaceComputeDriver::new(config(), CancellationToken::new());
    let baseline = driver.events.receiver_count();
    for _ in 0..100 {
        drop(watch(&driver).await);
    }
    assert_eq!(driver.events.receiver_count(), baseline);
}

#[tokio::test]
async fn idle_watch_ends_on_shutdown() {
    let shutdown_token = CancellationToken::new();
    let driver = SpaceComputeDriver::new(config(), shutdown_token.clone());
    let mut stream = watch(&driver).await;
    assert!(stream.next().now_or_never().is_none());
    shutdown_token.cancel();
    assert!(
        timeout(TIMEOUT, stream.next())
            .await
            .expect("watch did not close")
            .is_none()
    );
}

#[tokio::test]
async fn watch_delivers_sandbox_events() {
    let driver = SpaceComputeDriver::new(config(), CancellationToken::new());
    let mut stream = watch(&driver).await;
    let event = WatchSandboxesEvent {
        payload: Some(Payload::Deleted(WatchSandboxesDeletedEvent {
            sandbox_id: "sandbox-1".into(),
        })),
    };
    driver.events.send(event.clone()).unwrap();
    let received = timeout(TIMEOUT, stream.next())
        .await
        .expect("event not delivered");
    assert_eq!(received.unwrap().unwrap(), event);
}
