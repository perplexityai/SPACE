//! Unix domain socket gRPC server for [`SpaceComputeDriver`].

use std::future::Future;
use std::path::Path;

use anyhow::Context;
use pplx_space_openshell_protocol::openshell::compute::v1::compute_driver_server::ComputeDriverServer;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;

use crate::config::DriverConfig;
use crate::service::SpaceComputeDriver;

/// Binds the configured Unix domain socket and serves `ComputeDriver` until
/// `shutdown` resolves.
pub async fn serve<F>(config: DriverConfig, shutdown: F) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send,
{
    config
        .validate()
        .context("invalid SPACE OpenShell driver configuration")?;

    let socket_path = config.socket_path.clone();
    prepare_socket_path(&socket_path)?;

    let listener = UnixListener::bind(&socket_path)
        .with_context(|| format!("failed to bind Unix socket at {}", socket_path.display()))?;
    let incoming = UnixListenerStream::new(listener);

    tracing::info!(
        socket = %socket_path.display(),
        space_api_endpoint = %config.space_api_endpoint,
        "listening for OpenShell Gateway ComputeDriver requests"
    );

    let service = SpaceComputeDriver::new(config);
    let result = Server::builder()
        .add_service(ComputeDriverServer::new(service))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
        .context("OpenShell ComputeDriver gRPC server failed");

    if let Err(err) = std::fs::remove_file(&socket_path)
        && err.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(
            socket = %socket_path.display(),
            error = %err,
            "failed to remove Unix socket on shutdown"
        );
    }

    result
}

fn prepare_socket_path(socket_path: &Path) -> anyhow::Result<()> {
    if let Some(parent) = socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed to create parent directory {} for Unix socket",
                parent.display()
            )
        })?;
    }
    if let Err(err) = std::fs::remove_file(socket_path)
        && err.kind() != std::io::ErrorKind::NotFound
    {
        return Err(err).with_context(|| {
            format!(
                "failed to clear stale Unix socket at {}",
                socket_path.display()
            )
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use hyper_util::rt::TokioIo;
    use pplx_space_openshell_protocol::COMPUTE_CONTRACT_CAPABILITY;
    use pplx_space_openshell_protocol::openshell::compute::v1::compute_driver_client::ComputeDriverClient;
    use pplx_space_openshell_protocol::openshell::compute::v1::{
        AuthenticateSandboxRequest, GetCapabilitiesRequest, ListSandboxesRequest,
        SuspendSandboxRequest,
    };
    use pplx_space_openshell_protocol::openshell::extension::v1::{PeerMetadata, ProtocolVersion};
    use tokio::net::UnixStream;
    use tokio::sync::oneshot;
    use tonic::Code;
    use tonic::transport::{Endpoint, Uri};
    use tower::service_fn;

    use super::*;
    use crate::capabilities::{
        CAP_NO_GUEST_SUPERVISOR, CAP_SANDBOX_WIDE_NETWORK_POLICY, DRIVER_NAME,
    };

    async fn connect_uds(
        socket_path: std::path::PathBuf,
    ) -> ComputeDriverClient<tonic::transport::Channel> {
        let channel = Endpoint::try_from("http://[::]:50051")
            .expect("static URI is valid")
            .connect_with_connector(service_fn(move |_: Uri| {
                let path = socket_path.clone();
                async move {
                    let stream = UnixStream::connect(path).await?;
                    Ok::<_, std::io::Error>(TokioIo::new(stream))
                }
            }))
            .await
            .expect("client should connect to Unix socket");
        ComputeDriverClient::new(channel)
    }

    #[tokio::test]
    async fn unix_socket_handshake_and_unsupported_rpcs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sock = dir.path().join("space-driver.sock");
        let cfg = DriverConfig::new(sock.clone(), "https://space.example".to_owned());

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            serve(cfg, async {
                let _ = shutdown_rx.await;
            })
            .await
        });

        // Wait briefly for the Unix socket file to appear.
        for _ in 0..50 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(sock.exists(), "driver did not create Unix socket");

        let mut client = connect_uds(sock.clone()).await;

        // 1. Compatible gateway handshake succeeds.
        let caps = client
            .get_capabilities(GetCapabilitiesRequest {
                gateway: Some(PeerMetadata {
                    protocol_version: Some(ProtocolVersion { major: 1, minor: 0 }),
                    implementation_name: "openshell/gateway".to_owned(),
                    implementation_version: "0.1.13".to_owned(),
                    supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
                    required_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
                }),
            })
            .await
            .expect("compatible handshake must succeed")
            .into_inner();
        assert_eq!(caps.driver_name, DRIVER_NAME);
        assert!(caps.driver_reports_runtime_readiness);
        assert!(!caps.supports_sandbox_authentication);
        let supported = caps
            .extension
            .expect("extension metadata")
            .supported_capabilities;
        assert!(supported.iter().any(|c| c == CAP_NO_GUEST_SUPERVISOR));
        assert!(
            supported
                .iter()
                .any(|c| c == CAP_SANDBOX_WIDE_NETWORK_POLICY)
        );

        // 2. Gateway demanding an unsupported capability fails closed.
        let err = client
            .get_capabilities(GetCapabilitiesRequest {
                gateway: Some(PeerMetadata {
                    protocol_version: Some(ProtocolVersion { major: 1, minor: 0 }),
                    implementation_name: "openshell/gateway".to_owned(),
                    implementation_version: "0.1.13".to_owned(),
                    supported_capabilities: vec![COMPUTE_CONTRACT_CAPABILITY.to_owned()],
                    required_capabilities: vec![
                        "openshell.compute.per-program-network-policy".to_owned(),
                    ],
                }),
            })
            .await
            .expect_err("unsupported required capability must be rejected");
        assert_eq!(err.code(), Code::FailedPrecondition);

        // 3. Startup inventory returns empty list cleanly.
        let list = client
            .list_sandboxes(ListSandboxesRequest {})
            .await
            .expect("list_sandboxes should succeed")
            .into_inner();
        assert!(list.sandboxes.is_empty());

        // 4. Unsupported guest-auth and suspend RPCs fail closed with UNIMPLEMENTED.
        let auth_err = client
            .authenticate_sandbox(AuthenticateSandboxRequest {
                credential: "unused".to_owned(),
                supervisor_registration: false,
            })
            .await
            .expect_err("authenticate_sandbox must be unimplemented");
        assert_eq!(auth_err.code(), Code::Unimplemented);

        let suspend_err = client
            .suspend_sandbox(SuspendSandboxRequest {
                sandbox: "sbx-1".to_owned(),
            })
            .await
            .expect_err("suspend_sandbox must be unimplemented");
        assert_eq!(suspend_err.code(), Code::Unimplemented);

        let _ = shutdown_tx.send(());
        server_task
            .await
            .expect("server join")
            .expect("server clean shutdown");
        assert!(!sock.exists(), "socket file should be removed on shutdown");
    }
}
