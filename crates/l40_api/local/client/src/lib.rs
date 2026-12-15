//! Client transport for an explicitly selected local SPACE deployment.
//!
//! Connection does not install or launch a service. Applications own bootstrap
//! and select the deployment socket; they must not infer ownership from a PID.

use std::time::Duration;

use pplx_space_common_grpc::{UdsConnectError, connect_uds_channel_with_endpoint};
pub use pplx_space_unix_socket_path::UnixSocketPath;
use tonic::transport::{Channel, Endpoint};
use tonic_health::pb::{HealthCheckRequest, health_check_response::ServingStatus};

pub use pplx_space_local_protocol::proto;

pub type LocalApiClient = proto::local_service_client::LocalServiceClient<
    pplx_space_common_grpc::GrpcClientTrace<Channel>,
>;

#[derive(Clone, Debug)]
pub struct LocalClient {
    channel: Channel,
}

#[derive(Debug, thiserror::Error)]
#[error("failed to connect to local SPACE: {0}")]
pub struct ConnectError(#[from] UdsConnectError);

impl LocalClient {
    /// Generated application API methods. Each handle shares the connection;
    /// callers can issue independent requests without locking a global client.
    /// No mutation or exec is automatically retried.
    pub fn api(&self) -> LocalApiClient {
        proto::local_service_client::LocalServiceClient::new(
            pplx_space_common_grpc::trace_grpc_client_transport(self.channel.clone()),
        )
    }

    /// Connect to a deployment, with bounded connection and request deadlines.
    pub async fn connect(socket: &UnixSocketPath) -> Result<Self, ConnectError> {
        let endpoint = Endpoint::from_static("http://localhost")
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(5));
        let channel =
            connect_uds_channel_with_endpoint("space-local-svc", socket.as_path(), endpoint)
                .await?;
        Ok(Self { channel })
    }

    /// Whether the local service is serving requests, independent of runtime availability.
    pub async fn is_serving(&self) -> Result<bool, tonic::Status> {
        let response = tonic_health::pb::health_client::HealthClient::new(self.channel.clone())
            .check(HealthCheckRequest {
                service: "space-local-svc".to_owned(),
            })
            .await?
            .into_inner();
        Ok(response.status == ServingStatus::Serving as i32)
    }
}
