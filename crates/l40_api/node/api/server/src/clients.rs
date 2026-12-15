use pplx_space_build_mgr_client::BuildManagerGrpcClient;
use pplx_space_node_mgr_client::NodeManagerGrpcClient;
use pplx_space_sbx_mgr_client::SandboxManagerGrpcClient;
use pplx_space_template_mgr_client::TemplateManagerGrpcClient;

/// Which of node-api's sandbox-manager connections carries a call.
///
/// Every call on one HTTP/2 connection draws on that connection's flow-control
/// window, and a stream whose reader is slow holds its unread bytes against
/// it. Node-api therefore forwards unary calls on one connection and calls
/// that stream in either direction on another, so backpressure on a stream
/// does not hold up a unary call to sandbox-manager.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SbxConnection {
    /// Unary calls.
    Control,
    /// Calls that stream in either direction.
    Streams,
}

/// Holds tonic client connections to all internal backend services.
///
/// Tonic clients are cheaply cloneable -- they share the underlying HTTP/2
/// channel, so cloning gives a new handle over the same connection.
///
/// template-manager is deployed on both worker and builder nodes.
/// (template-builder is builder-only, but that is a separate service.)
#[derive(Clone)]
pub struct BackendClients {
    sbx: SandboxManagerGrpcClient,
    /// A second connection to sandbox-manager; see [`SbxConnection::Streams`].
    sbx_streams: SandboxManagerGrpcClient,
    node: NodeManagerGrpcClient,
    tmpl: TemplateManagerGrpcClient,
    build_mgr: BuildManagerGrpcClient,
    /// Where node-api asks sandbox-manager's health service which
    /// capabilities it serves.
    sbx_health_socket: std::path::PathBuf,
    /// Where a restart-handoff replay reaches sandbox-manager's successor in
    /// tests, which have no sandbox-manager socket to dial.
    #[cfg(test)]
    sbx_successor: Option<SandboxManagerGrpcClient>,
    /// When sandbox-manager's restart drain last refused a client-streamed
    /// write; see [`crate::restart_handoff::sbx_streams_for_write`].
    write_handoff: WriteHandoff,
}

/// When sandbox-manager's restart drain last refused a `SpacedWrite` this
/// node-api forwarded, shared by every clone of one [`BackendClients`].
pub(crate) type WriteHandoff = std::sync::Arc<std::sync::Mutex<Option<tokio::time::Instant>>>;

#[derive(Debug, thiserror::Error)]
pub enum BackendClientError {
    #[error("connect to sandbox-manager failed: {0}")]
    Sandbox(#[from] pplx_space_sbx_mgr_client::ConnectError),
    #[error("connect to node-manager failed: {0}")]
    Node(#[from] pplx_space_node_mgr_client::ConnectError),
    #[error("connect to template-manager failed: {0}")]
    Template(#[from] pplx_space_template_mgr_client::ConnectError),
}

impl BackendClients {
    /// Build backend clients without opening dependency connections immediately.
    ///
    /// node-api must be able to serve NodeInfo and gRPC health while a dependency is
    /// down or returning bad data. Individual RPCs surface backend failures.
    pub fn lazy() -> Self {
        Self {
            sbx: pplx_space_sbx_mgr_client::lazy(),
            sbx_streams: pplx_space_sbx_mgr_client::lazy_dedicated(),
            node: pplx_space_node_mgr_client::lazy(),
            tmpl: pplx_space_template_mgr_client::lazy(),
            build_mgr: build_mgr_lazy(),
            sbx_health_socket: pplx_space_sbx_mgr_client::SOCKET_PATH.into(),
            #[cfg(test)]
            sbx_successor: None,
            write_handoff: Default::default(),
        }
    }

    /// Connect to node-local internal services. Build-manager uses a lazy TCP
    /// client so node-api can start before a rolling Deployment settles, and
    /// the sandbox-manager stream connection opens with its first call.
    pub async fn connect() -> Result<Self, BackendClientError> {
        let sbx = pplx_space_sbx_mgr_client::connect().await?;
        let node = pplx_space_node_mgr_client::connect().await?;
        let tmpl = pplx_space_template_mgr_client::connect().await?;
        Ok(Self {
            sbx,
            sbx_streams: pplx_space_sbx_mgr_client::lazy_dedicated(),
            node,
            tmpl,
            build_mgr: build_mgr_lazy(),
            sbx_health_socket: pplx_space_sbx_mgr_client::SOCKET_PATH.into(),
            #[cfg(test)]
            sbx_successor: None,
            write_handoff: Default::default(),
        })
    }

    /// Every backend client on one channel, for tests that serve a fake backend.
    #[cfg(test)]
    pub(crate) fn with_channel(channel: tonic::transport::Channel) -> Self {
        use pplx_space_common_grpc::trace_grpc_client_transport as wrap_grpc_client_channel;
        Self {
            sbx: SandboxManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
            sbx_streams: SandboxManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
            node: NodeManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
            tmpl: TemplateManagerGrpcClient::new(wrap_grpc_client_channel(channel.clone())),
            build_mgr: pplx_space_build_mgr_client::client_with_token(channel, "test-token")
                .expect("test build-manager client"),
            sbx_health_socket: pplx_space_sbx_mgr_client::SOCKET_PATH.into(),
            sbx_successor: None,
            write_handoff: Default::default(),
        }
    }

    pub(crate) fn sbx_health_socket(&self) -> &std::path::Path {
        &self.sbx_health_socket
    }

    pub(crate) fn write_handoff(&self) -> &WriteHandoff {
        &self.write_handoff
    }

    /// Carry streamed sandbox-manager calls on `channel`, apart from the rest.
    #[cfg(test)]
    pub(crate) fn with_sbx_streams(mut self, channel: tonic::transport::Channel) -> Self {
        use pplx_space_common_grpc::trace_grpc_client_transport as wrap_grpc_client_channel;
        self.sbx_streams = SandboxManagerGrpcClient::new(wrap_grpc_client_channel(channel));
        self
    }

    /// Serve restart-handoff replays from `channel`, as if a successor
    /// sandbox-manager owned the socket.
    #[cfg(test)]
    pub(crate) fn with_sbx_successor(mut self, channel: tonic::transport::Channel) -> Self {
        use pplx_space_common_grpc::trace_grpc_client_transport as wrap_grpc_client_channel;
        self.sbx_successor = Some(SandboxManagerGrpcClient::new(wrap_grpc_client_channel(
            channel,
        )));
        self
    }

    /// Ask whether sandbox-manager accepts a capability on `socket`.
    #[cfg(test)]
    pub(crate) fn with_sbx_health_socket(mut self, socket: std::path::PathBuf) -> Self {
        self.sbx_health_socket = socket;
        self
    }

    #[cfg(test)]
    pub(crate) fn sbx_successor_for_tests(&self) -> Option<SandboxManagerGrpcClient> {
        self.sbx_successor.clone()
    }

    /// The sandbox-manager connection for unary calls.
    pub fn sbx(&self) -> SandboxManagerGrpcClient {
        self.sbx.clone()
    }

    /// The sandbox-manager connection for streamed calls.
    pub(crate) fn sbx_streams(&self) -> SandboxManagerGrpcClient {
        self.sbx_streams.clone()
    }

    pub(crate) fn sbx_on(&self, connection: SbxConnection) -> SandboxManagerGrpcClient {
        match connection {
            SbxConnection::Control => self.sbx(),
            SbxConnection::Streams => self.sbx_streams(),
        }
    }

    pub fn node(&self) -> NodeManagerGrpcClient {
        self.node.clone()
    }

    pub fn tmpl(&self) -> TemplateManagerGrpcClient {
        self.tmpl.clone()
    }

    pub fn build_mgr(&self) -> BuildManagerGrpcClient {
        self.build_mgr.clone()
    }
}

fn build_mgr_lazy() -> BuildManagerGrpcClient {
    pplx_space_build_mgr_client::connect_lazy()
        .expect("BuildManager endpoint, TLS trust and bearer credentials must be valid")
}

#[cfg(all(test, feature = "k8s"))]
mod policy_auth_tests;

#[cfg(all(test, feature = "k8s"))]
mod template_auth_tests;

#[cfg(all(test, feature = "k8s"))]
mod template_transfer_auth_tests;

#[cfg(test)]
mod stream_tests;

#[cfg(test)]
mod build_tests;
