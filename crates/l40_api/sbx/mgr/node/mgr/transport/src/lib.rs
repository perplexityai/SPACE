//! How sandbox-manager obtains node-manager clients.
//!
//! Every node-manager client sandbox-manager uses comes from one
//! [`NodeManagerConnector`], which the service hands to the subsystems it
//! constructs. Production uses [`NodeManagerConnector::host`]: each method
//! calls the `pplx-space-node-mgr-client` constructor of the same name, so
//! every client dials node-manager's fixed Unix socket with that
//! constructor's retry policy and connection timing. Tests substitute a
//! transport serving an in-process node-manager.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::expect_used))]

use std::sync::Arc;

pub use pplx_space_node_mgr_client::{ConnectError, NodeManagerGrpcClient};

/// A source of node-manager clients. The methods mirror the client crate's
/// constructors; a caller picks the one whose dial timing it needs.
#[async_trait::async_trait]
pub trait NodeManagerTransport: Send + Sync {
    /// A connected client, dialing under the default connect-retry policy on
    /// its first dial and on every redial after its connection drops.
    async fn connect(&self) -> Result<NodeManagerGrpcClient, ConnectError>;

    /// A connected client after a single dial, for callers that own their
    /// retry loop.
    async fn connect_once(&self) -> Result<NodeManagerGrpcClient, ConnectError>;

    /// A client whose channel dials on first use and reconnects afterwards.
    fn lazy(&self) -> NodeManagerGrpcClient;
}

/// Node-manager's fixed host socket.
struct HostSocket;

#[async_trait::async_trait]
impl NodeManagerTransport for HostSocket {
    async fn connect(&self) -> Result<NodeManagerGrpcClient, ConnectError> {
        pplx_space_node_mgr_client::connect().await
    }

    async fn connect_once(&self) -> Result<NodeManagerGrpcClient, ConnectError> {
        pplx_space_node_mgr_client::connect_once().await
    }

    fn lazy(&self) -> NodeManagerGrpcClient {
        pplx_space_node_mgr_client::lazy()
    }
}

/// Cloneable handle to the node-manager transport.
#[derive(Clone)]
pub struct NodeManagerConnector {
    transport: Arc<dyn NodeManagerTransport>,
}

impl NodeManagerConnector {
    /// Node-manager at [`pplx_space_node_mgr_client::SOCKET_PATH`].
    pub fn host() -> Self {
        Self::new(Arc::new(HostSocket))
    }

    pub fn new(transport: Arc<dyn NodeManagerTransport>) -> Self {
        Self { transport }
    }

    pub async fn connect(&self) -> Result<NodeManagerGrpcClient, ConnectError> {
        self.transport.connect().await
    }

    pub async fn connect_once(&self) -> Result<NodeManagerGrpcClient, ConnectError> {
        self.transport.connect_once().await
    }

    pub fn lazy(&self) -> NodeManagerGrpcClient {
        self.transport.lazy()
    }
}

#[cfg(feature = "test-support")]
#[allow(
    clippy::unwrap_used,
    reason = "a test fake: a poisoned lock or bad fixture fails the test"
)]
pub mod fake;
