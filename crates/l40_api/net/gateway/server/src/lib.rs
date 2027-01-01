pub mod certificates;
pub use pplx_space_net_gateway_client::{PRINT_CAPABILITIES_FLAG, capabilities_json};

/// The capabilities this build of net-gateway implements. The probe and the
/// gateway's status both report from this list. It belongs to the gateway, not
/// the client contract, so a client cannot mistake its own build's list for
/// what an installed or running gateway supports.
pub const SUPPORTED_CAPABILITIES: &[&str] = &[];
pub mod control;
pub mod debug;
pub mod dns;
pub mod egress;
pub mod ingress;
pub mod inherited;
pub mod known_egress;
pub mod metrics;
pub use pplx_space_net_gateway_reserved_dns as reserved_dns;
pub mod resource_budget;
pub mod route_verification;
mod run;
mod sandbox_span;
pub mod sniff;
pub mod state;
pub mod stats;
pub mod tcp_proxy;
pub mod tls_interception;
pub mod tls_sni;
pub mod udp_proxy;
pub mod upstream_proxy;

pub use pplx_space_net_gateway_client::connect;
pub use pplx_space_net_gateway_client::connect_path;
pub use pplx_space_net_gateway_client::control_socket_path;
pub use pplx_space_net_gateway_client::orig_dst;
pub use pplx_space_net_gateway_client::proto;
pub use pplx_space_net_gateway_client::{TCP_PROXY_PORT, UDP_MAPPING_TIMEOUT_SECS, UDP_PROXY_PORT};
pub use run::{InitialPolicyState, NetGatewayRunConfig, RunNetGatewayError, SERVICE_NAME, run};
pub use state::{HydrateNetworkStateError, NetworkPolicyFromHostControlError};
