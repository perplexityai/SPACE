//! External OpenShell compute driver for SPACE.
//!
//! Runs beside an unmodified upstream OpenShell Gateway over a local Unix
//! domain socket, advertises SPACE's host-enforced capability posture (no guest
//! supervisor, one sandbox-wide network policy), and delegates sandbox
//! lifecycle operations to the SPACE native API.

pub mod admission;
pub mod binding;
pub mod capabilities;
pub mod config;
pub mod filesystem;
pub mod lifecycle;
pub mod policy;
pub mod server;
pub mod service;
pub mod session_store;
pub mod space_api;
mod status;
#[cfg(test)]
mod test_support;

pub use config::{ConfigError, DriverConfig, SpaceApiEndpoint, parse_network_policy};
pub use pplx_space_net_common::{DomainName, NetworkPolicyV1};
pub use server::serve;
pub use service::SpaceComputeDriver;
pub use space_api::{HttpSpaceApi, SpaceApi, SpaceApiToken};
