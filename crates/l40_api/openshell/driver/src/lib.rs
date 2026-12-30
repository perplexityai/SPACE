//! External OpenShell compute driver for SPACE.
//!
//! Runs beside an unmodified upstream OpenShell Gateway over a local Unix
//! domain socket, advertises SPACE's host-enforced capability posture (no guest
//! supervisor, one sandbox-wide network policy), and delegates sandbox
//! lifecycle operations to the SPACE native API.

pub mod capabilities;
pub mod config;
pub mod filesystem;
pub mod server;
pub mod service;

pub use config::{ConfigError, DriverConfig, SpaceApiEndpoint};
pub use server::serve;
pub use service::SpaceComputeDriver;
