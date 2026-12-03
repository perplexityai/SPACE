//! The metrics the API server records.

pub mod admin;
pub mod auth;
pub mod egress_profile;
pub mod environment_placement;
pub mod internal_api;
pub mod node_drain;
pub mod node_group_placement;
pub mod node_service_readiness;
pub mod operations;
pub mod reconcile;
pub mod runtime_upgrade;
pub mod sandbox;
pub mod sandbox_fork;
/// The template build metrics moved to `pplx-space-template-builds`; this path
/// keeps its old callers unchanged.
pub mod template {
    pub use pplx_space_template_builds::metrics::*;
}
pub mod warm_pool;
