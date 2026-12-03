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
pub use pplx_space_sandbox_lifecycle::metrics::reconcile;
pub mod runtime_upgrade;
pub mod sandbox;
pub mod sandbox_fork;
/// Re-exported from `pplx-space-template-builds` so this public path keeps
/// resolving for mains that link this crate.
pub mod template {
    pub use pplx_space_template_builds::metrics::*;
}
pub mod warm_pool;
