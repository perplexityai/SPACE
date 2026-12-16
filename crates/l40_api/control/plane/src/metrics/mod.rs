//! The metrics the API server records.

pub mod admin;
/// Re-exported from `pplx-space-accounts-auth` so these paths keep resolving
/// for this crate's modules and for mains that link it.
pub use pplx_space_accounts_auth::metrics as auth;
pub mod egress_profile;
pub mod environment_placement;
pub mod internal_api;
pub mod node_drain;
pub mod node_group_placement;
pub use pplx_space_public_operation_engine::metrics::operations;
pub use pplx_space_sandbox_lifecycle::metrics::reconcile;
pub mod sandbox;
pub use pplx_space_public_operation_engine::metrics::sandbox_fork;
/// Re-exported from `pplx-space-template-builds` so this public path keeps
/// resolving for mains that link this crate.
pub mod template {
    pub use pplx_space_template_builds::metrics::*;
}
pub mod warm_pool;
