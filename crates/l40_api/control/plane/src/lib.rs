//! Core SPACE control-plane controllers, models, middleware, and public/E2B
//! API routes.
//!
//! Split out of `pplx-space-api` so admin routes (`pplx-space-api`) and
//! `pplx-space-cluster-controller-server` compile in parallel on top of this
//! crate instead of serializing behind a single monolithic rustc action.

pub mod api_surface;
pub use pplx_space_accounts_auth::{auth, external_console, user_role};
pub mod client_classification;
pub use pplx_space_sandbox_admission::client_concurrency;
pub mod client_live_cap;
pub mod cluster_admission;
pub mod command_stream;
pub mod controllers;
pub mod drain_probe;
use pplx_space_credential_references as credential_injection;
pub mod e2b;
pub mod egress_profiles;
pub use pplx_space_federated_identity_resolver as federated_identity;
pub mod fork_operation_executor;
use pplx_space_public_operation_engine::fork_operation_store;
pub use pplx_space_public_operation_engine::fork_operations;
pub mod ingress_activation;
pub use pplx_space_public_operation_engine::inline_operations;
pub use pplx_space_sandbox_admission::limiter_liveness;
pub mod metrics;
pub mod middleware;
pub mod models;
pub mod native_file_access;
pub mod native_sandbox_limits;
pub mod ssh_ca;
pub use pplx_space_public_operation_engine::public_operation_driver;
pub use pplx_space_public_operation_engine::public_operations;

#[cfg(feature = "kubernetes")]
pub use pplx_space_substrate_placement::node_group_placement;
pub mod public_sandbox_memory_operations;
pub mod public_sandbox_operations;
pub mod public_sandbox_projection;
pub use pplx_space_data_plane_sessions as public_sessions;
pub mod public_template_operations;
pub mod public_volume_mount_operations;
pub mod reconcile_queue {
    pub use pplx_space_sandbox_lifecycle::reconcile_queue::*;

    #[cfg(test)]
    mod tests;
}
pub use pplx_space_substrate::retry_deferral;
pub mod routes;
pub mod sandbox_resource_limits;
pub mod template_build_jobs_store {
    pub use pplx_space_template_store::build_jobs_store::{
        BuildJob, BuildSpec, RecordedBuild, TemplateBuildJobsStore, TemplateBuildJobsStoreError,
    };
}
pub mod template_inventory_store;
pub mod template_releases_store;
pub use pplx_space_net_common::tls_interception_exemptions;
use pplx_space_substrate::wake_trace;

#[cfg(test)]
pub(crate) mod test_support;
