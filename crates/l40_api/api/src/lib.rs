//! The SPACE API service: the public API, the host-gated E2B compatibility
//! API, and the admin API, together with the controllers, stores, and
//! substrate wiring behind them.
//!
//! This crate is the whole service. The `space-api-svc` binary is a thin
//! `main` that parses flags, initializes telemetry, and calls [`run`], so a
//! deployment that needs private wiring can supply its own `main` against
//! this library without copying any of the service.

pub(crate) mod api_surface;
/// Re-exported from `pplx-space-accounts-auth` so these paths keep resolving
/// for this crate's modules and for mains that link it.
pub use pplx_space_accounts_auth::{auth, external_console, user_role};
pub mod client_classification;
pub use pplx_space_sandbox_admission::client_concurrency;
pub mod client_live_cap;
pub mod cluster_admission;
pub mod command_stream;
pub mod controllers;
use pplx_space_credential_references as credential_injection;
pub mod e2b;
pub mod egress_profiles;
#[cfg(test)]
mod external_console_tests;
pub use pplx_space_federated_identity_resolver as federated_identity;
/// The fork executor moved to `pplx-space-public-operation-engine`; this path
/// keeps its old callers unchanged. Its tests that build a `SandboxController`
/// or use this crate's fixtures stay here.
pub mod fork_operation_executor {
    pub use pplx_space_public_operation_engine::fork_operation_executor::*;

    #[cfg(test)]
    mod tests;
}
pub use pplx_space_public_operation_engine::fork_operations;
mod ingress_activation;
pub use pplx_space_public_operation_engine::inline_operations;
pub(crate) use pplx_space_sandbox_admission::limiter_liveness;
pub mod metrics;
pub mod middleware;
pub mod models;
mod native_file_access;
pub mod native_sandbox_limits;
pub use pplx_space_public_operation_engine::public_operation_driver;
pub use pplx_space_public_operation_engine::public_operations;

// Resolving a node-group candidate set produces a `NodeGroupPlacement`, which
// lives in `pplx-space-sandbox-pod`, an optional dependency that this crate's
// `kubernetes` feature enables.
#[cfg(feature = "kubernetes")]
pub use pplx_space_substrate_placement::node_group_placement;
pub mod public_sandbox_memory_operations;
/// The create, update and lifecycle executors moved to
/// `pplx-space-public-operation-engine`; this path keeps their old callers
/// unchanged. Their tests that build a `SandboxController` or use this
/// crate's fixtures stay here.
pub mod public_sandbox_operations {
    pub use pplx_space_public_operation_engine::public_sandbox_operations::*;

    #[cfg(test)]
    mod tests;
}
mod public_sandbox_projection;
// The public session store moved to `pplx-space-data-plane-sessions`; this
// path keeps resolving for api's own modules and for mains that link the api.
pub use pplx_space_data_plane_sessions as public_sessions;
pub mod public_template_operations;
pub mod reconcile_queue {
    pub use pplx_space_sandbox_lifecycle::reconcile_queue::*;

    #[cfg(test)]
    mod tests;
}
pub use pplx_space_substrate::retry_deferral;
pub mod routes;
mod run;
/// The template build-jobs facade moved to `pplx-space-template-store`; this
/// path keeps its old callers unchanged.
pub mod template_build_jobs_store {
    pub(crate) use pplx_space_template_store::build_jobs_store::{
        BuildJob, BuildSpec, RecordedBuild,
    };
    pub use pplx_space_template_store::build_jobs_store::{
        TemplateBuildJobsStore, TemplateBuildJobsStoreError,
    };
}
mod template_inventory_store;
mod template_releases_store;
// api's own callers still use this path; it goes once they import from net-common.
pub use pplx_space_net_common::tls_interception_exemptions;
use pplx_space_substrate::wake_trace;

pub use run::{
    ADMIN_SERVICE_NAME, ApiExtensions, ApiRunConfig, ApiSurface, DEFAULT_SHUTDOWN_GRACE_SECS,
    PUBLIC_SERVICE_NAME, RunApiError, run, run_with,
};

#[cfg(test)]
mod test_support;
