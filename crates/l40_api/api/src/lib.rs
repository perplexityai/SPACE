//! The SPACE API service: the public API, the host-gated E2B compatibility
//! API, and the admin API, together with the controllers, stores, and
//! substrate wiring behind them.
//!
//! This crate is the whole service. The `space-api-svc` binary is a thin
//! `main` that parses flags, initializes telemetry, and calls [`run`], so a
//! deployment that needs private wiring can supply its own `main` against
//! this library without copying any of the service.

#[cfg(feature = "kubernetes")]
pub use pplx_space_control_plane::node_group_placement;
pub use pplx_space_control_plane::{
    api_surface, auth, client_classification, client_concurrency, client_live_cap,
    cluster_admission, command_stream, controllers, drain_probe, e2b, egress_profiles,
    external_console, federated_identity, fork_operation_executor, fork_operations,
    ingress_activation, inline_operations, limiter_liveness, metrics, middleware, models,
    native_file_access, native_sandbox_limits, public_operation_driver, public_operations,
    public_sandbox_memory_operations, public_sandbox_operations, public_sandbox_projection,
    public_sessions, public_template_operations, reconcile_queue, retry_deferral, sandbox_sizes,
    template_build_jobs_store, template_inventory_store, template_releases_store,
    tls_interception_exemptions, user_role,
};

#[cfg(test)]
mod test_support;

#[cfg(test)]
mod external_console_tests;
pub mod routes;
mod run;

pub use run::{
    ADMIN_SERVICE_NAME, ApiExtensions, ApiRunConfig, ApiSurface, DEFAULT_SHUTDOWN_GRACE_SECS,
    PUBLIC_SERVICE_NAME, RunApiError, run, run_with,
};
