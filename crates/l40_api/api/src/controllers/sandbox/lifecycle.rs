//! The lifecycle controller's actions, deletes and admission charges live in
//! `pplx_space_sandbox_lifecycle::controller::lifecycle`; this path keeps its
//! callers unchanged. The lifecycle tests that drive the `SandboxController`
//! or this crate's fixtures stay here.

#[cfg(test)]
use pplx_space_sandbox_model::SandboxLifecycle;

#[cfg(test)]
use super::SandboxController;
#[cfg(test)]
use super::responses::update_and_fetch_post_wake_sandbox;
#[cfg(test)]
use crate::controllers::ControllerError;
#[cfg(all(test, feature = "kubernetes"))]
use crate::controllers::substrate::Substrate;
#[cfg(test)]
use crate::controllers::substrate::{ExecutionActivityKind, SubstrateAdapter};
#[cfg(all(test, feature = "kubernetes"))]
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
#[cfg(test)]
use crate::models::{Sandbox, SandboxActivationRequest};
#[cfg(test)]
use pplx_space_net_common::NetworkPolicyV1;
#[cfg(test)]
use pplx_space_node_model::NodeDrain;
#[cfg(test)]
use pplx_space_node_model::NodeRole;
#[cfg(test)]
use pplx_space_postgres_pool::Db;
#[cfg(test)]
use pplx_space_sandbox_lifecycle::controller::lifecycle::*;
#[cfg(test)]
use pplx_space_sandbox_lifecycle::stamps::{
    maybe_mark_started_after_start, maybe_update_sandbox_lifecycle,
};
#[cfg(test)]
use pplx_space_sandbox_store as sandbox_store;
#[cfg(test)]
use pplx_space_sbx_mgr_client::proto::WakeRequest;
#[cfg(test)]
use pplx_space_sql_locator::sql;

pub use pplx_space_sandbox_lifecycle::action::SandboxAction;
pub(super) use pplx_space_sandbox_lifecycle::controller::lifecycle::{
    charge_implicit_access_activation, implicit_activation_charge, keep_live, reserve_live_cap,
};
#[cfg(test)]
pub(crate) use pplx_space_sandbox_lifecycle::drain_gate::drain_refusal;
pub(super) use pplx_space_sandbox_lifecycle::drain_gate::ensure_access_path_not_blocked_by_drain;
#[cfg(test)]
pub(super) use pplx_space_sandbox_lifecycle::drain_gate::fetch_active_node_drain_state;
#[cfg(test)]
use pplx_space_sandbox_lifecycle::drain_gate::{
    ensure_resolved_node_not_draining, ensure_stop_admitted_by_drain,
    ensure_stop_admitted_by_v2_drain,
};

pub(super) use pplx_space_sandbox_lifecycle::reconnect;
pub(super) use pplx_space_sandbox_lifecycle::requested_size_metrics;
pub(crate) mod user_admission {
    #[cfg(test)]
    pub(crate) use pplx_space_sandbox_lifecycle::user_admission::recorded;
    pub(crate) use pplx_space_sandbox_lifecycle::user_admission::{
        UserLifecycleRequest, admit_user_lifecycle,
    };
}

#[cfg(test)]
mod tests;

// Postgres-backed tests for the DB helpers. These pin down the contract every
// caller of `ensure_resolved_node_not_draining` / `fetch_active_node_drain_phase`
// relies on: a drain-phase node referenced via *either* `active_node_id` or
// `target_node_id` must surface a 409 / `Some(phase)`. Plain `cargo test` skips
// these require Docker because the shared fixture starts a Postgres testcontainer.
#[cfg(test)]
mod drain_guard_postgres_tests;

#[cfg(test)]
mod characterization_tests;

#[cfg(all(test, feature = "kubernetes"))]
mod kubernetes_suspend_tests;
