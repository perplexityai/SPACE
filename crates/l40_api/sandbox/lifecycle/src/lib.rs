//! The sandbox lifecycle units the api's controllers build on:
//!
//! - [`action`]: the action vocabulary, [`action::SandboxAction`],
//!   [`action::SandboxLifecycleStatus`] and
//!   [`action::UnknownSandboxActionError`];
//! - [`user_admission`]: user lifecycle admission, with its record of
//!   admissions behind the `test-support` feature;
//! - [`drain_gate`]: the node-drain gates;
//! - [`stamps`]: the best-effort lifecycle stamps an action writes after its
//!   substrate call;
//! - [`reconnect`]: reconnect classification, the activation options and
//!   [`reconnect::SandboxActivationRequest`];
//! - [`requested_size_metrics`]: the requested-size classification and
//!   recording;
//! - [`metrics`]: the reconnect, requested-size, node reconcile queue,
//!   dormant activation, timeout update lock decision and wake completion
//!   metric families;
//! - [`requests`]: the controller's create and update inputs,
//!   [`requests::CreateSandboxRequest`] and [`requests::UpdateSandboxRequest`];
//! - [`timeout_policy`]: the auto-lifecycle policy a sandbox timeout sets,
//!   built for both the ECW and the native `/v1` timeout routes;
//! - [`reconcile_queue`]: the node reconcile queue;
//! - [`substrate`]: the `Substrate` wrapper over the Direct and Kubernetes
//!   adapters, which every sandbox call goes through;
//! - [`controller`]: the lifecycle controller,
//!   [`controller::LifecycleController`], with the actions, deletes, updates
//!   and wake completion it runs over the wrapper;
//! - [`DEFAULT_BLOCKING_WAIT_TIMEOUT`]: the budget for blocking waits, which
//!   [`reconnect`] clamps a caller's ready timeout to.
//!
//! The reconcile queue lives here, not in the api, because lifecycle, guest
//! access, the api's other handlers and the cluster controller all enqueue
//! node reconciles through it. The timeout policy lives here because the ECW
//! and native API surfaces both build a sandbox's timeout policy from it.

use pplx_space_postgres_pool::DbError;
use std::time::Duration;

pub mod action;
pub mod controller;
pub mod drain_gate;
pub mod metrics;
pub mod reconcile_queue;
pub mod reconnect;
pub mod requested_size_metrics;
pub mod requests;
pub mod stamps;
pub mod substrate;
pub mod timeout_policy;
pub mod user_admission;

/// Budget for blocking create/restore/wake/access waits. Sized below the
/// per-request node-RPC channel timeout (see
/// [`pplx_space_substrate::NODE_RPC_BLOCKING_BUDGET`]) so SPACE returns a
/// structured, retryable response — with the sandbox id — before tonic severs
/// the channel with a bare `Cancelled` (the opaque 408 cliff).
pub const DEFAULT_BLOCKING_WAIT_TIMEOUT: Duration = pplx_space_substrate::NODE_RPC_BLOCKING_BUDGET;

/// The [`DbError`] a sandbox-store verb failed with: the store's error wraps
/// exactly one, so its classification reaches the caller unchanged.
pub(crate) fn sandbox_store_db_error(
    error: pplx_space_sandbox_store::SandboxStoreError,
) -> DbError {
    let pplx_space_sandbox_store::SandboxStoreError::Database(error) = error;
    error
}
