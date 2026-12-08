//! The sandbox lifecycle units the api's controllers build on:
//!
//! - [`action`]: the action vocabulary, [`action::SandboxAction`],
//!   [`action::SandboxLifecycleStatus`] and
//!   [`action::UnknownSandboxActionError`];
//! - [`user_admission`]: user lifecycle admission, with its record of
//!   admissions behind the `test-support` feature;
//! - [`drain_gate`]: the node-drain gates;
//! - [`implicit_wake`]: the queue guest access hands a waiting session's
//!   implicit wake to, which the api implements;
//! - [`stamps`]: the best-effort lifecycle stamps an action writes after its
//!   substrate call;
//! - [`reconnect`]: reconnect classification, the activation options and
//!   [`reconnect::SandboxActivationRequest`];
//! - [`requested_size_metrics`]: the requested-size classification and
//!   recording;
//! - [`metrics`]: the reconnect, requested-size and node reconcile queue
//!   metric families;
//! - [`timeout_policy`]: the auto-lifecycle policy a sandbox timeout sets,
//!   built for both the ECW and the native `/v1` timeout routes;
//! - [`reconcile_queue`]: the node reconcile queue;
//! - [`substrate`]: the `Substrate` wrapper over the Direct and Kubernetes
//!   adapters, which every sandbox call goes through;
//! - [`DEFAULT_BLOCKING_WAIT_TIMEOUT`]: the budget for blocking waits, which
//!   [`reconnect`] clamps a caller's ready timeout to.
//!
//! The reconcile queue lives here, not in the api, because lifecycle, guest
//! access, the api's other handlers and the cluster controller all enqueue
//! node reconciles through it. The timeout policy lives here because the ECW
//! and native API surfaces both build a sandbox's timeout policy from it.

use std::time::Duration;

pub mod action;
pub mod drain_gate;
pub mod implicit_wake;
pub mod metrics;
pub mod reconcile_queue;
pub mod reconnect;
pub mod requested_size_metrics;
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
