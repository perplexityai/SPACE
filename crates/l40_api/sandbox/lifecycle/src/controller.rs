//! [`LifecycleController`]: the sandbox lifecycle half of the api's
//! `SandboxController`.
//!
//! It owns these methods, beside the code they share:
//!
//! - `lifecycle`: `action` and `untracked_action` (start, stop, pause,
//!   resume, suspend, restore and the other actions), `delete`,
//!   `delete_control_plane` and `delete_observed_sandbox`, the cluster
//!   admission (`admit_cluster_activation`, `admit_cluster_cold_create`,
//!   `admit_action_cluster_activation`, `action_charge`), the live-cap
//!   bookkeeping (`live_teardown`, `forget_live_sandbox`,
//!   `defers_to_restore_claim`), `resume_request_with_current_policy`,
//!   `reachable_runtime_client_or_unavailable` and `stats`;
//! - `lifecycle/control_runtime`: `control_runtime_client`;
//! - `lifecycle/port_reconcile`: the port re-arm after a wake
//!   (`reconcile_sandbox_port_exposure`,
//!   `reconcile_open_sandbox_port_exposures_best_effort`);
//! - `updates`: `set_snapshots_enabled_desired`, `set_auto_lifecycle_policy`
//!   and `persist_auto_lifecycle_policy`, the access-idle updates
//!   (`set_access_idle_timeout`, `update_access_idle_deadline`,
//!   `resolve_access_idle_execution`, `send_access_idle_deadline`,
//!   `observe_access_idle_update`, `observe_deadline_execution`),
//!   `touch_auto_lifecycle_access_if_started`, snapshot `rollback`, and
//!   `rollback_created_sandbox`, the rollback of a failed create;
//! - `wake_completion`: the shielded completion of a wake or restore whose
//!   request was cancelled.
//!
//! It holds only what those need, so it never reaches back into the
//! controller. The controller keeps a one-line delegate (`lifecycle_delegates`)
//! for each of these that is `pub` or that code outside the lifecycle calls
//! through the controller. Guest access calls `reconcile_sandbox_port_exposure`
//! on the lifecycle directly.

use crate::substrate::Substrate;
use crate::{DEFAULT_BLOCKING_WAIT_TIMEOUT, sandbox_store_db_error};
use pplx_space_sandbox_admission::cluster_admission::ClusterSandboxAdmission;

#[derive(Clone)]
pub struct LifecycleController {
    pub substrate: Substrate,
    pub cluster_admission: Option<std::sync::Arc<ClusterSandboxAdmission>>,
    pub feature_flags: pplx_space_feature_flags::FeatureFlagClient,
}

pub mod lifecycle;
pub mod updates;
pub mod wake_completion;

#[cfg(test)]
mod touch_auto_lifecycle_tests;
