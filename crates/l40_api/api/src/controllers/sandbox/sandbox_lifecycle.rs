//! [`SandboxLifecycle`]: the sandbox lifecycle half of
//! [`SandboxController`](super::SandboxController).
//!
//! It owns the lifecycle actions (start, stop, pause, resume, suspend,
//! restore, delete), the cold-create admission and the rollback of a failed
//! create, the access-idle, auto-lifecycle and snapshot updates, the
//! control-plane runtime client, and the port re-arm after a wake. Its methods
//! live beside the code they share, in `lifecycle`, `lifecycle/control_runtime`,
//! `lifecycle/port_reconcile` and `updates`. It holds only what those need, so
//! it never reaches back into the controller; the controller keeps a one-line
//! delegate for each method something outside it calls
//! (`lifecycle_delegates`).

use crate::cluster_admission::ClusterSandboxAdmission;
use crate::controllers::substrate::Substrate;

#[derive(Clone)]
pub(crate) struct SandboxLifecycle {
    pub(super) substrate: Substrate,
    pub(super) cluster_admission: Option<std::sync::Arc<ClusterSandboxAdmission>>,
    pub(super) feature_flags: pplx_space_feature_flags::FeatureFlagClient,
}
