//! Leftover restore attempt-disk sweep.
//!
//! All node-manager calls from the sweep flow through [`AttemptDiskNodeClient`],
//! backed by an opaque handle from the sibling-private `attempt_disk_client`
//! module, keeping service handles and `NodeManagerConnector` out of sweep
//! signatures while `NodeRuntimeUpgradeEffects` stays private to
//! `service::runtime_upgrade`. Because `pplx-space-sbx-mgr` still depends on
//! the raw node-manager client crate, the narrow trait and sibling-private
//! adapter limit the surface while the `cache_cleanup::tests` audit (tokenized
//! with proc-macro2) is the enforced backstop. Macro expansion and ancestor
//! module edits remain a trust boundary; true compile-time exclusion would
//! require a separate crate, which is out of scope.

use std::future::Future;

use pplx_space_node_mgr_client::execution_fence::ExecutionFence;

use crate::btrfs_via_nodemgr::{AttemptDiskState, BtrfsViaNodemgrError};

/// Narrow node-manager capability boundary for the leftover attempt-disk sweep.
///
/// Exposes only attempt inspection and fenced pending-only discard; production
/// handles are returned as an opaque `impl AttemptDiskNodeClient` from the
/// sibling-private `attempt_disk_client` module.
// Used by the per-sandbox sweep pass in 3b-2.
#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
pub(super) trait AttemptDiskNodeClient {
    fn inspect_attempt_disk<'a>(
        &'a self,
        sandbox_id: &'a str,
        attempt_id: &'a str,
    ) -> impl Future<Output = Result<AttemptDiskState, BtrfsViaNodemgrError>> + Send + 'a;

    fn discard_attempt_disk<'a>(
        &'a self,
        sandbox_id: &'a str,
        attempt_id: &'a str,
        execution_fence: ExecutionFence,
    ) -> impl Future<Output = Result<bool, BtrfsViaNodemgrError>> + Send + 'a;
}

mod queue;
#[cfg(test)]
mod tests;
