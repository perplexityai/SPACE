//! Leftover restore attempt-disk sweep.
//!
//! All node-manager calls from the sweep flow through [`AttemptDiskNodeClient`],
//! a narrow capability handle constructed outside this module in
//! `cache_cleanup.rs` that exposes only attempt inspection and fenced
//! `DiscardAttemptDisk`. Named snapshot deletion is unreachable at the type and
//! visibility level (`NodeRuntimeUpgradeEffects` is private to
//! `service::runtime_upgrade`), and the module test suite adds a thin
//! fail-closed escape/allowlist backstop over the production sweep sources.

use std::future::Future;

use pplx_space_node_mgr_client::execution_fence::ExecutionFence;

use crate::btrfs_via_nodemgr::{AttemptDiskState, BtrfsViaNodemgrError};

/// Narrow node-manager capability boundary for the leftover attempt-disk sweep.
///
/// Only attempt inspection and fenced pending-only discard exist on this trait;
/// concrete handles are constructed outside this module so the sweep never
/// holds a `NodeManagerConnector` or calls `DeleteBtrfsSnapshot`.
// Used by the per-sandbox sweep pass in 3b-2.
#[allow(dead_code)]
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
