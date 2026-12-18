//! Leftover restore attempt-disk sweep.
//!
//! All node-manager calls from the sweep flow through [`AttemptDiskNodeClient`],
//! which exposes only attempt inspection and atomic pending-only discard so the
//! sweep structurally cannot reach named snapshot deletion.

use std::future::Future;

use pplx_space_node_mgr_client::execution_fence::ExecutionFence;

use crate::btrfs_via_nodemgr::{
    AttemptDiskState, BtrfsViaNodemgrError, discard_attempt_disk, inspect_attempt_disk,
};
use crate::node_manager_transport::NodeManagerConnector;

/// Narrow node-manager boundary for the leftover attempt-disk sweep.
///
/// Only attempt inspection and atomic pending-only discard exist on this trait;
/// named snapshot deletion is unreachable from the sweep.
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

/// Production [`AttemptDiskNodeClient`] backed by [`NodeManagerConnector`].
#[allow(dead_code)]
pub(super) struct NodeManagerAttemptDiskClient<'a> {
    connector: &'a NodeManagerConnector,
}

impl<'a> NodeManagerAttemptDiskClient<'a> {
    #[allow(dead_code)]
    pub(super) fn new(connector: &'a NodeManagerConnector) -> Self {
        Self { connector }
    }
}

impl AttemptDiskNodeClient for NodeManagerAttemptDiskClient<'_> {
    fn inspect_attempt_disk<'a>(
        &'a self,
        sandbox_id: &'a str,
        attempt_id: &'a str,
    ) -> impl Future<Output = Result<AttemptDiskState, BtrfsViaNodemgrError>> + Send + 'a {
        inspect_attempt_disk(sandbox_id, attempt_id, self.connector)
    }

    fn discard_attempt_disk<'a>(
        &'a self,
        sandbox_id: &'a str,
        attempt_id: &'a str,
        execution_fence: ExecutionFence,
    ) -> impl Future<Output = Result<bool, BtrfsViaNodemgrError>> + Send + 'a {
        discard_attempt_disk(sandbox_id, attempt_id, execution_fence, self.connector)
    }
}

mod queue;
#[cfg(test)]
mod tests;
