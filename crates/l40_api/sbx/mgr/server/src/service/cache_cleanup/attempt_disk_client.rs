//! Sibling-private production adapter for [`AttemptDiskNodeClient`].
//!
//! Kept in a sibling module of `attempt_disk_sweep` with private fields and an
//! opaque `impl AttemptDiskNodeClient` factory so sweep code cannot reach the
//! underlying `NodeManagerConnector` or construct the adapter directly.

use std::future::Future;

use pplx_space_node_mgr_client::execution_fence::ExecutionFence;

use super::attempt_disk_sweep::AttemptDiskNodeClient;
use crate::btrfs_via_nodemgr::{AttemptDiskState, BtrfsViaNodemgrError};
use crate::node_manager_transport::NodeManagerConnector;

struct NodeManagerAttemptDiskClient<'a> {
    connector: &'a NodeManagerConnector,
}

impl AttemptDiskNodeClient for NodeManagerAttemptDiskClient<'_> {
    fn inspect_attempt_disk<'a>(
        &'a self,
        sandbox_id: &'a str,
        attempt_id: &'a str,
    ) -> impl Future<Output = Result<AttemptDiskState, BtrfsViaNodemgrError>> + Send + 'a {
        crate::btrfs_via_nodemgr::inspect_attempt_disk(sandbox_id, attempt_id, self.connector)
    }

    fn discard_attempt_disk<'a>(
        &'a self,
        sandbox_id: &'a str,
        attempt_id: &'a str,
        execution_fence: ExecutionFence,
    ) -> impl Future<Output = Result<bool, BtrfsViaNodemgrError>> + Send + 'a {
        crate::btrfs_via_nodemgr::discard_attempt_disk(
            sandbox_id,
            attempt_id,
            execution_fence,
            self.connector,
        )
    }
}

/// Construct an opaque [`AttemptDiskNodeClient`] backed by `connector`.
// Constructed by the per-sandbox sweep pass in 3b-2.
#[allow(
    dead_code,
    reason = "only tests reach it until the leftover attempt-disk sweep runs"
)]
pub(super) fn attempt_disk_node_client(
    connector: &NodeManagerConnector,
) -> impl AttemptDiskNodeClient + use<'_> {
    NodeManagerAttemptDiskClient { connector }
}
