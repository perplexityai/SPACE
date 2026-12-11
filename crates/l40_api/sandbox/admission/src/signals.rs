use std::collections::HashSet;
use std::num::NonZeroU64;

use futures_util::future::BoxFuture;
use pplx_space_sandbox_admission_model::{CountedIds, LiveSandboxCount, LiveSandboxUsage};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::{
    ActivationClientAttribution, NetworkSlotHeadroom, SubstrateError, UnscheduledPodBacklog,
};

/// What the cluster limiter and the live cap read from the running
/// substrate, and the one reflector setting the cluster limiter applies when
/// it is built. The `Substrate` wrapper in `pplx-space-sandbox-lifecycle`
/// implements it by calling its own methods of the same names.
pub trait AdmissionSignals: Send + Sync + 'static {
    /// Whether this substrate records activating clients.
    fn activation_client_attribution(&self) -> ActivationClientAttribution;

    /// How many of `ids`' sandboxes have a live runtime, not counting
    /// `activating` or any of `already_pending`. A cache read at most: it
    /// makes no apiserver or database call.
    fn live_sandboxes_for_client(
        &self,
        ids: &CountedIds,
        activating: Option<SandboxId>,
        already_pending: &HashSet<SandboxId>,
    ) -> LiveSandboxCount;

    /// Count and declared memory (in MiB) of `ids`' live sandboxes, not
    /// counting `activating` or any of `already_pending`, charging
    /// `fallback_memory_mib` for any live sandbox whose pod omits declared
    /// memory. A cache read at most: it makes no apiserver or database call.
    fn live_sandbox_usage_for_client(
        &self,
        ids: &CountedIds,
        activating: Option<SandboxId>,
        already_pending: &HashSet<SandboxId>,
        fallback_memory_mib: u64,
    ) -> LiveSandboxUsage {
        match self.live_sandboxes_for_client(ids, activating, already_pending) {
            LiveSandboxCount::Known(count) => LiveSandboxUsage::Known {
                count,
                memory_mib: count.saturating_mul(fallback_memory_mib),
            },
            LiveSandboxCount::Unknown(reason) => LiveSandboxUsage::Unknown(reason),
        }
    }

    /// The worker nodes that can accept a new sandbox start. `Ok(None)` when
    /// the count can't be known, so admission's empty-cluster guard fails
    /// open; `Ok(Some(0))` only when no node can take a start, which
    /// admission refuses as `empty_cluster`.
    fn eligible_start_node_count(&self) -> BoxFuture<'_, Result<Option<u64>, SubstrateError>>;

    /// Whether any start-eligible node has a free network slot. A cache read
    /// at most: it makes no apiserver or database call.
    fn network_slot_headroom(&self) -> NetworkSlotHeadroom;

    /// The unscheduled sandbox pods waiting on the scheduler. A cache read at
    /// most: it makes no apiserver or database call.
    fn unscheduled_pod_backlog(&self) -> UnscheduledPodBacklog;

    /// The unscheduled-pod ceiling at or above which the pod reflector
    /// reconfirms a silent watch; `None` turns that off.
    fn set_unscheduled_pod_reconfirm_threshold(&self, threshold: Option<NonZeroU64>);
}
