use std::collections::HashSet;
use std::num::NonZeroU64;

use futures_util::future::BoxFuture;
use pplx_space_sandbox_admission_model::{CountedIds, LiveSandboxCount};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::{
    ActivationClientAttribution, NetworkSlotHeadroom, SubstrateError, UnscheduledPodBacklog,
};

/// What the cluster limiter and the live cap read from the running
/// substrate. space-api's `Substrate` implements it by calling its own
/// methods of the same names, which document each answer.
pub trait AdmissionSignals: Send + Sync + 'static {
    /// Whether this substrate records activating clients.
    fn activation_client_attribution(&self) -> ActivationClientAttribution;

    /// How many of `ids`' sandboxes have a live runtime, not counting
    /// `activating` or any of `already_pending`.
    fn live_sandboxes_for_client(
        &self,
        ids: &CountedIds,
        activating: Option<SandboxId>,
        already_pending: &HashSet<SandboxId>,
    ) -> LiveSandboxCount;

    /// The worker nodes that can accept a new sandbox start, or `None` when
    /// that can't be told.
    fn eligible_start_node_count(&self) -> BoxFuture<'_, Result<Option<u64>, SubstrateError>>;

    /// Whether any start-eligible node has a free network slot.
    fn network_slot_headroom(&self) -> NetworkSlotHeadroom;

    /// The unscheduled sandbox pods waiting on the scheduler.
    fn unscheduled_pod_backlog(&self) -> UnscheduledPodBacklog;

    /// The unscheduled-pod ceiling at or above which the pod reflector
    /// reconfirms a silent watch; `None` turns that off.
    fn set_unscheduled_pod_reconfirm_threshold(&self, threshold: Option<NonZeroU64>);
}
