//! The Direct substrate as this crate's tests' [`AdmissionSignals`], answering
//! as the `Substrate` wrapper's impl in `pplx-space-sandbox-lifecycle` does on
//! Direct: its own attribution, live count and eligible-node count, no slot
//! headroom or unscheduled-pod backlog, and no reflector to reconfirm.
//!
//! api's tests pin `Substrate`'s real Direct arm:
//! `cold_cache_direct_substrate_and_non_cold_activations_admit`,
//! `direct_admits_as_unknown` and `direct_inventory_tests`. A change to that
//! arm updates this fixture too.

use std::collections::HashSet;
use std::num::NonZeroU64;

use futures_util::future::BoxFuture;
use pplx_space_sandbox_admission_model::{CountedIds, LiveSandboxCount};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_substrate::{
    ActivationClientAttribution, NetworkSlotHeadroom, NetworkSlotHeadroomUnknown, SubstrateError,
    UnscheduledPodBacklog, UnscheduledPodBacklogUnknown,
};
use pplx_space_substrate_direct::DirectSubstrate;
use sqlx::PgPool;

use crate::AdmissionSignals;

/// A Direct substrate over the test database; it needs no apiserver.
pub(crate) fn direct_substrate(pool: &PgPool) -> DirectSubstrate {
    DirectSubstrate::new(pool.clone())
}

impl AdmissionSignals for DirectSubstrate {
    fn activation_client_attribution(&self) -> ActivationClientAttribution {
        DirectSubstrate::activation_client_attribution(self)
    }

    fn live_sandboxes_for_client(
        &self,
        _ids: &CountedIds,
        _activating: Option<SandboxId>,
        _already_pending: &HashSet<SandboxId>,
    ) -> LiveSandboxCount {
        DirectSubstrate::live_sandboxes_for_client(self)
    }

    fn eligible_start_node_count(&self) -> BoxFuture<'_, Result<Option<u64>, SubstrateError>> {
        Box::pin(async move {
            Ok(Some(
                DirectSubstrate::eligible_start_node_count(self).await?,
            ))
        })
    }

    fn network_slot_headroom(&self) -> NetworkSlotHeadroom {
        NetworkSlotHeadroom::Unknown(NetworkSlotHeadroomUnknown::Unsupported)
    }

    fn unscheduled_pod_backlog(&self) -> UnscheduledPodBacklog {
        UnscheduledPodBacklog::Unknown(UnscheduledPodBacklogUnknown::Unsupported)
    }

    fn set_unscheduled_pod_reconfirm_threshold(&self, _threshold: Option<NonZeroU64>) {}
}
