//! The refreshes Sandbox Manager has waiting in the work queue.
//!
//! Sandbox Manager asks for one sandbox's network policy to be refreshed
//! when a Start or reused Create names a policy the node doesn't hold yet. Its
//! callers retry, so the same sandbox can be asked for many times while the
//! worker is busy with a long pass. A ref that's already waiting isn't
//! queued again. The worker releases an item's ref when it takes the item,
//! before running it, so a request that arrives during the run queues
//! one more pass, which sees what changed since this one read.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use pplx_space_state_reconciliation::{FACET_NETWORK_POLICY, NetworkPolicyTarget};

use crate::dirty_state::FacetRef;

/// The refs Sandbox Manager has waiting in the work queue.
#[derive(Clone, Debug, Default)]
pub(crate) struct PendingRefreshes {
    refs: Arc<Mutex<BTreeSet<FacetRef>>>,
}

impl PendingRefreshes {
    /// Records `reference` as waiting, answering the claim that releases
    /// it, or `None` when it is already waiting.
    pub(crate) fn claim(&self, reference: FacetRef) -> Option<PendingClaim> {
        self.refs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(reference.clone())
            .then(|| PendingClaim {
                reference,
                pending: self.clone(),
            })
    }

    /// Whether `reference` is waiting in the work queue.
    pub(crate) fn is_waiting(&self, reference: &FacetRef) -> bool {
        self.refs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(reference)
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.refs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }
}

/// A ref recorded as waiting, released when this is dropped: by the worker
/// as it takes the item, or with an item dropped unrun when the worker
/// stops. A request claims only while it holds a queue slot and queues in
/// the same step, so a claim never outlives a request that didn't queue.
#[derive(Debug)]
pub(crate) struct PendingClaim {
    reference: FacetRef,
    pending: PendingRefreshes,
}

impl Drop for PendingClaim {
    fn drop(&mut self) {
        self.pending
            .refs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.reference);
    }
}

/// Whether `reference` is a refresh Sandbox Manager may ask for: a
/// network-policy ref naming a sandbox.
pub(crate) fn is_sandbox_policy_ref(reference: &FacetRef) -> bool {
    reference.facet == FACET_NETWORK_POLICY
        && reference
            .element
            .as_deref()
            .and_then(|element| element.parse::<NetworkPolicyTarget>().ok())
            .is_some_and(|target| matches!(target, NetworkPolicyTarget::Sandbox(_)))
}
