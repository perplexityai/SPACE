//! The refreshes Sandbox Manager has waiting in the work queue.
//!
//! Sandbox Manager asks for a sandbox's network policy to be refreshed when
//! a Start or reused Create names a policy the node doesn't hold yet. Its
//! callers retry, so the same sandbox can be asked for many times while the
//! worker is busy with a long pass. A ref that's already waiting isn't
//! queued again. The worker releases the refs of an item when it takes the
//! item, before running it, so a request that arrives during the run queues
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
    /// Records the refs of `refs` not already waiting, answering them and
    /// the claim that releases them, or `None` when every ref is waiting.
    pub(crate) fn claim(&self, refs: Vec<FacetRef>) -> Option<(Vec<FacetRef>, PendingClaim)> {
        let mut pending = self.refs.lock().unwrap_or_else(PoisonError::into_inner);
        let mut claimed = Vec::new();
        for reference in refs {
            if pending.insert(reference.clone()) {
                claimed.push(reference);
            }
        }
        if claimed.is_empty() {
            return None;
        }
        drop(pending);
        let claim = PendingClaim {
            refs: claimed.clone(),
            pending: self.clone(),
        };
        Some((claimed, claim))
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.refs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    }
}

/// Refs recorded as waiting, released when this is dropped: by the worker
/// as it takes the item, or with the item when its send fails or the
/// request is cancelled before the send completes.
#[derive(Debug)]
pub(crate) struct PendingClaim {
    refs: Vec<FacetRef>,
    pending: PendingRefreshes,
}

impl Drop for PendingClaim {
    fn drop(&mut self) {
        let mut pending = self
            .pending
            .refs
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for reference in &self.refs {
            pending.remove(reference);
        }
    }
}

/// Whether `refs` is a refresh Sandbox Manager may ask for: one or more
/// network-policy refs, each naming a sandbox.
pub(crate) fn are_sandbox_policy_refs(refs: &[FacetRef]) -> bool {
    !refs.is_empty()
        && refs.iter().all(|reference| {
            reference.facet == FACET_NETWORK_POLICY
                && reference
                    .element
                    .as_deref()
                    .and_then(|element| element.parse::<NetworkPolicyTarget>().ok())
                    .is_some_and(|target| matches!(target, NetworkPolicyTarget::Sandbox(_)))
        })
}
