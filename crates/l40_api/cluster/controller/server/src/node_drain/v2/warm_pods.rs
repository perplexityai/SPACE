//! Which warm-pool pods on a cordoned node hold its drain's next `DrainNode`
//! call.
//!
//! On Kubernetes a worker's record of an unclaimed warm-pool slot carries no
//! pool marker, so a drain call suspends it as a user's sandbox; with no
//! control-plane row that suspend can never be made durable, and the record
//! outlives its pod. The warm-pool reconciler evicts unclaimed slots from a
//! cordoned node, and a pod's deletion waits for the shim to tear its
//! record down, so the drain doesn't call while such a pod is still bound to
//! the node. Each read is a fact of the tick it is read in; nothing is kept.

use std::collections::BTreeSet;

use pplx_space_cluster_pool::PoolSlotState;
use pplx_space_cluster_pool::drain_preview::PoolReservationEvidence;
use pplx_space_sandbox_model::SandboxId;
use uuid::Uuid;

/// How many of the holding pods a status names.
const NAMED: usize = 3;

/// A pod bound to the node with the warm-pool role label, as the API server
/// listed it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WarmPod {
    pub name: String,
    /// Its sandbox id; `None` when missing or unparseable.
    pub sandbox_id: Option<SandboxId>,
    /// Its warm-pool slot id; `None` when missing or unparseable.
    pub slot_id: Option<Uuid>,
    /// Phase `Succeeded` or `Failed`.
    pub terminal: bool,
    /// Its deletion has been requested.
    pub terminating: bool,
}

/// The ids of `pods` to read control-plane evidence for.
pub fn sandbox_ids(pods: &[WarmPod]) -> Vec<SandboxId> {
    let ids: BTreeSet<_> = pods.iter().filter_map(|pod| pod.sandbox_id).collect();
    ids.into_iter().collect()
}

/// Whether `pod` holds the drain's call, given the ids among its node's warm
/// pods that have a `sandboxes` row (`with_rows`) and the slot rows reserving
/// those ids (`slots`).
///
/// A terminal pod doesn't: its task has exited and been released. A pod
/// whose sandbox has a `sandboxes` row is a claimed slot, the user's
/// sandbox, which the drain moves as any other. Otherwise it holds while the
/// reconciler is deleting it or will: its deletion requested, or its own slot
/// row open (`warming` or `ready`) or fenced for delete (`claimed` with no
/// claim). A live pod with none of those, which nothing evicts, is left to
/// the drain as before. A pod whose ids can't be read holds: what it is
/// can't be told, and the status names it.
pub fn holds(
    pod: &WarmPod,
    with_rows: &BTreeSet<SandboxId>,
    slots: &[PoolReservationEvidence],
) -> bool {
    if pod.terminal {
        return false;
    }
    let (Some(sandbox_id), Some(slot_id)) = (pod.sandbox_id, pod.slot_id) else {
        return true;
    };
    if with_rows.contains(&sandbox_id) {
        return false;
    }
    pod.terminating
        || slots.iter().any(|slot| {
            slot.slot_id == slot_id
                && slot.reserved_sandbox_id == sandbox_id
                && match slot.state {
                    PoolSlotState::Warming | PoolSlotState::Ready => true,
                    PoolSlotState::Claimed => slot.claim_id.is_none(),
                    PoolSlotState::Bound | PoolSlotState::CleanupPending => false,
                }
        })
}

/// Why the drain doesn't call `DrainNode` this tick, if the pods holding it
/// say so: how many, and the first few by sandbox id, else by pod name.
pub fn waiting_status(holding: &[WarmPod]) -> Option<String> {
    if holding.is_empty() {
        return None;
    }
    let mut named: Vec<String> = holding
        .iter()
        .take(NAMED)
        .map(|pod| match pod.sandbox_id {
            Some(id) => id.to_string(),
            None => format!("pod {} (no readable sandbox or slot id)", pod.name),
        })
        .collect();
    if holding.len() > NAMED {
        named.push(format!("and {} more", holding.len() - NAMED));
    }
    Some(format!(
        "waiting for the warm-pool reconciler to evict {} unclaimed warm-pool slot{} from the \
         cordoned node before calling DrainNode: {}",
        holding.len(),
        if holding.len() == 1 { "" } else { "s" },
        named.join(", ")
    ))
}

#[cfg(test)]
mod tests;
