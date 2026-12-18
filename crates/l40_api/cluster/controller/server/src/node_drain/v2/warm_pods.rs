//! Which warm-pool pods on a cordoned node hold its drain's next `DrainNode`
//! call.
//!
//! On Kubernetes a worker's record of an unclaimed warm-pool slot carries no
//! pool marker, so a drain call suspends it as a user's sandbox; with no
//! control-plane `sandboxes` row that suspend can never be made durable, and
//! the record outlives its pod. The warm-pool reconciler evicts unclaimed
//! slots from a cordoned node, and a pod's deletion waits for the shim to
//! tear its record down, so the drain doesn't call while a warm-labelled pod
//! with no `sandboxes` row is still bound to the node and not terminal. A
//! claimed slot is the user's sandbox, has a row, and moves as any other.
//! A live rowless pod nothing evicts holds the drain too, visibly, until an
//! operator removes it. Each read is a fact of the tick it is read in;
//! nothing is kept.

use std::collections::BTreeSet;

use pplx_space_sandbox_model::SandboxId;

/// How many of the holding pods a status names.
const NAMED: usize = 3;

/// A pod bound to the node with the warm-pool role label, as the API server
/// listed it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WarmPod {
    pub name: String,
    /// `None` when missing or unparseable.
    pub sandbox_id: Option<SandboxId>,
    /// Phase `Succeeded` or `Failed`.
    pub terminal: bool,
}

/// The sandbox ids of the non-terminal pods: the ones a `sandboxes` row can
/// decide.
pub fn sandbox_ids(pods: &[WarmPod]) -> Vec<SandboxId> {
    let ids: BTreeSet<_> = pods
        .iter()
        .filter(|pod| !pod.terminal)
        .filter_map(|pod| pod.sandbox_id)
        .collect();
    ids.into_iter().collect()
}

/// Whether `pod` holds the call, given which of the ids have a `sandboxes`
/// row (`with_rows`). A pod whose sandbox id can't be read holds.
pub fn holds(pod: &WarmPod, with_rows: &BTreeSet<SandboxId>) -> bool {
    !pod.terminal && pod.sandbox_id.is_none_or(|id| !with_rows.contains(&id))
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
            None => format!("pod {} (no readable sandbox id)", pod.name),
        })
        .collect();
    if holding.len() > NAMED {
        named.push(format!("and {} more", holding.len() - NAMED));
    }
    Some(format!(
        "waiting for {} warm-pool pod{} with no sandbox row to leave the cordoned node before \
         calling DrainNode: {}",
        holding.len(),
        if holding.len() == 1 { "" } else { "s" },
        named.join(", ")
    ))
}

#[cfg(test)]
mod tests;
