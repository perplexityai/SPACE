//! Which warm-pool pods on a cordoned node hold its drain's next `DrainNode`
//! call.
//!
//! On Kubernetes a worker's record of an unclaimed warm-pool slot carries no
//! pool marker, so a drain call suspends it as a user's sandbox; with no
//! control-plane `sandboxes` row that suspend can never be made durable, and
//! the record outlives its pod. The warm-pool reconciler evicts unclaimed
//! slots from a cordoned node, and a pod's deletion waits for the shim to
//! tear its record down, so the drain doesn't call while a non-terminal
//! warm-labelled pod is bound to the node unless an active execution names
//! exactly that pod: a bound slot is the user's sandbox, and moves as any
//! other. A sandbox row alone proves nothing, since a claim released to a
//! cold create keeps the reserved id for another pod. A claimed slot holds
//! until its bind records the execution, and a pod whose execution was
//! just retired until it is terminal or gone; a live one nothing evicts
//! holds, visibly, until an operator removes it. Each read is a fact of
//! the tick it is read in; nothing is kept.

use std::collections::HashSet;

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

/// The `(sandbox id, pod name)` pairs, by index, of the non-terminal pods
/// an active execution can decide.
pub fn candidates(pods: &[WarmPod]) -> (Vec<SandboxId>, Vec<String>) {
    pods.iter()
        .filter(|pod| !pod.terminal)
        .filter_map(|pod| Some((pod.sandbox_id?, pod.name.clone())))
        .unzip()
}

/// Whether `pod` holds the call, given the pod names an active execution
/// names (`live`). A pod whose sandbox id can't be read holds.
pub fn holds(pod: &WarmPod, live: &HashSet<String>) -> bool {
    !pod.terminal && (pod.sandbox_id.is_none() || !live.contains(&pod.name))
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
        "waiting for {} warm-pool pod{} with no active execution to leave the cordoned node \
         before calling DrainNode: {}",
        holding.len(),
        if holding.len() == 1 { "" } else { "s" },
        named.join(", ")
    ))
}

#[cfg(test)]
mod tests;
