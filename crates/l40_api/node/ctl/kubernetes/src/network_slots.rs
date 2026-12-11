use std::time::Duration;

use k8s_openapi::api::core::v1::Node;
use kube::api::{Patch, PatchParams};
use kube::{Api, Client};
use pplx_space_node_mgr_client::proto::NetworkPoolStatusRequest;
use pplx_space_sandbox_pod::SANDBOX_NETWORK_SLOTS_RESOURCE;

use super::node_watch;
use crate::local_manager_request;

const NETWORK_SLOTS_FIELD_MANAGER: &str = "space-node-ctl-network-slots";
/// One deadline over the whole reconcile — lock wait, node-manager status, and
/// Node patch — so a stalled node-manager or apiserver can't hold `applied`
/// and stall the node-object pass behind it.
const NETWORK_SLOT_CAPACITY_RECONCILE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
pub enum NetworkSlotCapacityReconcileError {
    #[error("node-manager network pool status failed: {0}")]
    NodeManager(#[source] tonic::Status),
    #[error("network-slot capacity reconcile did not finish within {0:?}")]
    TimedOut(Duration),
    #[error("Kubernetes Node metadata cache is not ready for {node_name}")]
    NodeCacheNotReady { node_name: String },
    #[error("failed to patch network slot capacity on node {node_name}: {source}")]
    PatchNode {
        node_name: String,
        #[source]
        source: Box<kube::Error>,
    },
}

/// Advertise the node-manager network-slot capacity on this Node's
/// `status.capacity` as the `space.pplx.net/network-slots` extended resource.
///
/// Capacity is sourced from node-manager's `network_pool_max_slots`. With
/// `memory_clamp`, it is clamped to the slots in use plus the sandboxes node
/// memory admission would still accept (see
/// [`desired_network_slot_capacity`]). The scheduler then refuses to place
/// more sandbox pods on the node than it has network slots (and, clamped,
/// memory) for, instead of letting startup fail later with
/// `ResourceExhausted`, which kubelet retries against the same node. The patch targets the
/// `/status` subresource via server-side apply with a dedicated field manager,
/// so it coexists with the kubelet-owned standard resources and persists across
/// kubelet status refreshes (which do not manage extended resources).
///
/// `applied` serializes the read-and-apply across callers (the fast loop and
/// the node-object pass), so an older observation never lands after a newer
/// one, and holds the value this process last attempted, so a patch is not
/// skipped on a watch cache that has not caught up with it, nor after an
/// attempt whose outcome is unknown.
pub async fn reconcile_network_slot_capacity(
    kube: &Client,
    node_cache: &node_watch::NodeMetadataCache,
    node_name: &str,
    memory_clamp: bool,
    applied: &AppliedNetworkSlotCapacity,
) -> Result<(), NetworkSlotCapacityReconcileError> {
    // A patch cut off here still leaves `applied` at the value it attempted
    // (recorded before the request), so the next pass skips only once the
    // watched Node shows that value, and re-applies otherwise.
    tokio::time::timeout(
        NETWORK_SLOT_CAPACITY_RECONCILE_TIMEOUT,
        reconcile_serialized(kube, node_cache, node_name, memory_clamp, applied),
    )
    .await
    .map_err(|_| {
        NetworkSlotCapacityReconcileError::TimedOut(NETWORK_SLOT_CAPACITY_RECONCILE_TIMEOUT)
    })?
}

async fn reconcile_serialized(
    kube: &Client,
    node_cache: &node_watch::NodeMetadataCache,
    node_name: &str,
    memory_clamp: bool,
    applied: &AppliedNetworkSlotCapacity,
) -> Result<(), NetworkSlotCapacityReconcileError> {
    let mut applied = applied.lock().await;
    let status = local_network_pool_status(memory_clamp).await?;
    let max_slots = status.max_slots;
    let capacity = desired_network_slot_capacity(
        status.max_slots,
        status.leased_slots,
        status.memory_admittable_sandboxes,
    );
    let computed = capacity.to_string();

    let current_metadata = node_cache.metadata().ok_or_else(|| {
        NetworkSlotCapacityReconcileError::NodeCacheNotReady {
            node_name: node_name.to_owned(),
        }
    })?;

    let cached = current_metadata.network_slots_capacity.as_deref();
    let held = held_network_slot_capacity(
        memory_clamp,
        status.memory_admittable_sandboxes,
        status.memory_admission_unreadable,
        applied.as_deref(),
        cached,
    )
    .map(str::to_owned);
    if let Some(held) = held.as_deref() {
        tracing::warn!(
            %node_name,
            held,
            max_slots,
            "node memory admission count unavailable; holding the network-slot capacity"
        );
    }
    let Some(desired) =
        network_slot_capacity_to_apply(&computed, held.as_deref(), &mut applied, cached)
    else {
        tracing::debug!(%node_name, max_slots, capacity, "network-slot capacity already current");
        return Ok(());
    };

    let nodes: Api<Node> = Api::all(kube.clone());
    nodes
        .patch_status(
            node_name,
            &network_slots_patch_params(),
            &Patch::Apply(network_slot_capacity_apply(node_name, &desired)),
        )
        .await
        .map_err(|source| NetworkSlotCapacityReconcileError::PatchNode {
            node_name: node_name.to_owned(),
            source: Box::new(source),
        })?;

    tracing::info!(
        %node_name,
        max_slots,
        capacity = desired,
        leased_slots = status.leased_slots,
        memory_admittable_sandboxes = ?status.memory_admittable_sandboxes,
        "network-slot capacity advertised on Node status"
    );
    Ok(())
}

/// The network-slot capacity to advertise: `max_slots`, or fewer when node
/// memory admission is the tighter limit. Kube-scheduler admits a pod while
/// the pods bound to the node request less than capacity, so capacity
/// `leased + admittable` leaves room for exactly the sandboxes memory
/// admission would accept, minus pods already bound but not yet admitted.
/// Capacity can drop below the requests of pods already bound here; kubelet
/// then fails a bound pod it has not yet admitted with
/// an `OutOf<resource>` reason, as memory admission would have
/// refused it. `None` means no memory count: `max_slots` here, though the
/// reconcile holds a capacity instead when node-manager reports memory
/// unreadable (see [`held_network_slot_capacity`]).
/// While memory is not the binding limit this returns `max_slots`, so the
/// Node is not re-patched on every memory fluctuation.
pub(super) fn desired_network_slot_capacity(
    max_slots: u32,
    leased_slots: u32,
    memory_admittable_sandboxes: Option<u32>,
) -> u32 {
    match memory_admittable_sandboxes {
        Some(admittable) => max_slots.min(leased_slots.saturating_add(admittable)),
        None => max_slots,
    }
}

struct LocalNetworkPoolStatus {
    max_slots: u32,
    leased_slots: u32,
    memory_admittable_sandboxes: Option<u32>,
    memory_admission_unreadable: bool,
}

async fn local_network_pool_status(
    include_memory_admission: bool,
) -> Result<LocalNetworkPoolStatus, NetworkSlotCapacityReconcileError> {
    let mut client = pplx_space_node_mgr_client::lazy();
    let response = client
        .get_network_pool_status(local_manager_request(
            NetworkPoolStatusRequest {
                include_memory_admission,
            },
            false,
        ))
        .await
        .map_err(NetworkSlotCapacityReconcileError::NodeManager)?
        .into_inner();
    Ok(LocalNetworkPoolStatus {
        max_slots: response.network_pool_max_slots,
        leased_slots: response.network_slots_leased,
        memory_admittable_sandboxes: response.memory_admittable_sandboxes,
        memory_admission_unreadable: response.memory_admission_unreadable,
    })
}

/// The capacity this process last applied to the Node, shared by every
/// caller of [`reconcile_network_slot_capacity`].
pub(super) type AppliedNetworkSlotCapacity = std::sync::Arc<tokio::sync::Mutex<Option<String>>>;

/// With the clamp on, node-manager reports `memory_admission_unreadable` when
/// it can't read node memory or its leases, and its allocate path then
/// refuses new sandboxes. Falling back to `max_slots` would steer pods onto a
/// node that refuses them, so while the Node shows an advertisement the
/// capacity is held until a count arrives. While unreadable it never raises
/// the advertised capacity: the held value is the lower of this process's
/// decided value and what the Node shows (only the Node's, in a fresh
/// process), so it lowers the Node back to what it last advertised if the
/// Node shows more (a delayed older patch), and an increase that never landed
/// is not pushed. A delayed older patch that lowered the Node is held at that
/// lower value until memory is readable again.
/// A node-manager that returns neither a count nor the signal doesn't
/// measure, and gets `max_slots` like the clamp off. A Node with no
/// advertisement gets `max_slots` too, even when this process attempted one:
/// that attempt was rejected or the Node was replaced, and holding would
/// leave it without the resource.
fn held_network_slot_capacity<'a>(
    memory_clamp: bool,
    memory_admittable_sandboxes: Option<u32>,
    memory_admission_unreadable: bool,
    applied: Option<&'a str>,
    cached: Option<&'a str>,
) -> Option<&'a str> {
    if !memory_clamp || memory_admittable_sandboxes.is_some() || !memory_admission_unreadable {
        return None;
    }
    let cached = cached?;
    match (applied, network_slot_count(cached)) {
        // A Node value that can't be decoded never displaces the held one.
        (Some(applied), None) => Some(applied),
        (Some(applied), Some(cached))
            if network_slot_count(applied).is_some_and(|applied| applied < cached) =>
        {
            Some(applied)
        }
        _ => Some(cached),
    }
}

/// The whole count a network-slot capacity quantity denotes. The API server
/// returns quantities in canonical form, so 1000 slots read back as `1k`:
/// plain digits with an optional decimal (`k` to `E`) or binary (`Ki` to
/// `Ei`) suffix are decoded, anything else (a fraction, an exponent, a sign)
/// is `None`.
fn network_slot_count(quantity: &str) -> Option<u64> {
    let digits = quantity.bytes().take_while(u8::is_ascii_digit).count();
    let (number, suffix) = quantity.split_at(digits);
    let number: u64 = number.parse().ok()?;
    let multiplier: u64 = match suffix {
        "" => 1,
        "k" => 1_000,
        "M" => 1_000_000,
        "G" => 1_000_000_000,
        "T" => 1_000_000_000_000,
        "P" => 1_000_000_000_000_000,
        "E" => 1_000_000_000_000_000_000,
        "Ki" => 1 << 10,
        "Mi" => 1 << 20,
        "Gi" => 1 << 30,
        "Ti" => 1 << 40,
        "Pi" => 1 << 50,
        "Ei" => 1 << 60,
        _ => return None,
    };
    number.checked_mul(multiplier)
}

/// Whether the capacity quantity `cached` (the Node's, or one this process
/// recorded) denotes `value`: compared as counts, so `1k` matches `1000`, and
/// literally when either side can't be decoded.
fn network_slot_capacity_shows(cached: Option<&str>, value: &str) -> bool {
    cached.is_some_and(
        |cached| match (network_slot_count(cached), network_slot_count(value)) {
            (Some(cached), Some(value)) => cached == value,
            _ => cached == value,
        },
    )
}

/// The value to patch onto the Node, or `None` when it already shows it, and
/// `applied` updated to the value this process decided on.
///
/// A held capacity is compared with the Node alone: it is never above what
/// the Node shows, so a cache behind the last attempt can't make it raise
/// capacity. It is recorded in `applied` whether or not it is patched, so a
/// delayed patch that raises the Node later is lowered back on the next pass
/// rather than becoming the new hold.
///
/// Otherwise the computed capacity, by [`network_slot_capacity_current`],
/// recorded before the request: a patch that errors or times out may still
/// land, so the skip trusts the cache only once it matches the last value
/// attempted, and an uncertain outcome is always re-applied.
fn network_slot_capacity_to_apply(
    computed: &str,
    held: Option<&str>,
    applied: &mut Option<String>,
    cached: Option<&str>,
) -> Option<String> {
    if let Some(held) = held {
        *applied = Some(held.to_owned());
        return (!network_slot_capacity_shows(cached, held)).then(|| held.to_owned());
    }
    if network_slot_capacity_current(cached, applied.as_deref(), computed) {
        return None;
    }
    *applied = Some(computed.to_owned());
    Some(computed.to_owned())
}

/// Current when the watched Node shows `desired` and this process's last
/// apply (if any) was `desired` too: a cache still showing an older value
/// that happens to equal `desired` must not hide a newer apply.
fn network_slot_capacity_current(
    cached: Option<&str>,
    applied: Option<&str>,
    desired: &str,
) -> bool {
    network_slot_capacity_shows(cached, desired)
        && applied.is_none_or(|applied| network_slot_capacity_shows(Some(applied), desired))
}

fn network_slot_capacity_apply(node_name: &str, desired: &str) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": node_name,
        },
        "status": {
            "capacity": {
                SANDBOX_NETWORK_SLOTS_RESOURCE: desired,
            }
        }
    })
}

fn network_slots_patch_params() -> PatchParams {
    PatchParams::apply(NETWORK_SLOTS_FIELD_MANAGER).force()
}

#[cfg(test)]
mod tests;
