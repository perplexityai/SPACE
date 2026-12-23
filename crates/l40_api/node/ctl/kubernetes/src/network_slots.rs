use k8s_openapi::api::core::v1::Node;
use kube::api::{Patch, PatchParams};
use kube::{Api, Client};
use pplx_space_node_mgr_client::proto::{NetworkPoolStatusRequest, NetworkPoolStatusResponse};
use pplx_space_sandbox_pod::{
    SANDBOX_MEMORY_MIB_RESOURCE, SANDBOX_NETWORK_SLOTS_RESOURCE, SANDBOX_VCPU_RESOURCE,
};

use super::node_watch::{self, AdvertisedSandboxCapacity};
use crate::local_manager_request;

const NETWORK_SLOTS_FIELD_MANAGER: &str = "space-node-ctl-network-slots";

#[derive(Debug, thiserror::Error)]
pub enum NetworkSlotCapacityReconcileError {
    #[error("node-manager network pool status failed: {0}")]
    NodeManager(#[source] tonic::Status),
    #[error("Kubernetes Node metadata cache is not ready for {node_name}")]
    NodeCacheNotReady { node_name: String },
    #[error("failed to patch network slot capacity on node {node_name}: {source}")]
    PatchNode {
        node_name: String,
        #[source]
        source: Box<kube::Error>,
    },
}

/// The `space.pplx.net/sandbox-vcpu` capacity of a node whose node-manager
/// has no vCPU bound: large enough that vCPU never limits placement there, so
/// pods requesting vCPU still schedule onto it.
pub(super) const UNBOUNDED_SANDBOX_VCPU_CAPACITY: u32 = u32::MAX;

/// Advertise node-manager's network-slot capacity on this Node's
/// `status.capacity` as the `space.pplx.net/network-slots` extended resource
/// and, with `advertise_sandbox_resources`, its sandbox vCPU and memory
/// capacity as `space.pplx.net/sandbox-vcpu` and
/// `space.pplx.net/sandbox-memory-mib`.
///
/// Each value is the node's **total** (`network_pool_max_slots`, the vCPU
/// bound, `MemTotal` less the admission reserve and capped at the configured
/// memory bound), never what is free:
/// kube-scheduler subtracts the requests of the pods bound to the node
/// itself. The scheduler then refuses to place a sandbox pod the node has no
/// room for, instead of letting startup fail later with `ResourceExhausted`,
/// which kubelet retries against the same node. The patch targets the
/// `/status` subresource via server-side apply with a dedicated field manager,
/// so it coexists with the kubelet-owned standard resources and persists across
/// kubelet status refreshes (which do not manage extended resources). A
/// resource the apply leaves out is removed, so turning the switch off
/// withdraws the vCPU and memory advertisement.
pub async fn reconcile_network_slot_capacity(
    kube: &Client,
    node_cache: &node_watch::NodeMetadataCache,
    node_name: &str,
    advertise_sandbox_resources: bool,
) -> Result<(), NetworkSlotCapacityReconcileError> {
    let status = local_network_pool_status(advertise_sandbox_resources).await?;
    let max_slots = status.network_pool_max_slots;

    let current_metadata = node_cache.metadata().ok_or_else(|| {
        NetworkSlotCapacityReconcileError::NodeCacheNotReady {
            node_name: node_name.to_owned(),
        }
    })?;
    if status.sandbox_memory_capacity_unreadable {
        tracing::warn!(
            %node_name,
            "node memory is unreadable; holding the advertised sandbox memory capacity"
        );
    }
    let desired_network_slots = max_slots.to_string();
    let desired_sandbox = desired_sandbox_capacity(
        advertise_sandbox_resources,
        &status,
        &current_metadata.sandbox_capacity,
    );

    if network_slot_capacity_current(
        current_metadata.network_slots_capacity.as_deref(),
        &current_metadata.sandbox_capacity,
        &desired_network_slots,
        &desired_sandbox,
    ) {
        tracing::debug!(%node_name, max_slots, "network-slot capacity already current");
        return Ok(());
    }

    let nodes: Api<Node> = Api::all(kube.clone());
    nodes
        .patch_status(
            node_name,
            &network_slots_patch_params(),
            &Patch::Apply(network_slot_capacity_apply(
                node_name,
                &desired_network_slots,
                &desired_sandbox,
            )),
        )
        .await
        .map_err(|source| NetworkSlotCapacityReconcileError::PatchNode {
            node_name: node_name.to_owned(),
            source: Box::new(source),
        })?;

    tracing::info!(
        %node_name,
        max_slots,
        leased_slots = status.network_slots_leased,
        sandbox_vcpu = ?desired_sandbox.vcpu,
        sandbox_memory_mib = ?desired_sandbox.memory_mib,
        "network-slot capacity advertised on Node status"
    );
    Ok(())
}

/// The sandbox vCPU and memory capacity to advertise. Off, neither. On, the
/// node's vCPU bound (or [`UNBOUNDED_SANDBOX_VCPU_CAPACITY`]) and memory
/// capacity; while node-manager can't read node memory it holds the Node's
/// current memory value rather than guess. A node-manager reporting neither
/// value nor unreadable memory predates them, so the Node keeps what it has.
pub(super) fn desired_sandbox_capacity(
    advertise_sandbox_resources: bool,
    status: &NetworkPoolStatusResponse,
    current: &AdvertisedSandboxCapacity,
) -> AdvertisedSandboxCapacity {
    if !advertise_sandbox_resources {
        return AdvertisedSandboxCapacity::default();
    }
    let reports_capacity =
        status.sandbox_memory_capacity_mib.is_some() || status.sandbox_memory_capacity_unreadable;
    if !reports_capacity {
        return current.clone();
    }
    AdvertisedSandboxCapacity {
        vcpu: Some(
            status
                .sandbox_vcpu_capacity
                .unwrap_or(UNBOUNDED_SANDBOX_VCPU_CAPACITY)
                .to_string(),
        ),
        memory_mib: status
            .sandbox_memory_capacity_mib
            .map(|memory_mib| memory_mib.to_string())
            .or_else(|| current.memory_mib.clone()),
    }
}

/// Compares quantities by value: the API server stores a quantity in
/// canonical form (`64000` reads back as `64k`), so string equality would
/// re-apply unchanged capacity on every pass.
fn network_slot_capacity_current(
    current_network_slots: Option<&str>,
    current_sandbox: &AdvertisedSandboxCapacity,
    desired_network_slots: &str,
    desired_sandbox: &AdvertisedSandboxCapacity,
) -> bool {
    let same = |current: Option<&str>, desired: Option<&str>| match (current, desired) {
        (Some(current), Some(desired)) => quantities_equal(current, desired),
        (current, desired) => current == desired,
    };
    same(current_network_slots, Some(desired_network_slots))
        && same(
            current_sandbox.vcpu.as_deref(),
            desired_sandbox.vcpu.as_deref(),
        )
        && same(
            current_sandbox.memory_mib.as_deref(),
            desired_sandbox.memory_mib.as_deref(),
        )
}

fn quantities_equal(left: &str, right: &str) -> bool {
    left == right
        || matches!(
            (integer_quantity(left), integer_quantity(right)),
            (Some(left), Some(right)) if left == right
        )
}

/// Value of a whole-number Kubernetes quantity: digits with an optional
/// decimal (`k`, `M`, `G`, `T`, `P`, `E`) or binary (`Ki` ... `Ei`) suffix.
/// Anything else, such as fractions or exponents, which canonical integer
/// capacity never takes, is `None` and compares by string.
fn integer_quantity(raw: &str) -> Option<u128> {
    let digits_end = raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len());
    let (digits, suffix) = raw.split_at(digits_end);
    if digits.is_empty() {
        return None;
    }
    let multiplier: u128 = match suffix {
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
    digits.parse::<u128>().ok()?.checked_mul(multiplier)
}

async fn local_network_pool_status(
    include_sandbox_resource_capacity: bool,
) -> Result<NetworkPoolStatusResponse, NetworkSlotCapacityReconcileError> {
    let mut client = pplx_space_node_mgr_client::lazy();
    Ok(client
        .get_network_pool_status(local_manager_request(
            NetworkPoolStatusRequest {
                include_sandbox_resource_capacity,
            },
            false,
        ))
        .await
        .map_err(NetworkSlotCapacityReconcileError::NodeManager)?
        .into_inner())
}

fn network_slot_capacity_apply(
    node_name: &str,
    network_slots: &str,
    sandbox: &AdvertisedSandboxCapacity,
) -> serde_json::Value {
    let mut capacity = serde_json::Map::new();
    capacity.insert(SANDBOX_NETWORK_SLOTS_RESOURCE.into(), network_slots.into());
    for (resource, value) in [
        (SANDBOX_VCPU_RESOURCE, &sandbox.vcpu),
        (SANDBOX_MEMORY_MIB_RESOURCE, &sandbox.memory_mib),
    ] {
        if let Some(value) = value {
            capacity.insert(resource.into(), value.as_str().into());
        }
    }
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {
            "name": node_name,
        },
        "status": {
            "capacity": capacity,
        }
    })
}

fn network_slots_patch_params() -> PatchParams {
    PatchParams::apply(NETWORK_SLOTS_FIELD_MANAGER).force()
}

#[cfg(test)]
mod tests;
