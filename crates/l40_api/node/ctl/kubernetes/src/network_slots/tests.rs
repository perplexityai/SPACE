use super::*;

fn capacity(vcpu: Option<&str>, memory_mib: Option<&str>) -> AdvertisedSandboxCapacity {
    AdvertisedSandboxCapacity {
        vcpu: vcpu.map(str::to_owned),
        memory_mib: memory_mib.map(str::to_owned),
    }
}

fn pool_status(
    vcpu: Option<u32>,
    memory_mib: Option<u64>,
    memory_unreadable: bool,
) -> NetworkPoolStatusResponse {
    NetworkPoolStatusResponse {
        network_pool_max_slots: 40,
        network_slots_leased: 2,
        sandbox_vcpu_capacity: vcpu,
        sandbox_memory_capacity_mib: memory_mib,
        sandbox_memory_capacity_unreadable: memory_unreadable,
        ..Default::default()
    }
}

#[test]
fn capacity_apply_advertises_only_the_resources_it_is_given() {
    let slots_only = network_slot_capacity_apply(
        "ip-10-0-0-1.ec2.internal",
        "40",
        &AdvertisedSandboxCapacity::default(),
    );
    assert_eq!(slots_only["apiVersion"], "v1");
    assert_eq!(slots_only["kind"], "Node");
    assert_eq!(slots_only["metadata"]["name"], "ip-10-0-0-1.ec2.internal");
    assert_eq!(
        slots_only["status"]["capacity"],
        serde_json::json!({ SANDBOX_NETWORK_SLOTS_RESOURCE: "40" }),
        "a resource left out of the apply is withdrawn from the Node"
    );

    let all = network_slot_capacity_apply(
        "ip-10-0-0-1.ec2.internal",
        "40",
        &capacity(Some("48"), Some("64512")),
    );
    assert_eq!(
        all["status"]["capacity"],
        serde_json::json!({
            SANDBOX_NETWORK_SLOTS_RESOURCE: "40",
            SANDBOX_VCPU_RESOURCE: "48",
            SANDBOX_MEMORY_MIB_RESOURCE: "64512",
        })
    );
}

#[test]
fn patch_params_force_owns_capacity_field_manager() {
    let params = network_slots_patch_params();

    assert_eq!(
        params.field_manager.as_deref(),
        Some(NETWORK_SLOTS_FIELD_MANAGER)
    );
    assert!(
        params.force,
        "force apply lets node-ctl reclaim the capacity field after a kubelet rewrite"
    );
}

#[test]
fn switched_off_advertises_no_sandbox_capacity_and_withdraws_any() {
    assert_eq!(
        desired_sandbox_capacity(
            false,
            &pool_status(Some(48), Some(64_512), false),
            &capacity(Some("48"), Some("64512")),
        ),
        AdvertisedSandboxCapacity::default()
    );
}

#[test]
fn switched_on_advertises_total_vcpu_bound_and_memory_capacity() {
    let none = AdvertisedSandboxCapacity::default();
    assert_eq!(
        desired_sandbox_capacity(true, &pool_status(Some(48), Some(64_512), false), &none),
        capacity(Some("48"), Some("64512"))
    );
    let unbounded = UNBOUNDED_SANDBOX_VCPU_CAPACITY.to_string();
    assert_eq!(
        desired_sandbox_capacity(true, &pool_status(None, Some(64_512), false), &none),
        capacity(Some(&unbounded), Some("64512")),
        "a node without a vCPU bound must still admit pods requesting vCPU"
    );
}

#[test]
fn unreadable_memory_holds_the_current_memory_capacity() {
    assert_eq!(
        desired_sandbox_capacity(
            true,
            &pool_status(Some(48), None, true),
            &capacity(Some("32"), Some("64512")),
        ),
        capacity(Some("48"), Some("64512"))
    );
    assert_eq!(
        desired_sandbox_capacity(
            true,
            &pool_status(Some(48), None, true),
            &AdvertisedSandboxCapacity::default(),
        ),
        capacity(Some("48"), None)
    );
}

#[test]
fn node_manager_without_sandbox_capacity_keeps_the_current_advertisement() {
    let current = capacity(Some("48"), Some("64512"));
    assert_eq!(
        desired_sandbox_capacity(true, &pool_status(None, None, false), &current),
        current
    );
}
