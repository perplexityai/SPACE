use super::*;

#[test]
fn capacity_current_matches_exact_advertised_value() {
    assert!(network_slot_capacity_current(Some("40"), None, "40"));
    assert!(network_slot_capacity_current(Some("40"), Some("40"), "40"));
}

#[test]
fn capacity_current_does_not_trust_a_cache_behind_the_last_apply() {
    // Applied 56, then 60; the watch still shows 56 when 56 is wanted again.
    assert!(!network_slot_capacity_current(Some("56"), Some("60"), "56"));
}

#[test]
fn clamped_capacity_is_published_when_the_node_has_no_advertisement() {
    // An attempt this process recorded but the Node never showed (a rejected
    // first patch, or a replaced Node of the same name) is not held.
    assert_eq!(
        held_network_slot_capacity(true, None, true, Some("3"), None),
        None
    );
}

#[test]
fn capacity_current_reads_the_canonical_quantity_the_api_server_returns() {
    assert!(network_slot_capacity_current(
        Some("1k"),
        Some("1000"),
        "1000"
    ));
    assert!(network_slot_capacity_current(Some("2Ki"), None, "2048"));
    assert!(!network_slot_capacity_current(Some("1k"), None, "999"));
}

#[test]
fn capacity_current_detects_missing_advertisement() {
    assert!(!network_slot_capacity_current(None, None, "40"));
}

#[test]
fn capacity_current_detects_changed_max_slots() {
    assert!(!network_slot_capacity_current(Some("32"), None, "40"));
    // A shrink from 40 to 0 (drained pool) must also re-advertise.
    assert!(!network_slot_capacity_current(Some("40"), Some("40"), "0"));
}

#[test]
fn capacity_apply_targets_status_capacity_extended_resource() {
    let apply = network_slot_capacity_apply("ip-10-0-0-1.ec2.internal", "40");

    assert_eq!(apply["apiVersion"], "v1");
    assert_eq!(apply["kind"], "Node");
    assert_eq!(apply["metadata"]["name"], "ip-10-0-0-1.ec2.internal");
    assert_eq!(
        apply["status"]["capacity"][SANDBOX_NETWORK_SLOTS_RESOURCE], "40",
        "capacity must be advertised as a string Quantity on the status subresource"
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
fn capacity_is_max_slots_while_memory_is_not_binding() {
    assert_eq!(desired_network_slot_capacity(64, 10, Some(54)), 64);
    assert_eq!(desired_network_slot_capacity(64, 10, Some(500)), 64);
    assert_eq!(desired_network_slot_capacity(64, 10, None), 64);
}

#[test]
fn capacity_shrinks_to_what_memory_admission_accepts() {
    // A node whose memory admission refuses every new sandbox advertises
    // only its leased slots, so the scheduler binds no more pods to it.
    assert_eq!(desired_network_slot_capacity(64, 56, Some(0)), 56);
    assert_eq!(desired_network_slot_capacity(64, 56, Some(3)), 59);
}

#[test]
fn capacity_never_exceeds_max_slots_or_overflows() {
    assert_eq!(
        desired_network_slot_capacity(64, u32::MAX, Some(u32::MAX)),
        64
    );
    assert_eq!(desired_network_slot_capacity(0, 0, Some(10)), 0);
}

#[test]
fn clamped_capacity_is_held_while_memory_is_unreadable() {
    // Clamp on, node-manager reports memory unreadable: keep what was
    // advertised rather than reopen to max_slots.
    assert_eq!(
        held_network_slot_capacity(true, None, true, Some("3"), Some("64")),
        Some("3")
    );
    assert_eq!(
        held_network_slot_capacity(true, None, true, None, Some("3")),
        Some("3")
    );
    // Nothing advertised yet, a fresh count, or the clamp off: reconcile normally.
    assert_eq!(
        held_network_slot_capacity(true, None, true, None, None),
        None
    );
    assert_eq!(
        held_network_slot_capacity(true, Some(0), false, Some("3"), Some("3")),
        None
    );
    assert_eq!(
        held_network_slot_capacity(false, None, true, Some("3"), Some("3")),
        None
    );
}

#[test]
fn held_capacity_is_never_raised_and_is_lowered_back_over_a_delayed_patch() {
    // This process last applied 0; a delayed patch to 40 landed after it.
    // Memory is unreadable, so 0 is held and patched back.
    let mut applied = Some("0".to_owned());
    let held = held_network_slot_capacity(true, None, true, applied.as_deref(), Some("40"))
        .map(str::to_owned);
    assert_eq!(
        network_slot_capacity_to_apply("64", held.as_deref(), &mut applied, Some("40")).as_deref(),
        Some("0")
    );
    // The API server returns 1000 as `1k`; the held 0 still wins.
    let mut applied = Some("0".to_owned());
    let held = held_network_slot_capacity(true, None, true, applied.as_deref(), Some("1k"))
        .map(str::to_owned);
    assert_eq!(
        network_slot_capacity_to_apply("64", held.as_deref(), &mut applied, Some("1k")).as_deref(),
        Some("0")
    );
    // A Node value that can't be decoded never displaces the held one.
    assert_eq!(
        held_network_slot_capacity(true, None, true, Some("0"), Some("1.5k")),
        Some("0")
    );
    // This process last attempted 40, which never landed; the Node shows 0.
    // Memory is unreadable, so capacity is not raised: no patch.
    let mut applied = Some("40".to_owned());
    let held = held_network_slot_capacity(true, None, true, applied.as_deref(), Some("0"))
        .map(str::to_owned);
    assert_eq!(
        network_slot_capacity_to_apply("64", held.as_deref(), &mut applied, Some("0")),
        None
    );
    // A fresh process has no attempt of its own and holds what the Node shows.
    let mut applied = None;
    let held = held_network_slot_capacity(true, None, true, applied.as_deref(), Some("40"))
        .map(str::to_owned);
    assert_eq!(
        network_slot_capacity_to_apply("64", held.as_deref(), &mut applied, Some("40")),
        None
    );
}

#[test]
fn held_capacity_survives_a_timed_out_increase_that_lands_late() {
    // 1. Node shows 0; a patch to 40 is attempted and times out.
    let mut applied = Some("0".to_owned());
    assert_eq!(
        network_slot_capacity_to_apply("40", None, &mut applied, Some("0")).as_deref(),
        Some("40")
    );
    // 2. Memory goes unreadable while the Node still shows 0: 0 is held.
    let held = held_network_slot_capacity(true, None, true, applied.as_deref(), Some("0"))
        .map(str::to_owned);
    assert_eq!(
        network_slot_capacity_to_apply("64", held.as_deref(), &mut applied, Some("0")),
        None
    );
    // 3. The timed-out patch lands and the Node shows 40: 0 is patched back.
    let held = held_network_slot_capacity(true, None, true, applied.as_deref(), Some("40"))
        .map(str::to_owned);
    assert_eq!(
        network_slot_capacity_to_apply("64", held.as_deref(), &mut applied, Some("40")).as_deref(),
        Some("0")
    );
}

#[test]
fn clamped_node_reopens_to_max_slots_under_a_node_manager_that_does_not_measure() {
    // A node-manager without memory admission answers the request with
    // neither a count nor the unreadable signal; a Node it left clamped at 3
    // is republished at max_slots rather than held.
    assert_eq!(
        held_network_slot_capacity(true, None, false, Some("3"), Some("3")),
        None
    );
}
