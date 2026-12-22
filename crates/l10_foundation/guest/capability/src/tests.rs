use super::*;

#[test]
fn guest_capability_unsupported_status_round_trips_through_metadata() {
    let capability = GuestCapability::InteractiveProcessControl;
    let status =
        guest_capability_unsupported_status(capability, format!("{capability} is unsupported"));

    assert_eq!(
        GuestCapabilityUnsupported::from_status(&status),
        Some(GuestCapabilityUnsupported { capability })
    );
}

#[test]
fn guest_capability_parse_error_names_unsupported_value() {
    let error = "missing_capability"
        .parse::<GuestCapability>()
        .expect_err("unknown capability should fail");

    assert_eq!(
        error.to_string(),
        "unsupported guest capability \"missing_capability\""
    );
}

#[test]
fn volume_mount_refusal_names_its_capability_across_a_relay() {
    let status =
        guest_capability_unsupported_status(GuestCapability::VolumeMount, "guest cannot mount");

    // A relay forwards the metadata, not the typed value, so the name on the
    // wire has to parse back to the same capability.
    assert_eq!(
        status
            .metadata()
            .get(GUEST_CAPABILITY_METADATA)
            .and_then(|value| value.to_str().ok()),
        Some("volume_mount")
    );
    assert_eq!(
        GuestCapabilityUnsupported::from_status(&status),
        Some(GuestCapabilityUnsupported {
            capability: GuestCapability::VolumeMount
        })
    );
}
