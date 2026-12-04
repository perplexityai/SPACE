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
