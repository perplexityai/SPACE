use super::*;

#[test]
fn acknowledgement_binds_both_profiles_in_order() {
    let normal = ConfinementProfile::default();
    let maximum = ConfinementProfile {
        execute: vec!["/bin/tool".into()],
        ..Default::default()
    };
    let mut ack = ConfinementAck {
        generation: 1,
        service_generation: "guest".into(),
        level: ConfinementLevel::Landlock as i32,
        profile_digest: Vec::new(),
        qualified_launches: Default::default(),
    };
    normal.verify_ack(None, Some(&ack), 1, "guest").unwrap();
    normal
        .verify_ack(Some(&maximum), Some(&ack), 1, "guest")
        .unwrap_err();
    ack.profile_digest = normal.profile_digest(None).unwrap();
    normal.verify_ack(None, Some(&ack), 1, "guest").unwrap();
    normal
        .verify_ack(Some(&maximum), Some(&ack), 1, "guest")
        .unwrap_err();
    ack.profile_digest = normal.profile_digest(Some(&maximum)).unwrap();
    normal
        .verify_ack(Some(&maximum), Some(&ack), 1, "guest")
        .unwrap();
    maximum
        .verify_ack(Some(&normal), Some(&ack), 1, "guest")
        .unwrap_err();
    normal
        .verify_ack(Some(&normal), Some(&ack), 1, "guest")
        .unwrap_err();
    normal.verify_ack(None, Some(&ack), 1, "guest").unwrap_err();
}

#[test]
fn executable_roots_share_the_profile_budget() {
    let mut profile = ConfinementProfile {
        read_only: vec!["/usr".into()],
        execute_roots: vec!["/usr/bin".into(); 255],
        ..Default::default()
    };
    profile.validate().unwrap();
    profile.execute.push("/bin/sh".into());
    assert_eq!(
        profile.validate().unwrap_err().code(),
        tonic::Code::ResourceExhausted
    );
}

#[test]
fn explicit_capabilities_never_fall_back_to_version_defaults() {
    let mut descriptor = GuestPlatform::linux().wire();
    descriptor.operations = vec![9999];
    let platform = GuestPlatform::parse(descriptor, GuestOs::Linux).unwrap();
    assert!(!platform.supports(GuestOperation::Process));
    assert!(!platform.supports(GuestOperation::InteractiveProcessControl));
    assert!(!platform.supports(GuestOperation::Unspecified));
}

#[test]
fn readiness_requires_matching_platform_and_host_contract() {
    for os in [GuestOs::Linux, GuestOs::Windows] {
        for revision in [0, HOST_CONTRACT_REVISION, 99] {
            assert_eq!(
                require_host_contract(os, revision).is_ok(),
                os == GuestOs::Linux || revision >= 1
            );
        }
        assert_eq!(
            GuestPlatform::parse(GuestPlatform::linux().wire(), os).is_ok(),
            os == GuestOs::Linux
        );
    }
    assert!(require_host_contract(GuestOs::Unspecified, 99).is_err());
    let target = GuestPlatform::for_target().wire();
    assert_eq!(target.os, target_os() as i32);
    if target_os() != GuestOs::Linux {
        assert!(target.operations.is_empty());
    }
}

#[test]
fn oversized_descriptor_is_a_terminal_contract_refusal() {
    for count in [64, 65] {
        let mut wire = GuestPlatform::linux().wire();
        wire.operations = vec![9999; count];
        let result = GuestPlatform::parse(wire, GuestOs::Linux);
        if count == 64 {
            result.unwrap();
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::FailedPrecondition);
        }
    }
}

#[test]
fn file_and_discovery_capabilities_use_the_published_wire_numbers() {
    let linux = GuestPlatform::linux();
    for (number, operation) in [
        (12, GuestOperation::FileDiscovery),
        (13, GuestOperation::FileMode),
        (14, GuestOperation::Discover),
    ] {
        assert_eq!(GuestOperation::try_from(number), Ok(operation));
        assert!(linux.supports(operation));
    }
}

#[test]
fn volume_mount_is_granted_only_by_an_explicit_claim() {
    assert_eq!(GuestOperation::VolumeMount as i32, 10);
    let mut wire = GuestPlatform::linux().wire();
    wire.operations = vec![GuestOperation::Files as i32];
    let without = GuestPlatform::parse(wire.clone(), GuestOs::Linux).unwrap();
    assert!(!without.supports(GuestOperation::VolumeMount));

    wire.operations.push(10);
    let with = GuestPlatform::parse(wire, GuestOs::Linux).unwrap();
    assert!(with.supports(GuestOperation::VolumeMount));
}
