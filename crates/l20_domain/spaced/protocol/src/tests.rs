use pplx_space_spaced_guest_protocol::spaced_compatibility_family_for_version;

use super::*;

#[test]
fn compatibility_family_follows_semver_stability() {
    assert_eq!(
        spaced_compatibility_family_for_version("0.0.3").unwrap(),
        "0.0.3"
    );
    assert_eq!(
        spaced_compatibility_family_for_version("0.1.0").unwrap(),
        "0.1"
    );
    assert_eq!(
        spaced_compatibility_family_for_version("0.1.9").unwrap(),
        "0.1"
    );
    assert_eq!(
        spaced_compatibility_family_for_version("0.2.0-alpha.1").unwrap(),
        "0.2"
    );
    assert_eq!(
        spaced_compatibility_family_for_version("1.2.3").unwrap(),
        "1"
    );
    assert_eq!(
        spaced_compatibility_family_for_version("1.9.0+build.5").unwrap(),
        "1"
    );
    assert_eq!(
        spaced_compatibility_family_for_version("2.0.0").unwrap(),
        "2"
    );
}

#[test]
// SPACED_COMPAT_REMOVE_WHEN_MIN_GUEST_0_1_2: retire with the version predicate.
fn interactive_process_control_requires_guest_version_with_bridge_rpcs() {
    assert!(!spaced_guest_supports_interactive_process_control("0.1.1").unwrap());
    assert!(!spaced_guest_supports_interactive_process_control("0.1.2-alpha.1").unwrap());
    assert!(spaced_guest_supports_interactive_process_control("0.1.2").unwrap());
    assert!(spaced_guest_supports_interactive_process_control("0.1.3").unwrap());
}

#[test]
fn lifecycle_qualification_agrees_with_the_guest_operation_allowlist() {
    use pplx_space_execution_spec::guest_image::QualifiedGuestAgent;
    use pplx_space_spaced_guest_protocol::proto::platform::GuestOperation;
    for agent in [
        QualifiedGuestAgent::Absent,
        QualifiedGuestAgent::LinuxV1,
        QualifiedGuestAgent::WindowsV1,
    ] {
        let allowed = allowed_guest_operations(agent);
        assert_eq!(
            agent.supports_process_environment(),
            allowed.contains(&GuestOperation::ProcessEnvironment)
        );
        assert_eq!(
            agent.supports_filesystem_flush(),
            allowed.contains(&GuestOperation::Flush)
        );
        assert_eq!(
            agent.supports_memory_lifecycle(),
            allowed.contains(&GuestOperation::Flush) && allowed.contains(&GuestOperation::Resume)
        );
    }
}

/// A guest's own word is cut to this list, so an image that is not on it
/// never gets a volume call.
#[test]
fn only_a_linux_image_is_qualified_to_mount_volumes() {
    use pplx_space_execution_spec::guest_image::QualifiedGuestAgent;
    use pplx_space_spaced_guest_protocol::proto::platform::GuestOperation;
    for (agent, qualified) in [
        (QualifiedGuestAgent::Absent, false),
        (QualifiedGuestAgent::LinuxV1, true),
        (QualifiedGuestAgent::WindowsV1, false),
    ] {
        assert_eq!(
            allowed_guest_operations(agent).contains(&GuestOperation::VolumeMount),
            qualified,
            "{agent:?}"
        );
    }
}

/// A guest in a dormant snapshot asks a newer host what a volume slot holds,
/// so the name it asks under cannot move.
#[test]
fn the_question_of_a_volume_slot_keeps_its_service_name() {
    assert_eq!(
        proto::bridge_host::volume_slots_server::SERVICE_NAME,
        "space.spaced.bridge.host.v1.VolumeSlots"
    );
}
