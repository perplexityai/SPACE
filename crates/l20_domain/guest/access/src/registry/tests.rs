use super::*;

fn env(
    guest_os: Option<GuestOperatingSystem>,
    guest_supports_access_control: bool,
) -> GuestAccessEnvironment {
    GuestAccessEnvironment {
        isolation: IsolationClass::HardwareVm,
        guest_os,
        guest_supports_access_control,
    }
}

#[test]
fn privilege_elevation_support_and_admission_matrix() {
    let cases = [
        (
            "linux vm with capability enables",
            PrivilegeElevation::Enabled,
            env(Some(GuestOperatingSystem::Linux), true),
            Ok(AdmissionOutcome::Apply {
                support: GuestAccessSupport::Supported,
            }),
        ),
        (
            "linux vm with capability disables",
            PrivilegeElevation::Disabled,
            env(Some(GuestOperatingSystem::Linux), true),
            Ok(AdmissionOutcome::Apply {
                support: GuestAccessSupport::Supported,
            }),
        ),
        (
            "windows vm without capability rejects enable",
            PrivilegeElevation::Enabled,
            env(Some(GuestOperatingSystem::Windows), false),
            Err(GuestAccessAdmissionError::CannotEnable {
                feature: GuestAccessFeatureKey::PrivilegeElevation,
                support: GuestAccessSupport::Unsupported,
            }),
        ),
        (
            "windows vm without capability satisfies disable by construction",
            PrivilegeElevation::Disabled,
            env(Some(GuestOperatingSystem::Windows), false),
            Ok(AdmissionOutcome::SatisfiedByConstruction {
                support: GuestAccessSupport::Unsupported,
            }),
        ),
        (
            "macos vm with capability supports apply",
            PrivilegeElevation::Enabled,
            env(Some(GuestOperatingSystem::Macos), true),
            Ok(AdmissionOutcome::Apply {
                support: GuestAccessSupport::Supported,
            }),
        ),
        (
            "missing guest os rejects enable as unsupported",
            PrivilegeElevation::Enabled,
            env(None, true),
            Err(GuestAccessAdmissionError::CannotEnable {
                feature: GuestAccessFeatureKey::PrivilegeElevation,
                support: GuestAccessSupport::Unsupported,
            }),
        ),
    ];

    for (name, desired, environment, expected) in cases {
        assert_eq!(
            admit_privilege_elevation(desired, environment),
            expected,
            "{name}"
        );
    }
}
