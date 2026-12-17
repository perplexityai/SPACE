use super::*;

const ELEVATION_ONLY: &[GuestSettingKey] = &[GuestSettingKey::PrivilegeElevation];
const NO_SETTINGS: &[GuestSettingKey] = &[];

fn env<'a>(
    guest_os: Option<GuestOperatingSystem>,
    supported_settings: &'a [GuestSettingKey],
) -> GuestConfigEnvironment<'a> {
    GuestConfigEnvironment {
        isolation: IsolationClass::HardwareVm,
        guest_os,
        supported_settings,
    }
}

#[test]
fn privilege_elevation_support_and_admission_matrix() {
    let cases = [
        (
            "linux vm advertising setting enables",
            PrivilegeElevation::Enabled,
            env(Some(GuestOperatingSystem::Linux), ELEVATION_ONLY),
            Ok(AdmissionOutcome::Apply {
                support: GuestConfigSupport::Supported,
            }),
        ),
        (
            "linux vm advertising setting disables",
            PrivilegeElevation::Disabled,
            env(Some(GuestOperatingSystem::Linux), ELEVATION_ONLY),
            Ok(AdmissionOutcome::Apply {
                support: GuestConfigSupport::Supported,
            }),
        ),
        (
            "windows vm without setting rejects enable",
            PrivilegeElevation::Enabled,
            env(Some(GuestOperatingSystem::Windows), NO_SETTINGS),
            Err(GuestConfigAdmissionError::CannotEnable {
                setting: GuestSettingKey::PrivilegeElevation,
                support: GuestConfigSupport::Unsupported,
            }),
        ),
        (
            "windows vm without setting satisfies disable by construction",
            PrivilegeElevation::Disabled,
            env(Some(GuestOperatingSystem::Windows), NO_SETTINGS),
            Ok(AdmissionOutcome::SatisfiedByConstruction {
                support: GuestConfigSupport::Unsupported,
            }),
        ),
        (
            "macos vm advertising setting supports apply",
            PrivilegeElevation::Enabled,
            env(Some(GuestOperatingSystem::Macos), ELEVATION_ONLY),
            Ok(AdmissionOutcome::Apply {
                support: GuestConfigSupport::Supported,
            }),
        ),
        (
            "missing guest os rejects enable as unsupported",
            PrivilegeElevation::Enabled,
            env(None, ELEVATION_ONLY),
            Err(GuestConfigAdmissionError::CannotEnable {
                setting: GuestSettingKey::PrivilegeElevation,
                support: GuestConfigSupport::Unsupported,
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
