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

#[cfg(feature = "serde")]
#[test]
fn setting_key_serde_matches_canonical_string() {
    let key = GuestSettingKey::PrivilegeElevation;
    let json = serde_json::to_string(&key).expect("serialize GuestSettingKey");
    assert_eq!(json, "\"access.privilege_elevation\"");
    let decoded: GuestSettingKey =
        serde_json::from_str(&json).expect("deserialize GuestSettingKey");
    assert_eq!(decoded, key);
    assert_eq!(key.as_str(), "access.privilege_elevation");
}

#[cfg(feature = "serde")]
#[test]
fn observed_guest_capabilities_round_trip_and_drive_admission() {
    let supported = ObservedGuestCapabilities::default_hardware_vm_linux();
    let json = serde_json::to_string(&supported).expect("serialize ObservedGuestCapabilities");
    let decoded: ObservedGuestCapabilities =
        serde_json::from_str(&json).expect("deserialize ObservedGuestCapabilities");
    assert_eq!(decoded, supported);
    assert_eq!(
        admit_privilege_elevation(PrivilegeElevation::Enabled, decoded.as_environment()),
        Ok(AdmissionOutcome::Apply {
            support: GuestConfigSupport::Supported
        })
    );

    let legacy_spaced = ObservedGuestCapabilities {
        isolation_class: IsolationClass::HardwareVm,
        guest_os: Some(GuestOperatingSystem::Linux),
        supported_settings: Vec::new(),
    };
    assert_eq!(
        admit_privilege_elevation(PrivilegeElevation::Enabled, legacy_spaced.as_environment()),
        Err(GuestConfigAdmissionError::CannotEnable {
            setting: GuestSettingKey::PrivilegeElevation,
            support: GuestConfigSupport::Unsupported,
        })
    );
    assert_eq!(
        admit_privilege_elevation(PrivilegeElevation::Disabled, legacy_spaced.as_environment()),
        Ok(AdmissionOutcome::SatisfiedByConstruction {
            support: GuestConfigSupport::Unsupported,
        })
    );
}
