use super::*;
use crate::config::{GuestAccessConfigPatch, GuestAccessConfigV1, SettingPatch};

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
    let supported = ObservedGuestCapabilities {
        confinement: Some(ObservedConfinement {
            generation: 2,
            service_generation: "guest-1".into(),
            level: ConfinementLevel::RpcOnly,
        }),
        ssh_host_key_fingerprint: Some("SHA256:test".to_owned()),
        ..ObservedGuestCapabilities::default_hardware_vm_linux()
    };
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
        confinement: None,
        isolation_class: IsolationClass::HardwareVm,
        guest_os: Some(GuestOperatingSystem::Linux),
        supported_settings: Vec::new(),
        ssh_host_key_public: None,
        ssh_host_instance: None,
        ssh_identity_conflict: false,
        ssh_host_key_fingerprint: None,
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
    assert_eq!(
        admit_ssh(
            SshAccessPolicy::enabled(false),
            legacy_spaced.as_environment()
        ),
        Err(GuestConfigAdmissionError::CannotEnable {
            setting: GuestSettingKey::Ssh,
            support: GuestConfigSupport::Unsupported,
        })
    );
    assert_eq!(
        admit_ssh(SshAccessPolicy::disabled(), legacy_spaced.as_environment()),
        Ok(AdmissionOutcome::SatisfiedByConstruction {
            support: GuestConfigSupport::Unsupported,
        })
    );
    assert_eq!(
        admit_ssh(SshAccessPolicy::enabled(false), decoded.as_environment()),
        Ok(AdmissionOutcome::Apply {
            support: GuestConfigSupport::Supported,
        })
    );
}

#[cfg(feature = "serde")]
#[test]
fn capability_json_never_lists_ssh_and_skips_unknown_settings() {
    let caps = ObservedGuestCapabilities {
        ssh_host_key_fingerprint: Some("SHA256:test".to_owned()),
        ..ObservedGuestCapabilities::default_hardware_vm_linux()
    };
    let json = serde_json::to_value(&caps).expect("serialize");
    assert_eq!(
        json["supported_settings"],
        serde_json::json!(["access.privilege_elevation"])
    );

    let mut newer = json;
    newer["supported_settings"] =
        serde_json::json!(["access.privilege_elevation", "access.future"]);
    let decoded: ObservedGuestCapabilities = serde_json::from_value(newer).expect("deserialize");
    assert_eq!(decoded, caps);
}

#[test]
fn confinement_is_create_only_and_overrides_inherited_access() {
    let linux = create_environment(RuntimeKind::Firecracker);
    let confined = GuestConfigV1 {
        confinement: Some(crate::SandboxConfinement::default()),
        ..Default::default()
    };
    assert!(!confined.is_empty());
    let mut split = GuestConfigV1 {
        maximum_confinement: Some(crate::SandboxConfinement {
            minimum_level: ConfinementLevel::ProcessTree,
            execute: vec!["/usr/bin/tool".into()],
            ..Default::default()
        }),
        ..Default::default()
    };
    admit_guest_config(&split, linux).unwrap_err();
    split.confinement = confined.confinement.clone();
    admit_guest_config(&split, linux).unwrap_err();
    split.confinement.as_mut().unwrap().minimum_level = ConfinementLevel::ProcessTree;
    admit_guest_config(&split, linux).unwrap();
    admit_guest_config(&confined, linux).unwrap();
    admit_guest_config(&confined, create_environment(RuntimeKind::CloudHypervisor)).unwrap();
    for os in [GuestOperatingSystem::Windows, GuestOperatingSystem::Macos] {
        admit_guest_config(&confined, env(Some(os), HARDWARE_VM_LINUX_SETTINGS)).unwrap_err();
    }
    admit_guest_config(&confined, create_environment(RuntimeKind::Gvisor)).unwrap_err();
    let elevation = Some(PrivilegeElevation::Enabled);
    let ssh = Some(SshAccessPolicy::enabled(true).into());
    let access = |privilege_elevation, ssh| {
        Some(GuestAccessConfigV1 {
            privilege_elevation,
            ssh,
            ..Default::default()
        })
    };
    for access in [access(elevation, None), access(None, ssh.clone())] {
        let conflict = GuestConfigV1 {
            access,
            ..confined.clone()
        };
        assert_eq!(
            admit_guest_config(&conflict, linux),
            Err(GuestConfigAdmissionError::IncompatibleConfinement)
        );
    }
    let template = GuestConfigV1 {
        access: access(elevation, ssh),
        ..Default::default()
    };
    let stored = confined.for_create_at(time::OffsetDateTime::UNIX_EPOCH);
    let effective = crate::resolve_guest_config(
        PrivilegeElevation::Enabled,
        None,
        Some(&template),
        Some(&stored),
    );
    assert_eq!(
        effective.access.privilege_elevation.value,
        PrivilegeElevation::Disabled
    );
    assert_eq!(effective.access.ssh.value, SshAccessPolicy::disabled());
}

#[cfg(feature = "serde")]
#[test]
fn confinement_rejects_ambiguous_or_unbounded_grants() {
    use serde_json::json;
    for paths in [
        vec!["/"],
        vec!["/a/../b"],
        vec!["a"],
        vec!["//a"],
        vec!["/a\0b"],
        vec!["/a"; 257],
    ] {
        let config: GuestConfigV1 =
            serde_json::from_value(json!({"confinement":{"read_write":paths}})).unwrap();
        assert_eq!(
            admit_guest_config(&config, create_environment(RuntimeKind::Firecracker)),
            Err(GuestConfigAdmissionError::InvalidConfinement)
        );
    }
    serde_json::from_value::<GuestConfigV1>(json!({"confinement":{"unknown":true}})).unwrap_err();
    for invalid in [
        json!({"minimum_level":"unknown"}),
        json!({"require_landlock":true}),
    ] {
        serde_json::from_value::<crate::SandboxConfinement>(invalid).unwrap_err();
    }
    let strict: crate::SandboxConfinement =
        serde_json::from_value(json!({"minimum_level":"process_tree"})).unwrap();
    assert_eq!(strict.minimum_level, ConfinementLevel::ProcessTree);
    assert!(!ConfinementLevel::RpcOnly.satisfies(strict.minimum_level));
    assert!(ConfinementLevel::ProcessTree.satisfies(ConfinementLevel::RpcOnly));
    let legacy: GuestConfigV1 = serde_json::from_value(json!({"future": 1})).unwrap();
    assert_eq!(serde_json::to_value(legacy).unwrap(), json!({"future": 1}));
}

#[test]
fn create_admission_covers_every_setting_on_every_runtime() {
    let sudo = GuestConfigV1 {
        access: Some(GuestAccessConfigV1 {
            privilege_elevation: Some(PrivilegeElevation::Enabled),
            ..Default::default()
        }),
        ..Default::default()
    };
    let ssh = GuestConfigV1 {
        access: Some(GuestAccessConfigV1 {
            ssh: Some(SshAccessPolicy::enabled(false).into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    for (runtime, admitted) in [
        (RuntimeKind::Firecracker, true),
        (RuntimeKind::CloudHypervisor, true),
        (RuntimeKind::Gvisor, false),
    ] {
        for config in [&sudo, &ssh] {
            assert_eq!(
                admit_guest_config(config, create_environment(runtime)).is_ok(),
                admitted,
                "{runtime:?} {config:?}"
            );
        }
    }
}

#[cfg(feature = "serde")]
#[test]
fn an_agent_that_predates_ssh_does_not_block_a_later_enable() {
    let admits_ssh = |supported: serde_json::Value| {
        let caps: ObservedGuestCapabilities = serde_json::from_value(serde_json::json!({
            "isolation_class": IsolationClass::HardwareVm,
            "guest_os": GuestOperatingSystem::Linux,
            "supported_settings": supported,
        }))
        .expect("deserialize");
        admit_ssh(SshAccessPolicy::enabled(false), caps.as_environment()).is_ok()
    };
    assert!(admits_ssh(serde_json::json!([
        "access.privilege_elevation"
    ])));
    assert!(!admits_ssh(serde_json::json!([])));
}

#[test]
fn a_patch_is_admitted_for_the_settings_it_names() {
    let access = |access| GuestConfigPatch {
        confinement: None,
        access: Some(access),
    };
    let elevation = |value| {
        access(GuestAccessConfigPatch {
            privilege_elevation: Some(SettingPatch::Set {
                value,
                timeout: None,
            }),
            ssh: None,
        })
    };
    let ssh = |value| {
        access(GuestAccessConfigPatch {
            privilege_elevation: None,
            ssh: Some(SettingPatch::Set {
                value,
                timeout: None,
            }),
        })
    };
    let unsupported = env(Some(GuestOperatingSystem::Linux), NO_SETTINGS);
    for (patch, admitted) in [
        (GuestConfigPatch::default(), true),
        (elevation(PrivilegeElevation::Disabled), true),
        (elevation(PrivilegeElevation::Enabled), false),
        (ssh(SshAccessPolicy::default()), true),
        (ssh(SshAccessPolicy::enabled(false)), false),
    ] {
        assert_eq!(
            admit_guest_config_patch(&patch, unsupported).is_ok(),
            admitted,
            "{patch:?}"
        );
    }
}
