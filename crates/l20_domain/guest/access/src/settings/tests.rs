use super::*;

#[test]
fn resolve_layers_and_org_ceiling_narrowing() {
    let cases = [
        (
            "platform default when nothing else set",
            PrivilegeElevation::Disabled,
            None,
            None,
            None,
            PrivilegeElevation::Disabled,
            GuestAccessSource::PlatformDefault,
        ),
        (
            "template overrides platform default",
            PrivilegeElevation::Disabled,
            None,
            Some(PrivilegeElevation::Enabled),
            None,
            PrivilegeElevation::Enabled,
            GuestAccessSource::Template,
        ),
        (
            "sandbox overrides template",
            PrivilegeElevation::Disabled,
            None,
            Some(PrivilegeElevation::Enabled),
            Some(PrivilegeElevation::Disabled),
            PrivilegeElevation::Disabled,
            GuestAccessSource::Sandbox,
        ),
        (
            "org ceiling disabled narrows template enabled",
            PrivilegeElevation::Disabled,
            Some(PrivilegeElevation::Disabled),
            Some(PrivilegeElevation::Enabled),
            None,
            PrivilegeElevation::Disabled,
            GuestAccessSource::OrgCeiling,
        ),
        (
            "org ceiling disabled narrows sandbox enabled",
            PrivilegeElevation::Disabled,
            Some(PrivilegeElevation::Disabled),
            Some(PrivilegeElevation::Disabled),
            Some(PrivilegeElevation::Enabled),
            PrivilegeElevation::Disabled,
            GuestAccessSource::OrgCeiling,
        ),
        (
            "org ceiling enabled does not widen sandbox disabled",
            PrivilegeElevation::Disabled,
            Some(PrivilegeElevation::Enabled),
            Some(PrivilegeElevation::Enabled),
            Some(PrivilegeElevation::Disabled),
            PrivilegeElevation::Disabled,
            GuestAccessSource::Sandbox,
        ),
        (
            "org ceiling disabled keeps sandbox source when sandbox already disabled",
            PrivilegeElevation::Disabled,
            Some(PrivilegeElevation::Disabled),
            Some(PrivilegeElevation::Enabled),
            Some(PrivilegeElevation::Disabled),
            PrivilegeElevation::Disabled,
            GuestAccessSource::Sandbox,
        ),
    ];

    for (name, platform, ceiling, template, sandbox, expected_value, expected_source) in cases {
        let ceiling_doc = ceiling.map(|v| GuestAccessSettingsV1 {
            privilege_elevation: Some(v),
        });
        let template_doc = template.map(|v| GuestAccessSettingsV1 {
            privilege_elevation: Some(v),
        });
        let sandbox_doc = sandbox.map(|v| GuestAccessSettingsV1 {
            privilege_elevation: Some(v),
        });

        let resolved = resolve_guest_access(
            platform,
            ceiling_doc.as_ref(),
            template_doc.as_ref(),
            sandbox_doc.as_ref(),
        );
        assert_eq!(resolved.privilege_elevation.value, expected_value, "{name}");
        assert_eq!(
            resolved.privilege_elevation.source, expected_source,
            "{name}"
        );
    }
}

#[test]
fn patch_sets_and_clears_independently() {
    let mut settings = GuestAccessSettingsV1::default();
    assert!(settings.is_empty());

    settings.apply_patch(GuestAccessPatch {
        privilege_elevation: Some(SettingPatch::Set {
            value: PrivilegeElevation::Enabled,
        }),
    });
    assert_eq!(
        settings.privilege_elevation,
        Some(PrivilegeElevation::Enabled)
    );

    // Empty patch preserves existing override.
    settings.apply_patch(GuestAccessPatch::default());
    assert_eq!(
        settings.privilege_elevation,
        Some(PrivilegeElevation::Enabled)
    );

    settings.apply_patch(GuestAccessPatch {
        privilege_elevation: Some(SettingPatch::InheritTemplateDefault),
    });
    assert!(settings.is_empty());
}

#[cfg(feature = "serde")]
#[test]
fn serde_round_trip_and_strict_rejection() {
    let patch = GuestAccessPatch {
        privilege_elevation: Some(SettingPatch::Set {
            value: PrivilegeElevation::Enabled,
        }),
    };
    let json = serde_json::to_string(&patch).expect("serialize patch");
    assert_eq!(
        json,
        r#"{"privilege_elevation":{"mode":"set","value":"enabled"}}"#
    );
    let parsed: GuestAccessPatch = serde_json::from_str(&json).expect("deserialize patch");
    assert_eq!(parsed, patch);

    let inherit: GuestAccessPatch =
        serde_json::from_str(r#"{"privilege_elevation":{"mode":"inherit_template_default"}}"#)
            .expect("deserialize inherit patch");
    assert_eq!(
        inherit.privilege_elevation,
        Some(SettingPatch::InheritTemplateDefault)
    );

    // Unknown enum values and unknown fields must fail deserialization.
    let _ = serde_json::from_str::<PrivilegeElevation>(r#""sudo""#).unwrap_err();
    let _ = serde_json::from_str::<GuestAccessSettingsV1>(r#"{"unknown":true}"#).unwrap_err();
}
