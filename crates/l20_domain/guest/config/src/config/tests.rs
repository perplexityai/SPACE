use super::*;

fn doc(elevation: PrivilegeElevation) -> GuestConfigV1 {
    GuestConfigV1 {
        access: Some(GuestAccessConfigV1 {
            privilege_elevation: Some(elevation),
            ..Default::default()
        }),
        ..Default::default()
    }
}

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
            GuestConfigSource::PlatformDefault,
        ),
        (
            "template overrides platform default",
            PrivilegeElevation::Disabled,
            None,
            Some(PrivilegeElevation::Enabled),
            None,
            PrivilegeElevation::Enabled,
            GuestConfigSource::Template,
        ),
        (
            "sandbox overrides template",
            PrivilegeElevation::Disabled,
            None,
            Some(PrivilegeElevation::Enabled),
            Some(PrivilegeElevation::Disabled),
            PrivilegeElevation::Disabled,
            GuestConfigSource::Sandbox,
        ),
        (
            "org ceiling disabled narrows template enabled",
            PrivilegeElevation::Disabled,
            Some(PrivilegeElevation::Disabled),
            Some(PrivilegeElevation::Enabled),
            None,
            PrivilegeElevation::Disabled,
            GuestConfigSource::OrgCeiling,
        ),
        (
            "org ceiling disabled narrows sandbox enabled",
            PrivilegeElevation::Disabled,
            Some(PrivilegeElevation::Disabled),
            Some(PrivilegeElevation::Disabled),
            Some(PrivilegeElevation::Enabled),
            PrivilegeElevation::Disabled,
            GuestConfigSource::OrgCeiling,
        ),
        (
            "org ceiling enabled does not widen sandbox disabled",
            PrivilegeElevation::Disabled,
            Some(PrivilegeElevation::Enabled),
            Some(PrivilegeElevation::Enabled),
            Some(PrivilegeElevation::Disabled),
            PrivilegeElevation::Disabled,
            GuestConfigSource::Sandbox,
        ),
    ];

    for (name, platform, ceiling, template, sandbox, expected_value, expected_source) in cases {
        let ceiling_doc = ceiling.map(doc);
        let template_doc = template.map(doc);
        let sandbox_doc = sandbox.map(doc);

        let resolved = resolve_guest_config(
            platform,
            ceiling_doc.as_ref(),
            template_doc.as_ref(),
            sandbox_doc.as_ref(),
        );
        assert_eq!(
            resolved.access.privilege_elevation.value, expected_value,
            "{name}"
        );
        assert_eq!(
            resolved.access.privilege_elevation.source, expected_source,
            "{name}"
        );
    }
}

#[test]
fn patch_sets_and_clears_section_independently() {
    let mut config = GuestConfigV1::default();
    assert!(config.is_empty());

    config.apply_patch(GuestConfigPatch {
        access: Some(GuestAccessConfigPatch {
            privilege_elevation: Some(SettingPatch::Set {
                value: PrivilegeElevation::Enabled,
            }),
        }),
    });
    assert_eq!(
        config.privilege_elevation(),
        Some(PrivilegeElevation::Enabled)
    );

    // Empty patch preserves existing override.
    config.apply_patch(GuestConfigPatch::default());
    assert_eq!(
        config.privilege_elevation(),
        Some(PrivilegeElevation::Enabled)
    );

    config.apply_patch(GuestConfigPatch {
        access: Some(GuestAccessConfigPatch {
            privilege_elevation: Some(SettingPatch::InheritTemplateDefault),
        }),
    });
    assert!(config.is_empty());
    assert!(config.access.is_none());
}

#[cfg(feature = "serde")]
#[test]
fn serde_round_trip_forward_compat_and_strict_patch_rejection() {
    let patch = GuestConfigPatch {
        access: Some(GuestAccessConfigPatch {
            privilege_elevation: Some(SettingPatch::Set {
                value: PrivilegeElevation::Enabled,
            }),
        }),
    };
    let json = serde_json::to_string(&patch).expect("serialize patch");
    assert_eq!(
        json,
        r#"{"access":{"privilege_elevation":{"mode":"set","value":"enabled"}}}"#
    );
    let parsed: GuestConfigPatch = serde_json::from_str(&json).expect("deserialize patch");
    assert_eq!(parsed, patch);

    // Reserved apply state round-trips.
    let restart: ApplyState = serde_json::from_str(r#""pending_restart""#).expect("parse");
    assert_eq!(restart, ApplyState::PendingRestart);

    // Stored document retains unknown future sections/fields across read-modify-write.
    let mut forward: GuestConfigV1 = serde_json::from_str(
        r#"{"access":{"privilege_elevation":"enabled","allowed_users":["user"]},"time":{"sync":true}}"#,
    )
    .expect("stored GuestConfigV1 tolerates unknown future fields");
    assert_eq!(
        forward.privilege_elevation(),
        Some(PrivilegeElevation::Enabled)
    );

    // Patching a known setting must preserve unknown fields at both levels.
    forward.apply_patch(GuestConfigPatch {
        access: Some(GuestAccessConfigPatch {
            privilege_elevation: Some(SettingPatch::Set {
                value: PrivilegeElevation::Disabled,
            }),
        }),
    });
    let reserialized: serde_json::Value =
        serde_json::to_value(&forward).expect("reserialize patched forward document");
    assert_eq!(
        reserialized,
        serde_json::json!({
            "access": {
                "privilege_elevation": "disabled",
                "allowed_users": ["user"]
            },
            "time": {
                "sync": true
            }
        })
    );

    // Clearing the known setting must not drop `access` or report `is_empty()` while
    // unknown fields remain in either `access` or the top-level document.
    forward.apply_patch(GuestConfigPatch {
        access: Some(GuestAccessConfigPatch {
            privilege_elevation: Some(SettingPatch::InheritTemplateDefault),
        }),
    });
    assert!(!forward.is_empty());
    assert!(forward.access.is_some());
    let after_inherit: serde_json::Value =
        serde_json::to_value(&forward).expect("reserialize after inherit");
    assert_eq!(
        after_inherit,
        serde_json::json!({
            "access": {
                "allowed_users": ["user"]
            },
            "time": {
                "sync": true
            }
        })
    );

    // Unknown enum values and unknown patch fields must fail deserialization.
    let _ = serde_json::from_str::<PrivilegeElevation>(r#""sudo""#).unwrap_err();
    let _ = serde_json::from_str::<GuestConfigPatch>(r#"{"unknown":true}"#).unwrap_err();
}
