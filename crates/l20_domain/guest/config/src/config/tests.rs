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
                timeout: None,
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
                timeout: None,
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
                timeout: None,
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

#[test]
fn escalation_timeout_defaults_to_five_minutes_and_revokes_on_expiry() {
    let t0 = OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("valid timestamp");
    let mut config = GuestConfigV1::default();

    // Omitting `timeout` when enabling privilege elevation defaults to 300s.
    config.apply_patch_at(
        GuestConfigPatch {
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::Set {
                    value: PrivilegeElevation::Enabled,
                    timeout: None,
                }),
            }),
        },
        t0,
    );
    let expected_expiry = t0 + Duration::seconds(DEFAULT_ESCALATION_TIMEOUT_SECS as i64);
    assert_eq!(
        config.privilege_elevation_expires_at(),
        Some(expected_expiry)
    );
    assert_eq!(config.next_escalation_expires_at(), Some(expected_expiry));

    // Before expiry, effective value is Enabled with expires_at populated.
    let before = resolve_guest_config_at(
        PrivilegeElevation::Disabled,
        None,
        None,
        Some(&config),
        t0 + Duration::seconds(60),
    );
    assert_eq!(
        before.access.privilege_elevation.value,
        PrivilegeElevation::Enabled
    );
    assert_eq!(
        before.access.privilege_elevation.expires_at,
        Some(expected_expiry)
    );

    // At or after expiry, effective value resolves to Disabled immediately.
    let at_expiry = resolve_guest_config_at(
        PrivilegeElevation::Enabled,
        None,
        None,
        Some(&config),
        expected_expiry,
    );
    assert_eq!(
        at_expiry.access.privilege_elevation.value,
        PrivilegeElevation::Disabled
    );
    assert_eq!(at_expiry.access.privilege_elevation.expires_at, None);

    // Revoking expired escalations mutates the document to explicit Disabled.
    assert!(config.revoke_expired_escalations(expected_expiry));
    assert_eq!(
        config.privilege_elevation(),
        Some(PrivilegeElevation::Disabled)
    );
    assert_eq!(config.privilege_elevation_expires_at(), None);
    assert!(!config.revoke_expired_escalations(expected_expiry));
}

#[test]
fn escalation_timeout_none_grants_permanent_elevation() {
    let t0 = OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("valid timestamp");
    let mut config = GuestConfigV1::default();

    config.apply_patch_at(
        GuestConfigPatch {
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::Set {
                    value: PrivilegeElevation::Enabled,
                    timeout: Some(EscalationTimeout::None),
                }),
            }),
        },
        t0,
    );
    assert_eq!(
        config.privilege_elevation(),
        Some(PrivilegeElevation::Enabled)
    );
    assert_eq!(config.privilege_elevation_expires_at(), None);
    assert!(!config.revoke_expired_escalations(t0 + Duration::days(365)));
}

#[cfg(feature = "serde")]
#[test]
fn escalation_timeout_serde_round_trip_and_bounds() {
    let timed: GuestConfigPatch = serde_json::from_str(
        r#"{"access":{"privilege_elevation":{"mode":"set","value":"enabled","timeout":45}}}"#,
    )
    .expect("parse finite timeout");
    assert_eq!(
        timed.access.as_ref().and_then(|a| a.privilege_elevation),
        Some(SettingPatch::Set {
            value: PrivilegeElevation::Enabled,
            timeout: Some(EscalationTimeout::Seconds(45)),
        })
    );

    let permanent: GuestConfigPatch = serde_json::from_str(
        r#"{"access":{"privilege_elevation":{"mode":"set","value":"enabled","timeout":"none"}}}"#,
    )
    .expect("parse permanent timeout");
    assert_eq!(
        permanent
            .access
            .as_ref()
            .and_then(|a| a.privilege_elevation),
        Some(SettingPatch::Set {
            value: PrivilegeElevation::Enabled,
            timeout: Some(EscalationTimeout::None),
        })
    );
    assert_eq!(
        serde_json::to_string(&permanent).expect("serialize permanent"),
        r#"{"access":{"privilege_elevation":{"mode":"set","value":"enabled","timeout":"none"}}}"#
    );

    // Invalid timeouts are rejected.
    let _ = serde_json::from_str::<EscalationTimeout>("0").unwrap_err();
    let _ = serde_json::from_str::<EscalationTimeout>("-5").unwrap_err();
    let _ = serde_json::from_str::<EscalationTimeout>("86401").unwrap_err();
    let _ = serde_json::from_str::<EscalationTimeout>(r#""forever""#).unwrap_err();
}
