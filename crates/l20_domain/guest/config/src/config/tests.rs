use super::*;

#[test]
fn launch_approval_fills_one_exact_gap_only() {
    let normal = SandboxConfinement {
        minimum_level: crate::registry::ConfinementLevel::ProcessTree,
        execute: vec!["/bin/ordinary".into()],
        ..Default::default()
    };
    let mut maximum = normal.clone();
    maximum.execute.push("/bin/report".into());
    let mut config = GuestConfigV1 {
        confinement: Some(normal),
        maximum_confinement: Some(maximum),
        ..Default::default()
    };
    assert!(config.eligible_launch("/bin/report"));
    assert!(!config.eligible_launch("/bin/ordinary"));
    assert!(!config.eligible_launch("/bin/other"));
    config
        .maximum_confinement
        .as_mut()
        .unwrap()
        .execute
        .push("/bin/other".into());
    assert!(config.eligible_launch("/bin/report"));
    assert!(config.eligible_launch("/bin/other"));
    assert!(!config.eligible_launch("/bin/ordinary"));
    assert!(!config.eligible_launch("/bin/not-approved"));
}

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

    config.apply_patch_at(
        GuestConfigPatch {
            confinement: None,
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::Set {
                    value: PrivilegeElevation::Enabled,
                    timeout: None,
                }),
                ..Default::default()
            }),
        },
        OffsetDateTime::UNIX_EPOCH,
    );
    assert_eq!(
        config.privilege_elevation(),
        Some(PrivilegeElevation::Enabled)
    );

    // Empty patch preserves existing override.
    config.apply_patch_at(GuestConfigPatch::default(), OffsetDateTime::UNIX_EPOCH);
    assert_eq!(
        config.privilege_elevation(),
        Some(PrivilegeElevation::Enabled)
    );

    config.apply_patch_at(
        GuestConfigPatch {
            confinement: None,
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::InheritTemplateDefault),
                ..Default::default()
            }),
        },
        OffsetDateTime::UNIX_EPOCH,
    );
    assert!(config.is_empty());
    assert!(config.access.is_none());
}

#[cfg(feature = "serde")]
#[test]
fn serde_round_trip_forward_compat_and_strict_patch_rejection() {
    let patch = GuestConfigPatch {
        confinement: None,
        access: Some(GuestAccessConfigPatch {
            privilege_elevation: Some(SettingPatch::Set {
                value: PrivilegeElevation::Enabled,
                timeout: None,
            }),
            ..Default::default()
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
    forward.apply_patch_at(
        GuestConfigPatch {
            confinement: None,
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::Set {
                    value: PrivilegeElevation::Disabled,
                    timeout: None,
                }),
                ..Default::default()
            }),
        },
        OffsetDateTime::UNIX_EPOCH,
    );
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
    forward.apply_patch_at(
        GuestConfigPatch {
            confinement: None,
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::InheritTemplateDefault),
                ..Default::default()
            }),
        },
        OffsetDateTime::UNIX_EPOCH,
    );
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
            confinement: None,
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::Set {
                    value: PrivilegeElevation::Enabled,
                    timeout: None,
                }),
                ..Default::default()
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
            confinement: None,
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::Set {
                    value: PrivilegeElevation::Enabled,
                    timeout: Some(EscalationTimeout::None),
                }),
                ..Default::default()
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

#[test]
fn ssh_policy_resolves_narrows_and_expires_independently_of_privilege_elevation() {
    let t0 = OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("valid timestamp");
    let mut override_doc = GuestConfigV1::default();

    // Enable privilege_elevation for 600s and ssh for 120s -> next expiry is ssh (+120s).
    override_doc.apply_patch_at(
        GuestConfigPatch {
            confinement: None,
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: Some(SettingPatch::Set {
                    value: PrivilegeElevation::Enabled,
                    timeout: Some(EscalationTimeout::Seconds(600)),
                }),
                ssh: Some(SettingPatch::Set {
                    value: SshAccessPolicy::enabled(true),
                    timeout: Some(EscalationTimeout::Seconds(120)),
                }),
            }),
        },
        t0,
    );
    let ssh_exp = t0 + Duration::seconds(120);
    let sudo_exp = t0 + Duration::seconds(600);
    assert_eq!(override_doc.next_escalation_expires_at(), Some(ssh_exp));

    // Org ceiling can cap allow_root while keeping ssh enabled.
    let ceiling = GuestConfigV1 {
        access: Some(GuestAccessConfigV1 {
            ssh: Some(SshAccessConfigV1::from(SshAccessPolicy::enabled(false))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let resolved = resolve_guest_config_at(
        PrivilegeElevation::Disabled,
        Some(&ceiling),
        None,
        Some(&override_doc),
        t0 + Duration::seconds(10),
    );
    assert_eq!(resolved.access.ssh.value, SshAccessPolicy::enabled(false));
    assert_eq!(resolved.access.ssh.source, GuestConfigSource::OrgCeiling);
    assert_eq!(resolved.access.ssh.expires_at, Some(ssh_exp));

    // At t0 + 120s, ssh revokes while privilege_elevation remains active until t0 + 600s.
    assert!(override_doc.revoke_expired_escalations(ssh_exp));
    assert_eq!(override_doc.ssh(), Some(SshAccessPolicy::disabled()));
    assert_eq!(
        override_doc.privilege_elevation(),
        Some(PrivilegeElevation::Enabled)
    );
    assert_eq!(override_doc.next_escalation_expires_at(), Some(sudo_exp));

    // At t0 + 600s, privilege_elevation also revokes.
    assert!(override_doc.revoke_expired_escalations(sudo_exp));
    assert_eq!(
        override_doc.privilege_elevation(),
        Some(PrivilegeElevation::Disabled)
    );
    assert_eq!(override_doc.next_escalation_expires_at(), None);
}

#[cfg(feature = "serde")]
#[test]
fn stored_ssh_policy_preserves_unknown_fields_while_patch_rejects_them() {
    let raw = r#"{"access":{"ssh":{"state":"enabled","allow_root":false,"future_option":true}}}"#;
    let mut doc: GuestConfigV1 = serde_json::from_str(raw).expect("stored doc should deserialize");
    assert_eq!(doc.ssh(), Some(SshAccessPolicy::enabled(false)));

    // Updating ssh via patch preserves unknown future fields on write-back.
    doc.apply_patch_at(
        GuestConfigPatch {
            confinement: None,
            access: Some(GuestAccessConfigPatch {
                privilege_elevation: None,
                ssh: Some(SettingPatch::Set {
                    value: SshAccessPolicy::disabled(),
                    timeout: None,
                }),
            }),
        },
        OffsetDateTime::UNIX_EPOCH,
    );
    let reserialized: serde_json::Value =
        serde_json::to_value(&doc).expect("reserialize stored doc");
    assert_eq!(reserialized["access"]["ssh"]["state"], "disabled");
    assert_eq!(reserialized["access"]["ssh"]["future_option"], true);

    // Request-side patches accept valid envelopes and still reject unknown fields strictly.
    let valid_patch =
        r#"{"access":{"ssh":{"mode":"set","value":{"state":"enabled","allow_root":false}}}}"#;
    let parsed_patch: GuestConfigPatch =
        serde_json::from_str(valid_patch).expect("valid patch envelope should deserialize");
    assert!(parsed_patch.access.and_then(|a| a.ssh).is_some());

    let bad_patch = r#"{"access":{"ssh":{"mode":"set","value":{"state":"enabled","allow_root":false,"future_option":true}}}}"#;
    let _ = serde_json::from_str::<GuestConfigPatch>(bad_patch).unwrap_err();
}

#[test]
fn create_bounds_only_ssh_that_names_no_expiry() {
    let now = OffsetDateTime::UNIX_EPOCH;
    let explicit = now + time::Duration::hours(1);
    let default = now + time::Duration::seconds(DEFAULT_ESCALATION_TIMEOUT_SECS as i64);
    for (policy, given, stored) in [
        (SshAccessPolicy::enabled(false), None, Some(default)),
        (
            SshAccessPolicy::enabled(false),
            Some(explicit),
            Some(explicit),
        ),
        (SshAccessPolicy::disabled(), None, None),
    ] {
        let mut config = doc(PrivilegeElevation::Enabled);
        let access = config.access.as_mut().unwrap();
        access.ssh = Some(policy.into());
        access.ssh_expires_at = given;
        let created = config.for_create_at(now);
        assert_eq!(created.ssh_expires_at(), stored, "{policy:?} {given:?}");
        assert_eq!(created.privilege_elevation_expires_at(), None);
    }
}

#[cfg(feature = "serde")]
#[test]
fn stored_ssh_setting_that_cannot_be_read_is_disabled_and_keeps_the_rest() {
    let read = |access: serde_json::Value| {
        serde_json::from_value::<crate::StoredGuestConfigV1>(serde_json::json!({
            "access": access,
        }))
        .map(|stored| stored.0)
    };
    for access in [
        serde_json::json!({ "privilege_elevation": "disabled", "ssh": "yes" }),
        serde_json::json!({ "privilege_elevation": "disabled", "ssh": { "state": "open" } }),
        serde_json::json!({
            "privilege_elevation": "disabled",
            "ssh": { "state": "enabled" },
            "ssh_expires_at": 5,
        }),
    ] {
        let config = read(access).expect("readable");
        assert_eq!(config.ssh(), Some(SshAccessPolicy::disabled()));
        assert_eq!(config.ssh_expires_at(), None);
        assert_eq!(
            config.privilege_elevation(),
            Some(PrivilegeElevation::Disabled)
        );
    }
    let valid = read(serde_json::json!({ "ssh": { "state": "enabled", "allow_root": true } }));
    assert_eq!(
        valid.expect("readable").ssh(),
        Some(SshAccessPolicy::enabled(true))
    );
    read(serde_json::json!({ "privilege_elevation": 5 })).expect_err("not an SSH problem");
    for revision in [serde_json::json!("old"), serde_json::json!(u64::MAX)] {
        let stored: crate::StoredGuestConfigV1 = serde_json::from_value(serde_json::json!({
            "template_revision": revision,
            "access": { "privilege_elevation": "disabled" },
        }))
        .expect("readable");
        assert_eq!(stored.0.template_revision, None);
        assert_eq!(
            stored.0.privilege_elevation(),
            Some(PrivilegeElevation::Disabled)
        );
    }
}

#[cfg(feature = "serde")]
#[test]
fn stored_unknown_confinement_survives_access_edits_but_is_not_a_request() {
    use serde_json::json;
    let unknown = json!({"read_only":["/bin"],"future":true});
    for (key, profile) in [
        ("confinement", json!("invalid")),
        ("confinement", unknown.clone()),
        ("maximum_confinement", unknown),
    ] {
        let mut document = json!({"confinement":{},"template_revision":7,
            "access":{"privilege_elevation":"enabled","privilege_elevation_expires_at":"1970-01-01T00:00:00Z"}});
        document[key] = profile.clone();
        serde_json::from_value::<GuestConfigV1>(document.clone()).unwrap_err();
        let mut stored = serde_json::from_value::<crate::StoredGuestConfigV1>(document)
            .expect("one unknown profile must not block a batch")
            .0;
        assert!(stored.has_confinement());
        assert!(!stored.valid_confinement());
        assert!(stored.revoke_expired_escalations(OffsetDateTime::UNIX_EPOCH));
        assert_eq!(stored.template_revision, Some(7));
        assert_eq!(serde_json::to_value(stored).unwrap()[key], profile);
    }
}
