use super::*;

const VOLUME_UUID: &str = "0193c5a8-7d00-7000-8000-000000000001";
const SANDBOX_UUID: &str = "0193c5a8-7d00-7000-8000-000000000002";
#[cfg(feature = "serde")]
const OPERATION_UUID: &str = "0193c5a8-7d00-7000-8000-000000000003";

#[cfg(feature = "serde")]
fn created_at() -> time::OffsetDateTime {
    time::OffsetDateTime::parse(
        "2026-12-14T20:00:00Z",
        &time::format_description::well_known::Rfc3339,
    )
    .expect("valid timestamp")
}

fn volume_id() -> PublicVolumeId {
    format!("vol_{VOLUME_UUID}")
        .parse()
        .expect("valid volume id")
}

#[cfg(feature = "serde")]
fn sandbox_id() -> PublicSandboxId {
    format!("sbx_{SANDBOX_UUID}")
        .parse()
        .expect("valid sandbox id")
}

#[cfg(feature = "serde")]
fn operation_id() -> OperationId {
    format!("op_{OPERATION_UUID}")
        .parse()
        .expect("valid operation id")
}

#[test]
fn volume_id_is_the_model_uuid_behind_the_vol_prefix() {
    let id = volume_id();
    assert_eq!(id.to_string(), format!("vol_{VOLUME_UUID}"));
    assert_eq!(
        format!("{id:?}"),
        format!("PublicVolumeId(\"vol_{VOLUME_UUID}\")")
    );

    let model = VolumeId::from(id);
    assert_eq!(model.to_string(), VOLUME_UUID);
    assert_eq!(PublicVolumeId::from(model), id);

    let fresh = PublicVolumeId::new();
    assert_eq!(fresh.to_string().parse::<PublicVolumeId>(), Ok(fresh));
}

#[test]
fn volume_id_rejects_other_prefixes_and_bad_uuids() {
    assert_eq!(
        VOLUME_UUID.parse::<PublicVolumeId>(),
        Err(PublicIdParseError::MissingPrefix { expected: "vol_" })
    );
    assert_eq!(
        format!("sbx_{SANDBOX_UUID}").parse::<PublicVolumeId>(),
        Err(PublicIdParseError::MissingPrefix { expected: "vol_" })
    );
    assert!(matches!(
        "vol_not-a-uuid".parse::<PublicVolumeId>(),
        Err(PublicIdParseError::InvalidUuid { prefix: "vol_", .. })
    ));
}

#[test]
fn access_and_failure_reason_follow_the_model() {
    for access in VolumeAccess::ALL {
        let public = PublicVolumeAccess::from(*access);
        assert_eq!(public.as_str(), access.as_str());
        assert_eq!(VolumeAccess::from(public), *access);
    }
    assert_eq!(PublicVolumeAccess::KNOWN_VALUES, ["write"]);

    for reason in VolumeFailureReason::ALL {
        assert_eq!(
            PublicVolumeFailureReason::from(*reason).as_str(),
            reason.as_str()
        );
    }
    assert_eq!(
        PublicVolumeFailureReason::KNOWN_VALUES,
        [
            "path_not_empty",
            "device_attach_failed",
            "mount_failed",
            "attach_outcome_unknown"
        ]
    );
}

#[test]
fn state_and_lifetime_vocabularies_are_the_contract_values() {
    assert_eq!(
        VolumeState::KNOWN_VALUES,
        ["available", "attaching", "attached", "failed_bound"]
    );
    assert_eq!(VolumeLifetime::KNOWN_VALUES, ["sandbox"]);
}

#[test]
fn volume_paths_are_not_in_the_public_operation_manifest() {
    for operation in crate::routes::NATIVE_V1_OPERATIONS {
        assert!(
            ![VOLUMES_PATH, VOLUME_PATH, SANDBOX_MOUNTS_PATH].contains(&operation.path()),
            "{:?} {} must not be published by this change",
            operation.method(),
            operation.path()
        );
    }
    assert!(
        !crate::OperationKind::KNOWN_VALUES.contains(&ATTACH_VOLUME_OPERATION_KIND),
        "attach_volume would appear in the OpenAPI examples of operation kind"
    );
}

/// Each refusal: code, message and `reason`, exactly as the contract lists it.
#[test]
fn every_error_row_matches_the_contract() {
    let rows = [
        (
            VolumeApiError::InvalidSize,
            PublicErrorCode::InvalidRequest,
            "Size must be positive.",
            None,
        ),
        (
            VolumeApiError::PathInvalid,
            PublicErrorCode::InvalidRequest,
            "Path must be absolute.",
            Some("volume_path_invalid"),
        ),
        (
            VolumeApiError::PathReserved,
            PublicErrorCode::InvalidRequest,
            "Path is protected.",
            Some("volume_path_reserved"),
        ),
        (
            VolumeApiError::SubpathInvalid,
            PublicErrorCode::InvalidRequest,
            "Subpath must be relative, without `..`.",
            Some("volume_subpath_invalid"),
        ),
        (
            VolumeApiError::PathOverlap,
            PublicErrorCode::InvalidRequest,
            "Path overlaps another mount.",
            Some("volume_path_overlap"),
        ),
        (
            VolumeApiError::MissingVolumeId,
            PublicErrorCode::InvalidRequest,
            "Missing volume_id.",
            None,
        ),
        (
            VolumeApiError::NotFound,
            PublicErrorCode::NotFound,
            "Resource not found.",
            None,
        ),
        (
            VolumeApiError::VolumeInUse,
            PublicErrorCode::Conflict,
            "Volume is already reserved or attached.",
            Some("volume_in_use"),
        ),
        (
            VolumeApiError::SandboxNotRunning,
            PublicErrorCode::Conflict,
            "Sandbox is not running.",
            Some("sandbox_not_running"),
        ),
        (
            VolumeApiError::IdempotencyConflict,
            PublicErrorCode::IdempotencyConflict,
            "Key reused with different input.",
            None,
        ),
        (
            VolumeApiError::LiveAttachUnsupported,
            PublicErrorCode::FailedPrecondition,
            "Runtime does not support live mounts.",
            Some("live_attach_unsupported"),
        ),
        (
            VolumeApiError::StorageUnavailable,
            PublicErrorCode::ServiceUnavailable,
            "Storage temporarily unavailable.",
            None,
        ),
        (
            VolumeApiError::PolicyDenied {
                rule_id: None,
                policy_version: "none".into(),
            },
            PublicErrorCode::Forbidden,
            "Volume mount denied by policy.",
            Some("volume_policy_denied"),
        ),
        (
            VolumeApiError::ApprovalRequired {
                rule_id: None,
                policy_version: "none".into(),
            },
            PublicErrorCode::Forbidden,
            "Volume mount requires approval.",
            Some("volume_approval_required"),
        ),
        (
            VolumeApiError::PolicyUnavailable,
            PublicErrorCode::ServiceUnavailable,
            "Volume policy temporarily unavailable.",
            None,
        ),
    ];
    assert_eq!(
        rows.iter().map(|row| row.0.clone()).collect::<Vec<_>>(),
        VolumeApiError::all()
    );
    for (error, code, message, reason) in rows {
        assert_eq!(error.code(), code, "{error:?}");
        assert_eq!(error.to_string(), message, "{error:?}");
        assert_eq!(error.reason(), reason, "{error:?}");
        let mut expected = Vec::new();
        if let Some(reason) = reason {
            expected.push(PublicErrorDetail {
                key: "reason".into(),
                value: reason.into(),
            });
        }
        if code == PublicErrorCode::Forbidden {
            expected.push(PublicErrorDetail {
                key: "policy_version".into(),
                value: "none".into(),
            });
        }
        assert_eq!(error.details(), expected, "{error:?}");
    }
}

#[test]
fn terminal_errors_name_the_reason_and_the_operation_failed_code() {
    assert_eq!(
        VolumeAttachTerminalError::terminal_error_code(),
        PublicErrorCode::OperationFailed
    );
    let cases = [
        (
            VolumeFailureReason::PathNotEmpty,
            "The target exists and is not an empty directory.",
        ),
        (
            VolumeFailureReason::DeviceAttachFailed,
            "Could not connect the volume to the sandbox.",
        ),
        (
            VolumeFailureReason::MountFailed,
            "Could not mount the volume at /data.",
        ),
        (
            VolumeFailureReason::AttachOutcomeUnknown,
            "Could not confirm whether the volume was attached.",
        ),
    ];
    for (reason, message) in cases {
        let error = VolumeAttachTerminalError::new(reason, "/data");
        assert_eq!(error.failure_reason, reason.into());
        assert_eq!(error.message, message);
    }
}

#[test]
fn mount_paths_overlap_on_whole_components() {
    for (left, right) in [
        ("/data", "/data"),
        ("/data", "/data/"),
        ("/data", "//data"),
        ("/data", "/data/cache"),
        ("/data/cache", "/data"),
        ("/", "/data"),
        ("/data", "/./data"),
        ("/data/.", "/data"),
        ("/./data/cache", "/data/./"),
    ] {
        assert!(mount_paths_overlap(left, right), "{left} vs {right}");
    }
    for (left, right) in [
        ("/data", "/database"),
        ("/data/a", "/data/b"),
        ("/data", "/srv"),
        ("/data", "/./srv"),
        ("/data/.hidden", "/data/hidden"),
    ] {
        assert!(!mount_paths_overlap(left, right), "{left} vs {right}");
    }
}

#[cfg(feature = "serde")]
mod wire {
    use serde_json::json;

    use super::*;

    fn volume(state: VolumeState) -> PublicVolume {
        PublicVolume {
            id: volume_id(),
            tenant_id: "tenant_T".to_string(),
            created_by: None,
            limit_mib: 51200,
            lifetime: VolumeLifetime::Sandbox,
            state,
            failure_reason: None,
            created_at: created_at(),
            attachments: Vec::new(),
            latest_operation_id: None,
        }
    }

    fn assert_wire<T>(value: &T, expected: serde_json::Value)
    where
        T: Serialize + serde::de::DeserializeOwned + PartialEq + fmt::Debug,
    {
        assert_eq!(serde_json::to_value(value).expect("serializes"), expected);
        assert_eq!(
            &serde_json::from_value::<T>(expected).expect("deserializes"),
            value
        );
    }

    #[test]
    fn available_volume_keeps_null_reason_and_empty_attachments() {
        assert_wire(
            &volume(VolumeState::Available),
            json!({
                "id": format!("vol_{VOLUME_UUID}"),
                "tenant_id": "tenant_T",
                "created_by": null,
                "limit_mib": 51200,
                "lifetime": "sandbox",
                "state": "available",
                "failure_reason": null,
                "created_at": "2026-12-14T20:00:00Z",
                "attachments": [],
                "latest_operation_id": null,
            }),
        );
    }

    #[test]
    fn attaching_volume_lists_its_pending_mount() {
        let mut volume = volume(VolumeState::Attaching);
        volume.latest_operation_id = Some(operation_id());
        volume.attachments.push(PublicVolumeAttachment {
            sandbox_id: sandbox_id(),
            path: "/data".to_string(),
            subpath: None,
            access: PublicVolumeAccess::Write,
            operation_id: operation_id(),
        });
        let mut json = serde_json::to_value(&volume).expect("serializes");
        assert_eq!(json["state"], "attaching");
        assert_eq!(json["latest_operation_id"], format!("op_{OPERATION_UUID}"));
        assert_eq!(
            json["attachments"],
            json!([{
                "sandbox_id": format!("sbx_{SANDBOX_UUID}"),
                "path": "/data",
                "subpath": null,
                "access": "write",
                "operation_id": format!("op_{OPERATION_UUID}"),
            }])
        );
        assert_eq!(
            serde_json::from_value::<PublicVolume>(json.clone()).expect("deserializes"),
            volume
        );
        // Whole-volume responses before the new fields are still readable.
        let fields = json.as_object_mut().expect("volume");
        fields.remove("latest_operation_id");
        fields.remove("created_by");
        json["attachments"][0]
            .as_object_mut()
            .expect("attachment")
            .remove("subpath");
        volume.latest_operation_id = None;
        assert_eq!(
            serde_json::from_value::<PublicVolume>(json).expect("older response"),
            volume
        );
    }

    #[test]
    fn failed_bound_volume_mirrors_the_failure_reason() {
        let mut volume = volume(VolumeState::FailedBound);
        volume.failure_reason = Some(PublicVolumeFailureReason::MountFailed);
        let json = serde_json::to_value(&volume).expect("serializes");
        assert_eq!(json["state"], "failed_bound");
        assert_eq!(json["failure_reason"], "mount_failed");
    }

    #[test]
    fn unknown_response_values_survive_an_older_reader() {
        let mut json = serde_json::to_value(volume(VolumeState::Available)).expect("serializes");
        json["state"] = json!("detaching");
        json["lifetime"] = json!("tenant");
        json["failure_reason"] = json!("quota_exceeded");
        let read: PublicVolume = serde_json::from_value(json.clone()).expect("deserializes");
        assert_eq!(read.state, VolumeState::Other("detaching".to_string()));
        assert_eq!(serde_json::to_value(&read).expect("serializes"), json);
    }

    #[test]
    fn create_request_is_only_the_size() {
        assert_wire(
            &CreateVolumeRequest { limit_mib: 51200 },
            json!({"limit_mib": 51200}),
        );
        serde_json::from_value::<CreateVolumeRequest>(json!({})).unwrap_err();
        serde_json::from_value::<CreateVolumeRequest>(json!({"limit_mib": -1})).unwrap_err();
    }

    #[test]
    fn mount_request_round_trips_and_tolerates_a_missing_volume_id() {
        assert_wire(
            &MountVolumeRequest {
                volume_id: Some(volume_id()),
                path: "/data".to_string(),
                subpath: None,
                access: PublicVolumeAccess::Write,
            },
            json!({
                "volume_id": format!("vol_{VOLUME_UUID}"),
                "path": "/data",
                "access": "write",
            }),
        );
        let missing: MountVolumeRequest =
            serde_json::from_value(json!({"path": "/data", "access": "write"}))
                .expect("a missing volume_id is the contract's 422, not a decode error");
        assert_eq!(missing.volume_id, None);
    }

    #[test]
    fn sandbox_creation_accepts_the_live_mount_shape_in_an_array() {
        let mounts = SandboxCreateMounts {
            mounts: vec![MountVolumeRequest {
                volume_id: Some(volume_id()),
                path: "/data".to_string(),
                subpath: Some("work/cache".to_string()),
                access: PublicVolumeAccess::Write,
            }],
        };
        assert_wire(
            &mounts,
            json!({"mounts": [{
                "volume_id": format!("vol_{VOLUME_UUID}"),
                "path": "/data",
                "subpath": "work/cache",
                "access": "write",
            }]}),
        );
        assert_eq!(
            serde_json::from_value::<SandboxCreateMounts>(json!({})).expect("no mounts"),
            SandboxCreateMounts::default()
        );
    }

    #[test]
    fn mount_request_refuses_other_access_modes_and_ids() {
        let read_only = json!({
            "volume_id": format!("vol_{VOLUME_UUID}"),
            "path": "/data",
            "access": "read",
        });
        serde_json::from_value::<MountVolumeRequest>(read_only).unwrap_err();
        let sandbox_as_volume = json!({
            "volume_id": format!("sbx_{SANDBOX_UUID}"),
            "path": "/data",
            "access": "write",
        });
        serde_json::from_value::<MountVolumeRequest>(sandbox_as_volume).unwrap_err();
    }

    #[test]
    fn mount_failure_terminal_error_is_the_contract_example() {
        assert_wire(
            &VolumeAttachTerminalError::new(VolumeFailureReason::MountFailed, "/data"),
            json!({
                "failure_reason": "mount_failed",
                "message": "Could not mount the volume at /data.",
            }),
        );
    }
}

#[cfg(feature = "schema")]
#[test]
fn volume_schema_distinguishes_volume_ids_from_nullable_operation_ids() {
    let schema = schemars::schema_for!(PublicVolume);
    let fields = &schema.as_value()["properties"];
    let pattern = regex::Regex::new(fields["id"]["pattern"].as_str().expect("has a pattern"))
        .expect("pattern compiles");
    assert!(pattern.is_match(&PublicVolumeId::new().to_string()));
    assert!(!pattern.is_match(&PublicSandboxId::new().to_string()));
    assert!(!pattern.is_match(VOLUME_UUID));

    let options = fields["latest_operation_id"]["anyOf"]
        .as_array()
        .expect("nullable ID");
    assert!(options.iter().any(|schema| schema["type"] == "null"));
    let operation = options
        .iter()
        .find_map(|schema| schema["pattern"].as_str())
        .expect("operation ID pattern");
    let operation = regex::Regex::new(operation).expect("pattern compiles");
    assert!(operation.is_match(&operation_id().to_string()));
    assert!(!operation.is_match(&volume_id().to_string()));
}

#[cfg(feature = "serde")]
mod in_memory {
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use super::*;
    use crate::volumes::fake::{FakeSandbox, FakeVolumeCleanupEvidence, InMemoryVolumeApi};
    use crate::{OperationState, SandboxLifecycleState};

    const TENANT: &str = "tenant_T";

    /// The fake never awaits, so one poll finishes every call.
    fn ready<T>(future: impl Future<Output = T>) -> T {
        match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("the in-memory fake should never wait"),
        }
    }

    fn key(value: &str) -> IdempotencyKey {
        value.parse().expect("valid idempotency key")
    }

    fn now() -> time::OffsetDateTime {
        super::created_at()
    }

    fn sandbox(state: SandboxLifecycleState, live_attach: bool) -> FakeSandbox {
        FakeSandbox {
            tenant_id: TENANT.to_string(),
            state,
            live_attach,
        }
    }

    fn mount(volume_id: Option<PublicVolumeId>, path: &str) -> MountVolumeRequest {
        MountVolumeRequest {
            volume_id,
            path: path.to_string(),
            subpath: None,
            access: PublicVolumeAccess::Write,
        }
    }

    /// A fake with one running sandbox that can attach live, and one volume.
    fn setup() -> (InMemoryVolumeApi, PublicSandboxId, PublicVolume) {
        let api = InMemoryVolumeApi::new(now());
        let sandbox_id = PublicSandboxId::new();
        api.put_sandbox(sandbox_id, sandbox(SandboxLifecycleState::Running, true));
        let volume = ready(api.create_volume(
            TENANT,
            None,
            &key("create-1"),
            CreateVolumeRequest { limit_mib: 51200 },
        ))
        .expect("creates");
        (api, sandbox_id, volume)
    }

    #[test]
    fn create_returns_an_available_volume_for_the_caller() {
        let (api, _, volume) = setup();
        assert_eq!(volume.tenant_id, TENANT);
        assert_eq!(volume.created_by, None);
        assert_eq!(volume.limit_mib, 51200);
        assert_eq!(volume.lifetime, VolumeLifetime::Sandbox);
        assert_eq!(volume.state, VolumeState::Available);
        assert_eq!(volume.failure_reason, None);
        assert_eq!(volume.created_at, now());
        assert!(volume.attachments.is_empty());
        assert_eq!(ready(api.get_volume(TENANT, volume.id)), Ok(volume));
    }

    #[test]
    fn create_refuses_a_zero_size() {
        let api = InMemoryVolumeApi::new(now());
        assert_eq!(
            ready(api.create_volume(
                TENANT,
                None,
                &key("k"),
                CreateVolumeRequest { limit_mib: 0 }
            )),
            Err(VolumeApiError::InvalidSize)
        );
    }

    #[test]
    fn create_replays_the_same_input_and_refuses_different_input() {
        let (api, _, volume) = setup();
        let replay = ready(api.create_volume(
            TENANT,
            Some("later-user"),
            &key("create-1"),
            CreateVolumeRequest { limit_mib: 51200 },
        ));
        assert_eq!(replay, Ok(volume));
        assert_eq!(
            ready(api.create_volume(
                TENANT,
                None,
                &key("create-1"),
                CreateVolumeRequest { limit_mib: 1 }
            )),
            Err(VolumeApiError::IdempotencyConflict)
        );
        let other_tenant = ready(api.create_volume(
            "tenant_U",
            Some("user-a"),
            &key("create-1"),
            CreateVolumeRequest { limit_mib: 1 },
        ))
        .expect("keys are scoped to the tenant");
        assert_eq!(other_tenant.tenant_id, "tenant_U");
        assert_eq!(other_tenant.created_by.as_deref(), Some("user-a"));
        assert_eq!(
            ready(api.get_volume("tenant_U", other_tenant.id)),
            Ok(other_tenant.clone())
        );
        assert_eq!(
            ready(api.create_volume(
                "tenant_U",
                Some("user-b"),
                &key("create-1"),
                CreateVolumeRequest { limit_mib: 1 }
            )),
            Ok(other_tenant)
        );
    }

    #[test]
    fn another_tenant_cannot_see_or_use_the_volume() {
        let (api, sandbox_id, volume) = setup();
        assert_eq!(
            ready(api.get_volume("tenant_U", volume.id)),
            Err(VolumeApiError::NotFound)
        );
        assert_eq!(
            ready(api.delete_volume("tenant_U", volume.id)),
            Err(VolumeApiError::NotFound)
        );
        let other_sandbox = PublicSandboxId::new();
        api.put_sandbox(
            other_sandbox,
            FakeSandbox {
                tenant_id: "tenant_U".to_string(),
                ..sandbox(SandboxLifecycleState::Running, true)
            },
        );
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("foreign-sandbox"),
                other_sandbox,
                mount(Some(volume.id), "/data")
            )),
            Err(VolumeApiError::NotFound)
        );
        assert_eq!(
            ready(api.mount_volume(
                "tenant_U",
                &key("m"),
                other_sandbox,
                mount(Some(volume.id), "/data")
            )),
            Err(VolumeApiError::NotFound)
        );
        assert_eq!(
            ready(api.mount_volume(
                "tenant_U",
                &key("m2"),
                sandbox_id,
                mount(Some(volume.id), "/data")
            )),
            Err(VolumeApiError::NotFound)
        );
    }

    #[test]
    fn unknown_ids_are_not_found() {
        let (api, sandbox_id, volume) = setup();
        let missing = PublicVolumeId::new();
        assert_eq!(
            ready(api.get_volume(TENANT, missing)),
            Err(VolumeApiError::NotFound)
        );
        assert_eq!(
            ready(api.mount_volume(TENANT, &key("m"), sandbox_id, mount(Some(missing), "/data"))),
            Err(VolumeApiError::NotFound)
        );
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m2"),
                PublicSandboxId::new(),
                mount(Some(volume.id), "/data")
            )),
            Err(VolumeApiError::NotFound)
        );
        assert_eq!(api.operation(TENANT, OperationId::new()), None);
    }

    #[test]
    fn delete_removes_an_available_volume() {
        let (api, _, volume) = setup();
        assert_eq!(ready(api.delete_volume(TENANT, volume.id)), Ok(()));
        assert_eq!(
            ready(api.get_volume(TENANT, volume.id)),
            Err(VolumeApiError::NotFound)
        );
    }

    #[test]
    fn an_unused_volume_expires_thirty_days_after_creation() {
        let (api, sandbox_id, volume) = setup();
        api.set_now(now() + time::Duration::days(30) - time::Duration::seconds(1));
        ready(api.get_volume(TENANT, volume.id)).expect("still visible");
        api.set_now(now() + time::Duration::days(30));
        assert_eq!(
            ready(api.get_volume(TENANT, volume.id)),
            Err(VolumeApiError::NotFound)
        );
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m"),
                sandbox_id,
                mount(Some(volume.id), "/data")
            )),
            Err(VolumeApiError::NotFound)
        );
    }

    #[test]
    fn create_admission_checks_the_whole_list_without_reserving_a_volume() {
        let (api, sandbox_id, volume) = setup();
        let mut request = SandboxCreateMounts {
            mounts: vec![
                mount(Some(volume.id), "/data"),
                mount(Some(volume.id), "/cache"),
            ],
        };
        assert_eq!(
            api.validate_create_mounts(TENANT, sandbox_id, &request),
            Ok(())
        );
        assert_eq!(
            api.validate_create_mounts("tenant_U", sandbox_id, &request),
            Err(VolumeApiError::NotFound)
        );
        request.mounts[1].path = "/./data//cache".to_string();
        assert_eq!(
            api.validate_create_mounts(TENANT, sandbox_id, &request),
            Err(VolumeApiError::PathOverlap)
        );
        assert_eq!(ready(api.get_volume(TENANT, volume.id)), Ok(volume.clone()));
        request.mounts.truncate(1);
        ready(api.mount_volume(TENANT, &key("m"), sandbox_id, request.mounts[0].clone()))
            .expect("not reserved by create admission");
        assert_eq!(
            api.validate_create_mounts(TENANT, sandbox_id, &request),
            Err(VolumeApiError::VolumeInUse)
        );
    }

    #[test]
    fn create_and_live_mounts_share_target_and_subpath_validation() {
        let (api, sandbox_id, volume) = setup();
        let api = api.with_protected_paths(vec!["/system/agent".to_string()]);
        let check = |request: MountVolumeRequest, error: VolumeApiError| {
            let create = SandboxCreateMounts {
                mounts: vec![request.clone()],
            };
            assert_eq!(
                api.validate_create_mounts(TENANT, sandbox_id, &create),
                Err(error.clone())
            );
            assert_eq!(
                ready(api.mount_volume(TENANT, &key("m"), sandbox_id, request)),
                Err(error)
            );
        };
        for path in ["relative", "/data/../system", "/bad\0path"] {
            check(mount(Some(volume.id), path), VolumeApiError::PathInvalid);
        }
        for path in ["/", "/system", "/system/agent", "/system/./agent//bin"] {
            check(mount(Some(volume.id), path), VolumeApiError::PathReserved);
        }
        for subpath in [
            "",
            ".",
            "././",
            "/root",
            "dir/../other",
            "../dir",
            "bad\0path",
            "bad\npath",
        ] {
            let mut request = mount(Some(volume.id), "/data");
            request.subpath = Some(subpath.to_string());
            check(request, VolumeApiError::SubpathInvalid);
        }
        let mut request = mount(Some(volume.id), "/system/agents");
        request.subpath = Some("dir/..name".to_string());
        ready(api.mount_volume(TENANT, &key("m"), sandbox_id, request))
            .expect("component boundaries, not string prefixes");
        let reserved = ready(api.get_volume(TENANT, volume.id)).expect("reserved");
        assert_eq!(
            reserved.attachments[0].subpath.as_deref(),
            Some("dir/..name")
        );
    }

    struct MountPolicy<'a> {
        sandbox_id: PublicSandboxId,
        context: policy::Context,
        calls: &'a std::sync::atomic::AtomicUsize,
        steps: Vec<(PublicVolumeId, &'static str, Option<policy::Outcome>)>,
    }

    impl policy::Evaluator for MountPolicy<'_> {
        fn evaluate(
            &self,
            subject: policy::Subject<'_>,
            action: policy::Action,
            resource: policy::Resource<'_>,
            context: policy::Context,
        ) -> Result<policy::Decision, policy::EvaluationError> {
            let index = self
                .calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let &(volume_id, path, outcome) =
                self.steps.get(index).expect("unexpected policy evaluation");
            assert_eq!(
                subject,
                policy::Subject {
                    tenant_id: TENANT,
                    sandbox_id: self.sandbox_id,
                    verified_principal: None,
                }
            );
            assert_eq!(
                action,
                policy::Action::Mount {
                    access: PublicVolumeAccess::Write
                }
            );
            assert_eq!(context, self.context);
            assert_eq!(
                resource,
                policy::Resource {
                    volume_id,
                    path,
                    subpath: Some("project"),
                }
            );
            Ok(policy::Decision {
                outcome: outcome.ok_or(policy::EvaluationError)?,
                rule_id: Some("rule-A".into()),
                policy_version: "v3".into(),
            })
        }
    }

    #[test]
    fn live_policy_refusals_do_not_reserve_or_consume_the_key() {
        use policy::Outcome::{Allow, AskUser, Deny};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (api, sandbox_id, _) = setup();
        let volume = ready(api.create_volume(
            TENANT,
            Some("unverified-user"),
            &key("named"),
            CreateVolumeRequest { limit_mib: 1 },
        ))
        .expect("volume with attribution");
        let calls = AtomicUsize::new(0);
        let api = api
            .with_policy(MountPolicy {
                sandbox_id,
                context: policy::Context::LiveMount,
                calls: &calls,
                steps: vec![
                    (volume.id, "/data", Some(Deny)),
                    (volume.id, "/data", Some(AskUser)),
                    (volume.id, "/data", None),
                    (volume.id, "/data", Some(Allow)),
                    (volume.id, "/cache", Some(Deny)),
                ],
            })
            .with_protected_paths(vec!["/reserved".into()]);
        let submit = |idempotency_key, path| {
            let mut request = mount(Some(volume.id), path);
            request.subpath = Some("project".into());
            ready(api.mount_volume(TENANT, &key(idempotency_key), sandbox_id, request))
        };
        assert_eq!(
            submit("same", "/reserved/sub"),
            Err(VolumeApiError::PathReserved)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        for refusal in [
            VolumeApiError::PolicyDenied {
                rule_id: Some("rule-A".into()),
                policy_version: "v3".into(),
            },
            VolumeApiError::ApprovalRequired {
                rule_id: Some("rule-A".into()),
                policy_version: "v3".into(),
            },
            VolumeApiError::PolicyUnavailable,
        ] {
            assert_eq!(submit("same", "/data"), Err(refusal));
            assert_eq!(api.operation_count(), 0);
            assert_eq!(ready(api.get_volume(TENANT, volume.id)), Ok(volume.clone()));
        }
        let accepted = submit("same", "/data").expect("retry with original key");
        let operation = api
            .operation(TENANT, accepted.operation_id)
            .expect("accepted operation");
        assert_eq!(
            operation.policy_decision,
            policy::Decision {
                outcome: Allow,
                rule_id: Some("rule-A".into()),
                policy_version: "v3".into(),
            }
        );
        assert_eq!(submit("same", "/data"), Ok(accepted.clone()));
        assert!(api.finish_mount(accepted.operation_id, Ok(())));
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("overlap"),
                sandbox_id,
                mount(Some(volume.id), "/data/other")
            )),
            Err(VolumeApiError::PathOverlap)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 4);
        assert!(matches!(
            submit("new", "/cache"),
            Err(VolumeApiError::PolicyDenied { .. })
        ));
        assert_eq!(calls.load(Ordering::Relaxed), 5);
        assert_eq!(api.operation_count(), 1);
    }

    #[test]
    fn create_validates_the_entire_list_before_policy_and_never_reserves() {
        use policy::Outcome::{Allow, AskUser, Deny};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (api, _, volume) = setup();
        let second = ready(api.create_volume(
            TENANT,
            None,
            &key("second"),
            CreateVolumeRequest { limit_mib: 1 },
        ))
        .expect("second volume");
        assert_ne!(volume.id, second.id);
        let sandbox_id = PublicSandboxId::new();
        let calls = AtomicUsize::new(0);
        let api = api.with_policy(MountPolicy {
            sandbox_id,
            context: policy::Context::SandboxCreate,
            calls: &calls,
            steps: vec![
                (volume.id, "/data", Some(Allow)),
                (second.id, "/cache", Some(Deny)),
                (volume.id, "/data", Some(Allow)),
                (second.id, "/cache", Some(AskUser)),
                (volume.id, "/data", Some(Allow)),
                (second.id, "/cache", None),
                (volume.id, "/data", Some(Allow)),
            ],
        });
        let mut first = mount(Some(volume.id), "/data");
        first.subpath = Some("project".into());
        let mut other = mount(Some(second.id), "/data");
        other.subpath = Some("project".into());
        let mut request = SandboxCreateMounts {
            mounts: vec![first, other],
        };
        assert_eq!(
            api.validate_create_mounts(TENANT, sandbox_id, &request),
            Err(VolumeApiError::PathOverlap)
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        request.mounts[1].path = "/cache".into();
        for refusal in [
            VolumeApiError::PolicyDenied {
                rule_id: Some("rule-A".into()),
                policy_version: "v3".into(),
            },
            VolumeApiError::ApprovalRequired {
                rule_id: Some("rule-A".into()),
                policy_version: "v3".into(),
            },
            VolumeApiError::PolicyUnavailable,
        ] {
            assert_eq!(
                api.validate_create_mounts(TENANT, sandbox_id, &request),
                Err(refusal)
            );
            assert_eq!(api.operation_count(), 0);
            for original in [&volume, &second] {
                assert_eq!(
                    ready(api.get_volume(TENANT, original.id)).as_ref(),
                    Ok(original)
                );
            }
        }
        request.mounts.truncate(1);
        assert_eq!(
            api.validate_create_mounts(TENANT, sandbox_id, &request),
            Ok(())
        );
        assert_eq!(calls.load(Ordering::Relaxed), 7);
        assert_eq!(api.operation_count(), 0);
        assert_eq!(ready(api.get_volume(TENANT, volume.id)), Ok(volume));
    }

    #[test]
    fn a_mount_reserves_the_volume_and_starts_an_attach_operation() {
        let (api, sandbox_id, volume) = setup();
        let accepted = ready(api.mount_volume(
            TENANT,
            &key("m"),
            sandbox_id,
            mount(Some(volume.id), "/data"),
        ))
        .expect("accepted");
        assert_eq!(accepted.sandbox_id, sandbox_id);

        let reserved = ready(api.get_volume(TENANT, volume.id)).expect("still visible");
        assert_eq!(reserved.state, VolumeState::Attaching);
        assert_eq!(reserved.latest_operation_id, Some(accepted.operation_id));
        assert_eq!(
            reserved.attachments,
            [PublicVolumeAttachment {
                sandbox_id,
                path: "/data".to_string(),
                subpath: None,
                access: PublicVolumeAccess::Write,
                operation_id: accepted.operation_id,
            }]
        );

        let operation = api
            .operation(TENANT, accepted.operation_id)
            .expect("operation exists");
        assert_eq!(operation.state, OperationState::Running);
        assert_eq!(
            operation.policy_decision,
            policy::Decision {
                outcome: policy::Outcome::Allow,
                rule_id: None,
                policy_version: "none".into(),
            }
        );
        assert_eq!(api.operation("tenant_U", accepted.operation_id), None);
        let record = operation.record_json();
        assert_eq!(record["kind"], "attach_volume");
        assert_eq!(record["state"], "running");
        assert_eq!(record["target_type"], "volume");
        assert_eq!(record["target_id"], volume.id.to_string());
        assert_eq!(record["terminal_error_code"], serde_json::Value::Null);
        assert_eq!(record["completed_at"], serde_json::Value::Null);
        assert_eq!(record["updated_at"], "2026-12-14T20:00:00Z");

        // A reserved volume neither expires nor can be deleted.
        api.set_now(now() + UNUSED_VOLUME_EXPIRY);
        assert_eq!(
            ready(api.delete_volume(TENANT, volume.id)),
            Err(VolumeApiError::VolumeInUse)
        );
    }

    #[test]
    fn a_mount_replays_the_same_input_and_refuses_different_input() {
        let (api, sandbox_id, volume) = setup();
        let request = mount(Some(volume.id), "/data");
        let first =
            ready(api.mount_volume(TENANT, &key("m"), sandbox_id, request.clone())).expect("ok");
        assert_eq!(
            ready(api.mount_volume(TENANT, &key("m"), sandbox_id, request.clone())),
            Ok(first)
        );
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m"),
                sandbox_id,
                mount(Some(volume.id), "/srv")
            )),
            Err(VolumeApiError::IdempotencyConflict)
        );
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m"),
                sandbox_id,
                MountVolumeRequest {
                    subpath: Some("other".to_string()),
                    ..request.clone()
                },
            )),
            Err(VolumeApiError::IdempotencyConflict)
        );
        assert_eq!(
            ready(api.mount_volume(TENANT, &key("m"), PublicSandboxId::new(), request)),
            Err(VolumeApiError::IdempotencyConflict)
        );
    }

    #[test]
    fn a_pending_mount_blocks_another_and_success_binds_to_one_sandbox() {
        let (api, sandbox_id, volume) = setup();
        let first = ready(api.mount_volume(
            TENANT,
            &key("m"),
            sandbox_id,
            mount(Some(volume.id), "/data"),
        ))
        .expect("first mount");
        let next = mount(Some(volume.id), "/cache");
        assert_eq!(
            ready(api.mount_volume(TENANT, &key("m2"), sandbox_id, next.clone())),
            Err(VolumeApiError::VolumeInUse)
        );
        let other = PublicSandboxId::new();
        api.put_sandbox(other, sandbox(SandboxLifecycleState::Running, true));
        assert_eq!(
            ready(api.mount_volume(TENANT, &key("m2"), other, mount(Some(volume.id), "/data"))),
            Err(VolumeApiError::VolumeInUse)
        );
        assert!(api.finish_mount(first.operation_id, Ok(())));
        assert_eq!(
            ready(api.mount_volume(TENANT, &key("m2"), other, next.clone())),
            Err(VolumeApiError::VolumeInUse)
        );
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m2"),
                sandbox_id,
                mount(Some(volume.id), "/data/cache"),
            )),
            Err(VolumeApiError::PathOverlap)
        );
        let second = ready(api.mount_volume(TENANT, &key("m2"), sandbox_id, next))
            .expect("same sandbox, disjoint path");
        assert!(api.finish_mount(second.operation_id, Ok(())));
        let attached = ready(api.get_volume(TENANT, volume.id)).expect("still attached");
        assert_eq!(attached.state, VolumeState::Attached);
        assert_eq!(attached.attachments.len(), 2);
        assert_eq!(attached.attachments[0].operation_id, first.operation_id);
        assert_eq!(attached.attachments[1].operation_id, second.operation_id);
    }

    #[test]
    fn a_mount_path_may_not_overlap_another_mount_in_the_sandbox() {
        let (api, sandbox_id, first) = setup();
        ready(api.mount_volume(
            TENANT,
            &key("m"),
            sandbox_id,
            mount(Some(first.id), "/data"),
        ))
        .expect("first mount");
        let second = ready(api.create_volume(
            TENANT,
            None,
            &key("create-2"),
            CreateVolumeRequest { limit_mib: 1 },
        ))
        .expect("creates");
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m2"),
                sandbox_id,
                mount(Some(second.id), "/data/cache")
            )),
            Err(VolumeApiError::PathOverlap)
        );
        ready(api.mount_volume(
            TENANT,
            &key("m3"),
            sandbox_id,
            mount(Some(second.id), "/database"),
        ))
        .expect("a sibling path does not overlap");

        // The same path in another sandbox is fine.
        let third = ready(api.create_volume(
            TENANT,
            None,
            &key("create-3"),
            CreateVolumeRequest { limit_mib: 1 },
        ))
        .expect("creates");
        let other = PublicSandboxId::new();
        api.put_sandbox(other, sandbox(SandboxLifecycleState::Running, true));
        ready(api.mount_volume(TENANT, &key("m4"), other, mount(Some(third.id), "/data")))
            .expect("paths are per sandbox");
    }

    #[test]
    fn a_mount_needs_a_volume_id() {
        let (api, sandbox_id, _) = setup();
        assert_eq!(
            ready(api.mount_volume(TENANT, &key("m"), sandbox_id, mount(None, "/data"))),
            Err(VolumeApiError::MissingVolumeId)
        );
    }

    #[test]
    fn a_mount_needs_a_running_sandbox() {
        let (api, sandbox_id, volume) = setup();
        api.put_sandbox(sandbox_id, sandbox(SandboxLifecycleState::Paused, true));
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m"),
                sandbox_id,
                mount(Some(volume.id), "/data")
            )),
            Err(VolumeApiError::SandboxNotRunning)
        );
    }

    #[test]
    fn a_mount_needs_a_runtime_that_attaches_live() {
        let (api, sandbox_id, volume) = setup();
        api.put_sandbox(sandbox_id, sandbox(SandboxLifecycleState::Running, false));
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m"),
                sandbox_id,
                mount(Some(volume.id), "/data")
            )),
            Err(VolumeApiError::LiveAttachUnsupported)
        );
    }

    #[test]
    fn storage_outages_refuse_volume_calls_but_not_creates_without_mounts() {
        let (api, sandbox_id, volume) = setup();
        api.set_storage_unavailable(true);
        let unavailable = Err(VolumeApiError::StorageUnavailable);
        assert_eq!(
            api.validate_create_mounts(TENANT, sandbox_id, &SandboxCreateMounts::default()),
            Ok(())
        );
        let request = SandboxCreateMounts {
            mounts: vec![mount(Some(volume.id), "/data")],
        };
        assert_eq!(
            api.validate_create_mounts(TENANT, sandbox_id, &request),
            unavailable
        );
        assert_eq!(
            ready(api.create_volume(
                TENANT,
                None,
                &key("c"),
                CreateVolumeRequest { limit_mib: 1 }
            ))
            .map(|_| ()),
            unavailable
        );
        assert_eq!(
            ready(api.get_volume(TENANT, volume.id)).map(|_| ()),
            unavailable
        );
        assert_eq!(ready(api.delete_volume(TENANT, volume.id)), unavailable);
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m"),
                sandbox_id,
                mount(Some(volume.id), "/data")
            ))
            .map(|_| ()),
            unavailable
        );
        api.set_storage_unavailable(false);
        ready(api.get_volume(TENANT, volume.id)).expect("still visible");
    }

    #[test]
    fn a_successful_mount_attaches_the_volume() {
        let (api, sandbox_id, volume) = setup();
        let accepted = ready(api.mount_volume(
            TENANT,
            &key("m"),
            sandbox_id,
            mount(Some(volume.id), "/data"),
        ))
        .expect("accepted");
        api.set_now(now() + time::Duration::minutes(1));
        assert!(api.finish_mount(accepted.operation_id, Ok(())));

        let attached = ready(api.get_volume(TENANT, volume.id)).expect("visible");
        assert_eq!(attached.state, VolumeState::Attached);
        assert_eq!(attached.failure_reason, None);
        assert_eq!(attached.attachments.len(), 1);

        let record = api
            .operation(TENANT, accepted.operation_id)
            .expect("exists")
            .record_json();
        assert_eq!(record["state"], "succeeded");
        assert_eq!(record["terminal_error"], serde_json::Value::Null);
        assert_eq!(record["completed_at"], "2026-12-14T20:01:00Z");
        assert_eq!(record["updated_at"], "2026-12-14T20:01:00Z");

        assert!(
            !api.finish_mount(accepted.operation_id, Ok(())),
            "a finished mount stays finished"
        );
        assert!(!api.finish_mount(OperationId::new(), Ok(())));
    }

    #[test]
    fn nonempty_target_releases_the_first_reservation_but_keeps_the_operation() {
        let (api, sandbox_id, mut volume) = setup();
        let request = mount(Some(volume.id), "/data");
        let accepted =
            ready(api.mount_volume(TENANT, &key("m"), sandbox_id, request.clone())).expect("ok");
        let id = accepted.operation_id;
        assert!(api.finish_mount(id, Err(VolumeFailureReason::PathNotEmpty)));
        volume.latest_operation_id = Some(id);
        assert_eq!(ready(api.get_volume(TENANT, volume.id)), Ok(volume.clone()));
        let record = api.operation(TENANT, id).expect("pollable").record_json();
        assert_eq!(record["state"], "failed");
        assert_eq!(record["terminal_error"]["failure_reason"], "path_not_empty");
        assert_eq!(
            ready(api.mount_volume(TENANT, &key("m"), sandbox_id, request.clone())),
            Ok(accepted)
        );
        ready(api.mount_volume(TENANT, &key("retry"), sandbox_id, request))
            .expect("the target and volume are both reusable");
    }

    #[test]
    fn failing_a_later_mount_restores_the_existing_attachments() {
        let (api, sandbox_id, volume) = setup();
        let first = ready(api.mount_volume(
            TENANT,
            &key("first"),
            sandbox_id,
            mount(Some(volume.id), "/data"),
        ))
        .expect("accepted");
        assert!(api.finish_mount(first.operation_id, Ok(())));
        let mut attached = ready(api.get_volume(TENANT, volume.id)).expect("attached");
        for reason in VolumeFailureReason::ALL {
            let next = ready(api.mount_volume(
                TENANT,
                &key(reason.as_str()),
                sandbox_id,
                mount(Some(volume.id), "/other"),
            ))
            .expect("a different target");
            assert!(api.finish_mount(next.operation_id, Err(*reason)));
            attached.latest_operation_id = Some(next.operation_id);
            assert_eq!(
                ready(api.get_volume(TENANT, volume.id)),
                Ok(attached.clone())
            );
            let record = api.operation(TENANT, next.operation_id).expect("pollable");
            assert_eq!(record.state, OperationState::Failed);
            assert_eq!(
                record.terminal_error.expect("reason").failure_reason,
                (*reason).into()
            );
            assert_eq!(
                api.confirm_target_unmounted(next.operation_id),
                *reason != VolumeFailureReason::PathNotEmpty
            );
        }
    }

    #[test]
    fn uncertain_additional_target_fences_overlaps_but_not_disjoint_mounts() {
        let (api, sandbox_id, volume) = setup();
        let submit = |k: &str, path: &str| {
            ready(api.mount_volume(TENANT, &key(k), sandbox_id, mount(Some(volume.id), path)))
        };
        let first = submit("first", "/data").expect("first mount");
        assert!(api.finish_mount(first.operation_id, Ok(())));
        let attached = ready(api.get_volume(TENANT, volume.id)).expect("attached");
        api.put_sandbox(sandbox_id, sandbox(SandboxLifecycleState::Running, false));
        assert_eq!(
            submit("second", "/work/cache"),
            Err(VolumeApiError::LiveAttachUnsupported)
        );
        assert_eq!(ready(api.get_volume(TENANT, volume.id)), Ok(attached));
        api.put_sandbox(sandbox_id, sandbox(SandboxLifecycleState::Running, true));

        let second = submit("second", "/work/cache").expect("retry after refusal");
        assert!(api.finish_mount(
            second.operation_id,
            Err(VolumeFailureReason::AttachOutcomeUnknown)
        ));
        for path in ["/work/cache", "/work", "/./work//cache/sub"] {
            assert_eq!(submit("retry", path), Err(VolumeApiError::PathOverlap));
        }
        let sibling = submit("sibling", "/work/log").expect("disjoint");
        assert!(api.finish_mount(sibling.operation_id, Ok(())));
        assert!(api.confirm_target_unmounted(second.operation_id));
        let retry = submit("retry", "/work/cache").expect("confirmed unmounted");
        assert!(api.finish_mount(retry.operation_id, Err(VolumeFailureReason::MountFailed)));
        assert!(!api.confirm_target_unmounted(second.operation_id));
        assert_eq!(
            submit("again", "/work/cache"),
            Err(VolumeApiError::PathOverlap)
        );
        assert!(api.confirm_target_unmounted(retry.operation_id));
        let preflight = submit("again", "/work/cache").expect("new fence cleared");
        assert!(api.finish_mount(
            preflight.operation_id,
            Err(VolumeFailureReason::PathNotEmpty)
        ));
        submit("new", "/work/cache").expect("preflight never mounted the target");
    }

    #[test]
    fn a_failed_mount_leaves_the_volume_failed_bound_and_reserved() {
        let (api, sandbox_id, volume) = setup();
        let accepted = ready(api.mount_volume(
            TENANT,
            &key("m"),
            sandbox_id,
            mount(Some(volume.id), "/data"),
        ))
        .expect("accepted");
        assert!(api.finish_mount(accepted.operation_id, Err(VolumeFailureReason::MountFailed)));

        let failed = ready(api.get_volume(TENANT, volume.id)).expect("visible");
        assert_eq!(failed.state, VolumeState::FailedBound);
        assert_eq!(
            failed.failure_reason,
            Some(PublicVolumeFailureReason::MountFailed)
        );
        assert_eq!(failed.attachments.len(), 1, "the reservation is kept");

        let record = api
            .operation(TENANT, accepted.operation_id)
            .expect("exists")
            .record_json();
        assert_eq!(record["state"], "failed");
        assert_eq!(record["terminal_error_code"], "operation_failed");
        assert_eq!(
            record["terminal_error"],
            serde_json::json!({
                "failure_reason": "mount_failed",
                "message": "Could not mount the volume at /data.",
            })
        );

        // No reuse: neither another mount nor a delete while failed bound.
        assert_eq!(
            ready(api.mount_volume(
                TENANT,
                &key("m2"),
                sandbox_id,
                mount(Some(volume.id), "/srv")
            )),
            Err(VolumeApiError::VolumeInUse)
        );
        assert_eq!(
            ready(api.delete_volume(TENANT, volume.id)),
            Err(VolumeApiError::VolumeInUse)
        );

        let proof = FakeVolumeCleanupEvidence {
            disconnected: true,
            never_exposed_to_workload: true,
        };
        let id = accepted.operation_id;
        assert!(!api.recover_failed_mount(
            id,
            FakeVolumeCleanupEvidence {
                disconnected: false,
                ..proof
            }
        ));
        assert!(!api.recover_failed_mount(
            id,
            FakeVolumeCleanupEvidence {
                never_exposed_to_workload: false,
                ..proof
            }
        ));
        assert_eq!(ready(api.get_volume(TENANT, volume.id)), Ok(failed));
        api.set_now(now() + UNUSED_VOLUME_EXPIRY - time::Duration::seconds(1));
        assert!(api.recover_failed_mount(id, proof));
        let mut available = volume;
        available.latest_operation_id = Some(id);
        assert_eq!(
            ready(api.get_volume(TENANT, available.id)),
            Ok(available.clone())
        );

        let retry = ready(api.mount_volume(
            TENANT,
            &key("m2"),
            sandbox_id,
            mount(Some(available.id), "/data"),
        ))
        .expect("available again");
        assert!(api.finish_mount(
            retry.operation_id,
            Err(VolumeFailureReason::AttachOutcomeUnknown)
        ));
        assert!(!api.recover_failed_mount(id, proof));
        api.set_now(now() + UNUSED_VOLUME_EXPIRY);
        assert_eq!(
            ready(api.get_volume(TENANT, available.id))
                .expect("reserved")
                .state,
            VolumeState::FailedBound
        );
        assert!(api.recover_failed_mount(retry.operation_id, proof));
        assert_eq!(
            ready(api.get_volume(TENANT, available.id)),
            Err(VolumeApiError::NotFound)
        );
        assert!(api.operation(TENANT, retry.operation_id).is_some());
    }
}
