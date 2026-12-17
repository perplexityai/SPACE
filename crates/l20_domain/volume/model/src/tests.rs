use std::str::FromStr;

use uuid::Uuid;

use super::*;

const UUID: &str = "019d84bd-280d-7331-99c6-b63377f3a3a2";

#[test]
fn volume_id_round_trips_as_a_bare_uuid() {
    let id = VolumeId::from_str(UUID).expect("valid UUID");
    assert_eq!(id.to_string(), UUID);
    assert_eq!(id.as_uuid(), Uuid::parse_str(UUID).expect("valid UUID"));
    assert_eq!(VolumeId::from_uuid(id.as_uuid()), id);
    assert_eq!(String::from(id), UUID);
    assert_eq!(VolumeId::try_from(UUID.to_string()), Ok(id));
    assert_eq!(format!("{id:?}"), format!("VolumeId(\"{UUID}\")"));
}

#[test]
fn volume_id_rejects_a_prefixed_or_malformed_value() {
    for value in [
        format!("vol_{UUID}"),
        "not-a-uuid".to_string(),
        String::new(),
    ] {
        let error = VolumeId::from_str(&value).expect_err("not a bare UUID");
        assert!(
            error.to_string().starts_with("invalid volume UUID: "),
            "{error}"
        );
    }
}

#[test]
fn new_volume_ids_are_distinct_v7_uuids() {
    let first = VolumeId::new();
    let second = VolumeId::default();
    assert_ne!(first, second);
    assert_eq!(first.as_uuid().get_version_num(), 7);
}

#[cfg(feature = "serde")]
#[test]
fn volume_id_serde_is_the_bare_uuid_string() {
    let id = VolumeId::from_str(UUID).expect("valid UUID");
    let json = serde_json::to_string(&id).expect("serializes");
    assert_eq!(json, format!("\"{UUID}\""));
    assert_eq!(serde_json::from_str::<VolumeId>(&json).expect("parses"), id);
    serde_json::from_str::<VolumeId>("\"vol_x\"").expect_err("not a UUID");
}

#[test]
fn access_vocabulary_is_write_only() {
    assert_eq!(VolumeAccess::ALL, &[VolumeAccess::Write]);
    assert_eq!(VolumeAccess::Write.as_str(), "write");
    assert_eq!(VolumeAccess::Write.to_string(), "write");
    assert_eq!("write".parse(), Ok(VolumeAccess::Write));
    let error = "read".parse::<VolumeAccess>().expect_err("not in v1");
    assert_eq!(error.to_string(), "unsupported volume access 'read'");
    #[cfg(feature = "serde")]
    {
        assert_eq!(
            serde_json::to_string(&VolumeAccess::Write).expect("serializes"),
            "\"write\""
        );
        assert_eq!(
            serde_json::from_str::<VolumeAccess>("\"write\"").expect("parses"),
            VolumeAccess::Write
        );
    }
}

#[test]
fn failure_reasons_have_stable_strings() {
    let expected = [
        (
            VolumeFailureReason::DeviceAttachFailed,
            "device_attach_failed",
        ),
        (VolumeFailureReason::MountFailed, "mount_failed"),
        (
            VolumeFailureReason::AttachOutcomeUnknown,
            "attach_outcome_unknown",
        ),
        (VolumeFailureReason::PathNotEmpty, "path_not_empty"),
    ];
    assert_eq!(
        VolumeFailureReason::ALL,
        expected.map(|(reason, _)| reason).as_slice()
    );
    for (reason, wire) in expected {
        assert_eq!(reason.as_str(), wire);
        assert_eq!(reason.to_string(), wire);
        assert_eq!(wire.parse(), Ok(reason));
        #[cfg(feature = "serde")]
        {
            let json = serde_json::to_string(&reason).expect("serializes");
            assert_eq!(json, format!("\"{wire}\""));
            assert_eq!(
                serde_json::from_str::<VolumeFailureReason>(&json).expect("parses"),
                reason
            );
        }
    }
    let error = "timeout"
        .parse::<VolumeFailureReason>()
        .expect_err("unknown");
    assert_eq!(
        error.to_string(),
        "unsupported volume failure reason 'timeout'"
    );
}

#[test]
fn volume_subpath_accepts_relative_paths_without_parent_traversal() {
    for raw in ["data", "a/b/c", ".hidden/..foo", "./nested", "nested/"] {
        let subpath = VolumeSubpath::from_str(raw).expect("valid subpath");
        assert_eq!(subpath.as_str(), raw);
        assert_eq!(subpath.to_string(), raw);
        assert_eq!(String::from(subpath.clone()), raw);
        assert_eq!(
            VolumeSubpath::try_from(raw.to_string()),
            Ok(subpath.clone())
        );
        assert_eq!(format!("{subpath:?}"), format!("VolumeSubpath({raw:?})"));
        #[cfg(feature = "serde")]
        {
            let json = serde_json::to_string(&subpath).expect("serializes");
            assert_eq!(
                serde_json::from_str::<VolumeSubpath>(&json).expect("parses"),
                subpath
            );
        }
    }
}

#[test]
fn volume_subpath_rejects_empty_absolute_parent_and_control_paths() {
    let cases = [
        ("", VolumeSubpathParseError::Empty),
        ("/", VolumeSubpathParseError::Absolute),
        ("/data", VolumeSubpathParseError::Absolute),
        ("..", VolumeSubpathParseError::ParentTraversal),
        ("../a", VolumeSubpathParseError::ParentTraversal),
        ("a/..", VolumeSubpathParseError::ParentTraversal),
        ("a/../b", VolumeSubpathParseError::ParentTraversal),
        (".", VolumeSubpathParseError::CurrentDirOnly),
        ("./.", VolumeSubpathParseError::CurrentDirOnly),
        ("a\0b", VolumeSubpathParseError::ControlChar),
        ("a\nb", VolumeSubpathParseError::ControlChar),
    ];
    for (raw, expected) in cases {
        assert_eq!(VolumeSubpath::parse(raw), Err(expected.clone()), "{raw:?}");
        #[cfg(feature = "serde")]
        {
            let json = serde_json::to_string(raw).expect("serializes");
            serde_json::from_str::<VolumeSubpath>(&json).expect_err("invalid subpath");
        }
    }
}
