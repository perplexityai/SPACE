use tonic::Code;

use super::*;

#[test]
fn clock_conversions_preserve_values_and_reject_invalid_ranges() {
    let duration = std::time::Duration::new(42, 123);
    assert_eq!(
        duration_to_proto(duration).unwrap(),
        prost_types::Duration {
            seconds: 42,
            nanos: 123
        }
    );
    assert_eq!(
        duration_to_proto(std::time::Duration::from_secs(u64::MAX))
            .expect_err("duration overflow")
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        system_time_to_proto(std::time::UNIX_EPOCH + duration).unwrap(),
        prost_types::Timestamp {
            seconds: 42,
            nanos: 123
        }
    );
    assert_eq!(
        system_time_to_proto(std::time::UNIX_EPOCH - duration)
            .expect_err("before epoch")
            .code(),
        Code::Internal
    );
}

#[test]
fn env_round_trips_through_proto_shape() {
    let env = parse_env(HashMap::from([
        ("PATH".to_string(), "/usr/bin".to_string()),
        ("SPACE_TOKEN".to_string(), "secret".to_string()),
    ]));

    let proto = proto_env(&env);

    assert_eq!(proto.get("PATH").map(String::as_str), Some("/usr/bin"));
    assert_eq!(proto.get("SPACE_TOKEN").map(String::as_str), Some("secret"));
}

#[test]
fn parse_env_drops_invalid_entries() {
    let env = parse_env(HashMap::from([
        ("VALID".to_string(), "ok".to_string()),
        ("1BAD".to_string(), "value".to_string()),
        ("MULTILINE".to_string(), "line 1\nline 2".to_string()),
    ]));

    let proto = proto_env(&env);
    assert_eq!(proto.get("VALID").map(String::as_str), Some("ok"));
    assert_eq!(
        proto.get("MULTILINE").map(String::as_str),
        Some("line 1\nline 2")
    );
    assert!(!proto.contains_key("1BAD"));
}

#[test]
fn parse_env_caps_aggregate_overflow() {
    let env = parse_env(
        (0..=pplx_space_guest_process::MAX_ENV_ENTRIES)
            .map(|idx| (format!("KEY_{idx}"), "value".to_string()))
            .collect(),
    );

    assert_eq!(
        proto_env(&env).len(),
        pplx_space_guest_process::MAX_ENV_ENTRIES
    );
}

#[test]
fn globs_trim_and_round_trip_through_proto_shape() {
    let globs =
        parse_globs(vec![" **/*.rs ".to_string(), "src/**".to_string()]).expect("globs are valid");

    assert_eq!(
        proto_globs(&globs),
        vec!["**/*.rs".to_string(), "src/**".to_string()]
    );
}

#[test]
fn parse_globs_reports_invalid_arguments() {
    let error = parse_globs(vec!["/tmp/**".to_string()]).expect_err("absolute glob should fail");

    assert_eq!(error.code(), Code::InvalidArgument);
    assert!(error.message().contains("relative glob"));
}

#[test]
fn optional_idempotency_key_round_trips_through_proto_shape() {
    let key = IdempotencyKey::parse("request-1").expect("key is valid");

    assert_eq!(
        proto_idempotency_key(Some(key)).as_deref(),
        Some("request-1")
    );
    assert_eq!(proto_idempotency_key(None), None);
}

#[test]
fn process_exits_report_shell_style_exit_codes() {
    use crate::proto::operations::{
        ProcessExit, ProcessExited, ProcessSignaled, ProcessTimedOut, ProcessUnknown,
        process_exit::Outcome,
    };
    for (outcome, expected) in [
        (Some(Outcome::Exited(ProcessExited { exit_code: 7 })), 7),
        (
            Some(Outcome::Signaled(ProcessSignaled { signal: Some(9) })),
            137,
        ),
        (
            Some(Outcome::Signaled(ProcessSignaled { signal: None })),
            128,
        ),
        (
            Some(Outcome::Signaled(ProcessSignaled {
                signal: Some(i32::MAX),
            })),
            i32::MAX,
        ),
        (
            Some(Outcome::TimedOut(ProcessTimedOut { signal: Some(9) })),
            124,
        ),
        (Some(Outcome::Unknown(ProcessUnknown {})), 1),
        (None, 1),
    ] {
        assert_eq!(
            ProcessExit { outcome }.shell_exit_code(),
            expected,
            "{outcome:?}"
        );
    }
}

#[test]
fn volume_failures_keep_their_wire_reason_and_code() {
    use VolumeFailure::*;
    let expected = [
        (
            AccessInvalid,
            "volume-access-invalid",
            Code::InvalidArgument,
        ),
        (PathInvalid, "volume-path-invalid", Code::InvalidArgument),
        (PathReserved, "volume-path-reserved", Code::InvalidArgument),
        (
            SubpathInvalid,
            "volume-subpath-invalid",
            Code::InvalidArgument,
        ),
        (
            FilesystemUuidInvalid,
            "volume-filesystem-uuid-invalid",
            Code::InvalidArgument,
        ),
        (
            PathNotDirectory,
            "volume-path-not-directory",
            Code::FailedPrecondition,
        ),
        (
            PathNotEmpty,
            "volume-path-not-empty",
            Code::FailedPrecondition,
        ),
        (
            PathIsMountPoint,
            "volume-path-is-mount-point",
            Code::FailedPrecondition,
        ),
        (
            DeviceNotFound,
            "volume-device-not-found",
            Code::FailedPrecondition,
        ),
        (
            FilesystemMismatch,
            "volume-filesystem-mismatch",
            Code::FailedPrecondition,
        ),
        (MountFailed, "volume-mount-failed", Code::Internal),
        (NotMounted, "volume-not-mounted", Code::FailedPrecondition),
        (UnmountBusy, "volume-unmount-busy", Code::FailedPrecondition),
        (UnmountFailed, "volume-unmount-failed", Code::Internal),
    ];
    assert_eq!(expected.map(|(failure, _, _)| failure), VolumeFailure::ALL);

    for (failure, reason, code) in expected {
        let status = failure.status("detail for people");
        assert_eq!(status.code(), code, "{reason}");
        assert_eq!(status.message(), "detail for people");
        assert_eq!(
            status
                .metadata()
                .get("space-error-reason")
                .and_then(|value| value.to_str().ok()),
            Some(reason)
        );
        assert_eq!(VolumeFailure::from_status(&status), Some(failure));
    }
}

#[test]
fn volume_failure_is_read_only_from_its_own_reason_and_code() {
    assert_eq!(
        VolumeFailure::from_status(&Status::failed_precondition("no reason")),
        None
    );

    let mut other_reason = Status::failed_precondition("another guest reason");
    other_reason.metadata_mut().insert(
        ERROR_REASON_METADATA_KEY,
        MetadataValue::from_static("guest-path-refused"),
    );
    assert_eq!(VolumeFailure::from_status(&other_reason), None);

    // A hop that answers with its own code is not the guest's refusal, even
    // when the guest's metadata is still on the status.
    let guest = VolumeFailure::PathNotEmpty.status("not empty");
    let relabeled =
        Status::with_metadata(Code::Unavailable, "hop failed", guest.metadata().clone());
    assert_eq!(VolumeFailure::from_status(&relabeled), None);
}

#[test]
fn volume_calls_keep_their_wire_form() {
    use prost::Message;

    use crate::proto::{
        bridge_guest::volumes_server,
        volumes::{MountVolumeRequest, UnmountVolumeRequest, VolumeAccess},
    };

    // A guest in a dormant snapshot decodes what a newer host sends, so the
    // field numbers and the service name cannot move.
    let mount = MountVolumeRequest {
        vm_run_id: String::new(),
        slot: 1,
        path: "/d".to_string(),
        access: VolumeAccess::Write as i32,
        subpath: Some("s".to_string()),
        filesystem_uuid: "u".to_string(),
    };
    assert_eq!(
        mount.encode_to_vec(),
        [
            0x08, 1, 0x12, 2, b'/', b'd', 0x18, 2, 0x22, 1, b's', 0x2a, 1, b'u'
        ]
    );
    let unmount = UnmountVolumeRequest {
        vm_run_id: String::new(),
        slot: 1,
        path: "/d".to_string(),
    };
    assert_eq!(unmount.encode_to_vec(), [0x08, 1, 0x12, 2, b'/', b'd']);
    assert_eq!(VolumeAccess::Read as i32, 1);
    assert_eq!(
        volumes_server::SERVICE_NAME,
        "space.spaced.bridge.guest.v1.Volumes"
    );
}
