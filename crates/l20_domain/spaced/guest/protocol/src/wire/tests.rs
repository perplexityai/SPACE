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
            EntriesInvalid,
            "volume-entries-invalid",
            Code::InvalidArgument,
        ),
        (
            EntriesUnsupported,
            "volume-entries-unsupported",
            Code::InvalidArgument,
        ),
        (
            AccessInvalid,
            "volume-access-invalid",
            Code::InvalidArgument,
        ),
        (PathInvalid, "volume-path-invalid", Code::InvalidArgument),
        (PathReserved, "volume-path-reserved", Code::InvalidArgument),
        (PathsOverlap, "volume-paths-overlap", Code::InvalidArgument),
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
        (VolumeIdInvalid, "volume-id-invalid", Code::InvalidArgument),
        (
            CounterInvalid,
            "volume-counter-invalid",
            Code::InvalidArgument,
        ),
        (
            TimeLeftInvalid,
            "volume-time-left-invalid",
            Code::InvalidArgument,
        ),
        (SlotUnconfirmed, "volume-slot-unconfirmed", Code::Aborted),
        (
            SlotMismatch,
            "volume-slot-mismatch",
            Code::FailedPrecondition,
        ),
        (SlotLeaving, "volume-slot-leaving", Code::FailedPrecondition),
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
            PathsMismatch,
            "volume-paths-mismatch",
            Code::FailedPrecondition,
        ),
        (
            SubpathNotDirectory,
            "volume-subpath-not-directory",
            Code::FailedPrecondition,
        ),
        (
            DefaultUserNotFound,
            "volume-default-user-not-found",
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
        (
            DeadlineExceeded,
            "volume-deadline-exceeded",
            Code::DeadlineExceeded,
        ),
        (MountFailed, "volume-mount-failed", Code::Internal),
        (UnmountBusy, "volume-unmount-busy", Code::FailedPrecondition),
        (UnmountFailed, "volume-unmount-failed", Code::Internal),
        (UnmountUnknown, "volume-unmount-unknown", Code::Unknown),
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
        volumes::{MountVolumeRequest, UnmountVolumeRequest, VolumeAccess, VolumeMountEntry},
    };

    // A guest in a dormant snapshot decodes what a newer host sends, so the
    // field numbers and the service name cannot move.
    let mount = MountVolumeRequest {
        slot: 1,
        filesystem_uuid: "u".to_string(),
        volume_id: "v".to_string(),
        counter: 3,
        entries: vec![
            VolumeMountEntry {
                path: "/d".to_string(),
                subpath: Some("s".to_string()),
                access: VolumeAccess::Write as i32,
            },
            VolumeMountEntry {
                path: "/e".to_string(),
                subpath: None,
                access: VolumeAccess::Read as i32,
            },
        ],
        time_left: Some(prost_types::Duration {
            seconds: 30,
            nanos: 5,
        }),
    };
    assert_eq!(
        mount.encode_to_vec(),
        [
            0x08, 1, 0x2a, 1, b'u', 0x32, 1, b'v', 0x38, 3, // slot, uuid, id, counter
            0x42, 9, 0x0a, 2, b'/', b'd', 0x12, 1, b's', 0x18,
            2, // entry: path, subpath, access
            0x42, 6, 0x0a, 2, b'/', b'e', 0x18, 1, // entry: path, access
            0x4a, 4, 0x08, 30, 0x10, 5, // time left: seconds, nanoseconds
        ]
    );
    let unmount = UnmountVolumeRequest {
        slot: 1,
        volume_id: "v".to_string(),
        counter: 3,
        time_left: Some(prost_types::Duration {
            seconds: 30,
            nanos: 5,
        }),
    };
    assert_eq!(
        unmount.encode_to_vec(),
        [0x08, 1, 0x1a, 1, b'v', 0x20, 3, 0x2a, 4, 0x08, 30, 0x10, 5]
    );
    // A caller of the older form still sends a path. The guest does not read
    // it and does not refuse the call.
    let with_a_path = [
        0x08, 1, 0x12, 2, b'/', b'd', 0x1a, 1, b'v', 0x20, 3, 0x2a, 4, 0x08, 30, 0x10, 5,
    ];
    assert_eq!(UnmountVolumeRequest::decode(&with_a_path[..]), Ok(unmount));
    assert_eq!(VolumeAccess::Read as i32, 1);
    assert_eq!(
        volumes_server::SERVICE_NAME,
        "space.spaced.bridge.guest.v1.Volumes"
    );
}

/// A guest in a dormant snapshot asks a newer host and reads its answer, so
/// the field numbers of the question and of the answer cannot move.
#[test]
fn the_question_of_a_slot_keeps_its_wire_form() {
    use prost::Message;

    use crate::proto::volumes::{
        GetVolumeSlotRequest, GetVolumeSlotResponse, VolumeSlotContent, VolumeSlotState,
    };

    assert_eq!(GetVolumeSlotRequest { slot: 1 }.encode_to_vec(), [0x08, 1]);
    let holds = GetVolumeSlotResponse {
        content: Some(VolumeSlotContent {
            volume_id: "v".to_string(),
            counter: 3,
            state: VolumeSlotState::Leaving as i32,
        }),
    };
    // content: volume id, counter, state
    assert_eq!(
        holds.encode_to_vec(),
        [0x0a, 7, 0x0a, 1, b'v', 0x10, 3, 0x18, 2]
    );
    assert_eq!(VolumeSlotState::Mountable as i32, 1);
    // An answer from before the state has none, and reads as "not said".
    let before_the_state = [0x0a, 5, 0x0a, 1, b'v', 0x10, 3];
    let content = GetVolumeSlotResponse::decode(&before_the_state[..])
        .ok()
        .and_then(|answer| answer.content);
    assert_eq!(
        content.map(|content| content.state()),
        Some(VolumeSlotState::Unspecified)
    );
    // A slot that holds nothing is the answer with no content.
    assert_eq!(
        GetVolumeSlotResponse::decode(&[][..]),
        Ok(GetVolumeSlotResponse { content: None })
    );
}

#[test]
fn the_mount_check_keeps_its_wire_form() {
    use prost::Message;

    use crate::proto::volumes::{CheckVolumeMountRequest, VolumeAccess, VolumeMountEntry};

    let check = CheckVolumeMountRequest {
        entries: vec![VolumeMountEntry {
            path: "/d".to_string(),
            subpath: Some("s".to_string()),
            access: VolumeAccess::Write as i32,
        }],
        time_left: Some(prost_types::Duration {
            seconds: 30,
            nanos: 5,
        }),
    };
    assert_eq!(
        check.encode_to_vec(),
        [
            0x1a, 9, 0x0a, 2, b'/', b'd', 0x12, 1, b's', 0x18, 2, 0x22, 4, 0x08, 30, 0x10, 5
        ]
    );
}

/// The single path, access and subpath of the first form of the two requests
/// are gone, and their numbers carry nothing: a request in that form reads as
/// one with no entry, and the slot, the file system, the volume and the
/// counter read as before.
#[test]
fn a_request_in_the_single_path_form_reads_as_one_with_no_entry() {
    use prost::Message;

    use crate::proto::volumes::{CheckVolumeMountRequest, MountVolumeRequest};

    let mount = MountVolumeRequest::decode(
        [
            0x08, 1, 0x12, 2, b'/', b'd', 0x18, 2, 0x22, 1, b's', 0x2a, 1, b'u', 0x32, 1, b'v',
            0x38, 3,
        ]
        .as_slice(),
    )
    .unwrap();
    assert_eq!(
        mount,
        MountVolumeRequest {
            slot: 1,
            filesystem_uuid: "u".to_string(),
            volume_id: "v".to_string(),
            counter: 3,
            entries: Vec::new(),
            time_left: None,
        }
    );

    let check =
        CheckVolumeMountRequest::decode([0x0a, 2, b'/', b'd', 0x12, 1, b's'].as_slice()).unwrap();
    assert_eq!(check, CheckVolumeMountRequest::default());
}

/// A caller that sets a field of the older form beside an entry is not
/// refused: the old field is dropped and the entry is read.
#[test]
fn a_field_of_the_single_path_form_beside_an_entry_is_dropped() {
    use prost::Message;

    use crate::proto::volumes::{
        CheckVolumeMountRequest, MountVolumeRequest, VolumeAccess, VolumeMountEntry,
    };

    let entry = VolumeMountEntry {
        path: "/e".to_string(),
        subpath: None,
        access: VolumeAccess::Write as i32,
    };
    let mount = MountVolumeRequest::decode(
        [
            0x08, 1, 0x12, 2, b'/', b'd', 0x18, 2, 0x22, 1, b's', // slot and the old three
            0x42, 6, 0x0a, 2, b'/', b'e', 0x18, 2, // entry: path, access
        ]
        .as_slice(),
    )
    .unwrap();
    assert_eq!(
        mount,
        MountVolumeRequest {
            slot: 1,
            entries: vec![entry.clone()],
            ..MountVolumeRequest::default()
        }
    );

    let check = CheckVolumeMountRequest::decode(
        [
            0x0a, 2, b'/', b'd', 0x12, 1, b's', // the old two
            0x1a, 6, 0x0a, 2, b'/', b'e', 0x18, 2, // entry: path, access
        ]
        .as_slice(),
    )
    .unwrap();
    let expected = CheckVolumeMountRequest {
        entries: vec![entry],
        time_left: None,
    };
    assert_eq!(check, expected);
}

/// Each fact is written as one word under its own key, and read back.
#[test]
fn a_mount_aftermath_is_written_under_two_keys_and_read_back() {
    for (path_bound, undo_complete) in [(false, false), (false, true), (true, false), (true, true)]
    {
        let aftermath = VolumeMountAftermath {
            path_bound: Some(path_bound),
            undo_complete: Some(undo_complete),
        };
        let mut status = VolumeFailure::MountFailed.status("detail for people");
        aftermath.write_to(&mut status);

        let word = |key| {
            status
                .metadata()
                .get(key)
                .and_then(|value| value.to_str().ok())
        };
        assert_eq!(
            word("space-volume-path-bound"),
            Some(if path_bound { "true" } else { "false" })
        );
        assert_eq!(
            word("space-volume-undo-complete"),
            Some(if undo_complete { "true" } else { "false" })
        );
        assert_eq!(VolumeMountAftermath::from_status(&status), aftermath);
        // The reason stays beside the two facts.
        assert_eq!(
            VolumeFailure::from_status(&status),
            Some(VolumeFailure::MountFailed)
        );
    }
}

/// A status without a key, or with another word under it, says "not known"
/// for that fact and never "false". The other fact is read on its own.
#[test]
fn a_mount_aftermath_that_is_not_on_the_status_is_not_known() {
    let unknown = VolumeMountAftermath {
        path_bound: None,
        undo_complete: None,
    };
    let silent = VolumeFailure::MountFailed.status("detail for people");
    assert_eq!(VolumeMountAftermath::from_status(&silent), unknown);

    // A fact that is not known writes no key.
    let mut unwritten = VolumeFailure::MountFailed.status("detail for people");
    unknown.write_to(&mut unwritten);
    for key in ["space-volume-path-bound", "space-volume-undo-complete"] {
        assert!(unwritten.metadata().get(key).is_none(), "{key}");
    }

    for word in ["", "TRUE", "False", "1", "0", "yes", "true "] {
        let mut status = VolumeFailure::MountFailed.status("detail for people");
        status.metadata_mut().insert(
            "space-volume-path-bound",
            MetadataValue::try_from(word).unwrap(),
        );
        status.metadata_mut().insert(
            "space-volume-undo-complete",
            MetadataValue::from_static("true"),
        );
        assert_eq!(
            VolumeMountAftermath::from_status(&status),
            VolumeMountAftermath {
                path_bound: None,
                undo_complete: Some(true),
            },
            "{word:?}"
        );

        let mut status = VolumeFailure::MountFailed.status("detail for people");
        status.metadata_mut().insert(
            "space-volume-path-bound",
            MetadataValue::from_static("false"),
        );
        status.metadata_mut().insert(
            "space-volume-undo-complete",
            MetadataValue::try_from(word).unwrap(),
        );
        assert_eq!(
            VolumeMountAftermath::from_status(&status),
            VolumeMountAftermath {
                path_bound: Some(false),
                undo_complete: None,
            },
            "{word:?}"
        );
    }
}

/// An owner of all zeroes is root and is on the wire; an answer without an
/// owner is empty. A reader can tell the two apart.
#[test]
fn the_mount_check_answer_keeps_its_wire_form() {
    use prost::Message;

    use crate::proto::volumes::{CheckVolumeMountResponse, VolumeOwner};

    let answer = |owner| CheckVolumeMountResponse { owner }.encode_to_vec();
    assert_eq!(
        answer(Some(VolumeOwner {
            uid: 1000,
            gid: 100
        })),
        [0x0a, 5, 0x08, 0xe8, 0x07, 0x10, 100]
    );
    assert_eq!(answer(Some(VolumeOwner { uid: 0, gid: 0 })), [0x0a, 0]);
    assert_eq!(answer(None), [0u8; 0]);
}
