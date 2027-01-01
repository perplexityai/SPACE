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
            AttachmentIdInvalid,
            "volume-attachment-id-invalid",
            Code::InvalidArgument,
        ),
        (
            TimeLeftInvalid,
            "volume-time-left-invalid",
            Code::InvalidArgument,
        ),
        (SlotUnconfirmed, "volume-slot-unconfirmed", Code::Aborted),
        (WrongVm, "volume-wrong-vm", Code::FailedPrecondition),
        (
            SlotMismatch,
            "volume-slot-mismatch",
            Code::FailedPrecondition,
        ),
        (SlotLeaving, "volume-slot-leaving", Code::FailedPrecondition),
        (
            AttachmentEnded,
            "volume-attachment-ended",
            Code::FailedPrecondition,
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
        (UnmountUnsaved, "volume-unmount-unsaved", Code::DataLoss),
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
        vm_run_id: "r".to_string(),
        slot: 1,
        filesystem_uuid: "u".to_string(),
        volume_id: "v".to_string(),
        attachment_id: "a".to_string(),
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
            0x08, 1, 0x2a, 1, b'u', 0x32, 1, b'v', // slot, uuid, id
            0x42, 9, 0x0a, 2, b'/', b'd', 0x12, 1, b's', 0x18,
            2, // entry: path, subpath, access
            0x42, 6, 0x0a, 2, b'/', b'e', 0x18, 1, // entry: path, access
            0x4a, 4, 0x08, 30, 0x10, 5, // time left: seconds, nanoseconds
            0x52, 1, b'r', 0x5a, 1, b'a', // VM run, attachment
        ]
    );
    let unmount = UnmountVolumeRequest {
        filesystem_uuid: None,
        vm_run_id: "r".to_string(),
        slot: 1,
        volume_id: "v".to_string(),
        attachment_id: "a".to_string(),
        time_left: Some(prost_types::Duration {
            seconds: 30,
            nanos: 5,
        }),
    };
    assert_eq!(
        unmount.encode_to_vec(),
        [
            0x08, 1, 0x1a, 1, b'v', 0x2a, 4, 0x08, 30, 0x10, 5, // slot, id, time left
            0x32, 1, b'r', 0x3a, 1, b'a', // VM run, attachment
        ]
    );
    // A caller of the older form still sends a path and a counter. The guest
    // does not read them and does not refuse the call for them.
    let with_a_path = [
        0x08, 1, 0x12, 2, b'/', b'd', 0x1a, 1, b'v', 0x20, 3, 0x2a, 4, 0x08, 30, 0x10, 5, 0x32, 1,
        b'r', 0x3a, 1, b'a',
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
            attachment_id: "a".to_string(),
            state: VolumeSlotState::Leaving as i32,
        }),
        vm_run_id: "r".to_string(),
    };
    // content: volume id, state, attachment; then the VM run
    assert_eq!(
        holds.encode_to_vec(),
        [
            0x0a, 8, 0x0a, 1, b'v', 0x18, 2, 0x22, 1, b'a', 0x12, 1, b'r'
        ]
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
        Ok(GetVolumeSlotResponse {
            content: None,
            vm_run_id: String::new(),
        })
    );
}

/// The messages of the older form, which named a counter where this form names
/// the VM run and the attachment.
mod older_form {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Mount {
        #[prost(uint32, tag = "1")]
        pub slot: u32,
        #[prost(string, tag = "5")]
        pub filesystem_uuid: String,
        #[prost(string, tag = "6")]
        pub volume_id: String,
        #[prost(uint64, tag = "7")]
        pub counter: u64,
        #[prost(message, repeated, tag = "8")]
        pub entries: Vec<crate::proto::volumes::VolumeMountEntry>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Unmount {
        #[prost(uint32, tag = "1")]
        pub slot: u32,
        #[prost(string, tag = "3")]
        pub volume_id: String,
        #[prost(uint64, tag = "4")]
        pub counter: u64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SlotContent {
        #[prost(string, tag = "1")]
        pub volume_id: String,
        #[prost(uint64, tag = "2")]
        pub counter: u64,
        #[prost(int32, tag = "3")]
        pub state: i32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct SlotAnswer {
        #[prost(message, optional, tag = "1")]
        pub content: Option<SlotContent>,
    }
}

/// A caller and a guest of the two forms take no volume call from each other.
/// A call of the older form is refused here by the attachment it does not
/// name. A call of this form reads in the older form as one with the counter
/// zero, which that form refuses, and so does the answer of a host.
#[test]
fn a_volume_call_between_the_older_form_and_this_one_is_refused_by_name() {
    use prost::Message;

    use crate::proto::volumes::{
        GetVolumeSlotResponse, MountVolumeRequest, UnmountVolumeRequest, VolumeAccess,
        VolumeMountEntry, VolumeSlotContent, VolumeSlotState,
    };
    use crate::{validate_mount_volume, validate_unmount_volume};

    let entries = vec![VolumeMountEntry {
        path: "/data".to_string(),
        subpath: None,
        access: VolumeAccess::Write as i32,
    }];
    let uuid = "0f3c9a52-6d1e-4b7a-9c58-2e4d7f1a8b60".to_string();
    let old_mount = older_form::Mount {
        slot: 1,
        filesystem_uuid: uuid.clone(),
        volume_id: "volume-a".to_string(),
        counter: 3,
        entries: entries.clone(),
    };
    let old_unmount = older_form::Unmount {
        slot: 1,
        volume_id: "volume-a".to_string(),
        counter: 3,
    };
    let mount = MountVolumeRequest::decode(&old_mount.encode_to_vec()[..]).unwrap();
    let unmount = UnmountVolumeRequest::decode(&old_unmount.encode_to_vec()[..]).unwrap();
    for status in [
        validate_mount_volume(mount).expect_err("a mount of the older form"),
        validate_unmount_volume(unmount).expect_err("an unmount of the older form"),
    ] {
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(
            VolumeFailure::from_status(&status),
            Some(VolumeFailure::AttachmentIdInvalid)
        );
        assert!(status.message().contains("attachment id"));
    }

    let mount = MountVolumeRequest {
        slot: 1,
        filesystem_uuid: uuid.clone(),
        volume_id: "volume-a".to_string(),
        entries: entries.clone(),
        time_left: None,
        vm_run_id: "run-a".to_string(),
        attachment_id: "attachment-a".to_string(),
    };
    assert_eq!(
        older_form::Mount::decode(&mount.encode_to_vec()[..]),
        Ok(older_form::Mount {
            counter: 0,
            ..old_mount
        })
    );
    let unmount = UnmountVolumeRequest {
        filesystem_uuid: None,
        slot: 1,
        volume_id: "volume-a".to_string(),
        time_left: None,
        vm_run_id: "run-a".to_string(),
        attachment_id: "attachment-a".to_string(),
    };
    assert_eq!(
        older_form::Unmount::decode(&unmount.encode_to_vec()[..]),
        Ok(older_form::Unmount {
            counter: 0,
            ..old_unmount
        })
    );

    let old_answer = older_form::SlotAnswer {
        content: Some(older_form::SlotContent {
            volume_id: "volume-a".to_string(),
            counter: 3,
            state: VolumeSlotState::Mountable as i32,
        }),
    };
    let read = GetVolumeSlotResponse::decode(&old_answer.encode_to_vec()[..]).unwrap();
    assert_eq!(read.vm_run_id, "", "the older answer names no VM run");
    let answer = GetVolumeSlotResponse {
        content: Some(VolumeSlotContent {
            volume_id: "volume-a".to_string(),
            state: VolumeSlotState::Mountable as i32,
            attachment_id: "attachment-a".to_string(),
        }),
        vm_run_id: "run-a".to_string(),
    };
    let read = older_form::SlotAnswer::decode(&answer.encode_to_vec()[..]).unwrap();
    assert_eq!(read.content.map(|content| content.counter), Some(0));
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
/// one with no entry, and the slot, the file system, the volume, the VM run
/// and the attachment read as before.
#[test]
fn a_request_in_the_single_path_form_reads_as_one_with_no_entry() {
    use prost::Message;

    use crate::proto::volumes::{CheckVolumeMountRequest, MountVolumeRequest};

    let mount = MountVolumeRequest::decode(
        [
            0x08, 1, 0x12, 2, b'/', b'd', 0x18, 2, 0x22, 1, b's', 0x2a, 1, b'u', 0x32, 1, b'v',
            0x52, 1, b'r', 0x5a, 1, b'a',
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
            vm_run_id: "r".to_string(),
            attachment_id: "a".to_string(),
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

/// A reader tells "no word of the root" from a root that failed, and a guest
/// with no volume from one that did not say. No guest path is on the status.
#[test]
fn a_failed_flush_says_what_is_known_of_the_root_and_of_each_volume() {
    use crate::proto::volumes::{VolumeFlush, VolumeFlushState};
    let row = |paths: &[&str]| VolumeFlushReport {
        volumes: vec![VolumeFlush {
            slot: 1,
            filesystem_uuid: "0f3c9a52-6d1e-4b7a-9c58-2e4d7f1a8b60".to_owned(),
            state: VolumeFlushState::UnmountedInGuest.into(),
            unmounted_paths: paths.iter().map(|path| (*path).to_owned()).collect(),
        }],
    };
    for root_not_known in [false, true] {
        for (volumes, read) in [
            (None, None),
            (
                Some(VolumeFlushReport::default()),
                Some(VolumeFlushReport::default()),
            ),
            (Some(row(&["/mnt/data"])), Some(row(&[]))),
        ] {
            let told = FailedFlush {
                root_not_known,
                volumes,
            }
            .on(&Status::deadline_exceeded("for people"));
            assert_eq!(told.code(), Code::DeadlineExceeded);
            assert_eq!(told.message(), "for people");
            assert_eq!(
                FailedFlush::from_status(&told),
                FailedFlush {
                    root_not_known,
                    volumes: read,
                }
            );
        }
    }
    for silent in [
        Status::internal("syncfs / failed"),
        Status::with_details(Code::Internal, "other", b"no report".to_vec().into()),
    ] {
        assert_eq!(
            FailedFlush::from_status(&silent),
            FailedFlush {
                root_not_known: false,
                volumes: None,
            }
        );
    }
}
