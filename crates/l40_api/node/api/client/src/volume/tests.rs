use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use http_body_util::BodyExt;
use pplx_space_bearer_token::{
    SPACE_INTERNAL_TOKEN_ENV, SPACE_NODE_API_TOKEN_PATH_ENV, SpaceBearerToken, space_bearer_token,
};
use pplx_space_node_mgr_client::proto::VolumeLayer;
use prost::Message;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::body::Body;
use tonic::codegen::http;
use tonic::{Code, Response, Status};

use super::*;
use crate::connected::node_api_endpoint;

fn attach_request() -> AttachVolumeRequest {
    AttachVolumeRequest {
        operation_id: "op-attach".into(),
        sandbox_id: "sbx-1".into(),
        volume_id: "00000000-0000-4000-8000-000000000001".into(),
        slot: 0,
        filesystem_uuid: String::new(),
        attachment_id: "55555555-0000-4000-8000-000000000001".into(),
        fencing_token: 7,
        activation_attempt_id: "66666666-0000-4000-8000-000000000001".into(),
        layers: Vec::new(),
        size_limit_mib: 1024,
        owner_uid: None,
        owner_gid: None,
        first_file: true,
        vm_run_id: "88888888-0000-4000-8000-000000000001".into(),
        mounts: vec![AttachMount {
            mount_id: "77777777-0000-4000-8000-000000000001".into(),
            path: "/data".into(),
            access: VolumeAccess::Write.into(),
            subpath: None,
        }],
        ..Default::default()
    }
}

fn layer(number: usize) -> VolumeLayer {
    VolumeLayer {
        layer_id: format!("22222222-0000-4000-8000-{number:012x}"),
        origin_volume_id: "00000000-0000-4000-8000-000000000001".into(),
        parent_layer_id: number
            .checked_sub(1)
            .map(|below| layer(below).layer_id)
            .unwrap_or_default(),
        size_bytes: 4096,
        content_sha256: "ab".repeat(32),
        source_node_id: "33333333-0000-4000-8000-000000000001".into(),
        in_s3: true,
        s3_bucket: "bucket".into(),
        s3_key: "key".into(),
    }
}

fn check_with(layers: Vec<VolumeLayer>) -> Result<(), VolumeRequestError> {
    AttachVolumeRequest {
        first_file: layers.is_empty(),
        layers,
        ..attach_request()
    }
    .validate()
}

fn detach_request() -> DetachVolumeRequest {
    DetachVolumeRequest {
        operation_id: "op-detach".into(),
        sandbox_id: "sbx-1".into(),
        volume_id: "00000000-0000-4000-8000-000000000001".into(),
        attach_operation_id: "op-attach".into(),
        attachment_id: "55555555-0000-4000-8000-000000000001".into(),
        mount_ids: Vec::new(),
        all_mounts: true,
        activation_attempt_id: "66666666-0000-4000-8000-000000000001".into(),
        vm_run_id: "88888888-0000-4000-8000-000000000001".into(),
    }
}

fn proof(disconnected: bool, never_exposed_to_workload: bool) -> Option<VolumeCleanupEvidence> {
    Some(VolumeCleanupEvidence {
        disconnected,
        never_exposed_to_workload,
    })
}

// The fixture with its one mount changed.
fn with_mount(change: impl FnOnce(&mut AttachMount)) -> AttachVolumeRequest {
    let mut request = attach_request();
    change(&mut request.mounts[0]);
    request
}

#[test]
fn an_attach_request_is_checked_field_by_field() {
    use VolumeRequestError::{InvalidPath, InvalidSubpath, Missing, NotAUuid, UnsupportedAccess};

    let base = attach_request();
    assert_eq!(base.validate(), Ok(()));
    let accepted = [
        with_mount(|m| m.access = VolumeAccess::Read.into()),
        with_mount(|m| m.subpath = Some("nested/dir".into())),
        // The worker, not this check, knows how many slots a sandbox has.
        AttachVolumeRequest {
            slot: u32::MAX,
            ..base.clone()
        },
    ];
    for request in accepted {
        assert_eq!(request.validate(), Ok(()), "{request:?}");
    }

    let with = |change: fn(&mut AttachVolumeRequest)| {
        let mut request = base.clone();
        change(&mut request);
        request.validate()
    };
    assert_eq!(
        with(|r| r.operation_id.clear()),
        Err(Missing("operation_id"))
    );
    assert_eq!(with(|r| r.sandbox_id.clear()), Err(Missing("sandbox_id")));
    assert_eq!(with(|r| r.volume_id.clear()), Err(Missing("volume_id")));
    assert_eq!(with(|r| r.filesystem_uuid.clear()), Ok(()));
    // One spelling only: upper case, braces, a missing hyphen, a public ID
    // and a short value are all refused.
    for not_a_uuid in [
        "11111111-2222-4333-8444-55555555555A",
        "{1111111-2222-4333-8444-555555555555}",
        "11111111+2222-4333-8444-555555555555",
        "111111112222433384445555555555555555",
        "vol_11111111222243338444555555555555",
        "11111111-2222-4333-8444-55555555555",
    ] {
        let volume = AttachVolumeRequest {
            volume_id: not_a_uuid.into(),
            ..base.clone()
        };
        assert_eq!(
            volume.validate(),
            Err(NotAUuid("volume_id")),
            "{not_a_uuid}"
        );
        let filesystem = AttachVolumeRequest {
            filesystem_uuid: not_a_uuid.into(),
            ..base.clone()
        };
        assert_eq!(
            filesystem.validate(),
            Err(NotAUuid("filesystem_uuid")),
            "{not_a_uuid}"
        );
    }
    assert_eq!(with(|r| r.mounts[0].access = 0), Err(UnsupportedAccess(0)));
    assert_eq!(
        with(|r| r.mounts[0].access = 99),
        Err(UnsupportedAccess(99))
    );
    for path in ["", "data", "/", "/data/", "/data/../etc", "//data", "/a\0b"] {
        let request = with_mount(|m| m.path = path.into());
        assert_eq!(request.validate(), Err(InvalidPath), "{path:?}");
    }
    for subpath in ["", ".", "/abs", "a/../b", "./a", "a/"] {
        let request = with_mount(|m| m.subpath = Some(subpath.into()));
        assert_eq!(request.validate(), Err(InvalidSubpath), "{subpath:?}");
    }
}

#[test]
fn an_attach_names_its_attachment_and_start_by_uuid() {
    use VolumeRequestError::{Missing, NotAUuid};

    type Id = fn(&mut AttachVolumeRequest) -> &mut String;
    let ids: [(&'static str, Id); 3] = [
        ("vm_run_id", |r| &mut r.vm_run_id),
        ("attachment_id", |r| &mut r.attachment_id),
        ("activation_attempt_id", |r| &mut r.activation_attempt_id),
    ];
    for (field, id) in ids {
        for (value, refusal) in [
            ("", Missing(field)),
            ("55555555-0000-4000-8000-00000000000A", NotAUuid(field)),
        ] {
            let mut request = attach_request();
            *id(&mut request) = value.into();
            assert_eq!(request.validate(), Err(refusal), "{field} {value:?}");
        }
    }
}

#[test]
fn an_attach_needs_a_fencing_token_that_fits_a_signed_64_bit_value() {
    let largest = i64::MAX.unsigned_abs();
    let refusal = Err(VolumeRequestError::InvalidFencingToken);
    for (fencing_token, answer) in [
        (0, refusal),
        (1, Ok(())),
        (largest, Ok(())),
        (largest + 1, refusal),
    ] {
        let request = AttachVolumeRequest {
            fencing_token,
            ..attach_request()
        };
        assert_eq!(request.validate(), answer, "{fencing_token}");
    }
}

#[test]
fn an_attach_names_at_most_255_layers() {
    assert_eq!(check_with((0..255).map(layer).collect()), Ok(()));
    assert_eq!(
        check_with((0..256).map(layer).collect()),
        Err(VolumeRequestError::Layers("more than 255 layers"))
    );
}

#[test]
fn each_layer_of_an_attach_is_checked() {
    use VolumeRequestError::{Layers, NotAUuid};

    let with = |change: fn(&mut VolumeLayer)| {
        let mut layers = vec![layer(0), layer(1)];
        change(&mut layers[1]);
        check_with(layers)
    };
    // An empty layer and a layer that is not in S3 are accepted.
    assert_eq!(with(|l| l.size_bytes = 0), Ok(()));
    assert_eq!(with(|l| l.in_s3 = false), Ok(()));

    assert_eq!(
        with(|l| l.layer_id = "layer".into()),
        Err(NotAUuid("layer_id"))
    );
    assert_eq!(
        with(|l| l.origin_volume_id = "vol_1".into()),
        Err(NotAUuid("origin_volume_id"))
    );
    let chain = Err(Layers(
        "a layer's parent is not the layer before it, or the first has one",
    ));
    assert_eq!(with(|l| l.parent_layer_id.clear()), chain);
    assert_eq!(with(|l| l.parent_layer_id = layer(2).layer_id), chain);
    let mut first_has_a_parent = vec![layer(0)];
    first_has_a_parent[0].parent_layer_id = layer(1).layer_id;
    assert_eq!(check_with(first_has_a_parent), chain);
    assert_eq!(
        with(|l| l.source_node_id = "node-1".into()),
        Err(NotAUuid("source_node_id"))
    );
    let digest = Err(Layers("content_sha256 is not 64 lower-case hex digits"));
    assert_eq!(with(|l| l.content_sha256 = "a".repeat(63)), digest);
    assert_eq!(with(|l| l.content_sha256 = "A".repeat(64)), digest);
    let place = Err(Layers("a layer has no bucket or key"));
    assert_eq!(with(|l| l.s3_bucket.clear()), place);
    assert_eq!(with(|l| l.s3_key.clear()), place);
    // A layer that is not uploaded yet names its place too.
    let not_uploaded = with(|l| {
        l.in_s3 = false;
        l.s3_key.clear();
    });
    assert_eq!(not_uploaded, place);
    assert_eq!(
        with(|l| l.layer_id = layer(0).layer_id),
        Err(Layers("a layer is named twice"))
    );
}

// A round trip cannot see a field that moves to another number. These bytes
// are written by hand from the numbers of the wire.
#[test]
fn the_new_attach_fields_keep_their_numbers_on_the_wire() {
    let before = AttachVolumeRequest {
        attachment_id: String::new(),
        fencing_token: 0,
        activation_attempt_id: String::new(),
        size_limit_mib: 0,
        first_file: false,
        mounts: Vec::new(),
        vm_run_id: String::new(),
        ..attach_request()
    };
    // Above 32 bits, so that a narrower field would cut it.
    let above_32_bits = (1 << 32) + 7;
    let varint = [0x87, 0x80, 0x80, 0x80, 0x10];
    let mut layer = layer(0);
    layer.parent_layer_id = "77777777-0000-4000-8000-000000000001".into();
    layer.size_bytes = above_32_bits;
    let request = AttachVolumeRequest {
        fencing_token: above_32_bits,
        layers: vec![layer.clone()],
        size_limit_mib: MAX_SIZE_LIMIT_MIB,
        owner_uid: Some(1000),
        owner_gid: Some(0),
        first_file: false,
        ..attach_request()
    };

    // A field's first byte is its number times 8, plus 2 for text or a
    // message and 0 for a varint.
    let text = |bytes: &mut Vec<u8>, number: u8, value: &str| {
        bytes.extend([number << 3 | 2, u8::try_from(value.len()).unwrap()]);
        bytes.extend(value.as_bytes());
    };
    let mut saved = Vec::new();
    text(&mut saved, 1, &layer.layer_id);
    text(&mut saved, 2, &layer.origin_volume_id);
    text(&mut saved, 3, &layer.parent_layer_id);
    saved.push(4 << 3);
    saved.extend(varint);
    text(&mut saved, 5, &layer.content_sha256);
    text(&mut saved, 6, &layer.source_node_id);
    saved.extend([7 << 3, 1]);
    text(&mut saved, 8, "bucket");
    text(&mut saved, 9, "key");

    let mut want = before.encode_to_vec();
    text(&mut want, 9, &request.attachment_id);
    want.push(10 << 3);
    want.extend(varint);
    text(&mut want, 11, &request.activation_attempt_id);
    // The layer's length takes two bytes: its low 7 bits with the "more" bit,
    // then the rest.
    let length = saved.len();
    assert!((128..16384).contains(&length));
    want.extend([
        12 << 3 | 2,
        u8::try_from(length % 128 + 128).unwrap(),
        u8::try_from(length / 128).unwrap(),
    ]);
    want.extend(saved);
    // 524288, then 1000. A group of 0 that is given is still sent.
    want.extend([13 << 3, 0x80, 0x80, 0x20]);
    want.extend([14 << 3, 0xe8, 0x07]);
    want.extend([15 << 3, 0]);
    // Field 17, two bytes of tag, then the length of the one mount.
    let mut mount = Vec::new();
    text(&mut mount, 1, &request.mounts[0].mount_id);
    text(&mut mount, 2, "/data");
    mount.extend([3 << 3, 2]);
    want.extend([0x8a, 0x01, u8::try_from(mount.len()).unwrap()]);
    want.extend(mount);
    // Field 18, two bytes of tag.
    want.extend([0x92, 0x01, 36]);
    want.extend(request.vm_run_id.as_bytes());
    assert_eq!(request.encode_to_vec(), want);

    // Field 16 takes two bytes: 16 times 8 does not fit in one.
    let first_file = AttachVolumeRequest {
        first_file: true,
        ..Default::default()
    };
    assert_eq!(first_file.encode_to_vec(), [0x80, 0x01, 1]);

    let mut want = DetachVolumeRequest {
        attachment_id: String::new(),
        all_mounts: false,
        vm_run_id: String::new(),
        activation_attempt_id: String::new(),
        ..detach_request()
    }
    .encode_to_vec();
    text(&mut want, 5, &detach_request().attachment_id);
    want.extend([7 << 3, 1]);
    text(&mut want, 8, &detach_request().vm_run_id);
    text(&mut want, 9, &detach_request().activation_attempt_id);
    assert_eq!(detach_request().encode_to_vec(), want);
    let mut want = Vec::new();
    text(&mut want, 6, "m");
    let named = DetachVolumeRequest {
        mount_ids: vec!["m".into()],
        ..Default::default()
    };
    assert_eq!(named.encode_to_vec(), want);
}

// A volume that was never saved is said, not guessed from an empty layer list.
#[test]
fn an_attach_names_layers_or_says_it_is_the_first_file() {
    use VolumeRequestError::{
        FilesystemUuidWithFirstFile, LayersWithFirstFile, NoLayerWithoutFirstFile,
    };

    let filesystem = "11111111-2222-4333-8444-555555555555";
    for (first_file, layers, filesystem_uuid, answer) in [
        (true, 0, "", Ok(())),
        (false, 0, "", Err(NoLayerWithoutFirstFile)),
        (false, 0, filesystem, Err(NoLayerWithoutFirstFile)),
        (true, 1, "", Err(LayersWithFirstFile)),
        (true, 0, filesystem, Err(FilesystemUuidWithFirstFile)),
        (false, 1, "", Ok(())),
        (false, 1, filesystem, Ok(())),
    ] {
        let request = AttachVolumeRequest {
            first_file,
            layers: (0..layers).map(layer).collect(),
            filesystem_uuid: filesystem_uuid.into(),
            ..attach_request()
        };
        assert_eq!(request.validate(), answer, "{request:?}");
    }
}

#[test]
fn an_attach_names_each_of_its_mounts_once() {
    use VolumeRequestError::{Duplicate, Missing, NoMounts};

    let check = |mounts| {
        AttachVolumeRequest {
            mounts,
            ..attach_request()
        }
        .validate()
    };
    let first = attach_request().mounts.remove(0);
    let second = AttachMount {
        mount_id: "77777777-0000-4000-8000-000000000002".into(),
        path: "/logs".into(),
        access: VolumeAccess::Read.into(),
        subpath: None,
    };
    assert_eq!(check(vec![first.clone(), second.clone()]), Ok(()));
    assert_eq!(check(Vec::new()), Err(NoMounts));
    let same_id = AttachMount {
        mount_id: first.mount_id.clone(),
        ..second.clone()
    };
    assert_eq!(
        check(vec![first.clone(), same_id]),
        Err(Duplicate("mount_id"))
    );
    let same_path = AttachMount {
        path: first.path.clone(),
        ..second.clone()
    };
    assert_eq!(
        check(vec![first.clone(), same_path]),
        Err(Duplicate("path"))
    );
    let unnamed = AttachMount {
        mount_id: String::new(),
        ..second
    };
    assert_eq!(check(vec![first, unnamed]), Err(Missing("mount_id")));
}

// An empty request must never read as "take the disk out".
#[test]
fn a_detach_names_its_mounts_or_all_of_them() {
    use VolumeRequestError::{Duplicate, MountSelection, NotAUuid};

    let id = attach_request().mounts.remove(0).mount_id;
    for (mount_ids, all_mounts, answer) in [
        (vec![], true, Ok(())),
        (vec![id.clone()], false, Ok(())),
        (vec![], false, Err(MountSelection)),
        (vec![id.clone()], true, Err(MountSelection)),
        (vec![id.clone(), id], false, Err(Duplicate("mount_id"))),
        (vec!["m".into()], false, Err(NotAUuid("mount_id"))),
    ] {
        let request = DetachVolumeRequest {
            mount_ids,
            all_mounts,
            ..detach_request()
        };
        assert_eq!(request.validate(), answer, "{request:?}");
    }
}

#[test]
fn an_attach_gives_the_size_of_a_new_file() {
    let refusal = Err(VolumeRequestError::InvalidSizeLimit);
    for (size_limit_mib, answer) in [
        (0, refusal),
        (1, Ok(())),
        (524_288, Ok(())),
        (524_289, refusal),
    ] {
        let request = AttachVolumeRequest {
            size_limit_mib,
            ..attach_request()
        };
        assert_eq!(request.validate(), answer, "{size_limit_mib}");
    }
}

// Full proof does not free a volume on these refusals: an ended or newer
// attachment may have reached the disk.
#[test]
fn the_new_refusals_never_read_as_proof_that_the_volume_is_unused() {
    for outcome in [
        AttachOutcome::AttachmentEnded,
        AttachOutcome::WrongStart,
        AttachOutcome::StaleToken,
        AttachOutcome::LayerMissingOrMismatch,
        AttachOutcome::OldRecord,
        AttachOutcome::FirstFileMismatch,
        AttachOutcome::MountUndoFailed,
        AttachOutcome::MountConflict,
        AttachOutcome::AllMountsReadOnly,
        AttachOutcome::WrongVm,
    ] {
        let reply = AttachVolumeResponse {
            outcome: outcome.into(),
            cleanup: proof(true, true),
        };
        assert!(!reply.safe_to_reuse(), "{outcome:?}");
        let reason =
            (outcome == AttachOutcome::MountUndoFailed).then_some(AttachFailureReason::MountFailed);
        assert_eq!(reply.failure_reason(), reason, "{outcome:?}");
    }
    for outcome in [
        DetachOutcome::OldRecord,
        DetachOutcome::MountsRemoved,
        DetachOutcome::WrongVm,
    ] {
        let reply = DetachVolumeResponse {
            outcome: outcome.into(),
            cleanup: proof(true, true),
        };
        assert!(!reply.disconnected(), "{outcome:?}");
    }
}

#[test]
fn a_detach_request_needs_its_four_ids() {
    use VolumeRequestError::Missing;

    let base = detach_request();
    assert_eq!(base.validate(), Ok(()));
    let with = |change: fn(&mut DetachVolumeRequest)| {
        let mut request = base.clone();
        change(&mut request);
        request.validate()
    };
    assert_eq!(
        with(|r| r.operation_id.clear()),
        Err(Missing("operation_id"))
    );
    assert_eq!(with(|r| r.sandbox_id.clear()), Err(Missing("sandbox_id")));
    assert_eq!(with(|r| r.volume_id.clear()), Err(Missing("volume_id")));
    assert_eq!(
        with(|r| r.volume_id = "VOLUME".into()),
        Err(VolumeRequestError::NotAUuid("volume_id"))
    );
    assert_eq!(
        with(|r| r.attach_operation_id.clear()),
        Err(Missing("attach_operation_id"))
    );
    assert_eq!(
        with(|r| r.attachment_id.clear()),
        Err(Missing("attachment_id"))
    );
    assert_eq!(
        with(|r| r.attachment_id = "55555555-0000-4000-8000-00000000000A".into()),
        Err(VolumeRequestError::NotAUuid("attachment_id"))
    );
}

#[test]
fn an_attach_reply_frees_the_volume_only_with_full_proof() {
    use AttachOutcome as O;

    // (outcome, reason left on the volume, may the volume be used again when
    // the worker sends full proof)
    let rows = [
        (O::Attached, None, false),
        (O::DeviceAttachFailed, Some("device_attach_failed"), true),
        (O::MountFailed, Some("mount_failed"), true),
        (
            O::AttachOutcomeUnknown,
            Some("attach_outcome_unknown"),
            false,
        ),
        (O::Unspecified, Some("attach_outcome_unknown"), false),
        (O::LiveAttachUnsupported, None, true),
        (O::SandboxNotRunning, None, true),
        (O::SlotOutOfRange, None, true),
        (O::SlotTaken, None, true),
        (O::VolumeAlreadyAttached, None, false),
        (O::ReadOnly, None, true),
        (O::PathNotEmpty, None, true),
    ];
    for (outcome, reason, reusable) in rows {
        let reply = |cleanup| AttachVolumeResponse {
            outcome: outcome.into(),
            cleanup,
        };
        assert_eq!(
            reply(None)
                .failure_reason()
                .map(AttachFailureReason::as_str),
            reason,
            "{outcome:?}"
        );
        assert_eq!(
            reply(proof(true, true)).safe_to_reuse(),
            reusable,
            "{outcome:?}"
        );
        for partial in [
            None,
            proof(true, false),
            proof(false, true),
            proof(false, false),
        ] {
            assert!(!reply(partial).safe_to_reuse(), "{outcome:?} {partial:?}");
        }
    }
}

#[test]
fn a_detach_reply_is_disconnected_only_when_the_worker_says_so() {
    use DetachOutcome as O;

    let rows = [
        (O::Detached, true),
        (O::AttachmentNotFound, true),
        (O::Unspecified, false),
        (O::UnmountFailed, false),
        (O::DeviceDetachFailed, false),
        (O::DetachOutcomeUnknown, false),
        (O::LiveAttachUnsupported, false),
        (O::SandboxNotRunning, false),
    ];
    for (outcome, with_proof) in rows {
        let reply = |cleanup| DetachVolumeResponse {
            outcome: outcome.into(),
            cleanup,
        };
        assert_eq!(
            reply(proof(true, false)).disconnected(),
            with_proof,
            "{outcome:?}"
        );
        assert!(!reply(None).disconnected(), "{outcome:?}");
        assert!(!reply(proof(false, true)).disconnected(), "{outcome:?}");
    }
}

#[test]
fn only_a_known_outcome_or_an_old_worker_is_a_clear_answer() {
    let attached = AttachVolumeResponse {
        outcome: AttachOutcome::MountFailed.into(),
        cleanup: proof(true, false),
    };
    assert_eq!(attach_reply(Ok(Response::new(attached))), attached);
    let detached = DetachVolumeResponse {
        outcome: DetachOutcome::Detached.into(),
        cleanup: proof(true, false),
    };
    assert_eq!(detach_reply(Ok(Response::new(detached))), detached);

    // 0 is a reply with no outcome; 99 is one from a newer worker. Evidence
    // that comes with either is dropped.
    for outcome in [0, 99] {
        let attach = attach_reply(Ok(Response::new(AttachVolumeResponse {
            outcome,
            cleanup: proof(true, true),
        })));
        assert_eq!(attach.outcome(), AttachOutcome::AttachOutcomeUnknown);
        assert_eq!(attach.cleanup, None);
        let detach = detach_reply(Ok(Response::new(DetachVolumeResponse {
            outcome,
            cleanup: proof(true, true),
        })));
        assert_eq!(detach.outcome(), DetachOutcome::DetachOutcomeUnknown);
        assert_eq!(detach.cleanup, None);
    }
    for code in [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::Cancelled,
        Code::Internal,
        Code::InvalidArgument,
        Code::AlreadyExists,
    ] {
        let attach = attach_reply(Err(Status::new(code, "x")));
        assert_eq!(
            attach.outcome(),
            AttachOutcome::AttachOutcomeUnknown,
            "{code:?}"
        );
        assert!(!attach.safe_to_reuse());
        let detach = detach_reply(Err(Status::new(code, "x")));
        assert_eq!(
            detach.outcome(),
            DetachOutcome::DetachOutcomeUnknown,
            "{code:?}"
        );
        assert!(!detach.disconnected());
    }
    let attach = attach_reply(Err(Status::unimplemented("no such method")));
    assert_eq!(attach.outcome(), AttachOutcome::LiveAttachUnsupported);
    assert_eq!(attach.failure_reason(), None);
    assert!(!attach.safe_to_reuse());
    let detach = detach_reply(Err(Status::unimplemented("no such method")));
    assert_eq!(detach.outcome(), DetachOutcome::LiveAttachUnsupported);
    assert!(!detach.disconnected());
}

/// What the `authorization` header of a request held. It keeps no header
/// value, so a compare that fails cannot print one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Authorization {
    TestToken,
    Other,
    Absent,
}

/// The method and the authorization of each request, in order.
type Received = Arc<Mutex<Vec<(String, Authorization)>>>;

/// A worker that knows no method: it keeps what each request carried and
/// answers every path with `code`, as a worker built before the volume calls
/// does with UNIMPLEMENTED.
#[derive(Clone)]
struct CountingWorker {
    received: Received,
    code: Code,
}

impl tower::Service<http::Request<Body>> for CountingWorker {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let method = request.uri().path().rsplit('/').next();
        let expected = format!("Bearer {OWNED_TOKEN}");
        let authorization = match request.headers().get(http::header::AUTHORIZATION) {
            Some(value) if value.as_bytes() == expected.as_bytes() => Authorization::TestToken,
            Some(_) => Authorization::Other,
            None => Authorization::Absent,
        };
        self.received
            .lock()
            .unwrap()
            .push((method.unwrap_or_default().to_owned(), authorization));
        let response = http::Response::builder()
            .status(200)
            .header("content-type", "application/grpc")
            .header("grpc-status", (self.code as i32).to_string())
            .body(Body::empty())
            .expect("build gRPC status response");
        Box::pin(async move { Ok(response) })
    }
}

async fn client_of(code: Code) -> (RuntimeClient, Received) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let received = Received::default();
    let worker = CountingWorker {
        received: received.clone(),
        code,
    };
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .serve_with_incoming_shutdown(
                worker,
                TcpListenerStream::new(listener),
                std::future::pending(),
            )
            .await
            .expect("serve the counting worker");
    });
    let channel = node_api_endpoint(&addr, Duration::from_secs(3), Duration::from_secs(10))
        .unwrap()
        .connect()
        .await
        .unwrap();
    (RuntimeClient::new(channel, addr), received)
}

const OWNED_TOKEN: &str = "volume-test-token-of-a-file";

/// The time limit of a call whose worker answers at once. It is far above
/// the time of an answer, and below the limits of each channel of these tests.
const AMPLE_TIME: Duration = Duration::from_secs(5);

// The token path names a file of this test, as the simulator's test process
// does: with none, the client reads the token file of the host when it has
// one. The fallback variable is removed, so no token of the host is left to
// fall back to. The parent keeps the file until its child exits.
fn enter_client_process() -> bool {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let node_api = tokens.path().join("node-api.token");
    std::fs::write(&node_api, OWNED_TOKEN).expect("write node-api token");
    enter_client_process_with_token_path(node_api.as_os_str())
}

fn enter_client_process_with_token_path(path: &std::ffi::OsStr) -> bool {
    pplx_space_test_env::enter_test_process(&[
        (
            "SPACE_INTERNAL_RPC_INSECURE_DEV",
            Some(std::ffi::OsStr::new("true")),
        ),
        (SPACE_INTERNAL_TOKEN_ENV, None),
        (SPACE_NODE_API_TOKEN_PATH_ENV, Some(path)),
    ])
}

#[tokio::test]
async fn each_volume_call_is_sent_once_and_an_invalid_one_is_not_sent() {
    if !enter_client_process() {
        return;
    }
    // Checked before anything resolves a token, and no message holds a value:
    // a token of the host must not reach the output of a failing run.
    let file_is_pinned = std::env::var_os(SPACE_NODE_API_TOKEN_PATH_ENV)
        .and_then(|path| std::fs::read_to_string(path).ok())
        .is_some_and(|token| token == OWNED_TOKEN);
    assert!(
        file_is_pinned,
        "the token path does not name the file of this test"
    );
    assert!(
        std::env::var_os(SPACE_INTERNAL_TOKEN_ENV).is_none(),
        "the fallback token variable is set"
    );
    // This process resolves the node API token from this test's file.
    let resolved = space_bearer_token(SpaceBearerToken::NodeApi);
    assert!(
        matches!(resolved.as_deref(), Ok(OWNED_TOKEN)),
        "the node API token is not the one of this test's file"
    );
    let one_of_each = [
        ("AttachVolume".to_owned(), Authorization::TestToken),
        ("DetachVolume".to_owned(), Authorization::TestToken),
    ];

    // An old worker: one request each, a refusal that proves nothing.
    let (mut client, received) = client_of(Code::Unimplemented).await;
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await
        .unwrap();
    assert_eq!(attach.outcome(), AttachOutcome::LiveAttachUnsupported);
    assert_eq!(received.lock().unwrap().len(), 1);
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await
        .unwrap();
    assert_eq!(detach.outcome(), DetachOutcome::LiveAttachUnsupported);
    assert_eq!(received.lock().unwrap().len(), 2);

    // A request that fails its check never reaches the worker.
    let mut invalid = attach_request();
    invalid.mounts[0].path = "data".into();
    assert_eq!(
        client.attach_volume_once(invalid, AMPLE_TIME).await,
        Err(VolumeRequestError::InvalidPath)
    );
    let invalid = DetachVolumeRequest {
        attach_operation_id: String::new(),
        ..detach_request()
    };
    assert_eq!(
        client.detach_volume_once(invalid, AMPLE_TIME).await,
        Err(VolumeRequestError::Missing("attach_operation_id"))
    );
    assert_eq!(*received.lock().unwrap(), one_of_each);

    // A worker that answers "unavailable" is not asked a second time.
    let (mut client, received) = client_of(Code::Unavailable).await;
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await
        .unwrap();
    assert_eq!(attach.outcome(), AttachOutcome::AttachOutcomeUnknown);
    assert_eq!(
        attach.failure_reason(),
        Some(AttachFailureReason::AttachOutcomeUnknown)
    );
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await
        .unwrap();
    assert_eq!(detach.outcome(), DetachOutcome::DetachOutcomeUnknown);
    assert_eq!(*received.lock().unwrap(), one_of_each);
}

/// The time limit of a call that gets no answer.
const SHORT_TIME: Duration = Duration::from_millis(500);
/// How much later than its time limit a call may end on a loaded machine
/// before a test calls it late. It is far below [`HUNG`].
const SLACK: Duration = Duration::from_secs(1);
/// [`SHORT_TIME`] as a worker is told it: in the unit that tonic picks for it.
const SHORT_TIME_TOLD: &str = "500000u";
/// Only here so that a call that never ends fails its test and does not hang
/// it. It is far above [`SHORT_TIME`] and far below [`CHANNEL_TIME`].
const HUNG: Duration = Duration::from_secs(10);
/// The limits of a channel whose own limits must not end a call.
const CHANNEL_TIME: Duration = Duration::from_secs(60);

/// A worker that keeps the deadline of each call. With `replies` it answers
/// an attach and a detach with them; with none it never answers.
#[derive(Clone, Default)]
struct TimedWorker {
    deadlines: Arc<Mutex<Vec<Option<String>>>>,
    /// For each request: whether it had one `authorization` value and that was
    /// the test token. No header value is kept.
    authorizations: Arc<Mutex<Vec<bool>>>,
    replies: Option<(AttachVolumeResponse, DetachVolumeResponse)>,
}

impl TimedWorker {
    fn deadlines(&self) -> Vec<Option<String>> {
        self.deadlines.lock().unwrap().clone()
    }
}

impl tower::Service<http::Request<Body>> for TimedWorker {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let deadline = request.headers().get("grpc-timeout");
        let deadline = deadline.map(|value| value.to_str().expect("ASCII").to_owned());
        self.deadlines.lock().unwrap().push(deadline);
        let expected = format!("Bearer {OWNED_TOKEN}");
        let values: Vec<_> = request.headers().get_all("authorization").iter().collect();
        self.authorizations
            .lock()
            .unwrap()
            .push(values.len() == 1 && values[0].as_bytes() == expected.as_bytes());
        let Some((attach, detach)) = &self.replies else {
            return Box::pin(std::future::pending());
        };
        // Any other call gets the empty message.
        let message = match request.uri().path().rsplit('/').next() {
            Some("AttachVolume") => attach.encode_to_vec(),
            Some("DetachVolume") => detach.encode_to_vec(),
            _ => Vec::new(),
        };
        // One message that is not compressed, then the status OK.
        let length = u32::try_from(message.len()).expect("a short message");
        let mut frame = vec![0];
        frame.extend_from_slice(&length.to_be_bytes());
        frame.extend_from_slice(&message);
        let mut trailers = http::HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
        let body = http_body_util::Full::new(bytes::Bytes::from(frame))
            .with_trailers(std::future::ready(Some(Ok(trailers))));
        let response = http::Response::builder()
            .status(200)
            .header("content-type", "application/grpc")
            .body(Body::new(body))
            .expect("build gRPC response");
        Box::pin(async move { Ok(response) })
    }
}

/// A client of `worker`, on a channel with limits far above each time limit
/// of these tests.
async fn client_of_timed(worker: TimedWorker) -> RuntimeClient {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .serve_with_incoming_shutdown(
                worker,
                TcpListenerStream::new(listener),
                std::future::pending(),
            )
            .await
            .expect("serve the timed worker");
    });
    let channel = node_api_endpoint(&addr, CHANNEL_TIME, CHANNEL_TIME)
        .unwrap()
        .connect()
        .await
        .unwrap();
    RuntimeClient::new(channel, addr)
}

/// An attach reply and a detach reply that each carry cleanup evidence.
fn replies_with_proof() -> (AttachVolumeResponse, DetachVolumeResponse) {
    (
        AttachVolumeResponse {
            outcome: AttachOutcome::PathNotEmpty.into(),
            cleanup: proof(true, true),
        },
        DetachVolumeResponse {
            outcome: DetachOutcome::Detached.into(),
            cleanup: proof(true, false),
        },
    )
}

const ATTACH_UNKNOWN: AttachVolumeResponse = AttachVolumeResponse {
    outcome: AttachOutcome::AttachOutcomeUnknown as i32,
    cleanup: None,
};
const DETACH_UNKNOWN: DetachVolumeResponse = DetachVolumeResponse {
    outcome: DetachOutcome::DetachOutcomeUnknown as i32,
    cleanup: None,
};

#[tokio::test]
async fn a_volume_call_with_no_answer_ends_at_its_time_limit() {
    if !enter_client_process() {
        return;
    }
    let worker = TimedWorker::default();
    let mut client = client_of_timed(worker.clone()).await;

    let started = Instant::now();
    let call = client.attach_volume_once(attach_request(), SHORT_TIME);
    let attach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "attach took {took:?}"
    );
    // No answer proves nothing: the outcome is unknown, with no evidence.
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert_eq!(worker.deadlines(), [Some(SHORT_TIME_TOLD.to_owned())]);

    let started = Instant::now();
    let call = client.detach_volume_once(detach_request(), SHORT_TIME);
    let detach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "detach took {took:?}"
    );
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    // The worker was told the limit of each call, and got each call once.
    assert_eq!(
        worker.deadlines(),
        [
            Some(SHORT_TIME_TOLD.to_owned()),
            Some(SHORT_TIME_TOLD.to_owned())
        ]
    );
}

#[tokio::test]
async fn a_volume_call_with_a_zero_time_limit_is_not_sent() {
    if !enter_client_process() {
        return;
    }
    let (mut client, received) = client_of(Code::Unavailable).await;
    assert_eq!(
        client
            .attach_volume_once(attach_request(), Duration::ZERO)
            .await,
        Err(VolumeRequestError::ZeroTimeLimit)
    );
    assert_eq!(
        client
            .detach_volume_once(detach_request(), Duration::ZERO)
            .await,
        Err(VolumeRequestError::ZeroTimeLimit)
    );

    // A request that fails its check gives that error first, with any time.
    for time_left in [AMPLE_TIME, Duration::ZERO] {
        let mut invalid = attach_request();
        invalid.mounts[0].path = "data".into();
        assert_eq!(
            client.attach_volume_once(invalid, time_left).await,
            Err(VolumeRequestError::InvalidPath)
        );
        let invalid = DetachVolumeRequest {
            attach_operation_id: String::new(),
            ..detach_request()
        };
        assert_eq!(
            client.detach_volume_once(invalid, time_left).await,
            Err(VolumeRequestError::Missing("attach_operation_id"))
        );
    }
    assert!(received.lock().unwrap().is_empty());

    // The worker is there: the same client sends a call that has time.
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await;
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert_eq!(received.lock().unwrap().len(), 1);
}

/// A client on a connection that is never made: no worker is told a deadline,
/// so only the wait of the client itself can end a call.
fn client_never_connected() -> RuntimeClient {
    let channel = node_api_endpoint("127.0.0.1:1", CHANNEL_TIME, CHANNEL_TIME)
        .unwrap()
        .connect_with_connector_lazy(tower::service_fn(|_: http::Uri| {
            std::future::pending::<
                Result<hyper_util::rt::TokioIo<tokio::net::TcpStream>, std::io::Error>,
            >()
        }));
    RuntimeClient::new(channel, "127.0.0.1:1")
}

#[tokio::test]
async fn a_volume_call_on_a_connection_never_made_ends_at_its_time_limit() {
    if !enter_client_process() {
        return;
    }
    // No worker is told a deadline here, so only the wait of the client can
    // end the call.
    let mut client = client_never_connected();

    let started = Instant::now();
    let call = client.attach_volume_once(attach_request(), SHORT_TIME);
    let attach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "attach took {took:?}"
    );
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));

    let started = Instant::now();
    let call = client.detach_volume_once(detach_request(), SHORT_TIME);
    let detach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "detach took {took:?}"
    );
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
}

#[tokio::test]
async fn a_time_limit_above_one_hour_is_told_to_the_worker_as_one_hour() {
    if !enter_client_process() {
        return;
    }
    let worker = TimedWorker {
        replies: Some(replies_with_proof()),
        ..TimedWorker::default()
    };
    let mut client = client_of_timed(worker.clone()).await;
    // One hour, the first time above it, and a time that no deadline header
    // can carry: uncut, the worker would be told no limit at all.
    let times = [
        Duration::from_secs(3600),
        Duration::from_millis(3_600_001),
        Duration::MAX,
    ];
    for time_left in times {
        let attach = client.attach_volume_once(attach_request(), time_left);
        assert_eq!(attach.await, Ok(replies_with_proof().0), "{time_left:?}");
        let detach = client.detach_volume_once(detach_request(), time_left);
        assert_eq!(detach.await, Ok(replies_with_proof().1), "{time_left:?}");
    }
    // One hour in the unit that tonic picks for it, for each of the six calls.
    assert_eq!(worker.deadlines(), vec![Some("3600000m".to_owned()); 6]);
}

#[tokio::test]
async fn an_answer_inside_the_time_limit_passes_unchanged() {
    if !enter_client_process() {
        return;
    }
    let (attached, detached) = replies_with_proof();
    let worker = TimedWorker {
        replies: Some(replies_with_proof()),
        ..TimedWorker::default()
    };
    let mut client = client_of_timed(worker.clone()).await;

    // The reply is the one of the worker, cleanup evidence included.
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await;
    assert_eq!(attach, Ok(attached));
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await;
    assert_eq!(detach, Ok(detached));
    // Five seconds in the unit that tonic picks for it.
    assert_eq!(
        worker.deadlines(),
        [Some("5000000u".to_owned()), Some("5000000u".to_owned())]
    );
}

#[tokio::test]
async fn the_wait_of_the_client_itself_is_under_twice_the_limit() {
    if !enter_client_process() {
        return;
    }
    let mut client = client_never_connected();
    let limit = Duration::from_millis(700);
    // Under twice the limit, with room for a loaded machine on both sides.
    let late = limit * 7 / 4;

    let started = Instant::now();
    let attach = client.attach_volume_once(attach_request(), limit).await;
    let took = started.elapsed();
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert!(took >= limit && took < late, "attach took {took:?}");

    let started = Instant::now();
    let detach = client.detach_volume_once(detach_request(), limit).await;
    let took = started.elapsed();
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert!(took >= limit && took < late, "detach took {took:?}");
}

#[tokio::test]
async fn the_wait_of_the_client_itself_ends_at_the_limit() {
    if !enter_client_process() {
        return;
    }
    // The paused clock measures the wait alone, so a loaded machine needs no
    // room here. No worker is told a deadline, and a timer ticks in 1 ms.
    tokio::time::pause();
    let mut client = client_never_connected();
    let most = SHORT_TIME + Duration::from_millis(1);

    let before = tokio::time::Instant::now();
    let attach = client
        .attach_volume_once(attach_request(), SHORT_TIME)
        .await;
    let waited = before.elapsed();
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert!(waited <= most, "attach waited {waited:?}");

    let before = tokio::time::Instant::now();
    let detach = client
        .detach_volume_once(detach_request(), SHORT_TIME)
        .await;
    let waited = before.elapsed();
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert!(waited <= most, "detach waited {waited:?}");
}

/// Runs the test in a child whose token path is a named pipe, where a read
/// stalls until a writer opens the pipe. In the child, gives the path.
fn enter_client_process_with_token_pipe() -> Option<std::path::PathBuf> {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let pipe = tokens.path().join("node-api.token");
    make_pipe(&pipe);
    enter_client_process_with_token_path(pipe.as_os_str()).then(|| {
        // The runtime of a test waits for a read that waits in the pipe, so a
        // faulty test could hang: this ends the child process, which fails it.
        std::thread::spawn(|| {
            std::thread::sleep(HUNG * 3);
            eprintln!("a test of the token pipe did not end");
            std::process::exit(101);
        });
        let path = std::env::var_os(SPACE_NODE_API_TOKEN_PATH_ENV);
        path.expect("the pipe of the parent").into()
    })
}

fn make_pipe(pipe: &std::path::Path) {
    let made = std::process::Command::new("mkfifo").arg(pipe).status();
    assert!(made.expect("run mkfifo").success(), "mkfifo failed");
}

/// Puts a new pipe in the place of `pipe`. A token that was read is kept for a
/// second under the time its file had, and a write into a pipe does not move
/// that time on every file system (overlayfs does not). A new pipe has a new
/// time, so the next call opens it and does not take the kept token.
fn renew(pipe: &std::path::Path) {
    let next = pipe.with_extension("next");
    make_pipe(&next);
    std::fs::rename(next, pipe).expect("put a new pipe in place");
}

/// The flag of Linux, and of macOS, for an open that does not wait.
const O_NONBLOCK: i32 = if cfg!(target_os = "macos") {
    0x4
} else {
    0o4000
};

/// Opens `pipe` to write as soon as a reader has it open. With no reader for
/// [`HUNG`] it fails, so that no writer waits for ever.
fn open_to_write(pipe: &std::path::Path) -> std::fs::File {
    use std::os::unix::fs::OpenOptionsExt;

    let since = Instant::now();
    loop {
        let opened = std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(O_NONBLOCK)
            .open(pipe);
        match opened {
            Ok(writer) => return writer,
            // The open fails while no reader has the pipe open.
            Err(error) => assert!(
                since.elapsed() < HUNG,
                "no read opened the token pipe: {error}"
            ),
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Writes the test token into `writer`, the write end of a token pipe.
fn write_token(mut writer: std::fs::File) {
    std::io::Write::write_all(&mut writer, OWNED_TOKEN.as_bytes())
        .expect("write the token into the pipe");
}

/// Writes the test token into `pipe` after `delay`.
fn feed_after(pipe: &std::path::Path, delay: Duration) -> std::thread::JoinHandle<()> {
    renew(pipe);
    let pipe = pipe.to_owned();
    std::thread::spawn(move || {
        std::thread::sleep(delay);
        write_token(open_to_write(&pipe));
    })
}

/// The latest a stalled token read is released. It is above [`SHORT_TIME`]
/// plus [`SLACK`], so a call that waits for the read ends late.
const STALL: Duration = Duration::from_secs(2);

/// Writes the test token into `pipe` when the returned sender is dropped, or
/// after [`STALL`] if the test cannot drop it because its call is stalled.
fn feed_on_release(
    pipe: &std::path::Path,
) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    renew(pipe);
    let pipe = pipe.to_owned();
    let (release, released) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        // Both ends of the wait, a drop and the bound, lead to the write.
        let _ = released.recv_timeout(STALL);
        write_token(open_to_write(&pipe));
    });
    (release, writer)
}

/// Writes the test token into `pipe` `delay` after a reader has opened it, so
/// the read takes `delay` or more, however late it starts.
fn feed_once_read(pipe: &std::path::Path, delay: Duration) -> std::thread::JoinHandle<()> {
    renew(pipe);
    let pipe = pipe.to_owned();
    std::thread::spawn(move || {
        let writer = open_to_write(&pipe);
        std::thread::sleep(delay);
        write_token(writer);
    })
}

/// Runs `call`, whose token read does not end, against the paused clock: it
/// still runs just before [`SHORT_TIME`] and has ended just after it. The
/// clock does not move by itself while the read runs, so only this moves it.
async fn end_at_the_limit<T>(call: impl Future<Output = T>) -> T {
    let step = Duration::from_millis(5);
    let real = Instant::now();
    let mut call = std::pin::pin!(call);
    let mut poll = async || std::future::poll_fn(|cx| Poll::Ready(call.as_mut().poll(cx))).await;
    assert!(poll().await.is_pending(), "ended before any time passed");
    tokio::time::advance(SHORT_TIME - step).await;
    assert!(poll().await.is_pending(), "ended before its limit");
    tokio::time::advance(step * 2).await;
    let Poll::Ready(answer) = poll().await else {
        panic!("still runs after its limit");
    };
    // A read on the thread of the runtime would hold the call until the pipe
    // is written, after [`STALL`].
    let real = real.elapsed();
    assert!(real < SLACK, "the call held the thread for {real:?}");
    answer
}

#[tokio::test]
async fn a_volume_call_whose_token_read_stalls_ends_in_time_and_is_never_sent() {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let (mut client, received) = client_of(Code::Unimplemented).await;
    let requests = || received.lock().unwrap().len();
    // Time for a request that was sent late to reach the worker.
    let settle = Duration::from_millis(200);

    let (release, writer) = feed_on_release(&pipe);
    tokio::time::pause();
    let attach = end_at_the_limit(client.attach_volume_once(attach_request(), SHORT_TIME)).await;
    let at_the_end = requests();
    drop(release);
    writer.join().expect("the writer of the pipe");
    // A request on its way needs real time to arrive.
    tokio::time::resume();
    tokio::time::sleep(settle).await;
    let later = requests();
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert_eq!((at_the_end, later), (0, 0));

    let (release, writer) = feed_on_release(&pipe);
    tokio::time::pause();
    let detach = end_at_the_limit(client.detach_volume_once(detach_request(), SHORT_TIME)).await;
    let at_the_end = requests();
    drop(release);
    writer.join().expect("the writer of the pipe");
    // A request on its way needs real time to arrive.
    tokio::time::resume();
    tokio::time::sleep(settle).await;
    let later = requests();
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert_eq!((at_the_end, later), (0, 0));
}

#[tokio::test]
async fn a_token_read_inside_the_time_limit_leaves_the_call_its_limit() {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let worker = TimedWorker::default();
    let mut client = client_of_timed(worker.clone()).await;
    let delay = Duration::from_millis(200);

    let writer = feed_after(&pipe, delay);
    let started = Instant::now();
    let call = client.attach_volume_once(attach_request(), SHORT_TIME);
    let attach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    writer.join().expect("the writer of the pipe");
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "attach took {took:?}"
    );
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));

    let writer = feed_after(&pipe, delay);
    let started = Instant::now();
    let call = client.detach_volume_once(detach_request(), SHORT_TIME);
    let detach = tokio::time::timeout(HUNG, call).await.expect("it ends");
    let took = started.elapsed();
    writer.join().expect("the writer of the pipe");
    assert!(
        took >= SHORT_TIME && took < SHORT_TIME + SLACK,
        "detach took {took:?}"
    );
    assert_eq!(detach, Ok(DETACH_UNKNOWN));

    // Both were sent, and the worker was told the limit of the caller.
    assert_eq!(
        worker.deadlines(),
        [
            Some(SHORT_TIME_TOLD.to_owned()),
            Some(SHORT_TIME_TOLD.to_owned())
        ]
    );
    assert_eq!(*worker.authorizations.lock().unwrap(), [true, true]);

    // The calls above cannot tell a wait that the read has cut from a wait of
    // the whole limit. Measure the wait after the read on the paused clock,
    // which does not move while the read runs, on a connection never made.
    // The read stays real: the client times it with the standard clock.
    tokio::time::pause();
    let mut client = client_never_connected();
    let limit = Duration::from_secs(10);
    let delay = Duration::from_millis(100);
    // The read leaves at most `limit - delay`.
    let most = limit - delay / 2;

    let writer = feed_once_read(&pipe, delay);
    let before = tokio::time::Instant::now();
    let attach = client.attach_volume_once(attach_request(), limit).await;
    let waited = before.elapsed();
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    assert!(
        waited > limit / 2 && waited < most,
        "attach waited {waited:?} after the read"
    );
    writer.join().expect("the writer of the pipe");

    let writer = feed_once_read(&pipe, delay);
    let before = tokio::time::Instant::now();
    let detach = client.detach_volume_once(detach_request(), limit).await;
    let waited = before.elapsed();
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert!(
        waited > limit / 2 && waited < most,
        "detach waited {waited:?} after the read"
    );
    writer.join().expect("the writer of the pipe");
}

#[tokio::test]
async fn a_volume_call_with_a_token_that_cannot_be_read_is_not_sent() {
    let tokens = tempfile::tempdir().expect("create test token directory");
    let missing = tokens.path().join("no-such.token");
    if !enter_client_process_with_token_path(missing.as_os_str()) {
        return;
    }
    let (mut client, received) = client_of(Code::Unimplemented).await;
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await;
    assert_eq!(attach, Ok(ATTACH_UNKNOWN));
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await;
    assert_eq!(detach, Ok(DETACH_UNKNOWN));
    assert!(received.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_volume_call_sends_the_token_of_the_file_in_one_authorization_header() {
    if !enter_client_process() {
        return;
    }
    let worker = TimedWorker {
        replies: Some(replies_with_proof()),
        ..TimedWorker::default()
    };
    let mut client = client_of_timed(worker.clone()).await;
    let attach = client
        .attach_volume_once(attach_request(), AMPLE_TIME)
        .await;
    assert_eq!(attach, Ok(replies_with_proof().0));
    let detach = client
        .detach_volume_once(detach_request(), AMPLE_TIME)
        .await;
    assert_eq!(detach, Ok(replies_with_proof().1));
    assert_eq!(*worker.authorizations.lock().unwrap(), [true, true]);
}

/// Stalls more calls than the reads that may run at once. The runtime counts
/// the threads it starts, which on this kind of runtime are those of the
/// blocking pool: a read that waits in the pipe holds one.
#[test]
fn stalled_token_reads_hold_no_more_than_their_cap_of_threads() {
    let Some(pipe) = enter_client_process_with_token_pipe() else {
        return;
    };
    let started = Arc::new(AtomicU64::new(0));
    let count = started.clone();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })
        .build()
        .expect("build the runtime");
    runtime.block_on(async {
        let (mut client, received) = client_of(Code::Unimplemented).await;
        let before = started.load(Ordering::SeqCst);
        let reads = || started.load(Ordering::SeqCst) - before;
        let limit = Duration::from_millis(100);
        let mut first_four = Vec::new();
        for _ in 0..4 {
            let call = client.attach_volume_once(attach_request(), limit);
            first_four.push(tokio::time::timeout(HUNG, call).await.expect("it ends"));
        }
        let reads_of_four = reads();

        // A fifth call, and a sixth that shows the error of the token read.
        let since = Instant::now();
        let call = client.detach_volume_once(detach_request(), limit);
        let fifth = tokio::time::timeout(HUNG, call).await.expect("it ends");
        let took = since.elapsed();
        let read = bearer_token_within(SpaceBearerToken::NodeApi, limit);
        let sixth = tokio::time::timeout(HUNG, read).await.expect("it ends");
        let reads_of_all = reads();
        let sent = received.lock().unwrap().len();

        // The reads end: opening the pipe to write wakes each of them. The
        // next call reads a plain file put in the place of the pipe. This runs
        // before the asserts, so a failed one finds no read that still waits.
        let writer = open_to_write(&pipe);
        let file = pipe.with_extension("next");
        std::fs::write(&file, OWNED_TOKEN).expect("write the next token file");
        std::fs::rename(&file, &pipe).expect("replace the pipe");
        write_token(writer);

        assert_eq!(reads_of_four, 4);
        assert_eq!(first_four, [Ok(ATTACH_UNKNOWN); 4]);
        assert_eq!(reads_of_all, 4, "a read beyond the cap started");
        assert_eq!(sent, 0, "a request was sent");
        assert!(took >= limit && took < limit + SLACK, "took {took:?}");
        assert_eq!(fifth, Ok(DETACH_UNKNOWN));
        // The error of the token read names the token, not the worker.
        let status = sixth.expect_err("no token was written");
        assert_eq!(
            (status.code(), status.message()),
            (
                Code::DeadlineExceeded,
                "no bearer token inside the time limit"
            )
        );

        let call = client.attach_volume_once(attach_request(), AMPLE_TIME);
        let attach = tokio::time::timeout(HUNG, call).await.expect("it ends");
        // The worker of this test does not know the method, and says so.
        assert_eq!(
            attach.map(|reply| reply.outcome()),
            Ok(AttachOutcome::LiveAttachUnsupported)
        );
        assert_eq!(received.lock().unwrap().len(), 1);
    });
    runtime.shutdown_timeout(SLACK);
}

fn check_detach_uuid(field: &'static str, set: fn(&mut DetachVolumeRequest, String)) {
    let malformed = Err(VolumeRequestError::NotAUuid(field));
    for (value, checked) in [
        ("99999999-0000-4000-8000-000000000001", Ok(())),
        ("", Err(VolumeRequestError::Missing(field))),
        ("run-1", malformed),
        ("AAAAAAAA-0000-4000-8000-000000000001", malformed),
        ("99999999000040008000000000000001", malformed),
    ] {
        let mut request = detach_request();
        set(&mut request, value.into());
        assert_eq!(request.validate(), checked, "{field} {value:?}");
    }
}

#[test]
fn a_detach_names_its_vm_by_uuid() {
    check_detach_uuid("vm_run_id", |request, value| request.vm_run_id = value);
}

#[test]
fn the_nil_uuid_names_nothing() {
    let mut request = attach_request();
    request.vm_run_id = "00000000-0000-0000-0000-000000000000".into();
    assert_eq!(
        request.validate(),
        Err(VolumeRequestError::NotAUuid("vm_run_id"))
    );
}

#[test]
fn a_volume_call_names_at_most_32_mounts() {
    let id = |number: usize| format!("77777777-0000-4000-8000-{number:012x}");
    for (count, accepted) in [(32, true), (33, false)] {
        let mut attach = attach_request();
        attach.mounts = (0..count)
            .map(|number| AttachMount {
                mount_id: id(number),
                path: format!("/data/{number}"),
                ..attach_request().mounts.remove(0)
            })
            .collect();
        let detach = DetachVolumeRequest {
            all_mounts: false,
            mount_ids: (0..count).map(id).collect(),
            ..detach_request()
        };
        assert_eq!(attach.validate().is_ok(), accepted, "attach {count}");
        assert_eq!(detach.validate().is_ok(), accepted, "detach {count}");
    }
}

#[test]
fn an_attach_has_no_layer_in_s3_above_one_that_is_not() {
    let mut layers = vec![layer(0), layer(1)];
    layers[0].in_s3 = false;
    assert_eq!(
        check_with(layers),
        Err(VolumeRequestError::Layers(
            "a layer is in S3 above one that is not"
        ))
    );
}

#[test]
fn a_detach_names_its_start_by_uuid() {
    check_detach_uuid("activation_attempt_id", |request, value| {
        request.activation_attempt_id = value;
    });
}

#[test]
fn a_sandbox_state_written_before_the_volume_fields_reads_as_none_and_empty() {
    // Field 1, sandbox_id = "a", and nothing else.
    let old: &[u8] = &[0x0a, 0x01, b'a'];

    let state = <crate::proto::PublishedSandboxState as prost::Message>::decode(old).unwrap();

    assert_eq!(state.sandbox_id, "a");
    assert_eq!(state.volumes_closed, None);
    assert!(state.lost_volume_ids.is_empty());
}
