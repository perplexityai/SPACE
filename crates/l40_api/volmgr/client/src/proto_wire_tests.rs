use prost::Message as _;

use pplx_space_artifact_model::SnapshotArtifact as CoreArtifact;

use super::proto::{
    PullFileBatchEntry, PullFileRequest, PushBtrfsSendRequest, PushFileBatchEntry, PushFileRequest,
    SnapshotArtifact,
};
use super::{FOREGROUND_PUSH_PRIORITY, snapshot_artifact_from_proto, snapshot_artifact_to_proto};

#[test]
fn batch_entry_semantic_artifact_wire_shape_is_pinned() {
    let push = PushFileBatchEntry {
        local_path: "/space/snapshot/input".to_string(),
        s3_uri: "s3://bucket/snapshot?region=us-east-2".to_string(),
        role: "opaque-aad-role".to_string(),
        snapshot_artifact: SnapshotArtifact::Memory as i32,
    };
    let pull = PullFileBatchEntry {
        s3_uri: "s3://bucket/snapshot?region=us-east-2".to_string(),
        local_path: "/space/snapshot/output".to_string(),
        file_mode: Some(0o600),
        role: "opaque-aad-role".to_string(),
        snapshot_artifact: SnapshotArtifact::Memory as i32,
    };
    let single_pull = PullFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        s3_uri: "s3://bucket/snapshot?region=us-east-2".to_string(),
        local_path: "/space/snapshot/output".to_string(),
        snapshot_artifact: SnapshotArtifact::Memory as i32,
        ..Default::default()
    };

    insta::assert_snapshot!(format!(
        "push: {}\npull: {}\nsingle_pull: {}",
        hex::encode(push.encode_to_vec()),
        hex::encode(pull.encode_to_vec()),
        hex::encode(single_pull.encode_to_vec()),
    ));
}

#[test]
fn snapshot_artifact_proto_conversion_covers_the_closed_set() {
    let artifacts = [
        (CoreArtifact::Rootfs, SnapshotArtifact::Rootfs, 1),
        (
            CoreArtifact::RootfsBtrfsSend,
            SnapshotArtifact::RootfsBtrfsSend,
            2,
        ),
        (CoreArtifact::Memory, SnapshotArtifact::Memory, 3),
        (CoreArtifact::VmState, SnapshotArtifact::VmState, 4),
        (
            CoreArtifact::EncryptedSnapshotVolume,
            SnapshotArtifact::EncryptedSnapshotVolume,
            5,
        ),
        (
            CoreArtifact::EncryptedRootfsCow,
            SnapshotArtifact::EncryptedRootfsCow,
            6,
        ),
        (CoreArtifact::Metadata, SnapshotArtifact::Metadata, 7),
    ];

    assert_eq!(SnapshotArtifact::Unspecified as i32, 0);
    for (core, proto, discriminant) in artifacts {
        assert_eq!(snapshot_artifact_to_proto(core), proto);
        assert_eq!(proto as i32, discriminant);
        assert_eq!(snapshot_artifact_from_proto(proto), Some(core),);
    }
    assert_eq!(
        snapshot_artifact_from_proto(SnapshotArtifact::Unspecified),
        None
    );
}

#[test]
fn push_priority_is_optional_and_defaults_to_zero_for_legacy_bytes() {
    let legacy_push = PushFileRequest {
        subject_id: "sandbox:019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        local_path: "/space/snapshot/memory".to_string(),
        s3_uri: "s3://bucket/snapshot/memory?region=us-east-2".to_string(),
        priority: 0,
    };
    let legacy_bytes = legacy_push.encode_to_vec();
    let decoded_legacy = PushFileRequest::decode(legacy_bytes.as_slice()).unwrap();
    assert_eq!(decoded_legacy.priority, 0);

    let foreground_push = PushFileRequest {
        priority: FOREGROUND_PUSH_PRIORITY,
        ..legacy_push
    };
    let fg_bytes = foreground_push.encode_to_vec();
    assert!(fg_bytes.len() > legacy_bytes.len());
    let decoded_fg = PushFileRequest::decode(fg_bytes.as_slice()).unwrap();
    assert_eq!(decoded_fg.priority, FOREGROUND_PUSH_PRIORITY);

    let legacy_btrfs = PushBtrfsSendRequest {
        sandbox_id: "019d84bd-280d-7331-99c6-b63377f3a3a2".to_string(),
        artifact_dir: "/space/snapshot".to_string(),
        source_id: "019d84bd-280d-7331-99c6-b63377f3a3a3".to_string(),
        s3_uri: "s3://bucket/snapshot/rootfs.btrfs-send?region=us-east-2".to_string(),
        priority: 0,
    };
    let decoded_btrfs =
        PushBtrfsSendRequest::decode(legacy_btrfs.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded_btrfs.priority, 0);

    let fg_btrfs = PushBtrfsSendRequest {
        priority: FOREGROUND_PUSH_PRIORITY,
        ..legacy_btrfs
    };
    let decoded_fg_btrfs =
        PushBtrfsSendRequest::decode(fg_btrfs.encode_to_vec().as_slice()).unwrap();
    assert_eq!(decoded_fg_btrfs.priority, FOREGROUND_PUSH_PRIORITY);
}
