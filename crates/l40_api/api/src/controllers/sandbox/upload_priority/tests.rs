use super::*;

#[test]
fn legacy_forwarding_drops_the_source_and_preserves_unspecified_kind() {
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    struct LegacyRequest {
        #[prost(string, tag = "1")]
        sandbox_id: String,
        #[prost(int32, tag = "2")]
        expected_artifact_kind: i32,
    }
    let id = SandboxId::new();
    let hint = promotion_request(
        id,
        pplx_space_snapshot_model::LocalArtifactId::new(),
        pplx_space_snapshot_model::SnapshotId::new(),
    );
    let legacy = LegacyRequest::decode(hint.encode_to_vec().as_slice()).unwrap();
    assert_eq!(legacy.sandbox_id, id.to_string());
    assert_eq!(legacy.expected_artifact_kind, 0);
    let forwarded =
        EnqueueArtifactBackupRequest::decode(legacy.encode_to_vec().as_slice()).unwrap();
    assert!(forwarded.source.is_none());
    assert_eq!(forwarded.expected_artifact_kind, 0);
}
