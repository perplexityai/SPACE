use super::*;

#[test]
fn build_sandbox_pod_stamps_suspend_restore_artifact_id_only_on_suspend_restores() {
    let env = BTreeMap::new();
    let config = test_pod_config();
    let auto_lifecycle_json = test_auto_lifecycle_json();
    let network_policy_json = test_network_policy_json();
    let sandbox_owner = test_sandbox_owner();
    let runtime = test_runtime(&sandbox_owner, &auto_lifecycle_json, &network_policy_json);
    let artifact_id = pplx_space_snapshot_model::LocalArtifactId::from_uuid(Uuid::from_u128(
        0x019fe000_0000_7000_8000_000000000077,
    ));

    let pinned_pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Full,
            common: test_common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g2",
                TEST_SANDBOX_ID,
                2,
                &env,
            ),
            runtime,
            suspend_restore_storage_uri: Some(STOPPED_RE_PLACEMENT_STORAGE_URI),
            suspend_restore_source_node: Some("space-worker-a"),
            suspend_restore_artifact_id: Some(artifact_id),
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: Some("space-worker-a"),
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    let annotations = pinned_pod.metadata.annotations.expect("annotations");
    assert_eq!(
        annotations
            .get(SANDBOX_CHECKPOINT_ANNOTATION)
            .map(String::as_str),
        Some("suspend")
    );
    assert_eq!(
        annotations
            .get(SANDBOX_SUSPEND_RESTORE_ARTIFACT_ID_ANNOTATION)
            .map(String::as_str),
        Some(artifact_id.to_string().as_str())
    );

    let unpinned_pod = build_sandbox_pod(
        &config,
        SandboxPodRequest::Restore {
            stopped_materialization: None,
            artifact_kind: pplx_space_snapshot_model::ArtifactKind::Disk,
            common: test_common(
                "space-sbx-019de67463d77ef0a5888e106a878093-g3",
                TEST_SANDBOX_ID,
                3,
                &env,
            ),
            runtime,
            suspend_restore_storage_uri: Some(STOPPED_RE_PLACEMENT_STORAGE_URI),
            suspend_restore_source_node: None,
            suspend_restore_artifact_id: None,
            fork_disk_restore: None,
            direct_node_name: None,
            preferred_node_name: None,
            restore_node_shortlist: Vec::new(),
            extra_tolerations: &[],
            extra_required_affinity: None,
            node_group_placement: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
        },
    );
    let unpinned_annotations = unpinned_pod.metadata.annotations.expect("annotations");
    assert_eq!(
        unpinned_annotations
            .get(SANDBOX_CHECKPOINT_ANNOTATION)
            .map(String::as_str),
        Some("stopped")
    );
    assert!(
        !unpinned_annotations.contains_key(SANDBOX_SUSPEND_RESTORE_ARTIFACT_ID_ANNOTATION),
        "disk-backed stopped restores must not carry a suspend-restore artifact pin"
    );
}
