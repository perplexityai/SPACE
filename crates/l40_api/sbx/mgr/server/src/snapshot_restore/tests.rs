use pplx_space_snapshot_model::LocalArtifactId;

use super::*;
use crate::snapshot_upload::build_storage_uri_for_tests;
use pplx_space_bearer_token::BearerTokenError;
use pplx_space_node_api_client::cluster::ConnectClusterApiError;

#[test]
fn disk_restore_stages_only_the_rootfs() {
    assert_eq!(
        full_codec_artifacts(false),
        vec![(SnapshotArtifact::Rootfs, "rootfs.ext4")]
    );
    assert_eq!(full_codec_artifacts(true).len(), 3);
}

#[test]
fn btrfs_disk_restore_stages_only_the_rootfs_diff() {
    assert_eq!(
        btrfs_restore_artifacts(ArtifactKind::Disk),
        vec![(
            SnapshotArtifact::RootfsBtrfsSend,
            crate::snapshot_upload::ROOTFS_BTRFS_SEND_FILENAME,
        )]
    );
    assert_eq!(btrfs_restore_artifacts(ArtifactKind::Full).len(), 3);
}

// A Direct node has no SPACE_NODE_ID; its node-id file names it.
#[test]
fn quarantine_recovery_plan_request_names_the_node_from_the_node_id_file() {
    let dir = tempfile::tempdir().unwrap();
    let node_id_path = dir.path().join("node-id");
    let node_id = pplx_space_accounts::NodeId::new().to_string();
    std::fs::write(&node_id_path, format!("{node_id}\n")).unwrap();

    let request = quarantine_recovery_plan_request(
        "sandbox-under-test",
        &crate::service::NodeIdentitySource::node_id_file(node_id_path),
        None,
    )
    .expect("the node-id file identifies this node");

    assert_eq!(request.node_id, node_id);
    assert_eq!(
        request.role,
        Some(pplx_space_node_api_client::proto::NodeRole::Worker as i32)
    );
}

#[test]
fn recovery_plan_parses_legacy_empty_artifact_identity() {
    assert_eq!(parse_recovery_local_artifact_id("").unwrap(), None);
    assert_eq!(parse_recovery_local_artifact_id("   ").unwrap(), None);

    let artifact_id = LocalArtifactId::new();
    assert_eq!(
        parse_recovery_local_artifact_id(&artifact_id.to_string()).unwrap(),
        Some(artifact_id)
    );
    parse_recovery_local_artifact_id("not-an-artifact-id").unwrap_err();
}

#[test]
fn missing_cluster_api_configuration_defers_restore() {
    for error in [
        ConnectClusterApiError::MissingEndpoint,
        ConnectClusterApiError::MissingToken(BearerTokenError::EmptyEnv {
            env_var: "SPACE_INTERNAL_TOKEN",
        }),
    ] {
        assert!(matches!(
            restore_error_from_cluster_connect(error),
            RestoreError::ClusterApiUnconfigured(_)
        ));
    }
}

#[test]
fn verified_artifact_location_recovers_exact_snapshot_source() {
    let artifact_uri_wire = "s3://snapshots/prefix/metadata.json?region=us-east-1&endpoint=http://object-store:9000&path_style=true";
    let artifact_uri = ExactStorageUri::parse(artifact_uri_wire).unwrap();

    let source =
        restore_source_from_artifact_location(&artifact_uri, SnapshotArtifact::Metadata).unwrap();

    assert_eq!(
        source.as_wire(),
        "s3://snapshots/prefix?region=us-east-1&endpoint=http://object-store:9000&path_style=true"
    );
}

#[test]
fn volmgr_admission_rejection_remains_resource_exhausted() {
    let mut status = tonic::Status::resource_exhausted("pull admission limit reached");
    status
        .metadata_mut()
        .insert("x-space-retry-after-ms", "250".parse().unwrap());
    let error = EnsureFileReplicaError::Submit(status);

    let restore_error = restore_error_from_ensure_file_replica("rootfs", error);

    let RestoreError::AdmissionRejected(status) = restore_error else {
        panic!("expected admission rejection");
    };
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(status.message().contains("rootfs"));
    assert_eq!(
        status.metadata().get("x-space-retry-after-ms").unwrap(),
        "250"
    );
}

#[test]
fn template_admission_rejection_remains_resource_exhausted() {
    let status = tonic::Status::resource_exhausted("pull admission limit reached");

    let restore_error = template_pull_error("app-runtime", "sha256:test", status);

    let RestoreError::AdmissionRejected(status) = restore_error else {
        panic!("expected admission rejection");
    };
    assert_eq!(status.code(), tonic::Code::ResourceExhausted);
    assert!(status.message().contains("app-runtime@sha256:test"));
}

#[test]
fn template_lookup_failure_is_typed_and_keeps_its_message() {
    let status = tonic::Status::not_found("template release not found");

    let restore_error = template_pull_error("app-runtime", "sha256:test", status);

    let RestoreError::ParentTemplateLookup { ref source, .. } = restore_error else {
        panic!("expected a parent-template lookup failure");
    };
    assert_eq!(source.code(), tonic::Code::NotFound);
    assert_eq!(restore_error.kind_label(), "parent_template_lookup");
    assert!(
        restore_error
            .to_string()
            .starts_with("tmplmgr GetTemplate(app-runtime@sha256:test) failed: ")
    );
    assert_eq!(restore_error.redacted_detail(), None);
}

#[test]
fn snapshot_artifacts_use_high_priority_pulls() {
    let artifacts = [
        SnapshotArtifact::Rootfs,
        SnapshotArtifact::RootfsBtrfsSend,
        SnapshotArtifact::Memory,
        SnapshotArtifact::VmState,
        SnapshotArtifact::EncryptedSnapshotVolume,
        SnapshotArtifact::EncryptedRootfsCow,
        SnapshotArtifact::Metadata,
    ];

    for artifact in artifacts {
        assert_eq!(
            snapshot_pull_priority(artifact),
            RESTORE_PRIORITY,
            "{artifact:?}"
        );
    }
}

fn restore_key_for(storage_uri: &str, artifact: SnapshotArtifact) -> String {
    let config = SnapshotUploadConfig::from_uri(storage_uri).expect("valid storage uri");
    let dir_prefix = config.key_prefix.trim_matches('/');
    let file_name = artifact.file_name();
    if dir_prefix.is_empty() {
        file_name.to_string()
    } else {
        format!("{dir_prefix}/{file_name}")
    }
}

fn upload_key_for(sandbox_id: &str, snapshot_id: &str, artifact: SnapshotArtifact) -> String {
    // Mirrors what `snapshot_upload::submit_suspend_snapshot` writes for
    // the bucket-root case (empty cluster key_prefix).
    pplx_space_artifact_model::snapshot_object_key("", sandbox_id, snapshot_id, artifact)
}

#[test]
fn restore_key_round_trips_with_upload() {
    // Bucket-root case (no cluster-wide key prefix): the URI registered
    // by upload, parsed back by restore, must produce the same key the
    // upload wrote to. Both bugs surfaced by the snapshot-S3 test were
    // round-trip failures here: the key was double-prefixed and the
    // sandbox-id format was renormalized between sides.
    let sandbox_id = "019e31d9-79a6-7132-b90f-007f1c62ddea";
    let snapshot_id = "019253ab-cdef-7000-8123-000000000001";
    let storage_uri =
        build_storage_uri_for_tests(sandbox_id, snapshot_id, "test-bucket", "us-east-1", "");
    for artifact in [
        SnapshotArtifact::VmState,
        SnapshotArtifact::Memory,
        SnapshotArtifact::Rootfs,
        SnapshotArtifact::Metadata,
    ] {
        assert_eq!(
            restore_key_for(&storage_uri, artifact),
            upload_key_for(sandbox_id, snapshot_id, artifact),
            "restore key for {artifact:?} must match upload key",
        );
    }
}

fn meta_with_diff_format(diff_format: Option<&str>) -> crate::snapshot_upload::SnapshotMeta {
    let format_field = match diff_format {
        Some(s) => format!(r#","rootfs_diff_format":"{s}""#),
        None => String::new(),
    };
    let json = format!(
        r#"{{"version":1,"sandbox_id":"sbx","size_bytes":0,"created_at":"2026-05-25T00:00:00Z",
             "source":{{"runtime":"fc","template_id":"t"}}{format_field}}}"#
    );
    serde_json::from_str(&json).expect("test meta JSON must parse")
}

#[test]
fn codec_from_meta_preserves_known_formats_and_rejects_unknown_markers() {
    for (marker, expected) in [
        (None, Some(RestoreCodec::Full)),
        (
            Some(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1),
            Some(RestoreCodec::BtrfsSendV1),
        ),
        (Some("future-codec-v9"), None),
        (Some(""), None),
    ] {
        let result = codec_from_meta(&meta_with_diff_format(marker));
        match expected {
            Some(expected) => assert_eq!(result.unwrap(), expected),
            None => {
                result.unwrap_err();
            }
        }
    }
}

fn disk_artifact_meta(sandbox_id: SandboxId) -> crate::snapshot_upload::SnapshotMeta {
    serde_json::from_value(serde_json::json!({
        "version": 1,
        "sandbox_id": sandbox_id.to_string(),
        "size_bytes": 0,
        "created_at": "2026-08-05T00:00:00Z",
        "artifact_kind": "disk",
        "source": {
            "runtime": "fc",
            "template_id": "seed"
        }
    }))
    .unwrap()
}

#[test]
fn fork_metadata_is_bound_to_the_new_sandbox_identity() {
    let source_sandbox_id = SandboxId::new();
    let target_sandbox_id = SandboxId::new();

    let source_snapshot = disk_artifact_meta(source_sandbox_id);
    validate_restore_metadata_identity(
        &source_snapshot,
        &target_sandbox_id.to_string(),
        &source_sandbox_id.to_string(),
    )
    .unwrap();

    let mut fork_artifact = disk_artifact_meta(target_sandbox_id);
    fork_artifact.artifact_origin = Some(ArtifactOrigin::Fork);
    validate_restore_metadata_identity(
        &fork_artifact,
        &target_sandbox_id.to_string(),
        &source_sandbox_id.to_string(),
    )
    .expect("fork artifacts are projected onto the new sandbox identity");
}

pub(crate) fn write_test_replica_provenance(
    path: &Path,
    sandbox_id: SandboxId,
    config: &SnapshotUploadConfig,
    artifact: SnapshotArtifact,
) {
    let size = std::fs::metadata(path).unwrap().len();
    std::fs::write(
        verified_replica_provenance_path(path),
        serde_json::to_vec(&pplx_space_volmgr_client::VerifiedReplicaProvenance {
            version: pplx_space_volmgr_client::VERIFIED_REPLICA_PROVENANCE_VERSION,
            subject_id: format!("sandbox:{sandbox_id}"),
            s3_uri: restore_artifact_uri(config, artifact.file_name()),
            raw: false,
            file_mode: None,
            snapshot_artifact: Some(artifact),
            object_size: size,
            object_etag: Some("test-etag".to_string()),
            local_size: size,
        })
        .unwrap(),
    )
    .unwrap();
}

fn write_test_published_metadata(
    root: &Path,
    subject_sandbox_id: SandboxId,
    metadata_sandbox_id: SandboxId,
    storage_uri: &str,
) -> crate::snapshot_upload::SnapshotMeta {
    let snapshot_dir = root.join("snapshot");
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    let meta = disk_artifact_meta(metadata_sandbox_id);
    let metadata_path = snapshot_dir.join("snapshot.json");
    std::fs::write(&metadata_path, serde_json::to_vec(&meta).unwrap()).unwrap();
    write_test_replica_provenance(
        &metadata_path,
        subject_sandbox_id,
        &SnapshotUploadConfig::from_uri(storage_uri).unwrap(),
        SnapshotArtifact::Metadata,
    );
    meta
}

#[test]
fn published_restore_is_recoverable_after_state_commit_gap() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new();
    let sandbox_id_string = sandbox_id.to_string();
    let storage_uri = build_storage_uri_for_tests(
        &sandbox_id_string,
        "019253ab-cdef-7000-8123-000000000001",
        "test-bucket",
        "us-east-1",
        "",
    );
    let meta: crate::snapshot_upload::SnapshotMeta = serde_json::from_value(serde_json::json!({
        "version": 1,
        "sandbox_id": sandbox_id_string,
        "size_bytes": 0,
        "created_at": "2026-07-30T00:00:00Z",
        "source": {
            "runtime": "fc",
            "template_id": "seed"
        }
    }))
    .unwrap();
    let staging_dir = tmp.path().join(".restore");
    let snapshot_dir = staging_dir.join("snapshot");
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    let metadata = serde_json::to_vec(&meta).unwrap();
    let metadata_path = snapshot_dir.join("snapshot.json");
    std::fs::write(&metadata_path, &metadata).unwrap();
    let config = SnapshotUploadConfig::from_uri(&storage_uri).unwrap();
    write_test_replica_provenance(
        &metadata_path,
        sandbox_id,
        &config,
        SnapshotArtifact::Metadata,
    );
    let mut staged = RestoreMetadataStaged {
        sandbox_dir: staging_dir,
        snapshot_dir,
        instance_dir: tmp.path().join(".restore/instance"),
        config,
        storage_uri: storage_uri.clone(),
        meta,
        codec: RestoreCodec::Full,
        transfer_scope_id: Some(pplx_space_snapshot_model::TransferScopeId::new()),
        credential_subject_id: sandbox_id.to_string(),
        filesystem_scope_id: None,
        in_place_runtime_staging_root: None,
    };
    let canonical_dir = tmp.path().join(&sandbox_id_string);

    publish_remote_restore_metadata_to(&mut staged, sandbox_id, canonical_dir.clone()).unwrap();
    let wrong_storage_uri = build_storage_uri_for_tests(
        &sandbox_id_string,
        "019253ab-cdef-7000-8123-000000000002",
        "test-bucket",
        "us-east-1",
        "",
    );
    let error = recover_published_remote_restore_at(
        &canonical_dir,
        sandbox_id,
        &wrong_storage_uri.parse().unwrap(),
        None,
    )
    .unwrap_err();
    assert!(matches!(error, RestoreError::CanonicalRootConflict { .. }));
    assert!(canonical_dir.join("snapshot/snapshot.json").is_file());
    assert_eq!(
        published_remote_restore_source_at(&canonical_dir, sandbox_id)
            .unwrap()
            .unwrap()
            .as_wire(),
        storage_uri,
        "reclamation must fence against the exact source that owns the root"
    );
    let error = recover_published_remote_restore_at(
        &canonical_dir,
        sandbox_id,
        &storage_uri.parse().unwrap(),
        None,
    )
    .unwrap_err();
    assert!(matches!(error, RestoreError::CanonicalRootConflict { .. }));

    let config = SnapshotUploadConfig::from_uri(&storage_uri).unwrap();
    for (artifact, local_name) in full_codec_artifacts(true) {
        let path = canonical_dir.join("snapshot").join(local_name);
        std::fs::write(&path, artifact.file_name()).unwrap();
        write_test_replica_provenance(&path, sandbox_id, &config, artifact);
    }
    let instance_dir = canonical_dir.join("instance");
    std::fs::create_dir_all(&instance_dir).unwrap();
    std::fs::write(instance_dir.join("rootfs.ext4"), b"rootfs").unwrap();

    let recovered = recover_published_remote_restore_at(
        &canonical_dir,
        sandbox_id,
        &storage_uri.parse().unwrap(),
        None,
    )
    .unwrap()
    .expect("a complete published restore must retain recoverable ownership");

    assert_eq!(recovered.storage_uri, storage_uri);
    assert_eq!(recovered.meta.sandbox_id, sandbox_id_string);
}

#[test]
fn complete_encrypted_published_restore_is_recoverable_without_plaintext_rootfs() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new();
    let storage_uri = build_storage_uri_for_tests(
        &sandbox_id.to_string(),
        "019253ab-cdef-7000-8123-000000000004",
        "test-bucket",
        "us-east-1",
        "",
    );
    let config = SnapshotUploadConfig::from_uri(&storage_uri).unwrap();
    let canonical_dir = tmp.path().join(sandbox_id.to_string());
    let snapshot_dir = canonical_dir.join("snapshot");
    std::fs::create_dir_all(&snapshot_dir).unwrap();

    let mut meta = disk_artifact_meta(sandbox_id);
    meta.encrypted = true;
    let metadata_path = snapshot_dir.join("snapshot.json");
    std::fs::write(&metadata_path, serde_json::to_vec(&meta).unwrap()).unwrap();
    write_test_replica_provenance(
        &metadata_path,
        sandbox_id,
        &config,
        SnapshotArtifact::Metadata,
    );
    for artifact in crate::snapshot_upload::encrypted_vm_artifacts() {
        let path = snapshot_dir.join(artifact.local_name);
        std::fs::write(&path, artifact.kind.file_name()).unwrap();
        write_test_replica_provenance(&path, sandbox_id, &config, artifact.kind);
    }

    let recovered = recover_published_remote_restore_at(
        &canonical_dir,
        sandbox_id,
        &storage_uri.parse().unwrap(),
        None,
    )
    .expect("a complete encrypted publication must not conflict")
    .expect("a complete encrypted publication must retain recoverable ownership");

    assert!(recovered.meta.encrypted);
    assert!(!canonical_dir.join("instance/rootfs.ext4").exists());
}

#[cfg(target_os = "linux")]
#[test]
fn canonical_restore_exchange_publishes_replacement_and_scopes_the_old_root() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new();
    let old_storage_uri = build_storage_uri_for_tests(
        &sandbox_id.to_string(),
        "019253ab-cdef-7000-8123-000000000008",
        "test-bucket",
        "us-east-1",
        "",
    );
    let replacement_storage_uri = build_storage_uri_for_tests(
        &sandbox_id.to_string(),
        "019253ab-cdef-7000-8123-000000000009",
        "test-bucket",
        "us-east-1",
        "",
    );
    let staging_dir = tmp.path().join(".restore-scope");
    let canonical_dir = tmp.path().join(sandbox_id.to_string());
    std::fs::create_dir_all(staging_dir.join("instance")).unwrap();
    let meta = write_test_published_metadata(
        &staging_dir,
        sandbox_id,
        sandbox_id,
        &replacement_storage_uri,
    );
    write_test_published_metadata(&canonical_dir, sandbox_id, sandbox_id, &old_storage_uri);
    std::fs::write(staging_dir.join("replacement"), b"source-b").unwrap();
    std::fs::write(canonical_dir.join("remnant"), b"source-a").unwrap();
    let transfer_scope_id = pplx_space_snapshot_model::TransferScopeId::new();
    let execution_generation = pplx_space_sandbox_model::ExecutionGeneration::new(7).unwrap();
    let attempt_a = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        uuid::Uuid::parse_str("019c0000-0000-7000-8000-000000000001").unwrap(),
    );
    let activation_attempt_id = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        uuid::Uuid::parse_str("019c0000-0000-7000-8000-000000000002").unwrap(),
    );
    let attempt_c = pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(
        uuid::Uuid::parse_str("019c0000-0000-7000-8000-000000000003").unwrap(),
    );
    let mut staged = RestoreMetadataStaged {
        sandbox_dir: staging_dir.clone(),
        snapshot_dir: staging_dir.join("snapshot"),
        instance_dir: staging_dir.join("instance"),
        config: SnapshotUploadConfig::from_uri(&replacement_storage_uri).unwrap(),
        storage_uri: replacement_storage_uri.clone(),
        meta,
        codec: RestoreCodec::Full,
        transfer_scope_id: Some(transfer_scope_id),
        credential_subject_id: sandbox_id.to_string(),
        filesystem_scope_id: None,
        in_place_runtime_staging_root: None,
    };

    write_canonical_restore_exchange_receipt(
        &staged.sandbox_dir,
        sandbox_id,
        transfer_scope_id,
        execution_generation,
        activation_attempt_id,
        &old_storage_uri.parse().unwrap(),
        &replacement_storage_uri.parse().unwrap(),
    )
    .unwrap();

    exchange_remote_restore_metadata_to(&mut staged, sandbox_id, canonical_dir.clone()).unwrap();

    assert_eq!(staged.sandbox_dir, canonical_dir);
    assert!(staged.sandbox_dir.join("replacement").is_file());
    assert!(!staged.sandbox_dir.join("remnant").exists());
    assert!(
        staging_dir.join("remnant").is_file(),
        "the old root must move under the existing durable transfer scope"
    );
    assert_eq!(
        canonical_restore_exchange_old_source_at(
            &staged.sandbox_dir,
            sandbox_id,
            transfer_scope_id,
            execution_generation,
            activation_attempt_id,
            &replacement_storage_uri.parse().unwrap(),
        )
        .unwrap()
        .unwrap()
        .as_wire(),
        old_storage_uri
    );
    assert!(
        canonical_restore_exchange_old_source_at(
            &staged.sandbox_dir,
            sandbox_id,
            transfer_scope_id,
            execution_generation,
            attempt_c,
            &replacement_storage_uri.parse().unwrap(),
        )
        .is_ok(),
        "a strictly newer cleanup owner must be able to use the immutable exchange receipt"
    );
    assert!(
        canonical_restore_exchange_old_source_at(
            &staged.sandbox_dir,
            sandbox_id,
            transfer_scope_id,
            execution_generation,
            attempt_a,
            &replacement_storage_uri.parse().unwrap(),
        )
        .is_err(),
        "a delayed predecessor must not use a successor's exchange receipt"
    );
    assert_eq!(
        reclaimable_published_remote_restore_source_at(&staging_dir, sandbox_id)
            .unwrap()
            .unwrap()
            .as_wire(),
        old_storage_uri,
        "post-exchange cleanup must revalidate the exact old source"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn same_source_exchange_receipt_recovers_cleanup_after_commit_gap() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new();
    let storage_uri = build_storage_uri_for_tests(
        &sandbox_id.to_string(),
        "019253ab-cdef-7000-8123-00000000000b",
        "test-bucket",
        "us-east-1",
        "",
    );
    let config = SnapshotUploadConfig::from_uri(&storage_uri).unwrap();
    let staging_dir = tmp.path().join(".restore-scope");
    let canonical_dir = tmp.path().join(sandbox_id.to_string());
    std::fs::create_dir_all(staging_dir.join("instance")).unwrap();
    let meta = write_test_published_metadata(&staging_dir, sandbox_id, sandbox_id, &storage_uri);
    for (artifact, local_name) in full_codec_artifacts(true) {
        let path = staging_dir.join("snapshot").join(local_name);
        std::fs::write(&path, artifact.file_name()).unwrap();
        write_test_replica_provenance(&path, sandbox_id, &config, artifact);
    }
    std::fs::write(staging_dir.join("instance/rootfs.ext4"), b"rootfs").unwrap();

    write_test_published_metadata(&canonical_dir, sandbox_id, sandbox_id, &storage_uri);
    std::fs::write(canonical_dir.join("partial"), b"old incomplete root").unwrap();

    let transfer_scope_id = pplx_space_snapshot_model::TransferScopeId::new();
    let execution_generation = pplx_space_sandbox_model::ExecutionGeneration::new(7).unwrap();
    let activation_attempt_id = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
    let parsed_storage_uri = storage_uri.parse().unwrap();
    let mut staged = RestoreMetadataStaged {
        sandbox_dir: staging_dir.clone(),
        snapshot_dir: staging_dir.join("snapshot"),
        instance_dir: staging_dir.join("instance"),
        config,
        storage_uri: storage_uri.clone(),
        meta,
        codec: RestoreCodec::Full,
        transfer_scope_id: Some(transfer_scope_id),
        credential_subject_id: sandbox_id.to_string(),
        filesystem_scope_id: None,
        in_place_runtime_staging_root: None,
    };
    write_canonical_restore_exchange_receipt(
        &staged.sandbox_dir,
        sandbox_id,
        transfer_scope_id,
        execution_generation,
        activation_attempt_id,
        &parsed_storage_uri,
        &parsed_storage_uri,
    )
    .unwrap();
    exchange_remote_restore_metadata_to(&mut staged, sandbox_id, canonical_dir.clone()).unwrap();

    recover_published_remote_restore_at(&canonical_dir, sandbox_id, &parsed_storage_uri, None)
        .unwrap()
        .expect("the complete replacement must be recoverable after restart");
    let old_source = canonical_restore_exchange_old_source_at(
        &canonical_dir,
        sandbox_id,
        transfer_scope_id,
        execution_generation,
        activation_attempt_id,
        &parsed_storage_uri,
    )
    .expect("the same-source receipt must authorize scoped cleanup")
    .expect("the exchange receipt must identify the old root");
    assert_eq!(old_source, parsed_storage_uri);
    assert_eq!(
        reclaimable_published_remote_restore_source_at(&staging_dir, sandbox_id)
            .unwrap()
            .unwrap(),
        parsed_storage_uri,
        "cleanup must still validate the old root's verified provenance"
    );

    std::fs::remove_dir_all(&staging_dir).unwrap();
    assert!(!staging_dir.exists());
    assert!(
        recover_published_remote_restore_at(&canonical_dir, sandbox_id, &parsed_storage_uri, None,)
            .unwrap()
            .is_some(),
        "scoped cleanup must leave the complete canonical replacement recoverable"
    );
}

#[test]
fn published_restore_source_rejects_mismatched_snapshot_identity() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new();
    let storage_uri = build_storage_uri_for_tests(
        &sandbox_id.to_string(),
        "019253ab-cdef-7000-8123-00000000000a",
        "test-bucket",
        "us-east-1",
        "",
    );
    write_test_published_metadata(tmp.path(), sandbox_id, SandboxId::new(), &storage_uri);

    assert!(matches!(
        reclaimable_published_remote_restore_source_at(tmp.path(), sandbox_id),
        Err(RestoreError::SnapshotIdentityMismatch { .. })
    ));
}

#[test]
fn published_restore_as_new_requires_complete_artifacts() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new();
    let source_sandbox_id = SandboxId::new();
    let storage_uri = build_storage_uri_for_tests(
        &source_sandbox_id.to_string(),
        "019253ab-cdef-7000-8123-000000000003",
        "test-bucket",
        "us-east-1",
        "",
    );
    let mut meta = disk_artifact_meta(source_sandbox_id);
    let canonical_dir = tmp.path().join(sandbox_id.to_string());
    let snapshot_dir = canonical_dir.join("snapshot");
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    let metadata = serde_json::to_vec(&meta).unwrap();
    let metadata_path = snapshot_dir.join("snapshot.json");
    std::fs::write(&metadata_path, &metadata).unwrap();
    let config = SnapshotUploadConfig::from_uri(&storage_uri).unwrap();
    write_test_replica_provenance(
        &metadata_path,
        sandbox_id,
        &config,
        SnapshotArtifact::Metadata,
    );

    let recovered = recover_published_remote_restore_at(
        &canonical_dir,
        sandbox_id,
        &storage_uri.parse().unwrap(),
        Some((source_sandbox_id, ArtifactKind::Disk)),
    )
    .unwrap();

    assert!(
        recovered.is_none(),
        "partial restore-as-new publication must be rematerialized"
    );

    meta.sandbox_id = sandbox_id.to_string();
    std::fs::write(&metadata_path, serde_json::to_vec(&meta).unwrap()).unwrap();
    let recovered = recover_published_remote_restore_at(
        &canonical_dir,
        sandbox_id,
        &storage_uri.parse().unwrap(),
        Some((source_sandbox_id, ArtifactKind::Disk)),
    )
    .unwrap();

    assert!(recovered.is_none());

    let instance_dir = canonical_dir.join("instance");
    std::fs::create_dir_all(&instance_dir).unwrap();
    let rootfs_path = snapshot_dir.join("rootfs.ext4");
    std::fs::write(&rootfs_path, b"rootfs").unwrap();
    std::fs::write(instance_dir.join("rootfs.ext4"), b"rootfs").unwrap();
    write_test_replica_provenance(&rootfs_path, sandbox_id, &config, SnapshotArtifact::Rootfs);

    let recovered = recover_published_remote_restore_at(
        &canonical_dir,
        sandbox_id,
        &storage_uri.parse().unwrap(),
        Some((source_sandbox_id, ArtifactKind::Disk)),
    )
    .unwrap();

    assert!(recovered.is_some());
}

#[test]
fn pull_replacement_commits_new_bytes_over_existing_artifact() {
    let tmp = tempfile::tempdir().unwrap();
    let local_path = tmp.path().join("memory");
    std::fs::write(&local_path, b"stale").unwrap();
    let mut replacement =
        PullReplacementGuard::for_existing(&local_path, "s3://bucket/sbx/snap-1/memfile");
    let download_path = replacement.download_path(&local_path);
    std::fs::write(&download_path, b"newer").unwrap();

    replacement.commit(&local_path).unwrap();

    assert_eq!(std::fs::read(&local_path).unwrap(), b"newer");
    assert!(!download_path.exists());
}

#[test]
fn pull_replacement_keeps_uncommitted_download_for_reuse_on_drop() {
    // An uncommitted temp is a same-bytes cache entry keyed by the
    // source URI: the next attempt for the same URI commits it via
    // vol-mgr's skip-present path instead of re-downloading. Only
    // the sweep removes temps, and only for superseded URIs.
    let tmp = tempfile::tempdir().unwrap();
    let local_path = tmp.path().join("memory");
    std::fs::write(&local_path, b"stale").unwrap();
    let download_path = {
        let replacement =
            PullReplacementGuard::for_existing(&local_path, "s3://bucket/sbx/snap-1/memfile");
        let download_path = replacement.download_path(&local_path);
        std::fs::write(&download_path, b"newer").unwrap();
        download_path
    };

    assert_eq!(std::fs::read(&local_path).unwrap(), b"stale");
    assert!(
        download_path.exists(),
        "uncommitted temp must survive for the next attempt to reuse"
    );
}

#[test]
fn pull_replacement_temp_name_is_deterministic_per_source_uri() {
    // Determinism is the dedup linkage: vol-mgr's transfer dedup
    // key includes local_path, so identical (artifact, source URI)
    // attempts collapse onto one in-flight download — and a
    // completed temp is found at the same path on retry.
    let local_path = Path::new("/a/snapshot/memory");
    let uri_a = "s3://bucket/sbx/snap-1/memfile";
    let uri_b = "s3://bucket/sbx/snap-2/memfile";
    let attempt_one = PullReplacementGuard::for_existing(local_path, uri_a);
    let attempt_two = PullReplacementGuard::for_existing(local_path, uri_a);
    let other_generation = PullReplacementGuard::for_existing(local_path, uri_b);

    assert_eq!(
        attempt_one.download_path(local_path),
        attempt_two.download_path(local_path),
        "same source URI must map to the same temp across attempts"
    );
    assert_ne!(
        attempt_one.download_path(local_path),
        other_generation.download_path(local_path),
        "a different snapshot generation must get its own temp"
    );
    // The name keeps the `.{name}.restore-<uuid>` shape existing
    // residue tooling (cache-usage classifier, reclaim script
    // globs) matches on.
    let spare = attempt_one.spare_basename().unwrap();
    let suffix = spare.strip_prefix(".memory.restore-").unwrap();
    // Golden value: pins both the derivation (uuidv5 of the URI)
    // and the frozen namespace const — accidentally changing either
    // would silently orphan every cached temp in the fleet.
    assert_eq!(suffix, "87b38d7b-7989-5e06-b307-870aebfb8ee5");
    // Strict shape, not just parseable: downstream residue tooling
    // matches hyphenated lowercase hex of exactly this layout.
    assert_eq!(suffix.len(), 36, "hyphenated uuid length: {suffix}");
    assert!(
        suffix.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit() && !b.is_ascii_uppercase(),
        }),
        "lowercase hyphenated hex shape: {suffix}"
    );
}

#[test]
fn sweep_removes_only_superseded_temps_of_this_artifact() {
    let tmp = tempfile::tempdir().unwrap();
    let local_path = tmp.path().join("memory");
    std::fs::write(&local_path, b"current").unwrap();
    let superseded = tmp
        .path()
        .join(".memory.restore-019eb9b6-8492-75b1-b089-935a68444ddf");
    let superseded_dec = tmp
        .path()
        .join(".memory.restore-019eba94-fb5a-73e0-98cd-7f82fe3f70d9.dec.tmp");
    // vol-mgr streams downloads into `{dest}.partial` before the
    // rename, so leaked temps exist in this third form too.
    let superseded_partial = tmp
        .path()
        .join(".memory.restore-019eba97-0c4a-7f63-a060-e5c4c3dd65a5.partial");
    let superseded_provenance = verified_replica_provenance_path(&superseded);
    let other_artifact = tmp
        .path()
        .join(".vmstate.restore-019eb9f8-a373-7a62-8791-d8f79ad11111");
    for path in [
        &superseded,
        &superseded_dec,
        &superseded_partial,
        &superseded_provenance,
        &other_artifact,
    ] {
        std::fs::write(path, b"leaked").unwrap();
    }

    sweep_stale_pull_replacements("sbx-test", &local_path, None);

    assert!(local_path.exists(), "the real artifact must survive");
    assert!(!superseded.exists());
    assert!(!superseded_dec.exists());
    assert!(!superseded_partial.exists());
    assert!(!superseded_provenance.exists());
    assert!(
        other_artifact.exists(),
        "temps of other artifacts must not be touched by this artifact's sweep"
    );
}

#[test]
fn sweep_spares_the_current_source_uris_temp_and_derivatives() {
    // The current generation's temp may be a finished download the
    // attempt is about to commit, or the working file of the
    // in-flight job it deduped onto — including the `.partial` /
    // `.dec.tmp` stages vol-mgr is still writing.
    let tmp = tempfile::tempdir().unwrap();
    let local_path = tmp.path().join("memory");
    std::fs::write(&local_path, b"current").unwrap();
    let guard = PullReplacementGuard::for_existing(&local_path, "s3://bucket/sbx/snap-2/memfile");
    let spare = guard.spare_basename().unwrap();
    let current = tmp.path().join(&spare);
    let current_partial = tmp.path().join(format!("{spare}.partial"));
    let current_dec = tmp.path().join(format!("{spare}.dec.tmp"));
    let current_provenance = verified_replica_provenance_path(&current);
    let superseded = tmp
        .path()
        .join(".memory.restore-019eb9b6-8492-75b1-b089-935a68444ddf");
    for path in [
        &current,
        &current_partial,
        &current_dec,
        &current_provenance,
        &superseded,
    ] {
        std::fs::write(path, b"x").unwrap();
    }

    sweep_stale_pull_replacements("sbx-test", &local_path, Some(&spare));

    assert!(current.exists(), "current-generation temp must be spared");
    assert!(
        current_partial.exists(),
        ".partial derivative must be spared"
    );
    assert!(current_dec.exists(), ".dec.tmp derivative must be spared");
    assert!(
        current_provenance.exists(),
        "verified replica provenance must be spared with its temp"
    );
    assert!(
        !superseded.exists(),
        "superseded-generation temp must be removed"
    );
}

#[test]
fn missing_artifact_adopts_completed_same_uri_temp() {
    // A prior attempt finished the download but was abandoned
    // before commit, and the artifact itself is gone (e.g. a
    // partially-wiped dir): the rename adopts the finished bytes
    // and the follow-up vol-mgr pull validates them via
    // skip-present instead of re-downloading.
    let tmp = tempfile::tempdir().unwrap();
    let local_path = tmp.path().join("memory");
    let uri = "s3://bucket/sbx/snap-1/memfile";
    let temp = PullReplacementGuard::for_existing(&local_path, uri).download_path(&local_path);
    std::fs::write(&temp, b"downloaded").unwrap();

    adopt_completed_replacement_temp("sbx-test", &local_path, uri);

    assert_eq!(std::fs::read(&local_path).unwrap(), b"downloaded");
    assert!(!temp.exists(), "temp must be renamed, not copied");
}

#[test]
fn completed_temp_adoption_moves_verified_replica_provenance() {
    let tmp = tempfile::tempdir().unwrap();
    let local_path = tmp.path().join("memory");
    let uri = "s3://bucket/sbx/snap-1/memfile";
    let temp = PullReplacementGuard::for_existing(&local_path, uri).download_path(&local_path);
    let temp_provenance = verified_replica_provenance_path(&temp);
    let local_provenance = verified_replica_provenance_path(&local_path);
    std::fs::write(&temp, b"downloaded").unwrap();
    std::fs::write(&temp_provenance, b"verified-replica").unwrap();

    let adopted = adopt_completed_replacement_temp("sbx-test", &local_path, uri);

    assert!(adopted);
    assert_eq!(std::fs::read(&local_path).unwrap(), b"downloaded");
    assert_eq!(
        std::fs::read(&local_provenance).unwrap(),
        b"verified-replica"
    );
    assert!(!temp.exists());
    assert!(!temp_provenance.exists());
}

#[tokio::test]
async fn admission_rejection_preserves_completed_restore_work_for_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_dir = tmp.path().join("sbx");
    let snapshot_dir = sandbox_dir.join("snapshot");
    std::fs::create_dir_all(&snapshot_dir).unwrap();
    let local_path = snapshot_dir.join("memory");
    std::fs::write(&local_path, b"downloaded").unwrap();
    std::fs::write(
        verified_replica_provenance_path(&local_path),
        b"verified-replica",
    )
    .unwrap();
    let storage_uri = build_storage_uri_for_tests(
        "019e31d9-79a6-7132-b90f-007f1c62ddea",
        "019253ab-cdef-7000-8123-000000000001",
        "test-bucket",
        "us-east-1",
        "",
    );
    let stage = RestoreMetadataStaged {
        sandbox_dir: sandbox_dir.clone(),
        snapshot_dir,
        instance_dir: sandbox_dir.join("instance"),
        config: SnapshotUploadConfig::from_uri(&storage_uri).unwrap(),
        storage_uri,
        meta: meta_with_diff_format(None),
        codec: RestoreCodec::Full,
        transfer_scope_id: None,
        credential_subject_id: "019e31d9-79a6-7132-b90f-007f1c62ddea".to_string(),
        filesystem_scope_id: None,
        in_place_runtime_staging_root: None,
    };
    let error = RestoreError::AdmissionRejected(tonic::Status::resource_exhausted(
        "pull admission limit reached",
    ));

    let target = pplx_space_node_mgr_client::execution_fence::InstanceTarget::Execution(
        pplx_space_node_mgr_client::execution_fence::ExecutionFence::new(
            pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
            None,
        ),
    );
    handle_restore_stage_failure(
        &stage,
        target,
        &error,
        &crate::node_manager_transport::fake::unbound_in_absent_dir(),
    )
    .await;

    assert!(
        sandbox_dir.exists(),
        "admission backpressure must not erase completed restore work"
    );
    let s3_uri = restore_artifact_uri(&stage.config, SnapshotArtifact::Memory.file_name());
    let retry_path =
        PullReplacementGuard::for_existing(&local_path, &s3_uri).download_path(&local_path);
    assert!(!local_path.exists());
    assert!(retry_path.exists());
    assert!(verified_replica_provenance_path(&retry_path).exists());

    let adopted = adopt_completed_replacement_temp("sbx", &local_path, &s3_uri);

    assert!(adopted);
    assert_eq!(std::fs::read(&local_path).unwrap(), b"downloaded");
    assert_eq!(
        std::fs::read(verified_replica_provenance_path(&local_path)).unwrap(),
        b"verified-replica"
    );
}

#[test]
fn adopted_artifact_is_validated_in_place_not_via_a_fresh_temp() {
    // Review-pointed bug: adoption renamed the temp into place, but
    // the pull still targeted the (now missing) temp path — so
    // vol-mgr's skip-present validated the wrong path, re-downloaded
    // the full artifact, and the commit discarded the adopted
    // bytes. After adoption the pull must land on the canonical
    // path itself, where skip-present (S3 HEAD + zstd-magic check)
    // validates the adopted bytes without a transfer.
    let tmp = tempfile::tempdir().unwrap();
    let local_path = tmp.path().join("memory");
    let uri = "s3://bucket/sbx/snap-1/memfile";
    let temp = PullReplacementGuard::for_existing(&local_path, uri).download_path(&local_path);
    std::fs::write(&temp, b"downloaded").unwrap();

    let adopted = adopt_completed_replacement_temp("sbx-test", &local_path, uri);
    assert!(adopted);
    let replacement = replacement_for_pull(&local_path, uri, adopted);

    assert_eq!(
        replacement.download_path(&local_path),
        local_path,
        "after adoption the pull must target the adopted file in place"
    );
}

#[test]
fn adoption_is_a_noop_without_a_matching_temp_or_with_artifact_present() {
    let tmp = tempfile::tempdir().unwrap();
    let local_path = tmp.path().join("memory");
    let uri = "s3://bucket/sbx/snap-1/memfile";

    // No temp, no artifact: nothing materializes.
    adopt_completed_replacement_temp("sbx-test", &local_path, uri);
    assert!(!local_path.exists());

    // Artifact present: an existing temp is left for the normal
    // replacement flow (commit by rename after validation).
    std::fs::write(&local_path, b"current").unwrap();
    let temp = PullReplacementGuard::for_existing(&local_path, uri).download_path(&local_path);
    std::fs::write(&temp, b"newer").unwrap();
    adopt_completed_replacement_temp("sbx-test", &local_path, uri);
    assert_eq!(std::fs::read(&local_path).unwrap(), b"current");
    assert!(temp.exists());
}

#[test]
fn sweep_is_a_noop_when_parent_dir_is_missing() {
    // First pull into a fresh snapshot dir: nothing to sweep, no panic.
    sweep_stale_pull_replacements(
        "sbx-test",
        Path::new("/nonexistent-space-sweep-test/snapshot/memory"),
        None,
    );
}

#[test]
fn sandbox_cache_dir_guard_wipes_dir_when_armed_at_drop() {
    // Models the inter-phase failure window in run_cross_node_restore:
    // phase 1 has returned Ok(staged), the dir exists on disk, but a
    // ? on `SandboxId::from_str` / `restored_snapshot_sandbox_fields`
    // / `insert_sandbox` short-circuits before the guard is disarmed.
    // The Drop must wipe the dir so the periodic reconciler doesn't
    // adopt it as a state=Failed orphan.
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_dir = tmp.path().join("019e31d9-79a6-7132-b90f-007f1c62ddea");
    std::fs::create_dir_all(sandbox_dir.join("snapshot")).unwrap();
    std::fs::create_dir_all(sandbox_dir.join("snapshots")).unwrap();
    std::fs::write(sandbox_dir.join("snapshot/snapshot.json"), b"{}").unwrap();

    {
        let _guard = SandboxCacheDirGuard::for_restore_staging(&sandbox_dir, None);
        assert!(sandbox_dir.exists());
    }

    assert!(
        !sandbox_dir.exists(),
        "armed guard must wipe the sandbox cache root on Drop",
    );
}

#[test]
fn sandbox_cache_dir_guard_leaves_dir_when_disarmed() {
    // Happy path: the row insert succeeded, the guard is disarmed,
    // Drop must NOT wipe the dir (phase 2 needs to read from it).
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_dir = tmp.path().join("019e31d9-79a6-7132-b90f-007f1c62ddea");
    std::fs::create_dir_all(&sandbox_dir).unwrap();
    std::fs::write(sandbox_dir.join("marker"), b"keep").unwrap();

    {
        let mut guard = SandboxCacheDirGuard::for_restore_staging(&sandbox_dir, None);
        guard.disarm();
    }

    assert!(
        sandbox_dir.exists(),
        "disarmed guard must NOT wipe the sandbox cache root",
    );
    assert!(sandbox_dir.join("marker").exists());
}

#[test]
fn sandbox_cache_dir_guard_defers_scoped_staging_cleanup() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_dir = tmp.path().join(".sandbox.restore-scope");
    std::fs::create_dir_all(&sandbox_dir).unwrap();
    std::fs::write(sandbox_dir.join("marker"), b"keep").unwrap();

    {
        let _guard = SandboxCacheDirGuard::for_restore_staging(
            &sandbox_dir,
            Some(pplx_space_snapshot_model::TransferScopeId::new()),
        );
    }

    assert!(sandbox_dir.join("marker").exists());
}

#[test]
fn metadata_admission_rejection_keeps_attributed_restore_files() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_dir = tmp.path().join("019e31d9-79a6-7132-b90f-007f1c62ddea");
    let preserved = sandbox_dir.join("snapshot/.memory.restore-preserved");
    std::fs::create_dir_all(preserved.parent().unwrap()).unwrap();
    std::fs::write(&preserved, b"downloaded").unwrap();

    {
        let mut guard = SandboxCacheDirGuard::for_restore_staging(&sandbox_dir, None);
        let result = preserve_attributed_metadata_retry(
            &mut guard,
            true,
            Err(RestoreError::AdmissionRejected(
                tonic::Status::resource_exhausted("metadata pool full"),
            )),
        );
        assert!(matches!(result, Err(RestoreError::AdmissionRejected(_))));
    }

    assert!(
        preserved.exists(),
        "an existing Restoring row attributes the retry files, so metadata backpressure must not delete them"
    );
}

#[tokio::test]
async fn cleanup_partial_restore_artifacts_requires_acknowledgement() {
    let tmp = tempfile::tempdir().unwrap();
    let sandbox_id = "019e31d9-79a6-7132-b90f-007f1c62ddea";
    let sandbox_dir = tmp.path().join(sandbox_id);
    let snapshot_dir = sandbox_dir.join("snapshot");
    let instance_dir = sandbox_dir.join("instance");
    let snapshots_dir = sandbox_dir.join("snapshots");
    for d in [&snapshot_dir, &instance_dir, &snapshots_dir] {
        std::fs::create_dir_all(d).unwrap();
    }
    std::fs::write(snapshot_dir.join("snapshot.json"), b"{}").unwrap();

    use crate::btrfs_via_nodemgr::BtrfsViaNodemgrError;
    for error in [
        BtrfsViaNodemgrError::Connect("no socket".to_string()),
        BtrfsViaNodemgrError::Rpc {
            rpc: "BtrfsDeleteSandboxInstance",
            status: tonic::Status::unavailable("receive still owns the target"),
        },
        BtrfsViaNodemgrError::Rpc {
            rpc: "BtrfsDeleteSandboxInstance",
            status: tonic::Status::internal("subvolume deletion failed"),
        },
    ] {
        cleanup_partial_restore_artifacts_with(
            &sandbox_dir,
            sandbox_id,
            None,
            std::future::ready(Err(error)),
        )
        .await;
        assert!(snapshot_dir.join("snapshot.json").exists());
        assert!(instance_dir.exists());
        assert!(snapshots_dir.exists());
    }
    // Dropping a waiter before acknowledgement cannot permit removal either.
    {
        use futures_util::FutureExt;
        let cleanup = cleanup_partial_restore_artifacts_with(
            &sandbox_dir,
            sandbox_id,
            None,
            std::future::pending(),
        );
        assert!(cleanup.now_or_never().is_none());
        assert!(snapshot_dir.join("snapshot.json").exists());
    }
    cleanup_partial_restore_artifacts_with(
        &sandbox_dir,
        sandbox_id,
        Some(sandbox_id.parse().unwrap()),
        async { panic!("scope cleanup must wait for the durable owner's transfer cancellation") },
    )
    .await;
    assert!(instance_dir.exists());
    assert!(snapshot_dir.join("snapshot.json").exists());
    let retained = snapshots_dir.join("d-1m-retained");
    std::fs::create_dir(&retained).unwrap();
    std::fs::write(retained.join("rootfs.ext4"), b"retained disk snapshot").unwrap();
    // Acknowledgement covers only the requested artifacts, not every file
    // under the sandbox root. A retry must not erase unrelated snapshots.
    for _ in 0..2 {
        cleanup_partial_restore_artifacts_with(
            &sandbox_dir,
            sandbox_id,
            None,
            std::future::ready(Ok(())),
        )
        .await;
        assert_eq!(
            std::fs::read(retained.join("rootfs.ext4")).unwrap(),
            b"retained disk snapshot"
        );
    }
}

#[test]
fn restore_key_round_trips_with_cluster_prefix() {
    let sandbox_id = "019e31d9-79a6-7132-b90f-007f1c62ddea";
    let snapshot_id = "019253ab-cdef-7000-8123-000000000001";
    let storage_uri = build_storage_uri_for_tests(
        sandbox_id,
        snapshot_id,
        "test-bucket",
        "us-east-1",
        "clusters/abc",
    );
    for artifact in [
        SnapshotArtifact::VmState,
        SnapshotArtifact::Memory,
        SnapshotArtifact::Rootfs,
        SnapshotArtifact::Metadata,
    ] {
        let key = restore_key_for(&storage_uri, artifact);
        let expected = format!(
            "clusters/abc/{}",
            upload_key_for(sandbox_id, snapshot_id, artifact),
        );
        assert_eq!(key, expected, "{artifact:?}");
    }
}

fn staging_err(msg: &str) -> RestoreError {
    RestoreError::Other(msg.to_string())
}

#[tokio::test(start_paused = true)]
async fn btrfs_staging_receives_as_soon_as_its_inputs_are_ready() {
    // The memory download is not an input to filesystem reconstruction. Both
    // must finish before staging returns, including when receive is slower.
    for (template_ms, rootfs_ms, memory_ms, receive_ms, expected_ms) in [
        (10, 20, Some(100), 30, 100),
        (40, 20, Some(100), 80, 120),
        (10, 20, None, 30, 50),
    ] {
        let started = tokio::time::Instant::now();
        let transfer = |ms| -> BoxFuture<'_, Result<(), RestoreError>> {
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                Ok(())
            })
        };
        let receive = Box::pin(async move {
            assert_eq!(
                started.elapsed(),
                Duration::from_millis(template_ms.max(rootfs_ms)),
                "receive must wait only for its template and rootfs stream"
            );
            tokio::time::sleep(Duration::from_millis(receive_ms)).await;
            Ok(())
        });
        run_btrfs_staging(
            transfer(template_ms),
            vec![transfer(rootfs_ms)],
            memory_ms.into_iter().map(transfer).collect(),
            |()| Box::pin(async { Ok(()) }),
            receive,
        )
        .await
        .unwrap();
        assert_eq!(started.elapsed(), Duration::from_millis(expected_ms));
    }
}

#[tokio::test(start_paused = true)]
async fn btrfs_staging_joins_failures_before_cleanup_and_preserves_error_order() {
    use std::sync::atomic::{AtomicU8, Ordering};

    // Bits name template (1), rootfs (2), runtime download (4), receive (8),
    // and ensure_parent (16) failures. Combined failures pin the existing
    // diagnostic/cleanup precedence (ensure_parent keeps template precedence).
    for (failures, expected) in [
        (0, None),
        (1, Some("template")),
        (2, Some("rootfs")),
        (4, Some("runtime")),
        (8, Some("receive")),
        (16, Some("ensure_parent")),
        (7, Some("template")),
        (6, Some("runtime")),
        (12, Some("runtime")),
        (20, Some("ensure_parent")),
    ] {
        let completed = AtomicU8::new(0);
        let stage = |bit, name, ms| -> BoxFuture<'_, Result<(), RestoreError>> {
            let completed = &completed;
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                completed.fetch_or(bit, Ordering::Relaxed);
                if failures & bit != 0 {
                    Err(staging_err(name))
                } else {
                    Ok(())
                }
            })
        };
        let result = run_btrfs_staging(
            stage(1, "template", 10),
            vec![stage(2, "rootfs", 20)],
            vec![stage(4, "runtime", 100)],
            |()| stage(16, "ensure_parent", 15),
            stage(8, "receive", 30),
        )
        .await;
        let expected_completed = if failures & 3 != 0 {
            7
        } else if failures & 16 != 0 {
            23
        } else {
            31
        };
        assert_eq!(
            completed.load(Ordering::Relaxed),
            expected_completed,
            "every transfer must finish, ensure_parent requires template+rootfs, and receive requires ensure_parent"
        );
        match expected {
            None => result.unwrap(),
            Some(expected) => {
                assert!(result.unwrap_err().to_string().contains(expected));
            }
        }
    }
}

#[tokio::test]
async fn staging_transfers_overlap_template_ensure_with_pulls() {
    // Cross-dependency only satisfiable under concurrency: the template
    // ensure blocks until a pull has started. The pre-parallel ordering
    // (template ensure strictly before any pull) deadlocks here.
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let template: BoxFuture<'_, Result<(), RestoreError>> = Box::pin(async move {
        started_rx
            .await
            .map_err(|_| staging_err("pull never started"))
    });
    let pull: BoxFuture<'_, Result<(), RestoreError>> = Box::pin(async move {
        let _ = started_tx.send(());
        Ok(())
    });
    tokio::time::timeout(
        Duration::from_secs(5),
        run_staging_transfers(Some(template), vec![pull]),
    )
    .await
    .expect("template ensure must overlap the artifact pulls, not precede them")
    .expect("staging should succeed");
}

#[tokio::test]
async fn staging_transfers_run_all_pulls_to_completion_despite_failure() {
    // No cancel-on-first-error: a failing sibling must not tear down the
    // other transfers (cancelling mid-pull strands replacement temps and
    // loses the dedupe cooperation retried restores rely on).
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let second_completed = Arc::new(AtomicBool::new(false));
    let third_completed = Arc::new(AtomicBool::new(false));

    let first: BoxFuture<'_, Result<(), RestoreError>> =
        Box::pin(async { Err(staging_err("first pull failed")) });
    let second = {
        let flag = Arc::clone(&second_completed);
        let fut: BoxFuture<'_, Result<(), RestoreError>> = Box::pin(async move {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            flag.store(true, Ordering::SeqCst);
            Ok(())
        });
        fut
    };
    let third = {
        let flag = Arc::clone(&third_completed);
        let fut: BoxFuture<'_, Result<(), RestoreError>> = Box::pin(async move {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            flag.store(true, Ordering::SeqCst);
            Err(staging_err("third pull failed"))
        });
        fut
    };

    let result = run_staging_transfers(None, vec![first, second, third]).await;

    assert!(
        second_completed.load(Ordering::SeqCst),
        "sibling pull was cancelled by an earlier failure"
    );
    assert!(
        third_completed.load(Ordering::SeqCst),
        "sibling pull was cancelled by an earlier failure"
    );
    // First error in submission order wins, not completion order.
    let err = result.expect_err("staging must fail when a pull fails");
    assert!(
        err.to_string().contains("first pull failed"),
        "expected the first submitted pull's error, got: {err}"
    );
}

#[tokio::test]
async fn staging_transfer_errors_prefer_template_ensure() {
    // The template gates the receive/clone step, so its failure is the
    // actionable diagnostic even when a pull also failed.
    let template: BoxFuture<'_, Result<(), RestoreError>> =
        Box::pin(async { Err(staging_err("template ensure failed")) });
    let pull: BoxFuture<'_, Result<(), RestoreError>> =
        Box::pin(async { Err(staging_err("pull failed")) });

    let err = run_staging_transfers(Some(template), vec![pull])
        .await
        .expect_err("staging must fail");
    assert!(
        err.to_string().contains("template ensure failed"),
        "expected the template error to take priority, got: {err}"
    );
}

// ---------------------------------------------------------------------------
// Plan-response resolution
//
// Every rejection branch here decides whether the node acts on a central plan or
// declines and reschedules. They sat behind `connect_from_env` and so had no
// coverage at all; each one now names the field and value it rejected, which is
// the difference between a diagnosable loop and a silent one.
// ---------------------------------------------------------------------------

fn plan_response(
    recovery_id: &str,
    snapshot_id: &str,
    local_artifact_id: &str,
    storage_uri: &str,
    execution_generation: i64,
    reason_code: &str,
    target_state: i32,
) -> pplx_space_node_api_client::proto::GetQuarantineRecoveryPlanResponse {
    pplx_space_node_api_client::proto::GetQuarantineRecoveryPlanResponse {
        recovery_id: recovery_id.to_string(),
        execution_generation,
        reason_code: reason_code.to_string(),
        target_state,
        suspend_snapshot: Some(
            pplx_space_node_api_client::proto::QuarantineRecoverySuspendSnapshot {
                snapshot_id: snapshot_id.to_string(),
                local_artifact_id: local_artifact_id.to_string(),
                storage_uri: storage_uri.to_string(),
                bytes_uploaded: 4096,
            },
        ),
    }
}

fn valid_plan_response() -> pplx_space_node_api_client::proto::GetQuarantineRecoveryPlanResponse {
    plan_response(
        &pplx_space_sandbox_model::SandboxCleanupEpisodeId::new().to_string(),
        &uuid::Uuid::now_v7().to_string(),
        &LocalArtifactId::new().to_string(),
        "s3://snapshots/suspend/sandbox/snap?region=us-east-1",
        7,
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::RestorePrepareFailed.as_str(),
        pplx_space_node_api_client::proto::QuarantineRecoveryTargetState::Suspended as i32,
    )
}

fn malformed_reason(
    response: pplx_space_node_api_client::proto::GetQuarantineRecoveryPlanResponse,
) -> crate::db::QuarantineRecoveryNoProgressReason {
    match resolve_quarantine_recovery_plan_response("sandbox-under-test", response)
        .expect("a malformed plan is a no-progress result, not an error")
    {
        QuarantineRecoveryPlanResolution::NoProgress(reason) => reason,
        QuarantineRecoveryPlanResolution::Available(_) => {
            panic!("expected the plan to be rejected")
        }
    }
}

#[test]
fn a_well_formed_plan_resolves_to_an_actionable_plan() {
    // Control: without this the rejection assertions below could all pass because
    // the parser rejects everything.
    let resolution =
        resolve_quarantine_recovery_plan_response("sandbox-under-test", valid_plan_response())
            .unwrap();
    let QuarantineRecoveryPlanResolution::Available(plan) = resolution else {
        panic!("a well-formed plan must be actionable");
    };
    assert_eq!(plan.execution_generation.get(), 7);
    assert_eq!(
        plan.reason_code,
        pplx_space_sandbox_model::SandboxQuarantineReasonCode::RestorePrepareFailed
    );
}

#[test]
fn every_unusable_plan_field_is_rejected_as_malformed() {
    use crate::db::QuarantineRecoveryNoProgressReason as Reason;

    let mut no_snapshot = valid_plan_response();
    no_snapshot.suspend_snapshot = None;
    assert_eq!(malformed_reason(no_snapshot), Reason::PlanMalformed);

    let mut bad_recovery_id = valid_plan_response();
    bad_recovery_id.recovery_id = "not-a-uuid".to_string();
    assert_eq!(malformed_reason(bad_recovery_id), Reason::PlanMalformed);

    let mut bad_snapshot_id = valid_plan_response();
    bad_snapshot_id
        .suspend_snapshot
        .as_mut()
        .unwrap()
        .snapshot_id = "not-a-uuid".to_string();
    assert_eq!(malformed_reason(bad_snapshot_id), Reason::PlanMalformed);

    let mut bad_artifact_id = valid_plan_response();
    bad_artifact_id
        .suspend_snapshot
        .as_mut()
        .unwrap()
        .local_artifact_id = "not-a-uuid".to_string();
    assert_eq!(malformed_reason(bad_artifact_id), Reason::PlanMalformed);

    // Zero is not a valid execution generation; accepting it would fence a
    // recovery against a generation that cannot exist.
    let mut bad_generation = valid_plan_response();
    bad_generation.execution_generation = 0;
    assert_eq!(malformed_reason(bad_generation), Reason::PlanMalformed);

    let mut bad_reason = valid_plan_response();
    bad_reason.reason_code = "not_a_reason_this_release_knows".to_string();
    assert_eq!(malformed_reason(bad_reason), Reason::PlanMalformed);
}

#[test]
fn a_plan_targeting_an_unsupported_state_is_declined_not_attempted() {
    let mut unspecified = valid_plan_response();
    unspecified.target_state =
        pplx_space_node_api_client::proto::QuarantineRecoveryTargetState::Unspecified as i32;
    assert_eq!(
        malformed_reason(unspecified),
        crate::db::QuarantineRecoveryNoProgressReason::UnsupportedTargetState,
        "a target state this release cannot honor must be declined distinctly from \
         a malformed field, so a newer control plane reads as skew rather than corruption"
    );
}

#[test]
fn a_plan_for_a_never_recoverable_reason_is_declined() {
    let mut ineligible = valid_plan_response();
    // A reason this release parses but never recovers automatically.
    ineligible.reason_code = pplx_space_sandbox_model::SandboxQuarantineReasonCode::PauseFailed
        .as_str()
        .to_string();
    assert_eq!(
        malformed_reason(ineligible),
        crate::db::QuarantineRecoveryNoProgressReason::PlanReasonIneligible
    );
}

#[test]
fn a_legacy_snapshot_without_artifact_identity_is_still_actionable() {
    // Empty local_artifact_id is the documented legacy shape, not a malformation.
    let mut legacy = valid_plan_response();
    legacy.suspend_snapshot.as_mut().unwrap().local_artifact_id = String::new();
    let resolution =
        resolve_quarantine_recovery_plan_response("sandbox-under-test", legacy).unwrap();
    let QuarantineRecoveryPlanResolution::Available(plan) = resolution else {
        panic!("a legacy snapshot must remain actionable");
    };
    assert!(plan.local_artifact_id.is_none());
}

/// A malformed plan is logged once per attempt per episode, and every value in the
/// detail arrives from the control plane unvalidated and unlengthed. The bound has
/// to sit on the whole rendered detail: the parse errors render the offending value
/// a second time themselves, so bounding only the field leaves the `{error}` beside
/// it free to log the original in full.
#[test]
fn a_malformed_plan_detail_is_bounded_before_it_reaches_a_log() {
    let short = super::bounded_log_detail("invalid recovery reason \"nope\"");
    assert_eq!(short, "invalid recovery reason \"nope\"");

    // The shape the production sites build: a bounded-looking field followed by a
    // parse error whose own Display embeds the same unbounded value.
    let hostile = "x".repeat(4096);
    let reason_code: Result<pplx_space_sandbox_model::SandboxQuarantineReasonCode, _> =
        hostile.parse();
    let error = reason_code.expect_err("a 4 KiB reason code is not a known vocabulary member");
    let detail = format!("invalid recovery reason {hostile:?}: {error}");
    assert!(
        detail.len() > 8000,
        "the unbounded detail must carry the value twice for this to be a real test: {} bytes",
        detail.len()
    );

    let bounded = super::bounded_log_detail(&detail);
    assert!(
        bounded.len() < 512,
        "an unbounded detail must not reach the log line: {} bytes",
        bounded.len()
    );
    assert!(
        bounded.starts_with("invalid recovery reason"),
        "the diagnosis must survive the truncation: {bounded}"
    );
    assert!(
        bounded.contains("bytes)"),
        "the real length must survive the truncation: {bounded}"
    );

    // Truncation is on a character boundary, so a multi-byte detail cannot panic
    // the very log line reporting it as malformed.
    let multibyte = "é".repeat(400);
    let bounded = super::bounded_log_detail(&multibyte);
    assert!(bounded.contains("800 bytes"), "{bounded}");
}

/// The bound has to hold on the line the node actually logs, not on the helper.
///
/// A previous round bounded the interpolated field and left the parse error beside
/// it free to render the same value in full — `unknown {kind} '{value}'` — so the
/// 4 KiB string reached the log anyway and the helper's own test still passed. This
/// drives the production path with a hostile plan and reads the emitted field.
#[test]
fn a_hostile_plan_field_is_bounded_on_the_line_that_is_logged() {
    use tracing_subscriber::layer::SubscriberExt;

    let hostile = "x".repeat(4096);
    let response = plan_response(
        &pplx_space_sandbox_model::SandboxCleanupEpisodeId::new().to_string(),
        &uuid::Uuid::now_v7().to_string(),
        &LocalArtifactId::new().to_string(),
        "s3://snapshots/suspend/sandbox/snap?region=us-east-1",
        7,
        &hostile,
        pplx_space_node_api_client::proto::QuarantineRecoveryTargetState::Suspended as i32,
    );

    let capture = crate::service::tests::service_tests::LogFieldCapture::new("detail");
    let subscriber = tracing_subscriber::registry().with(capture.clone());
    let guard = tracing::subscriber::set_default(subscriber);
    let resolution =
        resolve_quarantine_recovery_plan_response("sandbox-under-test", response).unwrap();
    drop(guard);

    assert!(
        matches!(
            resolution,
            QuarantineRecoveryPlanResolution::NoProgress(
                crate::db::QuarantineRecoveryNoProgressReason::PlanMalformed
            )
        ),
        "a 4 KiB reason code is malformed, and the control is that this path ran at all"
    );
    let logged = capture.values.lock().unwrap().clone();
    let detail = logged
        .iter()
        .find(|value| value.starts_with("invalid recovery reason"))
        .expect("the malformed-plan line must have been emitted");
    assert!(
        detail.len() < 512,
        "the logged line must be bounded, however many times the value appears in \
         it: {} bytes",
        detail.len()
    );
    assert!(
        !detail.contains(&hostile),
        "the unbounded value must not appear in the logged line"
    );
    assert!(
        detail.contains("bytes)"),
        "the real length must survive the truncation: {detail}"
    );
}

#[test]
fn restored_sidecar_is_replaced_without_writing_the_pulled_file() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp
        .path()
        .join(crate::snapshot_upload::SNAPSHOT_METADATA_FILENAME);
    let mut meta = meta_with_diff_format(Some("btrfs-send-v1"));
    meta.rootfs_send_source_id = Some(uuid::Uuid::now_v7());
    std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
    // Volume-manager owns the pulled file; emulate the closest a single-user
    // test can get to a file this service may read but not open for writing.
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();

    meta.rootfs_send_source_id = None;
    replace_restored_sidecar(tmp.path(), &meta).unwrap();

    let written: crate::snapshot_upload::SnapshotMeta =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(written.rootfs_send_source_id, None);
    assert!(!tmp.path().join(".snapshot.json.restore").exists());
}

#[rstest::rstest]
#[case::root("root@local", true)]
#[case::operator("deploy@local", true)]
#[case::tenant("user:00000000-0000-0000-0000-000000000001", false)]
#[tokio::test]
async fn restore_template_lookup_uses_validated_owner(
    #[case] owner: &str,
    #[case] local: bool,
    #[values(false, true)] receipt: bool,
) {
    use pplx_space_template_mgr_client::lookup_scope::TemplateLookupScope;
    use pplx_space_template_mgr_client::proto::GetTemplateResponse;
    let id = pplx_space_sandbox_model::SandboxId::new();
    let expected = if local {
        TemplateLookupScope::LocalExecution
    } else {
        TemplateLookupScope::Sandbox {
            id,
            caller_node: None,
        }
    };
    let templates = crate::template_resolver::fake::FakeTemplateResolver::new(move || {
        let mut response = tonic::Response::new(GetTemplateResponse {
            template_dir: "/synthetic/cached-base".into(),
            ..Default::default()
        });
        if receipt {
            expected.receipt(&mut response);
        }
        Ok(response)
    });

    // The snapshot's binding is the lookup's partition preference.
    let bound = pplx_space_execution_spec::EnvironmentReference::new(
        pplx_space_content_digest::Digest::sha256([2; 32]),
    );
    let stream = write_btrfs_send_stream(None);
    let path = ensure_local_template(
        &templates,
        &id.to_string(),
        &owner.parse().unwrap(),
        "base",
        "sha256:cached",
        Some(bound),
        stream.path(),
    )
    .await
    .unwrap();

    assert_eq!(path, "/synthetic/cached-base");
    let lookup = templates.lookups().pop().unwrap();
    assert_eq!(
        lookup.request.template.as_ref().unwrap().environment,
        Some(bound.to_string())
    );
    let mut request = tonic::Request::new(lookup.request);
    *request.metadata_mut() = lookup.metadata;
    assert_eq!(
        TemplateLookupScope::from_request(&request).unwrap(),
        Some(expected)
    );
}

// A parseable digest: the build-directory check only recognizes real ones.
const TEMPLATE_HASH: &str =
    "sha256:abababababababababababababababababababababababababababababababab";
const LEGACY_BUILD_DIR: &str =
    "/t/base/sha256:abababababababababababababababababababababababababababababababab";

fn template_dir_answer(
    template_dir: String,
) -> Result<
    tonic::Response<pplx_space_template_mgr_client::proto::GetTemplateResponse>,
    crate::template_resolver::TemplateLookupError,
> {
    Ok(tonic::Response::new(
        pplx_space_template_mgr_client::proto::GetTemplateResponse {
            template_dir,
            ..Default::default()
        },
    ))
}

fn other_environment() -> pplx_space_execution_spec::EnvironmentReference {
    pplx_space_execution_spec::EnvironmentReference::new(pplx_space_content_digest::Digest::sha256(
        [2; 32],
    ))
}

/// Write a minimal `btrfs-send` v1 stream file that
/// `pplx_space_btrfs::send_stream::incremental_parent_uuid` parses:
/// `None` writes a full `SUBVOL` stream, `Some(uuid)` writes an incremental
/// `SNAPSHOT` stream carrying `CLONE_UUID = uuid`.
fn write_btrfs_send_stream(parent_uuid: Option<uuid::Uuid>) -> tempfile::NamedTempFile {
    const MAGIC: &[u8] = b"btrfs-stream\0";
    const SUBVOL_COMMAND: u16 = 1;
    const SNAPSHOT_COMMAND: u16 = 2;
    const CLONE_UUID_ATTR: u16 = 20;

    let (cmd, payload) = match parent_uuid {
        None => (SUBVOL_COMMAND, Vec::new()),
        Some(uuid) => {
            let mut attrs = Vec::new();
            attrs.extend_from_slice(&CLONE_UUID_ATTR.to_le_bytes());
            attrs.extend_from_slice(&16u16.to_le_bytes());
            attrs.extend_from_slice(uuid.as_bytes());
            (SNAPSHOT_COMMAND, attrs)
        }
    };
    let mut bytes = MAGIC.to_vec();
    bytes.extend_from_slice(&1u32.to_le_bytes());
    bytes.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
    bytes.extend_from_slice(&cmd.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&payload);
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), bytes).unwrap();
    file
}

fn build_dir_for(partition: pplx_space_template_model::TemplateCachePartition) -> String {
    format!("/t/base/{}", partition.build_dir_name(TEMPLATE_HASH))
}

fn received_uuid_for(partition: pplx_space_template_model::TemplateCachePartition) -> uuid::Uuid {
    pplx_space_template_model::deterministic_template_received_uuid(
        "base",
        &partition.build_dir_name(TEMPLATE_HASH),
    )
}

// A node holding only the legacy build satisfies a plain preferred-E1 lookup
// with the legacy directory, whose received_uuid cannot parent an E1 stream.
// Inspecting the stream's parent UUID proves E1 is missing and triggers a
// strict E1 lookup so restore fetches the exact E1 partition.
#[tokio::test]
async fn restore_template_lookup_fetches_exact_e1_parent_when_only_legacy_is_cached() {
    use pplx_space_template_model::TemplateCachePartition;
    let e1 = other_environment();
    let e1_partition = TemplateCachePartition::Environment(e1);
    let e1_dir = build_dir_for(e1_partition);
    let legacy_dir = LEGACY_BUILD_DIR.to_string();
    let stream = write_btrfs_send_stream(Some(received_uuid_for(e1_partition)));

    let templates = {
        let (legacy_dir, e1_dir) = (legacy_dir.clone(), e1_dir.clone());
        crate::template_resolver::fake::FakeTemplateResolver::answering(move |request| {
            template_dir_answer(if request.environment_required {
                e1_dir.clone()
            } else {
                legacy_dir.clone()
            })
        })
    };

    let path = ensure_local_template(
        &templates,
        &pplx_space_sandbox_model::SandboxId::new().to_string(),
        &"root@local".parse().unwrap(),
        "base",
        TEMPLATE_HASH,
        Some(e1),
        stream.path(),
    )
    .await
    .unwrap();

    assert_eq!(path, e1_dir);
    let requests = templates.requests();
    assert_eq!(requests.len(), 2);
    assert!(!requests[0].environment_required);
    assert!(requests[1].environment_required);
    let required = requests[1].template.as_ref().unwrap();
    assert_eq!(required.environment, Some(e1.to_string()));
    assert_eq!(required.content_hash.as_deref(), Some(TEMPLATE_HASH));
}

// A node holding only another environment's twin of a legacy-parent stream
// answers a plain lookup with the twin, whose `received_uuid` receive can't
// use. The restore inspects the stream's legacy parent UUID (or falls back on
// full / unreadable headers for legacy-bound sandboxes) and requires the
// initial environment's build, which pulls it into the legacy partition — both
// for legacy-bound sandboxes and for E1-bound sandboxes with legacy ancestry.
#[rstest::rstest]
#[case::unbound(None, Some(true))]
#[case::initial(
    Some(pplx_space_node_runtime_core::catalog::initial_environment_reference()),
    Some(true)
)]
#[case::initial_full_stream(
    Some(pplx_space_node_runtime_core::catalog::initial_environment_reference()),
    Some(false)
)]
#[case::e1_bound_legacy_ancestry(Some(other_environment()), Some(true))]
#[case::unbound_full_stream(None, Some(false))]
#[case::unbound_corrupt_stream(None, None)]
#[tokio::test]
async fn restore_template_lookup_requires_the_legacy_build_over_a_twin(
    #[case] environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    // Some(true) = incremental legacy parent, Some(false) = full stream, None = corrupt header
    #[case] stream_kind: Option<bool>,
) {
    use pplx_space_template_model::TemplateCachePartition;
    let hash = TEMPLATE_HASH;
    let twin = build_dir_for(TemplateCachePartition::Environment(other_environment()));
    let legacy = LEGACY_BUILD_DIR.to_string();
    let stream = match stream_kind {
        Some(true) => {
            write_btrfs_send_stream(Some(received_uuid_for(TemplateCachePartition::Legacy)))
        }
        Some(false) => write_btrfs_send_stream(None),
        None => {
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(file.path(), b"not-a-btrfs-stream").unwrap();
            file
        }
    };
    let templates = {
        let (twin, legacy) = (twin.clone(), legacy.clone());
        crate::template_resolver::fake::FakeTemplateResolver::answering(move |request| {
            template_dir_answer(if request.environment_required {
                legacy.clone()
            } else {
                twin.clone()
            })
        })
    };

    let path = ensure_local_template(
        &templates,
        &pplx_space_sandbox_model::SandboxId::new().to_string(),
        &"root@local".parse().unwrap(),
        "base",
        hash,
        environment,
        stream.path(),
    )
    .await
    .unwrap();

    assert_eq!(path, legacy);
    let requests = templates.requests();
    assert_eq!(requests.len(), 2);
    assert!(!requests[0].environment_required);
    assert!(requests[1].environment_required);
    let required = requests[1].template.as_ref().unwrap();
    assert_eq!(
        required.environment,
        Some(pplx_space_node_runtime_core::catalog::initial_environment_reference().to_string())
    );
    assert_eq!(required.content_hash.as_deref(), Some(hash));
}

// Matching warm cache and cold-cache pulls that already land in the stream's
// required partition succeed in a single plain lookup with no redundant fetch,
// including an E1-bound sandbox with valid legacy stream ancestry when the
// legacy build is already returned.
#[rstest::rstest]
#[case::warm_legacy(
    None,
    pplx_space_template_model::TemplateCachePartition::Legacy,
    None,
    Some(pplx_space_template_model::TemplateCachePartition::Legacy)
)]
#[case::warm_e1(
    Some(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Environment(other_environment()),
    None,
    Some(pplx_space_template_model::TemplateCachePartition::Environment(other_environment()))
)]
#[case::e1_bound_legacy_ancestry_warm_legacy(
    Some(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Legacy,
    None,
    Some(pplx_space_template_model::TemplateCachePartition::Legacy)
)]
#[case::e1_bound_third_partition_compat(
    Some(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Environment(
        pplx_space_execution_spec::EnvironmentReference::new(
            pplx_space_content_digest::Digest::sha256([0xee; 32]),
        )
    ),
    None,
    Some(pplx_space_template_model::TemplateCachePartition::Environment(
        pplx_space_execution_spec::EnvironmentReference::new(
            pplx_space_content_digest::Digest::sha256([0xee; 32]),
        )
    ))
)]
#[case::e1_bound_third_partition_cached_sibling(
    Some(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Environment(other_environment()),
    Some(pplx_space_template_model::TemplateCachePartition::Environment(
        pplx_space_execution_spec::EnvironmentReference::new(
            pplx_space_content_digest::Digest::sha256([0xee; 32]),
        )
    )),
    Some(pplx_space_template_model::TemplateCachePartition::Environment(
        pplx_space_execution_spec::EnvironmentReference::new(
            pplx_space_content_digest::Digest::sha256([0xee; 32]),
        )
    ))
)]
#[case::full_stream_bound_elsewhere(
    Some(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Environment(other_environment()),
    None,
    None
)]
#[tokio::test]
async fn restore_template_lookup_keeps_a_usable_first_answer(
    #[case] environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    #[case] answered_partition: pplx_space_template_model::TemplateCachePartition,
    #[case] cached_sibling: Option<pplx_space_template_model::TemplateCachePartition>,
    #[case] stream_partition: Option<pplx_space_template_model::TemplateCachePartition>,
) {
    let _temp_root;
    let (answer, expected_path) = if let Some(sibling) = cached_sibling {
        let root = tempfile::tempdir().unwrap();
        let answered_dir = root
            .path()
            .join(answered_partition.build_dir_name(TEMPLATE_HASH));
        let sibling_dir = root.path().join(sibling.build_dir_name(TEMPLATE_HASH));
        std::fs::create_dir_all(&answered_dir).unwrap();
        std::fs::create_dir_all(&sibling_dir).unwrap();
        let answered_str = answered_dir.to_string_lossy().into_owned();
        let sibling_str = sibling_dir.to_string_lossy().into_owned();
        _temp_root = Some(root);
        (answered_str, sibling_str)
    } else {
        _temp_root = None;
        let dir = build_dir_for(answered_partition);
        (dir.clone(), dir)
    };
    let stream = write_btrfs_send_stream(stream_partition.map(received_uuid_for));
    let templates = {
        let answer = answer.clone();
        crate::template_resolver::fake::FakeTemplateResolver::new(move || {
            template_dir_answer(answer.clone())
        })
    };

    let path = ensure_local_template(
        &templates,
        &pplx_space_sandbox_model::SandboxId::new().to_string(),
        &"root@local".parse().unwrap(),
        "base",
        TEMPLATE_HASH,
        environment,
        stream.path(),
    )
    .await
    .unwrap();

    assert_eq!(path, expected_path);
    assert_eq!(templates.requests().len(), 1);
}

// Cold cache: neither partition is cached initially. A plain lookup pulls the
// preferred partition; when that matches the stream parent, restore takes one
// lookup, and when an E1-bound sandbox carries legacy ancestry, the second
// strict lookup fetches the missing legacy partition.
#[rstest::rstest]
#[case::cold_e1_stream(
    Some(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Environment(other_environment()),
    1
)]
#[case::cold_legacy_stream(None, pplx_space_template_model::TemplateCachePartition::Legacy, 1)]
#[case::cold_e1_bound_with_legacy_stream(
    Some(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Legacy,
    2
)]
#[tokio::test]
async fn restore_template_lookup_cold_cache_fetches_exact_stream_parent(
    #[case] environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    #[case] stream_partition: pplx_space_template_model::TemplateCachePartition,
    #[case] expected_requests: usize,
) {
    use pplx_space_template_model::TemplateCachePartition;
    let stream = write_btrfs_send_stream(Some(received_uuid_for(stream_partition)));
    // Simulate a cold tmplmgr: pulls whichever partition the request names, or
    // legacy when unbound.
    let templates =
        crate::template_resolver::fake::FakeTemplateResolver::answering(move |request| {
            let requested_env = request
                .template
                .as_ref()
                .and_then(|t| t.environment.as_deref())
                .map(|raw| raw.parse().unwrap());
            let pulled_partition =
                pplx_space_node_runtime_core::catalog::template_cache_partition(requested_env);
            template_dir_answer(build_dir_for(pulled_partition))
        });

    let path = ensure_local_template(
        &templates,
        &pplx_space_sandbox_model::SandboxId::new().to_string(),
        &"root@local".parse().unwrap(),
        "base",
        TEMPLATE_HASH,
        environment,
        stream.path(),
    )
    .await
    .unwrap();

    assert_eq!(path, build_dir_for(stream_partition));
    assert_eq!(templates.requests().len(), expected_requests);
    if expected_requests == 2 {
        assert!(!templates.requests()[0].environment_required);
        assert!(templates.requests()[1].environment_required);
        assert_eq!(stream_partition, TemplateCachePartition::Legacy);
    }
}

// An incremental stream whose parent UUID matches none of the deterministic
// build UUIDs for `(template_name, content_hash, environment)` is rejected
// safely without triggering a strict lookup or invoking node-manager receive.
#[rstest::rstest]
#[case::unbound_unknown_uuid(None, uuid::Uuid::from_bytes([9; 16]))]
#[case::e1_bound_unknown_uuid(Some(other_environment()), uuid::Uuid::from_bytes([9; 16]))]
#[case::unbound_e1_uuid(
    None,
    received_uuid_for(pplx_space_template_model::TemplateCachePartition::Environment(
        other_environment()
    ))
)]
#[tokio::test]
async fn restore_template_lookup_rejects_unknown_stream_parent_uuid(
    #[case] environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    #[case] unknown_parent: uuid::Uuid,
) {
    let stream = write_btrfs_send_stream(Some(unknown_parent));
    let templates = crate::template_resolver::fake::FakeTemplateResolver::new(move || {
        template_dir_answer(LEGACY_BUILD_DIR.to_string())
    });

    let error = ensure_local_template(
        &templates,
        &pplx_space_sandbox_model::SandboxId::new().to_string(),
        &"root@local".parse().unwrap(),
        "base",
        TEMPLATE_HASH,
        environment,
        stream.path(),
    )
    .await
    .unwrap_err();

    assert!(
        error.to_string().contains(&unknown_parent.to_string()),
        "{error}"
    );
    assert_eq!(templates.requests().len(), 1);
}

// A template-manager that ignores `environment_required` answers the second
// lookup outside the required partition again; receive would fail against it,
// so the restore fails here with the reason instead.
#[rstest::rstest]
#[case::required_legacy(
    None,
    pplx_space_template_model::TemplateCachePartition::Legacy,
    pplx_space_template_model::TemplateCachePartition::Environment(other_environment())
)]
#[case::required_e1(
    Some(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Environment(other_environment()),
    pplx_space_template_model::TemplateCachePartition::Legacy
)]
#[tokio::test]
async fn restore_template_lookup_refuses_wrong_partition_after_strict_lookup(
    #[case] environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    #[case] required_partition: pplx_space_template_model::TemplateCachePartition,
    #[case] wrong_partition: pplx_space_template_model::TemplateCachePartition,
) {
    let wrong_dir = build_dir_for(wrong_partition);
    let stream = write_btrfs_send_stream(Some(received_uuid_for(required_partition)));
    let templates = {
        let wrong_dir = wrong_dir.clone();
        crate::template_resolver::fake::FakeTemplateResolver::new(move || {
            template_dir_answer(wrong_dir.clone())
        })
    };

    let error = ensure_local_template(
        &templates,
        &pplx_space_sandbox_model::SandboxId::new().to_string(),
        &"root@local".parse().unwrap(),
        "base",
        TEMPLATE_HASH,
        environment,
        stream.path(),
    )
    .await
    .unwrap_err();

    assert!(
        error.to_string().contains("outside that partition"),
        "{error}"
    );
    assert_eq!(templates.requests().len(), 2);
}

// A stopped materialization refused because the staged artifact isn't the
// evacuated disk the caller named is evidence disagreeing with itself, the
// same class as the other identity mismatches, not a filesystem or database
// failure.
#[test]
fn a_refused_stopped_materialization_is_a_source_mismatch_stage_failure() {
    let unsuitable = RestoreError::StoppedMaterializationArtifactUnsuitable {
        kind: Some(ArtifactKind::Full),
        origin: Some(ArtifactOrigin::Suspend),
        local_artifact_id: Some(LocalArtifactId::new()),
    };
    let mismatch = RestoreError::StoppedMaterializationArtifactMismatch {
        expected: LocalArtifactId::new(),
        staged: LocalArtifactId::new(),
    };
    for error in [unsuitable, mismatch] {
        assert_eq!(
            error.stage_error_kind().as_str(),
            crate::metrics::snapshot::RestoreStageErrorKind::SourceMismatch.as_str(),
            "{error}"
        );
    }
}

// The two stopped-materialization refusals are the only stage-in failures a
// retry can't help, so they're the only ones the `Start` paths report as
// `FailedPrecondition`. A sibling source-mismatch variant stays retryable.
#[test]
fn only_the_artifact_pin_refusals_are_classified_as_permanent() {
    let unsuitable = RestoreError::StoppedMaterializationArtifactUnsuitable {
        kind: None,
        origin: None,
        local_artifact_id: None,
    };
    let mismatch = RestoreError::StoppedMaterializationArtifactMismatch {
        expected: LocalArtifactId::new(),
        staged: LocalArtifactId::new(),
    };
    let suspend_mismatch = RestoreError::SuspendedRestoreArtifactMismatch {
        expected: LocalArtifactId::new(),
        staged: None,
    };
    let suspend_unsuitable = RestoreError::SuspendedRestoreArtifactUnsuitable {
        expected: Some(LocalArtifactId::new()),
        kind: Some(ArtifactKind::Disk),
    };
    assert!(unsuitable.is_artifact_pin_refusal());
    assert!(mismatch.is_artifact_pin_refusal());
    assert!(suspend_mismatch.is_artifact_pin_refusal());
    assert!(suspend_unsuitable.is_artifact_pin_refusal());
    assert!(!RestoreError::MissingSandboxOwnershipMetadata.is_artifact_pin_refusal());
}

/// A Full-codec restore accepts a plain `instance/` directory only when the
/// sandbox just has to boot. A stopped re-placement refuses instead: a plain
/// directory would leave its next drain retrying a disk backup that can never
/// succeed.
#[test]
fn only_a_bootable_instance_accepts_a_plain_directory() {
    use crate::btrfs_via_nodemgr::PreparedInstance;
    use InstanceRequirement::{Bootable, Snapshottable};
    for (prepared, instance) in [
        (PreparedInstance::Subvolume, Bootable),
        (PreparedInstance::Subvolume, Snapshottable),
        (PreparedInstance::PlainDirectory, Bootable),
    ] {
        require_prepared_instance(prepared, instance)
            .unwrap_or_else(|error| panic!("{prepared:?} {instance:?}: {error}"));
    }
    require_prepared_instance(PreparedInstance::PlainDirectory, Snapshottable)
        .expect_err("a stopped re-placement must not proceed without a snapshottable instance");
}

#[test]
fn scoped_restore_staging_is_group_traversable_under_a_restrictive_umask() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    if !pplx_space_test_env::enter_test_process(&[]) {
        return;
    }
    nix::sys::stat::umask(nix::sys::stat::Mode::from_bits_truncate(0o077));
    // Unprivileged, the group is this process's own: this checks modes only.
    let group = nix::unistd::getegid();
    for existing in [false, true] {
        let cache = tempfile::tempdir().unwrap();
        // A cache that passes no group on to what is created in it.
        std::fs::set_permissions(cache.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let scope = pplx_space_snapshot_model::TransferScopeId::new();
        let staging = paths::sandbox_restore_staging_dir_in(
            cache.path(),
            &SandboxId::new().to_string(),
            &scope.to_string(),
        );
        if existing {
            // As an earlier attempt or an older version left it.
            std::fs::create_dir(&staging).unwrap();
            std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        create_restore_root(&staging, RestoreMetadataDestination::Scoped(scope), group).unwrap();
        let metadata = std::fs::metadata(&staging).unwrap();
        assert_eq!(metadata.gid(), group.as_raw());
        assert_eq!(
            metadata.mode() & 0o2050,
            0o2050,
            "staging mode {:o} lacks setgid or group traversal (existing: {existing})",
            metadata.mode()
        );
    }
}

#[test]
fn in_place_restore_leaves_the_sandbox_directory_as_it_is() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let cache = tempfile::tempdir().unwrap();
    let sandbox_dir = cache.path().join(SandboxId::new().to_string());
    std::fs::create_dir(&sandbox_dir).unwrap();
    std::fs::set_permissions(&sandbox_dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    let identity = |metadata: std::fs::Metadata| (metadata.uid(), metadata.gid(), metadata.mode());
    let before = identity(std::fs::metadata(&sandbox_dir).unwrap());
    create_restore_root(
        &sandbox_dir,
        RestoreMetadataDestination::InPlace(pplx_space_snapshot_model::TransferScopeId::new()),
        nix::unistd::getegid(),
    )
    .unwrap();
    assert_eq!(identity(std::fs::metadata(&sandbox_dir).unwrap()), before);
}

#[cfg(target_os = "linux")]
#[test]
fn volume_manager_downloads_into_scoped_restore_staging_through_the_shared_cache_group() {
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;
    use std::time::Duration;

    use nix::unistd::{Gid, Uid, chown, geteuid};
    use pplx_space_host_layout::identities::{groups, users};

    const STAGE: &str = "SPACE_TEST_RESTORE_STAGING_STAGE";
    const ROOT: &str = "SPACE_TEST_RESTORE_STAGING_ROOT";
    const STAGING: &str = "SPACE_TEST_RESTORE_STAGING_DIR";
    if let Ok(stage) = std::env::var(STAGE) {
        let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
        let staging = PathBuf::from(std::env::var_os(STAGING).unwrap());
        let snapshot = staging.join("snapshot");
        match stage.as_str() {
            "stage" => {
                assert_eq!(geteuid().as_raw(), users::SPACE_SBXMGR.uid);
                nix::sys::stat::umask(nix::sys::stat::Mode::from_bits_truncate(0o077));
                create_restore_root(
                    &staging,
                    RestoreMetadataDestination::Scoped(
                        pplx_space_snapshot_model::TransferScopeId::new(),
                    ),
                    crate::transfer_directory::shared_cache_group(),
                )
                .unwrap();
                // As the restore creates `snapshot/` and each pull prepares it.
                std::fs::create_dir_all(&snapshot).unwrap();
                crate::transfer_directory::prepare_under(
                    &root,
                    snapshot.strip_prefix(&root).unwrap(),
                )
                .unwrap();
            }
            "download" => {
                assert_eq!(geteuid().as_raw(), users::SPACE_VOLMGR.uid);
                let temp = snapshot.join("rootfs.ext4.partial");
                std::fs::write(&temp, b"downloaded").unwrap();
                std::fs::rename(&temp, snapshot.join("rootfs.ext4")).unwrap();
            }
            _ => panic!("unexpected test stage"),
        }
        println!("verified restore staging stage {stage}");
        return;
    }
    if !pplx_space_test_env::root_or_skip("switch between two real service UIDs") {
        return;
    }
    // Fresh, and private with sandbox-manager's own group as an older version
    // created it under a restrictive umask.
    for existing in [
        None,
        Some((users::SPACE_SBXMGR.uid, groups::SPACE_SBXMGR.gid, 0o700)),
    ] {
        let root = tempfile::tempdir().unwrap();
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        // Group-shared but not setgid: nothing created in it inherits the group.
        let cache = root.path().join("cache");
        std::fs::create_dir(&cache).unwrap();
        chown(
            &cache,
            None,
            Some(Gid::from_raw(groups::SPACE_CACHE_RW.gid)),
        )
        .unwrap();
        std::fs::set_permissions(&cache, std::fs::Permissions::from_mode(0o775)).unwrap();
        let staging = paths::sandbox_restore_staging_dir_in(
            &cache,
            &SandboxId::new().to_string(),
            &pplx_space_snapshot_model::TransferScopeId::new().to_string(),
        );
        if let Some((uid, gid, mode)) = existing {
            std::fs::create_dir(&staging).unwrap();
            chown(&staging, Some(Uid::from_raw(uid)), Some(Gid::from_raw(gid))).unwrap();
            std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(mode)).unwrap();
        }
        for (stage, uid, primary_gid, supplementary) in [
            (
                "stage",
                users::SPACE_SBXMGR.uid,
                groups::SPACE_SBXMGR.gid,
                format!(
                    "{},{}",
                    groups::SPACE_SBXCLIENTS.gid,
                    groups::SPACE_CACHE_RW.gid
                ),
            ),
            (
                "download",
                users::SPACE_VOLMGR.uid,
                groups::SPACE_VOLMGR.gid,
                format!(
                    "{},{},{}",
                    groups::SPACE_SBXCLIENTS.gid,
                    groups::SPACE_CACHE_RW.gid,
                    groups::SPACE_VOLCREDCLIENTS.gid
                ),
            ),
        ] {
            let mut command = Command::new("setpriv");
            command
                .arg(format!("--reuid={uid}"))
                .arg(format!("--regid={primary_gid}"))
                .arg(format!("--groups={supplementary}"))
                .arg("--")
                .arg(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "snapshot_restore::tests::volume_manager_downloads_into_scoped_restore_staging_through_the_shared_cache_group",
                    "--nocapture",
                ])
                .env(STAGE, stage)
                .env(ROOT, root.path())
                .env(STAGING, &staging);
            let (_, output) =
                pplx_space_test_env::run_command(&mut command, Duration::from_secs(30)).unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success()
                    && stdout.contains(&format!("verified restore staging stage {stage}")),
                "{stage} (existing: {existing:?}): {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}

#[tokio::test]
async fn restore_pull_rootfs_removes_stale_checkpoint_runtime_files_only_for_disk_artifacts() {
    let storage_uri = build_storage_uri_for_tests(
        "019e31d9-79a6-7132-b90f-007f1c62ddea",
        "019253ab-cdef-7000-8123-000000000001",
        "test-bucket",
        "us-east-1",
        "",
    );
    let owner: pplx_space_accounts::SandboxOwner =
        "019e31d9-79a6-7132-b90f-007f1c62ddea".parse().unwrap();
    let templates = crate::template_resolver::fake::FakeTemplateResolver::new(|| {
        Err(crate::template_resolver::TemplateLookupError::Rpc(
            tonic::Status::not_found("unused"),
        ))
    });
    let node_manager = crate::node_manager_transport::fake::unbound_in_absent_dir();

    for (artifact_kind, expect_runtime_files_removed) in
        [(ArtifactKind::Full, false), (ArtifactKind::Disk, true)]
    {
        let tmp = tempfile::tempdir().unwrap();
        let sandbox_dir = tmp.path().join("sbx");
        let snapshot_dir = sandbox_dir.join("snapshot");
        std::fs::create_dir_all(&snapshot_dir).unwrap();
        for name in ["vmstate", "memory", "snapshot.luks"] {
            std::fs::write(snapshot_dir.join(name), b"stale-checkpoint").unwrap();
        }
        let mut meta = meta_with_diff_format(Some("btrfs-send-v1"));
        meta.artifact_kind = Some(artifact_kind);
        std::fs::write(
            snapshot_dir.join("snapshot.json"),
            serde_json::to_vec(&meta).unwrap(),
        )
        .unwrap();

        let stage = RestoreMetadataStaged {
            sandbox_dir,
            snapshot_dir: snapshot_dir.clone(),
            instance_dir: tmp.path().join("sbx/instance"),
            config: SnapshotUploadConfig::from_uri(&storage_uri).unwrap(),
            storage_uri: storage_uri.clone(),
            meta,
            codec: RestoreCodec::BtrfsSendV1,
            transfer_scope_id: None,
            credential_subject_id: "019e31d9-79a6-7132-b90f-007f1c62ddea".to_string(),
            filesystem_scope_id: None,
            in_place_runtime_staging_root: None,
        };
        let fence = pplx_space_node_mgr_client::execution_fence::ExecutionFence::new(
            pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
            None,
        );

        let err = restore_pull_rootfs(
            &stage,
            &owner,
            fence,
            &node_manager,
            &templates,
            InstanceRequirement::Bootable,
        )
        .await
        .expect_err("missing content_hash stops after runtime-file cleanup check");
        assert!(
            err.to_string().contains("has no source.content_hash"),
            "unexpected error for {artifact_kind:?}: {err}"
        );
        assert!(snapshot_dir.join("snapshot.json").exists());
        for name in ["vmstate", "memory", "snapshot.luks"] {
            assert_eq!(
                !snapshot_dir.join(name).exists(),
                expect_runtime_files_removed,
                "{artifact_kind:?}: unexpected existence of {name}"
            );
        }
    }
}

/// The control plane's two terminal refusals stay terminal: `NOT_FOUND` is
/// an unregistered snapshot and `FAILED_PRECONDITION` an ambiguous restore
/// source. Anything else is retryable `Other`.
#[test]
fn suspend_snapshot_location_refusals_keep_their_meaning() {
    let sandbox = "sbx-location-refusal";
    assert!(matches!(
        suspend_snapshot_location_error(sandbox, &tonic::Status::not_found("none")),
        RestoreError::SnapshotNotRegistered(id) if id == sandbox
    ));
    let unordered =
        suspend_snapshot_location_error(sandbox, &tonic::Status::failed_precondition("ambiguous"));
    assert!(matches!(
        &unordered,
        RestoreError::RestoreSourceUnordered(id) if id == sandbox
    ));
    assert_eq!(unordered.kind_label(), "restore_source_unordered");
    assert!(matches!(
        suspend_snapshot_location_error(sandbox, &tonic::Status::unavailable("blip")),
        RestoreError::Other(_)
    ));
}
#[test]
fn validate_suspended_restore_pin_rejects_disk_only_sidecar_as_unsuitable() {
    let expected = LocalArtifactId::new();
    let mut meta = meta_with_diff_format(Some("btrfs-send-v1"));
    meta.local_artifact_id = Some(expected);
    meta.artifact_kind = Some(ArtifactKind::Disk);

    let err = validate_suspended_restore_pin(&meta, Some(expected))
        .expect_err("a Disk sidecar must be rejected for a suspended restore");
    assert!(matches!(
        err,
        RestoreError::SuspendedRestoreArtifactUnsuitable {
            expected: Some(got),
            kind: Some(ArtifactKind::Disk),
        } if got == expected
    ));
    assert!(err.is_artifact_pin_refusal());
}

#[test]
fn validate_in_place_suspended_restore_metadata_rejects_unpinned_encrypted_disk() {
    let mut meta = meta_with_diff_format(Some("btrfs-send-v1"));
    meta.encrypted = true;
    meta.artifact_kind = Some(ArtifactKind::Disk);
    meta.local_artifact_id = Some(LocalArtifactId::new());

    let err = validate_in_place_restore_metadata(
        &meta,
        None,
        InPlaceArtifactPolicy::RequireSuspendedCheckpoint,
    )
    .expect_err("unpinned in-place suspend restore must reject encrypted Disk metadata");
    assert!(matches!(
        err,
        RestoreError::SuspendedRestoreArtifactUnsuitable {
            expected: None,
            kind: Some(ArtifactKind::Disk),
        }
    ));
    assert!(err.is_artifact_pin_refusal());

    // Interrupted disk restore-as-new retries also use the canonical in-place
    // metadata path with AllowDisk; they must remain allowed when unpinned.
    validate_in_place_restore_metadata(&meta, None, InPlaceArtifactPolicy::AllowDisk)
        .expect("in-place restore-as-new retry must still allow Disk metadata");
}

#[tokio::test]
async fn in_place_restage_keeps_runtime_files_outside_canonical_snapshot_until_publication() {
    let cache = tempfile::tempdir().unwrap();
    let sandbox_dir = cache.path().join("sandbox-1");
    let canonical_snapshot = sandbox_dir.join("snapshot");
    let instance_dir = sandbox_dir.join("instance");
    let staging_root = cache.path().join(".sandbox-1.restore-staging.test");
    let staging_snapshot = staging_root.join("snapshot");
    std::fs::create_dir_all(&canonical_snapshot).unwrap();
    std::fs::create_dir_all(&instance_dir).unwrap();
    std::fs::create_dir_all(&staging_snapshot).unwrap();

    // Start with checkpoint A in canonical snapshot/.
    let artifact_a = LocalArtifactId::new();
    let artifact_b = LocalArtifactId::new();
    let mut meta_a = meta_with_diff_format(Some("full"));
    meta_a.local_artifact_id = Some(artifact_a);
    let mut meta_b = meta_with_diff_format(Some("full"));
    meta_b.local_artifact_id = Some(artifact_b);
    std::fs::write(canonical_snapshot.join("vmstate"), b"vmstate-A").unwrap();
    std::fs::write(canonical_snapshot.join("memory"), b"memory-A").unwrap();
    std::fs::write(canonical_snapshot.join("rootfs.ext4"), b"rootfs-A").unwrap();
    std::fs::write(
        canonical_snapshot.join("snapshot.json"),
        serde_json::to_vec(&meta_a).unwrap(),
    )
    .unwrap();

    let stage = RestoreMetadataStaged {
        sandbox_dir,
        snapshot_dir: canonical_snapshot.clone(),
        instance_dir,
        config: SnapshotUploadConfig::from_uri("s3://bucket/prefix?region=us-west-2").unwrap(),
        storage_uri: "s3://bucket/prefix?region=us-west-2".to_string(),
        meta: meta_b.clone(),
        codec: RestoreCodec::Full,
        transfer_scope_id: None,
        credential_subject_id: "sandbox-1".to_string(),
        filesystem_scope_id: None,
        in_place_runtime_staging_root: Some(staging_root.clone()),
    };

    // Simulate a queued backup of A paused right before reading `rootfs.ext4`
    // (after submitting A's `vmstate` and `memory`): staging B writes ALL
    // full-codec artifacts — including `rootfs.ext4` — into the hidden staging
    // directory, leaving canonical `snapshot/rootfs.ext4` and `snapshot.json`
    // untouched with A's bytes until publication.
    let prepared_upload_a = crate::snapshot_upload::SnapshotUploadJobs {
        snapshot_id: SnapshotId::new().to_string(),
        snapshot_dir: canonical_snapshot.clone(),
        metadata_staging_dir: None,
        config: stage.config.clone(),
        storage_uri: stage.storage_uri.clone(),
        meta: meta_a.clone(),
        job_ids: Vec::new(),
        includes_metadata_job: true,
        execution_generation: None,
        execution_generation_names_capture: false,
        failure_scope: crate::snapshot_upload::UploadFailureScope::Attempt,
        superseded: false,
        deferred_metadata: false,
        push_priority: 0,
    };
    crate::snapshot_upload::check_prepared_artifact_identity(&prepared_upload_a).unwrap();
    let uploaded_vmstate = std::fs::read(canonical_snapshot.join("vmstate")).unwrap();
    let uploaded_memory = std::fs::read(canonical_snapshot.join("memory")).unwrap();

    remove_stale_checkpoint_runtime_files(&canonical_snapshot)
        .await
        .unwrap();
    std::fs::write(
        staging_snapshot.join("snapshot.json"),
        serde_json::to_vec(&meta_b).unwrap(),
    )
    .unwrap();
    let destinations = full_codec_artifact_destinations(&stage);
    for (artifact, dest_path) in &destinations {
        let payload = match artifact {
            SnapshotArtifact::VmState => {
                assert_eq!(dest_path, &staging_snapshot.join("vmstate"));
                b"vmstate-B".as_slice()
            }
            SnapshotArtifact::Memory => {
                assert_eq!(dest_path, &staging_snapshot.join("memory"));
                b"memory-B".as_slice()
            }
            SnapshotArtifact::Rootfs => {
                assert_eq!(dest_path, &staging_snapshot.join("rootfs.ext4"));
                b"rootfs-B".as_slice()
            }
            other => panic!("unexpected full-codec artifact: {other:?}"),
        };
        std::fs::write(dest_path, payload).unwrap();
    }

    assert!(!canonical_snapshot.join("vmstate").exists());
    assert!(!canonical_snapshot.join("memory").exists());
    assert!(!canonical_snapshot.join("snapshot.luks").exists());
    assert!(!canonical_snapshot.join("cow.luks").exists());

    // Resuming A's uploader before publication reads ONLY A's rootfs bytes
    // while canonical `snapshot.json` still names A — never mixing A and B.
    let uploaded_rootfs = std::fs::read(canonical_snapshot.join("rootfs.ext4")).unwrap();
    crate::snapshot_upload::check_prepared_artifact_identity(&prepared_upload_a).unwrap();
    assert_eq!(uploaded_vmstate, b"vmstate-A");
    assert_eq!(uploaded_memory, b"memory-A");
    assert_eq!(uploaded_rootfs, b"rootfs-A");

    // Publication moves B's sidecar first, then rootfs and runtime files, into
    // canonical snapshot/, so any late identity check for A sees Superseded.
    publish_in_place_runtime_staging(&stage).await.unwrap();

    crate::snapshot_upload::check_prepared_artifact_identity(&prepared_upload_a).unwrap_err();
    assert_eq!(
        std::fs::read(canonical_snapshot.join("rootfs.ext4")).unwrap(),
        b"rootfs-B"
    );
    assert_eq!(
        std::fs::read(canonical_snapshot.join("vmstate")).unwrap(),
        b"vmstate-B"
    );
    assert_eq!(
        std::fs::read(canonical_snapshot.join("memory")).unwrap(),
        b"memory-B"
    );
    assert!(!staging_root.exists());
}

#[tokio::test]
async fn encrypted_in_place_restage_moves_verified_replica_provenance_for_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let sandbox_id = SandboxId::new();
    let sandbox_dir = dir.path().join(sandbox_id.to_string());
    let canonical_snapshot = sandbox_dir.join("snapshot");
    let instance_dir = sandbox_dir.join("instance");
    let staging_root = dir.path().join(".restage-enc-b");
    let staging_snapshot = staging_root.join("snapshot");
    std::fs::create_dir_all(&canonical_snapshot).unwrap();
    std::fs::create_dir_all(&instance_dir).unwrap();
    std::fs::create_dir_all(&staging_snapshot).unwrap();

    let uri_a = ExactStorageUri::parse("s3://bucket/prefix/a?region=us-west-2").unwrap();
    let uri_b = ExactStorageUri::parse("s3://bucket/prefix/b?region=us-west-2").unwrap();
    let config_a = SnapshotUploadConfig::from_uri(uri_a.as_wire()).unwrap();
    let config_b = SnapshotUploadConfig::from_uri(uri_b.as_wire()).unwrap();

    let mut meta_a = meta_with_diff_format(Some("full"));
    meta_a.sandbox_id = sandbox_id.to_string();
    meta_a.encrypted = true;
    meta_a.local_artifact_id = Some(LocalArtifactId::new());
    let mut meta_b = meta_with_diff_format(Some("full"));
    meta_b.sandbox_id = sandbox_id.to_string();
    meta_b.encrypted = true;
    meta_b.local_artifact_id = Some(LocalArtifactId::new());

    // Canonical snapshot/ initially holds encrypted checkpoint A + A's provenance.
    for (file, artifact, bytes) in [
        (
            "snapshot.json",
            SnapshotArtifact::Metadata,
            serde_json::to_vec(&meta_a).unwrap(),
        ),
        (
            "cow.luks",
            SnapshotArtifact::EncryptedRootfsCow,
            b"cow-ciphertext-A".to_vec(),
        ),
        (
            "snapshot.luks",
            SnapshotArtifact::EncryptedSnapshotVolume,
            b"snap-ciphertext-A".to_vec(),
        ),
    ] {
        let p = canonical_snapshot.join(file);
        std::fs::write(&p, &bytes).unwrap();
        write_test_replica_provenance(&p, sandbox_id, &config_a, artifact);
    }

    // Staging dir holds encrypted checkpoint B + B's provenance.
    for (file, artifact, bytes) in [
        (
            "snapshot.json",
            SnapshotArtifact::Metadata,
            serde_json::to_vec(&meta_b).unwrap(),
        ),
        (
            "cow.luks",
            SnapshotArtifact::EncryptedRootfsCow,
            b"cow-ciphertext-B".to_vec(),
        ),
        (
            "snapshot.luks",
            SnapshotArtifact::EncryptedSnapshotVolume,
            b"snap-ciphertext-B".to_vec(),
        ),
    ] {
        let p = staging_snapshot.join(file);
        std::fs::write(&p, &bytes).unwrap();
        write_test_replica_provenance(&p, sandbox_id, &config_b, artifact);
    }

    let stage = RestoreMetadataStaged {
        sandbox_dir: sandbox_dir.clone(),
        snapshot_dir: canonical_snapshot.clone(),
        instance_dir,
        config: config_b,
        storage_uri: uri_b.as_wire().to_string(),
        meta: meta_b.clone(),
        codec: RestoreCodec::Full,
        transfer_scope_id: None,
        credential_subject_id: sandbox_id.to_string(),
        filesystem_scope_id: None,
        in_place_runtime_staging_root: Some(staging_root),
    };
    publish_in_place_runtime_staging(&stage).await.unwrap();

    // Recovery after A->B replacement must reject A as a canonical root
    // conflict and recognize ONLY B as published.
    let recovered_a = recover_published_remote_restore_at(&sandbox_dir, sandbox_id, &uri_a, None);
    assert!(
        matches!(recovered_a, Err(RestoreError::CanonicalRootConflict { .. })),
        "URI A must be rejected after B replaced canonical provenance, got {recovered_a:?}"
    );
    let recovered_b = recover_published_remote_restore_at(&sandbox_dir, sandbox_id, &uri_b, None)
        .expect("recovery check for B should not error")
        .expect("URI B must be recognized as complete with moved verified provenance");
    assert_eq!(recovered_b.meta.local_artifact_id, meta_b.local_artifact_id);
}

#[tokio::test]
async fn encrypted_restore_as_new_in_place_retry_publishes_cow_luks_and_clears_marker() {
    let dir = tempfile::tempdir().unwrap();
    let child_id = SandboxId::new();
    let source_id = SandboxId::new();
    let sandbox_dir = dir.path().join(child_id.to_string());
    let canonical_snapshot = sandbox_dir.join("snapshot");
    let instance_dir = sandbox_dir.join("instance");
    let staging_root = dir.path().join(".restage-as-new");
    let staging_snapshot = staging_root.join("snapshot");
    std::fs::create_dir_all(&canonical_snapshot).unwrap();
    std::fs::create_dir_all(&instance_dir).unwrap();
    std::fs::create_dir_all(&staging_snapshot).unwrap();

    // Interrupted encrypted restore-as-new retry: canonical sandbox dir already
    // exists, old cow.luks was removed, `.restage-in-progress` is set, and the
    // downloaded cow.luks + source metadata sit in the hidden staging dir.
    mark_in_place_restage_incomplete(&canonical_snapshot).unwrap();
    let uri = ExactStorageUri::parse("s3://bucket/prefix/disk?region=us-west-2").unwrap();
    let config = SnapshotUploadConfig::from_uri(uri.as_wire()).unwrap();
    let mut source_meta = disk_artifact_meta(source_id);
    source_meta.encrypted = true;
    let cow_staging = staging_snapshot.join("cow.luks");
    std::fs::write(&cow_staging, b"encrypted-child-disk").unwrap();
    write_test_replica_provenance(
        &cow_staging,
        child_id,
        &config,
        SnapshotArtifact::EncryptedRootfsCow,
    );
    std::fs::write(
        staging_snapshot.join("snapshot.json"),
        serde_json::to_vec(&source_meta).unwrap(),
    )
    .unwrap();

    let mut rebound_meta = source_meta;
    rebound_meta.sandbox_id = child_id.to_string();
    let mut stage = RestoreMetadataStaged {
        sandbox_dir: sandbox_dir.clone(),
        snapshot_dir: canonical_snapshot.clone(),
        instance_dir,
        config,
        storage_uri: uri.as_wire().to_string(),
        meta: rebound_meta,
        codec: RestoreCodec::Full,
        transfer_scope_id: None,
        credential_subject_id: child_id.to_string(),
        filesystem_scope_id: None,
        in_place_runtime_staging_root: Some(staging_root.clone()),
    };

    assert!(stage.has_in_place_runtime_staging());
    assert!(!canonical_snapshot.join("cow.luks").exists());

    publish_in_place_runtime_staging(&stage).await.unwrap();
    publish_remote_restore_metadata_to(&mut stage, child_id, sandbox_dir.clone()).unwrap();
    clear_in_place_restage_incomplete(&stage.snapshot_dir).unwrap();

    // Cold start reads canonical `snapshot/cow.luks` and expects the restage
    // marker to be cleared before the child transitions to `Stopped`.
    assert!(!in_place_restage_incomplete(&canonical_snapshot));
    assert!(!staging_root.exists());
    assert_eq!(
        std::fs::read(canonical_snapshot.join("cow.luks")).unwrap(),
        b"encrypted-child-disk"
    );
    assert!(verified_replica_provenance_path(canonical_snapshot.join("cow.luks")).exists());
}

#[tokio::test]
async fn lock_sidecar_replace_dir_waits_for_detached_blocking_write() {
    let dir = tempfile::tempdir().unwrap();
    let snapshot_dir = dir.path().join("snapshot");
    std::fs::create_dir_all(&snapshot_dir).unwrap();

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let completed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let completed_bg = std::sync::Arc::clone(&completed);

    let first_guard = lock_sidecar_replace_dir(&snapshot_dir).await;
    let blocking_handle = tokio::task::spawn_blocking(move || {
        let _guard = first_guard;
        let _ = entered_tx.send(());
        let _ = release_rx.recv();
        completed_bg.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    // Wait until the blocking task owns the guard, then drop the JoinHandle
    // to mirror a cancelled request future.
    entered_rx.await.unwrap();
    drop(blocking_handle);

    let second_dir = snapshot_dir.clone();
    let second_completed = std::sync::Arc::clone(&completed);
    let second = tokio::spawn(async move {
        let _guard = lock_sidecar_replace_dir(&second_dir).await;
        assert!(
            second_completed.load(std::sync::atomic::Ordering::SeqCst),
            "second caller must not acquire the sidecar lock before the first blocking write finishes"
        );
    });

    tokio::task::yield_now().await;
    assert!(
        !second.is_finished(),
        "second caller must remain blocked while the detached blocking write holds the lock"
    );

    release_tx.send(()).unwrap();
    second.await.unwrap();
}
