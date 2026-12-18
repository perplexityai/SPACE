//! Standalone tests for C4 plaintext skip-gate parity, restore locality
//! classification, disk eligibility, and live node-manager gate probing.

use std::time::Duration;

use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{ExecutionMetadata, SnapshotExecutionMetadata};
use pplx_space_node_mgr_client::proto::{CloneCapabilitiesRequest, CloneCapabilitiesResponse};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use tonic::Status;

use super::{
    DurableCopyEvidence, PlaintextUpgradeEligibility, RestoreLocality,
    assess_plaintext_upgrade_eligibility, classify_restore_locality, dm_mapper_or_loop_present_in,
    node_cold_boot_restore_gate_open, node_cold_boot_restore_gate_open_with_timeout,
    open_selected_plaintext_disk,
};
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::recovery_cross_node::{RestoreSourceSelection, SuspendRestorePlacement};
use crate::state::SandboxState;

const E0_DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";
const VALID_REMOTE_URI: &str = "s3://bucket/snap?region=us-east-1";

fn compiled_pair() -> (ExecutionMetadata, ExecutionMetadata) {
    let compiled = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let e0 = compiled[0].clone();
    let target_ref = e0
        .upgrade_targets()
        .first()
        .copied()
        .expect("compiled[0] must have a certified upgrade target");
    let e1 = compiled
        .iter()
        .find(|env| env.definition().reference() == target_ref)
        .expect("certified upgrade target must exist in catalog")
        .clone();
    (
        e0.definition().execution_requirements().unwrap(),
        e1.definition().execution_requirements().unwrap(),
    )
}

struct SnapshotPin<'a> {
    local_artifact_id: Option<LocalArtifactId>,
    artifact_kind: Option<ArtifactKind>,
    artifact_origin: Option<ArtifactOrigin>,
    source_runtime: &'a str,
}

fn snapshot_json_bytes_with_pin(
    sandbox_id: &str,
    execution: Option<&ExecutionMetadata>,
    encrypted: Option<bool>,
    sandbox_volume_encryption: Option<bool>,
    pin: SnapshotPin<'_>,
) -> Vec<u8> {
    let meta = crate::snapshot_upload::SnapshotMeta {
        version: crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
        execution: execution.map(|exec| {
            SnapshotExecutionMetadata::new(exec.clone()).expect("build snapshot execution metadata")
        }),
        sandbox_id: sandbox_id.to_string(),
        size_bytes: E0_DISK_BYTES.len() as u64,
        rootfs_size_bytes: Some(E0_DISK_BYTES.len() as u64),
        created_at: "2026-12-18T00:00:00Z".to_string(),
        source: crate::snapshot_upload::SnapshotSource {
            runtime: pin.source_runtime.to_string(),
            runtime_version: None,
            state_format_version: None,
            template_id: "seed".to_string(),
            content_hash: Some("0".repeat(64)),
            rootfs_size_mib: None,
            disk_io_max_operations_per_sec: None,
            disk_io_max_bandwidth_mib_per_sec: None,
            rootfs_version: None,
            kernel_version: None,
            kernel_digest: None,
        },
        sandbox: Some(crate::snapshot_upload::SnapshotSandbox {
            owner: "test-owner".to_string(),
            snapshots_enabled: false,
            process_env: std::collections::BTreeMap::new(),
            auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
        }),
        rootfs_diff_format: None,
        rootfs_send_source_id: None,
        encrypted: encrypted.unwrap_or(false),
        rootfs_encryption_source: None,
        local_artifact_id: pin.local_artifact_id,
        artifact_kind: pin.artifact_kind,
        artifact_origin: pin.artifact_origin,
        artifact_snapshot_name: None,
    };
    let mut root = serde_json::to_value(&meta)
        .expect("serialize SnapshotMeta")
        .as_object()
        .expect("SnapshotMeta must serialize to JSON object")
        .clone();
    match encrypted {
        None => {
            root.remove("encrypted");
        }
        Some(flag) => {
            root.insert("encrypted".to_string(), serde_json::json!(flag));
        }
    }
    if let Some(vol_enc) = sandbox_volume_encryption
        && let Some(sandbox_obj) = root
            .get_mut("sandbox")
            .and_then(serde_json::Value::as_object_mut)
    {
        sandbox_obj.insert("volume_encryption".to_string(), serde_json::json!(vol_enc));
    }
    serde_json::to_vec(&serde_json::Value::Object(root)).unwrap()
}

fn snapshot_json_bytes(
    sandbox_id: &str,
    execution: Option<&ExecutionMetadata>,
    encrypted: Option<bool>,
    sandbox_volume_encryption: Option<bool>,
    local_artifact_id: LocalArtifactId,
) -> Vec<u8> {
    snapshot_json_bytes_with_pin(
        sandbox_id,
        execution,
        encrypted,
        sandbox_volume_encryption,
        SnapshotPin {
            local_artifact_id: Some(local_artifact_id),
            artifact_kind: Some(ArtifactKind::Full),
            artifact_origin: Some(ArtifactOrigin::Suspend),
            source_runtime: "fc",
        },
    )
}

fn make_plaintext_fixture(
    e0: &ExecutionMetadata,
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    String,
    crate::db::SandboxRow,
) {
    let tmp = tempfile::tempdir().unwrap();
    let cache = tmp.path().join("cache");
    let id = SandboxId::new();
    let sbx_id = id.to_string();
    let pinned_artifact_id = LocalArtifactId::new();
    let sbx_dir = cache.join(&sbx_id);
    std::fs::create_dir_all(sbx_dir.join("instance")).unwrap();
    std::fs::create_dir_all(sbx_dir.join("snapshot")).unwrap();
    std::fs::write(sbx_dir.join("instance/rootfs.ext4"), E0_DISK_BYTES).unwrap();
    std::fs::write(
        sbx_dir.join("metadata.json"),
        serde_json::to_vec(&SandboxArtifactMetadata::new(
            id,
            e0.clone(),
            "seed".parse().unwrap(),
            None,
        ))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        sbx_dir.join("snapshot/runtime.json"),
        serde_json::to_vec(&SnapshotExecutionMetadata::new(e0.clone()).unwrap()).unwrap(),
    )
    .unwrap();
    std::fs::write(
        sbx_dir.join("snapshot/snapshot.json"),
        snapshot_json_bytes(
            &sbx_id,
            Some(e0),
            Some(false),
            Some(false),
            pinned_artifact_id,
        ),
    )
    .unwrap();
    let conn = crate::db::test_conn();
    crate::db::fixture::insert_test_sandbox(&conn, &sbx_id, SandboxState::Suspended);
    crate::db::upsert_sandbox_execution_metadata(&conn, &sbx_id, e0).unwrap();
    let mut row = crate::db::get_sandbox(&conn, &sbx_id).unwrap().unwrap();
    row.runtime = e0.runtime().kind.as_str().to_string();
    row.current_local_artifact_id = Some(pinned_artifact_id);
    row.current_local_artifact_kind = Some(ArtifactKind::Full);
    row.current_local_artifact_origin = Some(ArtifactOrigin::Suspend);
    (tmp, cache, sbx_id, row)
}

fn staged_uri_evidence(row: &crate::db::SandboxRow) -> DurableCopyEvidence<'static> {
    DurableCopyEvidence {
        artifact_id: row.current_local_artifact_id,
        staged_remote_uri: Some(VALID_REMOTE_URI),
        backup_completed_at: None,
        c2_local_backup_armed: false,
    }
}

#[test]
fn c4_skip_gate_parity_composite_cow_unanimous_identity_legacy_flag_rowless_and_durability() {
    let (e0, e1) = compiled_pair();

    // 1. Local vs remote durable evidence reach the exact same disk decision,
    //    including a clean remote/suspend layout without `snapshot/runtime.json`.
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::remove_file(cache.join(&id).join("snapshot/runtime.json")).unwrap();
        let local_res = assess_plaintext_upgrade_eligibility(
            &cache,
            &row,
            false,
            DurableCopyEvidence {
                artifact_id: row.current_local_artifact_id,
                staged_remote_uri: None,
                backup_completed_at: Some("2026-12-18T12:00:00Z"),
                c2_local_backup_armed: false,
            },
        );
        let remote_res =
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row));
        match (local_res, remote_res) {
            (
                PlaintextUpgradeEligibility::Eligible {
                    source_execution: le,
                    selected_disk: ld,
                },
                PlaintextUpgradeEligibility::Eligible {
                    source_execution: re,
                    selected_disk: rd,
                },
            ) => {
                assert_eq!(le, re);
                assert_eq!(
                    ld, rd,
                    "local and remote routes must select the exact same disk"
                );
            }
            other => {
                panic!("both local and remote plaintext fixtures must be Eligible: {other:?}")
            }
        }
    }

    // 2. Durable copy evidence matrix: any of the 3 valid signals bound to the
    //    pinned artifact passes; missing, malformed, or mismatched-artifact
    //    evidence (such as an older retry URI for a different capture) skips.
    {
        let (_tmp, cache, _id, row) = make_plaintext_fixture(&e0);
        let pinned = row.current_local_artifact_id;
        let other_artifact = Some(LocalArtifactId::new());
        for durable in [
            staged_uri_evidence(&row),
            DurableCopyEvidence {
                artifact_id: pinned,
                staged_remote_uri: None,
                backup_completed_at: Some("1766059200"),
                c2_local_backup_armed: false,
            },
            DurableCopyEvidence {
                artifact_id: pinned,
                staged_remote_uri: None,
                backup_completed_at: Some("2026-12-18T12:00:00Z"),
                c2_local_backup_armed: false,
            },
            DurableCopyEvidence {
                artifact_id: pinned,
                staged_remote_uri: None,
                backup_completed_at: None,
                c2_local_backup_armed: true,
            },
        ] {
            assert!(
                matches!(
                    assess_plaintext_upgrade_eligibility(&cache, &row, false, durable),
                    PlaintextUpgradeEligibility::Eligible { .. }
                ),
                "durable evidence {durable:?} must pass"
            );
        }
        for invalid in [
            DurableCopyEvidence::default(),
            DurableCopyEvidence {
                artifact_id: None,
                staged_remote_uri: Some(VALID_REMOTE_URI),
                backup_completed_at: Some("1766059200"),
                c2_local_backup_armed: true,
            },
            DurableCopyEvidence {
                artifact_id: other_artifact,
                staged_remote_uri: Some(VALID_REMOTE_URI),
                backup_completed_at: None,
                c2_local_backup_armed: false,
            },
            DurableCopyEvidence {
                artifact_id: other_artifact,
                staged_remote_uri: None,
                backup_completed_at: Some("1766059200"),
                c2_local_backup_armed: false,
            },
            DurableCopyEvidence {
                artifact_id: other_artifact,
                staged_remote_uri: None,
                backup_completed_at: None,
                c2_local_backup_armed: true,
            },
            DurableCopyEvidence {
                artifact_id: pinned,
                staged_remote_uri: Some("not-a-uri"),
                backup_completed_at: None,
                c2_local_backup_armed: false,
            },
            DurableCopyEvidence {
                artifact_id: pinned,
                staged_remote_uri: Some("s3://bucket/missing-region"),
                backup_completed_at: None,
                c2_local_backup_armed: false,
            },
            DurableCopyEvidence {
                artifact_id: pinned,
                staged_remote_uri: Some("s3://bucket/empty-region?region="),
                backup_completed_at: None,
                c2_local_backup_armed: false,
            },
            DurableCopyEvidence {
                artifact_id: pinned,
                staged_remote_uri: None,
                backup_completed_at: Some("not-a-timestamp"),
                c2_local_backup_armed: false,
            },
        ] {
            assert!(
                matches!(
                    assess_plaintext_upgrade_eligibility(&cache, &row, false, invalid),
                    PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
                ),
                "missing, malformed, or mismatched durable copy evidence {invalid:?} must skip to E0"
            );
        }
    }

    // 3. Composite COW files (`cow.plain`, `cow.luks`, plus snapshot-side COW) all skip.
    for rel in [
        "instance/cow.plain",
        "instance/cow.luks",
        "snapshot/cow.plain",
        "snapshot/cow.luks",
        "snapshot/cow.ext4",
    ] {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(cache.join(&id).join(rel), b"cow-bytes").unwrap();
        assert!(
            matches!(
                assess_plaintext_upgrade_eligibility(
                    &cache,
                    &row,
                    false,
                    staged_uri_evidence(&row),
                ),
                PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
            ),
            "composite COW artifact {rel} must skip to E0"
        );
    }

    // 4. Unanimous source execution across row, snapshot.json, and runtime.json.
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            snapshot_json_bytes(
                &id,
                Some(&e1),
                Some(false),
                Some(false),
                row.current_local_artifact_id.unwrap(),
            ),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(
            cache.join(&id).join("snapshot/runtime.json"),
            serde_json::to_vec(&SnapshotExecutionMetadata::new(e1.clone()).unwrap()).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, _id, mut row) = make_plaintext_fixture(&e0);
        row.execution_metadata = Some(e1.clone());
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }

    // 5. Legacy omitted `encrypted` flag in snapshot.json.
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            snapshot_json_bytes(
                &id,
                Some(&e0),
                None,
                None,
                row.current_local_artifact_id.unwrap(),
            ),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::Eligible { .. }
        ));
    }
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            snapshot_json_bytes(
                &id,
                Some(&e0),
                None,
                Some(true),
                row.current_local_artifact_id.unwrap(),
            ),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            snapshot_json_bytes(
                &id,
                Some(&e0),
                None,
                None,
                row.current_local_artifact_id.unwrap(),
            ),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, true, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }

    // 6. Rowless remote restore with no reliable source identity skips to E0.
    {
        let (_tmp, cache, _id, mut row) = make_plaintext_fixture(&e0);
        row.execution_metadata = None;
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
}

#[test]
fn c4_encrypted_conflicting_and_unknown_disks_skip_before_mutation() {
    let (e0, _e1) = compiled_pair();

    // volume_encryption = true on row
    {
        let (_tmp, cache, _id, mut row) = make_plaintext_fixture(&e0);
        row.volume_encryption = true;
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }

    // snapshot.json encrypted = true
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            snapshot_json_bytes(
                &id,
                Some(&e0),
                Some(true),
                Some(false),
                row.current_local_artifact_id.unwrap(),
            ),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }

    // Conflicting instance/snapshot.luks, valid SandboxId rootfs_encryption_source,
    // and malformed sandbox.volume_encryption all skip.
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(cache.join(&id).join("instance/snapshot.luks"), b"luks").unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        let mut root: serde_json::Value = serde_json::from_slice(&snapshot_json_bytes(
            &id,
            Some(&e0),
            Some(false),
            Some(false),
            row.current_local_artifact_id.unwrap(),
        ))
        .unwrap();
        root.as_object_mut().unwrap().insert(
            "rootfs_encryption_source".to_string(),
            serde_json::json!(SandboxId::new().to_string()),
        );
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            serde_json::to_vec(&root).unwrap(),
        )
        .unwrap();
        match assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)) {
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason } => {
                assert!(
                    reason.contains("rootfs_encryption_source"),
                    "expected explicit rootfs_encryption_source guard, got: {reason}"
                );
            }
            PlaintextUpgradeEligibility::Eligible { .. } => {
                panic!("rootfs_encryption_source must skip before mutation");
            }
        }
    }
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        let mut root: serde_json::Value = serde_json::from_slice(&snapshot_json_bytes(
            &id,
            Some(&e0),
            Some(false),
            Some(false),
            row.current_local_artifact_id.unwrap(),
        ))
        .unwrap();
        root["sandbox"]["volume_encryption"] = serde_json::json!("false");
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            serde_json::to_vec(&root).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }

    // Unknown rootfs_diff_format skips; full codec rejects mismatched
    // rootfs_size_bytes and accepts exact match; btrfs-send-v1 ignores stream
    // rootfs_size_bytes when comparing against instance/rootfs.ext4.
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        let mut root: serde_json::Value = serde_json::from_slice(&snapshot_json_bytes(
            &id,
            Some(&e0),
            Some(false),
            Some(false),
            row.current_local_artifact_id.unwrap(),
        ))
        .unwrap();
        root.as_object_mut().unwrap().insert(
            "rootfs_diff_format".to_string(),
            serde_json::json!("zstd-delta-v2"),
        );
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            serde_json::to_vec(&root).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));

        // Full codec with mismatched rootfs_size_bytes -> Skip.
        root.as_object_mut().unwrap().remove("rootfs_diff_format");
        root.as_object_mut().unwrap().insert(
            "rootfs_size_bytes".to_string(),
            serde_json::json!(E0_DISK_BYTES.len() as u64 + 4096),
        );
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            serde_json::to_vec(&root).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));

        // Full codec with exact rootfs_size_bytes -> Eligible.
        root.as_object_mut().unwrap().insert(
            "rootfs_size_bytes".to_string(),
            serde_json::json!(E0_DISK_BYTES.len() as u64),
        );
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            serde_json::to_vec(&root).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::Eligible { .. }
        ));

        // btrfs-send-v1 stream size differs from ext4 file size -> Eligible.
        root.as_object_mut().unwrap().insert(
            "rootfs_diff_format".to_string(),
            serde_json::json!(crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1),
        );
        root.as_object_mut().unwrap().insert(
            "rootfs_size_bytes".to_string(),
            serde_json::json!(E0_DISK_BYTES.len() as u64 + 4096),
        );
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            serde_json::to_vec(&root).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::Eligible { .. }
        ));
    }

    // Snapshot sandbox_id, pinned local_artifact_id, artifact kind/origin, and
    // runtime mismatches all skip.
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        let other_id = SandboxId::new().to_string();
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            snapshot_json_bytes(
                &other_id,
                Some(&e0),
                Some(false),
                Some(false),
                row.current_local_artifact_id.unwrap(),
            ),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, _id, mut row) = make_plaintext_fixture(&e0);
        row.current_local_artifact_id = None;
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, _id, mut row) = make_plaintext_fixture(&e0);
        row.current_local_artifact_id = Some(LocalArtifactId::new());
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, _id, mut row) = make_plaintext_fixture(&e0);
        row.current_local_artifact_origin = Some(ArtifactOrigin::Fork);
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            snapshot_json_bytes_with_pin(
                &id,
                Some(&e0),
                Some(false),
                Some(false),
                SnapshotPin {
                    local_artifact_id: row.current_local_artifact_id,
                    artifact_kind: None,
                    artifact_origin: Some(ArtifactOrigin::Suspend),
                    source_runtime: "fc",
                },
            ),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, _id, mut row) = make_plaintext_fixture(&e0);
        row.runtime = "cloud-hypervisor".to_string();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(
            cache.join(&id).join("snapshot/snapshot.json"),
            snapshot_json_bytes_with_pin(
                &id,
                Some(&e0),
                Some(false),
                Some(false),
                SnapshotPin {
                    local_artifact_id: row.current_local_artifact_id,
                    artifact_kind: Some(ArtifactKind::Full),
                    artifact_origin: Some(ArtifactOrigin::Suspend),
                    source_runtime: "ch",
                },
            ),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }

    // LUKS magic header inside rootfs.ext4
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        let mut luks = b"LUKS\xba\xbe".to_vec();
        luks.resize(64, 0u8);
        std::fs::write(cache.join(&id).join("instance/rootfs.ext4"), &luks).unwrap();
        match assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)) {
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason } => {
                assert!(reason.contains("LUKS"), "{reason}");
            }
            PlaintextUpgradeEligibility::Eligible { .. } => {
                panic!("LUKS-header rootfs must skip before mutation");
            }
        }
    }

    // Non-canonical sandbox path spellings (`id/`, `id/.`, `./id`) fail closed
    // before `openat`, including when the sandbox directory is a symlink.
    {
        let (_tmp, cache, id, _row) = make_plaintext_fixture(&e0);
        let real_dir = cache.join("real-sandbox-target");
        std::fs::rename(cache.join(&id), &real_dir).unwrap();
        std::os::unix::fs::symlink(&real_dir, cache.join(&id)).unwrap();
        for spelling in [
            id.clone(),
            format!("{id}/"),
            format!("{id}/."),
            format!("./{id}"),
        ] {
            open_selected_plaintext_disk(&cache, &spelling).unwrap_err();
        }
    }

    // Missing, short (<6 bytes), oversized, hard-linked, symlinked leaf, or
    // symlinked `instance/` / `snapshot/` / sidecar files all fail closed.
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        let rootfs = cache.join(&id).join("instance/rootfs.ext4");
        std::fs::write(&rootfs, b"tiny").unwrap();
        open_selected_plaintext_disk(&cache, &id).unwrap_err();

        let oversized = std::fs::OpenOptions::new()
            .write(true)
            .open(&rootfs)
            .unwrap();
        oversized
            .set_len(pplx_space_sandbox_model::sandbox_storage::MAX_SANDBOX_ROOTFS_BYTES + 1)
            .unwrap();
        drop(oversized);
        open_selected_plaintext_disk(&cache, &id).unwrap_err();

        std::fs::write(&rootfs, E0_DISK_BYTES).unwrap();
        let hardlink = cache.join(&id).join("instance/rootfs.hardlink");
        std::fs::hard_link(&rootfs, &hardlink).unwrap();
        open_selected_plaintext_disk(&cache, &id).unwrap_err();
        std::fs::remove_file(&hardlink).unwrap();

        std::fs::remove_file(&rootfs).unwrap();
        open_selected_plaintext_disk(&cache, &id).unwrap_err();

        let decoy = cache.join(&id).join("decoy.ext4");
        std::fs::write(&decoy, E0_DISK_BYTES).unwrap();
        std::os::unix::fs::symlink(&decoy, &rootfs).unwrap();
        open_selected_plaintext_disk(&cache, &id).unwrap_err();

        // Symlinked sidecars (`runtime.json`, `metadata.json`) and symlinked
        // `snapshot/` fail closed through pinned openat.
        std::fs::remove_file(&rootfs).unwrap();
        std::fs::write(&rootfs, E0_DISK_BYTES).unwrap();
        let runtime_target = cache.join(&id).join("runtime-target.json");
        std::fs::rename(
            cache.join(&id).join("snapshot/runtime.json"),
            &runtime_target,
        )
        .unwrap();
        std::os::unix::fs::symlink(
            &runtime_target,
            cache.join(&id).join("snapshot/runtime.json"),
        )
        .unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
        std::fs::remove_file(cache.join(&id).join("snapshot/runtime.json")).unwrap();
        std::fs::rename(
            &runtime_target,
            cache.join(&id).join("snapshot/runtime.json"),
        )
        .unwrap();

        let meta_target = cache.join(&id).join("meta-target.json");
        std::fs::rename(cache.join(&id).join("metadata.json"), &meta_target).unwrap();
        std::os::unix::fs::symlink(&meta_target, cache.join(&id).join("metadata.json")).unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
        std::fs::remove_file(cache.join(&id).join("metadata.json")).unwrap();
        std::fs::rename(&meta_target, cache.join(&id).join("metadata.json")).unwrap();

        let alt_snapshot = cache.join(&id).join("alt_snapshot");
        std::fs::rename(cache.join(&id).join("snapshot"), &alt_snapshot).unwrap();
        std::os::unix::fs::symlink(&alt_snapshot, cache.join(&id).join("snapshot")).unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));

        let alt_instance = cache.join(&id).join("alt_instance");
        std::fs::create_dir_all(&alt_instance).unwrap();
        std::fs::write(alt_instance.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();
        std::fs::remove_dir_all(cache.join(&id).join("instance")).unwrap();
        std::os::unix::fs::symlink(&alt_instance, cache.join(&id).join("instance")).unwrap();
        open_selected_plaintext_disk(&cache, &id).unwrap_err();
    }

    // Corrupt metadata.json
    {
        let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
        std::fs::write(cache.join(&id).join("metadata.json"), b"{not-json").unwrap();
        assert!(matches!(
            assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row)),
            PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
        ));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn c4_search_only_instance_dir_traverses_with_o_path() {
    use std::os::unix::fs::PermissionsExt as _;

    let (e0, _e1) = compiled_pair();
    let (_tmp, cache, id, row) = make_plaintext_fixture(&e0);
    let instance_dir = cache.join(&id).join("instance");
    // Match node-manager's search-only `instance/` mode (`02710` for the
    // `SPACE_CACHE_RW` group): execute-only (no read bit) on the directory.
    std::fs::set_permissions(&instance_dir, std::fs::Permissions::from_mode(0o111)).unwrap();
    let outcome =
        assess_plaintext_upgrade_eligibility(&cache, &row, false, staged_uri_evidence(&row));
    // Restore writable/readable permissions before TempDir cleanup.
    std::fs::set_permissions(&instance_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        matches!(outcome, PlaintextUpgradeEligibility::Eligible { .. }),
        "search-only instance/ directory must traverse via O_PATH on Linux: {outcome:?}"
    );
}

#[test]
fn c4_dm_mapper_and_loop_probe_uses_sys_block_without_dev_mapper() {
    let tmp = tempfile::tempdir().unwrap();
    let sys_block = tmp.path().join("sys_block");
    let missing_mapper = tmp.path().join("no_dev_mapper");
    let cache = tmp.path().join("cache");
    let id = SandboxId::new().to_string();
    std::fs::create_dir_all(&sys_block).unwrap();
    std::fs::create_dir_all(cache.join(&id).join("instance")).unwrap();

    // Missing /dev/mapper (container boundary) with clean /sys/block -> false.
    assert!(!dm_mapper_or_loop_present_in(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true
    ));

    // Missing /sys/block when required (Linux) fails closed -> true.
    assert!(dm_mapper_or_loop_present_in(
        &tmp.path().join("missing_sys_block"),
        &missing_mapper,
        &cache,
        &id,
        true
    ));

    // Active dm-mapper exposed via /sys/block/dm-0/dm/name (no /dev/mapper node).
    let dm0 = sys_block.join("dm-0/dm");
    std::fs::create_dir_all(&dm0).unwrap();
    std::fs::write(dm0.join("name"), format!("sbxroot-{id}-cow\n")).unwrap();
    assert!(dm_mapper_or_loop_present_in(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true
    ));
    std::fs::write(dm0.join("name"), format!("sbxvol-{id}-snapshot\n")).unwrap();
    assert!(dm_mapper_or_loop_present_in(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true
    ));
    std::fs::remove_dir_all(sys_block.join("dm-0")).unwrap();

    // Active loop device backed by a file under `<cache>/<id>/`.
    let loop0 = sys_block.join("loop0/loop");
    std::fs::create_dir_all(&loop0).unwrap();
    std::fs::write(
        loop0.join("backing_file"),
        format!("{}/{id}/instance/cow.plain (deleted)\n", cache.display()),
    )
    .unwrap();
    assert!(dm_mapper_or_loop_present_in(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true
    ));
    std::fs::remove_dir_all(sys_block.join("loop0")).unwrap();

    // Dangling or active /dev/mapper entry when /dev/mapper is present -> true.
    let mapper_dir = tmp.path().join("dev_mapper");
    std::fs::create_dir_all(&mapper_dir).unwrap();
    std::os::unix::fs::symlink("../dm-9", mapper_dir.join(format!("sbxroot-{id}"))).unwrap();
    assert!(dm_mapper_or_loop_present_in(
        &sys_block,
        &mapper_dir,
        &cache,
        &id,
        true
    ));
}

#[test]
fn c4_local_and_remote_restore_locality_classification() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = tmp.path().join("cache");
    let sbx_id = SandboxId::new().to_string();
    let snap_dir = cache.join(&sbx_id).join("snapshot");
    std::fs::create_dir_all(&snap_dir).unwrap();
    std::fs::write(snap_dir.join("vmstate"), b"v").unwrap();
    std::fs::write(snap_dir.join("memory"), b"m").unwrap();
    std::fs::write(snap_dir.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();

    // Materialized local snapshot with SourceNode placement -> Local.
    assert_eq!(
        classify_restore_locality(
            &cache,
            &sbx_id,
            SuspendRestorePlacement::SourceNode,
            Some(VALID_REMOTE_URI),
            None,
            false,
        ),
        RestoreLocality::Local
    );

    // RemoteOnly with URI -> Remote.
    assert_eq!(
        classify_restore_locality(
            &cache,
            &sbx_id,
            SuspendRestorePlacement::RemoteOnly,
            Some(VALID_REMOTE_URI),
            None,
            false,
        ),
        RestoreLocality::Remote {
            storage_uri: Some(VALID_REMOTE_URI.to_string()),
            reason: RestoreSourceSelection::RemoteUriSelected,
        }
    );

    // OtherNode with URI -> Remote.
    assert_eq!(
        classify_restore_locality(
            &cache,
            &sbx_id,
            SuspendRestorePlacement::OtherNode,
            Some("s3://bucket/other?region=us-east-1"),
            None,
            false,
        ),
        RestoreLocality::Remote {
            storage_uri: Some("s3://bucket/other?region=us-east-1".to_string()),
            reason: RestoreSourceSelection::RemoteUriSelected,
        }
    );

    // Missing local files -> Remote (RemoteLocalFilesMissing).
    let missing_id = SandboxId::new().to_string();
    assert_eq!(
        classify_restore_locality(
            &cache,
            &missing_id,
            SuspendRestorePlacement::SourceNode,
            None,
            None,
            false,
        ),
        RestoreLocality::Remote {
            storage_uri: None,
            reason: RestoreSourceSelection::RemoteLocalFilesMissing,
        }
    );

    // Already-staged remote provenance with matching/absent selected URI -> Remote.
    assert_eq!(
        classify_restore_locality(
            &cache,
            &sbx_id,
            SuspendRestorePlacement::SourceNode,
            None,
            Some("s3://bucket/already-staged?region=us-east-1"),
            false,
        ),
        RestoreLocality::Remote {
            storage_uri: Some("s3://bucket/already-staged?region=us-east-1".to_string()),
            reason: RestoreSourceSelection::RemoteUriSelected,
        }
    );

    // Stale already-staged URI must NOT override a newer selected URI or pending replacement.
    assert_eq!(
        classify_restore_locality(
            &cache,
            &sbx_id,
            SuspendRestorePlacement::RemoteOnly,
            Some("s3://bucket/newer?region=us-east-1"),
            Some("s3://bucket/stale?region=us-east-1"),
            false,
        ),
        RestoreLocality::Remote {
            storage_uri: Some("s3://bucket/newer?region=us-east-1".to_string()),
            reason: RestoreSourceSelection::RemoteUriSelected,
        }
    );
    assert_eq!(
        classify_restore_locality(
            &cache,
            &sbx_id,
            SuspendRestorePlacement::SourceNode,
            Some("s3://bucket/newer?region=us-east-1"),
            Some("s3://bucket/stale?region=us-east-1"),
            true,
        ),
        RestoreLocality::Remote {
            storage_uri: Some("s3://bucket/newer?region=us-east-1".to_string()),
            reason: RestoreSourceSelection::RemoteUriSelected,
        }
    );
}

#[tokio::test]
async fn c4_live_gate_query_fails_closed_when_capability_absent_or_off() {
    let off_node = FakeNodeManager::default()
        .unary("GetCloneCapabilities", |_: CloneCapabilitiesRequest| {
            Ok(CloneCapabilitiesResponse {
                attempt_disk_launch: true,
                attempt_disk_launch_enabled: false,
                ..Default::default()
            })
        })
        .serve();
    assert!(!node_cold_boot_restore_gate_open(&off_node.connector()).await);

    let unsupported_node = FakeNodeManager::default()
        .unary("GetCloneCapabilities", |_: CloneCapabilitiesRequest| {
            Ok(CloneCapabilitiesResponse {
                attempt_disk_launch: false,
                attempt_disk_launch_enabled: true,
                ..Default::default()
            })
        })
        .serve();
    assert!(!node_cold_boot_restore_gate_open(&unsupported_node.connector()).await);

    let unimpl_node = FakeNodeManager::default()
        .unary("GetCloneCapabilities", |_: CloneCapabilitiesRequest| {
            Err::<CloneCapabilitiesResponse, Status>(Status::unimplemented("old node-manager"))
        })
        .serve();
    assert!(!node_cold_boot_restore_gate_open(&unimpl_node.connector()).await);

    let stalled_node = FakeNodeManager::default()
        .unary_async(
            "GetCloneCapabilities",
            |_: CloneCapabilitiesRequest| async {
                std::future::pending::<Result<CloneCapabilitiesResponse, Status>>().await
            },
        )
        .serve();
    assert!(
        !node_cold_boot_restore_gate_open_with_timeout(
            &stalled_node.connector(),
            Duration::from_millis(50),
        )
        .await
    );

    let on_node = FakeNodeManager::default()
        .unary("GetCloneCapabilities", |_: CloneCapabilitiesRequest| {
            Ok(CloneCapabilitiesResponse {
                attempt_disk_launch: true,
                attempt_disk_launch_enabled: true,
                ..Default::default()
            })
        })
        .serve();
    assert!(node_cold_boot_restore_gate_open(&on_node.connector()).await);
}
