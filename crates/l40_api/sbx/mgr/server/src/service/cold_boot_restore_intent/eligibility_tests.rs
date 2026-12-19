//! Standalone tests for C4 plaintext skip-gate parity, restore locality
//! classification, disk eligibility, and live node-manager gate probing.

use std::path::{Path, PathBuf};
use std::time::Duration;

use pplx_space_artifact_model::SandboxArtifactMetadata;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{ExecutionMetadata, SnapshotExecutionMetadata};
use pplx_space_node_mgr_client::proto::{CloneCapabilitiesRequest, CloneCapabilitiesResponse};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use serde_json::{Value, json};
use tonic::Status;

use super::{
    DurableCopyEvidence, PlaintextUpgradeEligibility, RestoreLocality, SYS_BLOCK_RESCAN_DELAYS,
    assess_plaintext_upgrade_eligibility,
    assess_plaintext_upgrade_eligibility_with_subvolume_probe, classify_restore_locality,
    dm_mapper_or_loop_present_in, dm_mapper_or_loop_present_in_with,
    node_cold_boot_restore_gate_open, node_cold_boot_restore_gate_open_with_timeout,
    open_selected_plaintext_disk,
};
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::recovery_cross_node::{RestoreSourceSelection, SuspendRestorePlacement};
use crate::state::SandboxState;

const E0_DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";
const ONE_MIB_BYTES: u64 = 1024 * 1024;
const VALID_REMOTE_URI: &str = "s3://bucket/snap?region=us-east-1";

fn compiled_pair() -> (ExecutionMetadata, ExecutionMetadata) {
    let compiled = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let e0 = compiled[0].clone();
    let target_ref = e0.upgrade_targets()[0];
    let e1 = compiled
        .iter()
        .find(|env| env.definition().reference() == target_ref)
        .expect("certified upgrade target must exist in catalog");
    (
        e0.definition().execution_requirements().unwrap(),
        e1.definition().execution_requirements().unwrap(),
    )
}

fn dur(
    artifact_id: Option<LocalArtifactId>,
    staged_remote_uri: Option<&'static str>,
    backup_completed_at: Option<&'static str>,
    c2_local_backup_armed: bool,
) -> DurableCopyEvidence<'static> {
    DurableCopyEvidence {
        artifact_id,
        staged_remote_uri,
        backup_completed_at,
        c2_local_backup_armed,
    }
}

fn snapshot_json_value(id: &str, exec: &ExecutionMetadata, art: LocalArtifactId) -> Value {
    let meta = crate::snapshot_upload::SnapshotMeta {
        version: crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
        execution: Some(SnapshotExecutionMetadata::new(exec.clone()).unwrap()),
        sandbox_id: id.to_string(),
        size_bytes: E0_DISK_BYTES.len() as u64,
        rootfs_size_bytes: Some(E0_DISK_BYTES.len() as u64),
        created_at: "2026-12-18T00:00:00Z".to_string(),
        source: crate::snapshot_upload::SnapshotSource {
            runtime: "fc".to_string(),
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
        encrypted: false,
        rootfs_encryption_source: None,
        local_artifact_id: Some(art),
        artifact_kind: Some(ArtifactKind::Full),
        artifact_origin: Some(ArtifactOrigin::Suspend),
        artifact_snapshot_name: None,
    };
    let mut root = serde_json::to_value(&meta).unwrap();
    root["encrypted"] = json!(false);
    root["sandbox"]["volume_encryption"] = json!(false);
    root
}

struct Fixture {
    _tmp: tempfile::TempDir,
    cache: PathBuf,
    id: String,
    conn: crate::db::Connection,
    row: crate::db::SandboxRow,
}

impl Fixture {
    fn new(e0: &ExecutionMetadata) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("cache");
        let id = SandboxId::new();
        let sbx_id = id.to_string();
        let art = LocalArtifactId::new();
        let sbx_dir = cache.join(&sbx_id);
        std::fs::create_dir_all(sbx_dir.join("instance")).unwrap();
        std::fs::create_dir_all(sbx_dir.join("snapshot")).unwrap();
        std::fs::write(sbx_dir.join("instance/rootfs.ext4"), E0_DISK_BYTES).unwrap();
        let meta = SandboxArtifactMetadata::new(id, e0.clone(), "seed".parse().unwrap(), None);
        std::fs::write(
            sbx_dir.join("metadata.json"),
            serde_json::to_vec(&meta).unwrap(),
        )
        .unwrap();
        let rt = SnapshotExecutionMetadata::new(e0.clone()).unwrap();
        std::fs::write(
            sbx_dir.join("snapshot/runtime.json"),
            serde_json::to_vec(&rt).unwrap(),
        )
        .unwrap();
        let snap = snapshot_json_value(&sbx_id, e0, art);
        std::fs::write(
            sbx_dir.join("snapshot/snapshot.json"),
            serde_json::to_vec(&snap).unwrap(),
        )
        .unwrap();
        let conn = crate::db::test_conn();
        crate::db::fixture::insert_test_sandbox(&conn, &sbx_id, SandboxState::Suspended);
        crate::db::upsert_sandbox_execution_metadata(&conn, &sbx_id, e0).unwrap();
        crate::db::adopt_suspended_local_artifact(
            &conn,
            &sbx_id,
            art,
            &sbx_dir.join("snapshot").to_string_lossy(),
        )
        .unwrap();
        let mut row = crate::db::get_sandbox(&conn, &sbx_id).unwrap().unwrap();
        row.runtime = e0.runtime().kind.as_str().to_string();
        Self {
            _tmp: tmp,
            cache,
            id: sbx_id,
            conn,
            row,
        }
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.cache.join(&self.id).join(rel)
    }

    fn mutate_snap(&self, f: impl FnOnce(&mut Value)) {
        let p = self.path("snapshot/snapshot.json");
        let mut val: Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        f(&mut val);
        std::fs::write(&p, serde_json::to_vec(&val).unwrap()).unwrap();
    }

    fn set_snap(&self, key: &str, value: Value) {
        self.mutate_snap(|v| v[key] = value);
    }

    fn set_snap_nested(&self, outer: &str, inner: &str, value: Value) {
        self.mutate_snap(|v| v[outer][inner] = value);
    }

    fn rm_snap(&self, key: &str) {
        self.mutate_snap(|v| {
            v.as_object_mut().unwrap().remove(key);
        });
    }

    fn set_sparse_disk_len(&self, bytes: u64) {
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(self.path("instance/rootfs.ext4"))
            .unwrap();
        f.set_len(bytes).unwrap();
    }

    fn staged_uri(&self) -> DurableCopyEvidence<'static> {
        dur(
            self.row.current_local_artifact_id,
            Some(VALID_REMOTE_URI),
            None,
            false,
        )
    }

    fn assess(
        &self,
        mapper: bool,
        durable: DurableCopyEvidence<'_>,
    ) -> PlaintextUpgradeEligibility {
        assess_plaintext_upgrade_eligibility_with_subvolume_probe(
            &self.conn,
            &self.cache,
            &self.row,
            mapper,
            durable,
            |_| Ok(true),
        )
    }
}

#[test]
fn c4_skip_gate_parity_and_durability_matrix() {
    let (e0, _) = compiled_pair();
    let fx = Fixture::new(&e0);
    // Clean remote/suspend layout without `snapshot/runtime.json` reaches identical disk selection.
    std::fs::remove_file(fx.path("snapshot/runtime.json")).unwrap();
    let pinned = fx.row.current_local_artifact_id;
    let local_res = fx.assess(
        false,
        dur(pinned, None, Some("2026-12-18T12:00:00Z"), false),
    );
    let remote_res = fx.assess(false, fx.staged_uri());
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
            assert_eq!(ld, rd);
        }
        other => panic!("both local and remote fixtures must be Eligible: {other:?}"),
    }

    let other = Some(LocalArtifactId::new());
    let cases = [
        (true, dur(pinned, Some(VALID_REMOTE_URI), None, false)),
        (true, dur(pinned, None, Some("1766059200"), false)),
        (true, dur(pinned, None, Some("2026-12-18T12:00:00Z"), false)),
        (true, dur(pinned, None, None, true)),
        (false, DurableCopyEvidence::default()),
        (
            false,
            dur(None, Some(VALID_REMOTE_URI), Some("1766059200"), true),
        ),
        (false, dur(other, Some(VALID_REMOTE_URI), None, false)),
        (false, dur(other, None, Some("1766059200"), false)),
        (false, dur(other, None, None, true)),
        (false, dur(pinned, Some("not-a-uri"), None, false)),
        (
            false,
            dur(pinned, Some("s3://bucket/missing-region"), None, false),
        ),
        (
            false,
            dur(
                pinned,
                Some("s3://bucket/empty-region?region="),
                None,
                false,
            ),
        ),
        (false, dur(pinned, None, Some("not-a-timestamp"), false)),
    ];
    for (expect_eligible, durable) in cases {
        let got = fx.assess(false, durable);
        assert_eq!(
            matches!(got, PlaintextUpgradeEligibility::Eligible { .. }),
            expect_eligible,
            "durable={durable:?}, got={got:?}"
        );
    }
}

#[test]
fn c4_eligibility_table_covers_encryption_cow_identity_capacity_and_subvolume() {
    let (e0, e1) = compiled_pair();
    let btrfs_send = crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1;

    // Conflicting composite COW / encrypted artifacts in instance/ and snapshot/.
    for rel in [
        "instance/cow.plain",
        "instance/cow.luks",
        "instance/snapshot.luks",
        "snapshot/cow.plain",
        "snapshot/cow.luks",
        "snapshot/cow.ext4",
    ] {
        let fx = Fixture::new(&e0);
        std::fs::write(fx.path(rel), b"conflict").unwrap();
        assert!(
            matches!(
                fx.assess(false, fx.staged_uri()),
                PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
            ),
            "{rel} must skip"
        );
    }

    type MutFn = fn(&mut Fixture, &ExecutionMetadata, &str);
    let cases: &[(&str, bool, bool, Option<&str>, MutFn)] = &[
        (
            "legacy omitted encrypted clean",
            false,
            true,
            None,
            |fx, _, _| {
                fx.mutate_snap(|v| {
                    v.as_object_mut().unwrap().remove("encrypted");
                    v["sandbox"]
                        .as_object_mut()
                        .unwrap()
                        .remove("volume_encryption");
                });
            },
        ),
        (
            "legacy omitted encrypted + sandbox.volume_encryption=true",
            false,
            false,
            None,
            |fx, _, _| {
                fx.rm_snap("encrypted");
                fx.set_snap_nested("sandbox", "volume_encryption", json!(true));
            },
        ),
        (
            "legacy omitted encrypted + active mapper",
            true,
            false,
            None,
            |fx, _, _| {
                fx.rm_snap("encrypted");
            },
        ),
        (
            "row volume_encryption=true",
            false,
            false,
            None,
            |fx, _, _| fx.row.volume_encryption = true,
        ),
        (
            "snapshot.json encrypted=true",
            false,
            false,
            None,
            |fx, _, _| fx.set_snap("encrypted", json!(true)),
        ),
        (
            "snapshot.json rootfs_encryption_source",
            false,
            false,
            Some("rootfs_encryption_source"),
            |fx, _, _| {
                fx.set_snap(
                    "rootfs_encryption_source",
                    json!(SandboxId::new().to_string()),
                );
            },
        ),
        (
            "malformed sandbox.volume_encryption",
            false,
            false,
            None,
            |fx, _, _| {
                fx.set_snap_nested("sandbox", "volume_encryption", json!("false"));
            },
        ),
        (
            "snapshot.json execution disagrees",
            false,
            false,
            None,
            |fx, e1, _| {
                let ex = SnapshotExecutionMetadata::new(e1.clone()).unwrap();
                fx.set_snap("execution", serde_json::to_value(ex).unwrap());
            },
        ),
        (
            "runtime.json execution disagrees",
            false,
            false,
            None,
            |fx, e1, _| {
                let ex = SnapshotExecutionMetadata::new(e1.clone()).unwrap();
                std::fs::write(
                    fx.path("snapshot/runtime.json"),
                    serde_json::to_vec(&ex).unwrap(),
                )
                .unwrap();
            },
        ),
        (
            "row execution disagrees",
            false,
            false,
            None,
            |fx, e1, _| fx.row.execution_metadata = Some(e1.clone()),
        ),
        (
            "rowless missing execution_metadata",
            false,
            false,
            None,
            |fx, _, _| fx.row.execution_metadata = None,
        ),
        (
            "unknown rootfs_diff_format",
            false,
            false,
            None,
            |fx, _, _| {
                fx.set_snap("rootfs_diff_format", json!("zstd-delta-v2"));
            },
        ),
        (
            "full codec mismatched rootfs_size_bytes",
            false,
            false,
            None,
            |fx, _, _| {
                fx.set_snap(
                    "rootfs_size_bytes",
                    json!(E0_DISK_BYTES.len() as u64 + 4096),
                );
            },
        ),
        (
            "btrfs-send-v1 ignores stream size when capacity matches",
            false,
            true,
            None,
            |fx, _, fmt| {
                fx.set_sparse_disk_len(ONE_MIB_BYTES);
                fx.row.rootfs_size_mb = Some(1);
                fx.set_snap("rootfs_diff_format", json!(fmt));
                fx.set_snap("rootfs_size_bytes", json!(4096));
                fx.set_snap_nested("source", "rootfs_size_mib", json!(1));
            },
        ),
        (
            "btrfs-send-v1 mismatched source.rootfs_size_mib",
            false,
            false,
            Some("rootfs_size_mib"),
            |fx, _, fmt| {
                fx.set_sparse_disk_len(ONE_MIB_BYTES);
                fx.set_snap("rootfs_diff_format", json!(fmt));
                fx.set_snap_nested("source", "rootfs_size_mib", json!(2));
            },
        ),
        (
            "btrfs-send-v1 mismatched row rootfs_size_mb",
            false,
            false,
            Some("rootfs_size_mb"),
            |fx, _, fmt| {
                fx.set_sparse_disk_len(ONE_MIB_BYTES);
                fx.row.rootfs_size_mb = Some(2);
                fx.set_snap("rootfs_diff_format", json!(fmt));
            },
        ),
        (
            "invalid zero source.rootfs_size_mib",
            false,
            false,
            Some("invalid"),
            |fx, _, _| {
                fx.set_snap_nested("source", "rootfs_size_mib", json!(0));
            },
        ),
        (
            "full codec mismatched source.rootfs_size_mib",
            false,
            false,
            Some("rootfs_size_mib"),
            |fx, _, _| {
                fx.set_snap_nested("source", "rootfs_size_mib", json!(1));
            },
        ),
        (
            "snapshot sandbox_id mismatch",
            false,
            false,
            None,
            |fx, _, _| {
                fx.set_snap("sandbox_id", json!(SandboxId::new().to_string()));
            },
        ),
        (
            "missing row current_local_artifact_id",
            false,
            false,
            None,
            |fx, _, _| {
                fx.row.current_local_artifact_id = None;
            },
        ),
        (
            "mismatched row current_local_artifact_id",
            false,
            false,
            None,
            |fx, _, _| {
                fx.row.current_local_artifact_id = Some(LocalArtifactId::new());
            },
        ),
        (
            "non-suspend row artifact origin",
            false,
            false,
            None,
            |fx, _, _| {
                fx.row.current_local_artifact_origin = Some(ArtifactOrigin::Fork);
            },
        ),
        (
            "missing snapshot artifact_kind",
            false,
            false,
            None,
            |fx, _, _| fx.rm_snap("artifact_kind"),
        ),
        ("row runtime disagrees", false, false, None, |fx, _, _| {
            fx.row.runtime = "cloud-hypervisor".into()
        }),
        (
            "snapshot source.runtime disagrees",
            false,
            false,
            None,
            |fx, _, _| {
                fx.set_snap_nested("source", "runtime", json!("ch"));
            },
        ),
        (
            "LUKS magic inside rootfs.ext4",
            false,
            false,
            Some("LUKS"),
            |fx, _, _| {
                let mut luks = b"LUKS\xba\xbe".to_vec();
                luks.resize(64, 0u8);
                std::fs::write(fx.path("instance/rootfs.ext4"), &luks).unwrap();
            },
        ),
        ("corrupt metadata.json", false, false, None, |fx, _, _| {
            std::fs::write(fx.path("metadata.json"), b"{not-json").unwrap();
        }),
    ];
    for &(label, mapper, expect_eligible, needle, mutate) in cases {
        let mut fx = Fixture::new(&e0);
        mutate(&mut fx, &e1, btrfs_send);
        let outcome = fx.assess(mapper, fx.staged_uri());
        match (&outcome, expect_eligible) {
            (PlaintextUpgradeEligibility::Eligible { .. }, true) => {}
            (PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason }, false) => {
                if let Some(n) = needle {
                    assert!(reason.contains(n), "{label}: expected {n:?} in {reason}");
                }
            }
            _ => panic!("{label}: expected eligible={expect_eligible}, got {outcome:?}"),
        }
    }

    // Pinned artifact must also match a registered full-suspend local_artifacts store row.
    for (label, mutate, needle) in [
        (
            "dangling local_artifacts pin",
            (|fx: &mut Fixture| {
                let id = fx.row.current_local_artifact_id.unwrap().to_string();
                fx.conn
                    .execute(
                        "DELETE FROM local_artifacts WHERE local_artifact_id = ?1",
                        [id.as_str()],
                    )
                    .unwrap();
            }) as fn(&mut Fixture),
            "not registered in local_artifacts",
        ),
        (
            "foreign sandbox local_artifacts row",
            |fx| {
                let other = SandboxId::new().to_string();
                crate::db::fixture::insert_test_sandbox(&fx.conn, &other, SandboxState::Suspended);
                let id = fx.row.current_local_artifact_id.unwrap().to_string();
                fx.conn
                    .execute(
                        "UPDATE local_artifacts SET sandbox_id = ?1 WHERE local_artifact_id = ?2",
                        [other.as_str(), id.as_str()],
                    )
                    .unwrap();
            },
            "disagrees with full suspend checkpoint pin",
        ),
        (
            "non-suspend origin local_artifacts row",
            |fx| {
                let id = fx.row.current_local_artifact_id.unwrap().to_string();
                fx.conn
                    .execute(
                        "UPDATE local_artifacts SET artifact_origin = 'snapshot', snapshot_name = 'snap-1' WHERE local_artifact_id = ?1",
                        [id.as_str()],
                    )
                    .unwrap();
            },
            "disagrees with full suspend checkpoint pin",
        ),
    ] {
        let mut fx = Fixture::new(&e0);
        mutate(&mut fx);
        let outcome = fx.assess(false, fx.staged_uri());
        assert!(
            matches!(outcome, PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { ref reason } if reason.contains(needle)),
            "{label}: expected {needle:?}, got {outcome:?}"
        );
    }

    // Legacy plain-directory instance/ (not a btrfs subvolume) and probe errors both skip.
    let fx = Fixture::new(&e0);
    let real_non_btrfs =
        assess_plaintext_upgrade_eligibility(&fx.conn, &fx.cache, &fx.row, false, fx.staged_uri());
    assert!(
        matches!(real_non_btrfs, PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { ref reason } if reason.contains("btrfs subvolume")),
        "default probe on tempdir: got {real_non_btrfs:?}"
    );
    for (label, is_err) in [
        ("non-subvolume instance/", false),
        ("subvolume probe error", true),
    ] {
        let outcome = assess_plaintext_upgrade_eligibility_with_subvolume_probe(
            &fx.conn,
            &fx.cache,
            &fx.row,
            false,
            fx.staged_uri(),
            |_| {
                if is_err {
                    Err(std::io::Error::other("statfs failed"))
                } else {
                    Ok(false)
                }
            },
        );
        assert!(
            matches!(outcome, PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { ref reason } if reason.contains("btrfs subvolume")),
            "{label}: got {outcome:?}"
        );
    }
}

#[test]
fn c4_pinned_path_traversal_rejects_symlinks_hardlinks_and_bad_sizes() {
    let (e0, _) = compiled_pair();

    // Symlinked sandbox dir + non-canonical spellings fail closed before openat.
    let fx = Fixture::new(&e0);
    let real_dir = fx.cache.join("real-sandbox-target");
    std::fs::rename(fx.cache.join(&fx.id), &real_dir).unwrap();
    std::os::unix::fs::symlink(&real_dir, fx.cache.join(&fx.id)).unwrap();
    for s in [
        fx.id.clone(),
        format!("{}/", fx.id),
        format!("{}/.", fx.id),
        format!("./{}", fx.id),
    ] {
        open_selected_plaintext_disk(&fx.cache, &s).unwrap_err();
    }

    // Tiny, oversized, hard-linked, missing, symlinked rootfs, and symlinked instance/.
    let fx = Fixture::new(&e0);
    let rootfs = fx.path("instance/rootfs.ext4");
    std::fs::write(&rootfs, b"tiny").unwrap();
    open_selected_plaintext_disk(&fx.cache, &fx.id).unwrap_err();

    fx.set_sparse_disk_len(pplx_space_sandbox_model::sandbox_storage::MAX_SANDBOX_ROOTFS_BYTES + 1);
    open_selected_plaintext_disk(&fx.cache, &fx.id).unwrap_err();

    std::fs::write(&rootfs, E0_DISK_BYTES).unwrap();
    let hl = fx.path("instance/rootfs.hardlink");
    std::fs::hard_link(&rootfs, &hl).unwrap();
    open_selected_plaintext_disk(&fx.cache, &fx.id).unwrap_err();
    std::fs::remove_file(&hl).unwrap();

    std::fs::remove_file(&rootfs).unwrap();
    open_selected_plaintext_disk(&fx.cache, &fx.id).unwrap_err();

    let decoy = fx.path("decoy.ext4");
    std::fs::write(&decoy, E0_DISK_BYTES).unwrap();
    std::os::unix::fs::symlink(&decoy, &rootfs).unwrap();
    open_selected_plaintext_disk(&fx.cache, &fx.id).unwrap_err();

    for rel in ["snapshot/runtime.json", "metadata.json", "snapshot"] {
        let fx = Fixture::new(&e0);
        let p = fx.path(rel);
        let target = fx.path("symlink-target");
        std::fs::rename(&p, &target).unwrap();
        std::os::unix::fs::symlink(&target, &p).unwrap();
        assert!(
            matches!(
                fx.assess(false, fx.staged_uri()),
                PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { .. }
            ),
            "symlinked {rel} must skip"
        );
    }

    let alt = fx.path("alt_instance");
    std::fs::create_dir_all(&alt).unwrap();
    std::fs::write(alt.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();
    std::fs::remove_dir_all(fx.path("instance")).unwrap();
    std::os::unix::fs::symlink(&alt, fx.path("instance")).unwrap();
    open_selected_plaintext_disk(&fx.cache, &fx.id).unwrap_err();

    // Production uid:uid 0o660 jail disk behind 02710 instance/: openat returns EACCES for sbxmgr
    // (foreign effective_uid) while fstatat succeeds; accept foreign owner-readable EACCES, reject
    // same-uid EACCES, 0o000 EACCES, and non-EACCES errors.
    {
        use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

        let fx = Fixture::new(&e0);
        let rootfs = fx.path("instance/rootfs.ext4");
        std::fs::set_permissions(&rootfs, std::fs::Permissions::from_mode(0o660)).unwrap();
        let meta = std::fs::metadata(&rootfs).unwrap();
        let sbx_fd = super::open_pinned_sandbox_dir(&fx.cache, &fx.id).unwrap();
        let inst_fd = super::open_pinned_subdir(&sbx_fd, &fx.id, "instance").unwrap();

        let disk = super::open_selected_plaintext_disk_in_with(
            &inst_fd,
            &fx.id,
            meta.uid().wrapping_add(1),
            |_, _| Err(nix::errno::Errno::EACCES),
        )
        .expect("foreign owner-readable 0o660 rootfs must succeed on EACCES");
        assert_eq!(
            (disk.dev, disk.ino, disk.len),
            (meta.dev(), meta.ino(), meta.len())
        );

        super::open_selected_plaintext_disk_in_with(&inst_fd, &fx.id, meta.uid(), |_, _| {
            Err(nix::errno::Errno::EACCES)
        })
        .expect_err("same-uid EACCES must fail closed");

        super::open_selected_plaintext_disk_in_with(
            &inst_fd,
            &fx.id,
            meta.uid().wrapping_add(1),
            |_, _| Err(nix::errno::Errno::EIO),
        )
        .expect_err("non-EACCES open error must fail closed");

        std::fs::set_permissions(&rootfs, std::fs::Permissions::from_mode(0o000)).unwrap();
        let res = super::open_selected_plaintext_disk_in_with(
            &inst_fd,
            &fx.id,
            meta.uid().wrapping_add(1),
            |_, _| Err(nix::errno::Errno::EACCES),
        );
        std::fs::set_permissions(&rootfs, std::fs::Permissions::from_mode(0o660)).unwrap();
        res.expect_err("0o000 rootfs must fail closed even for foreign uid");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn c4_search_only_instance_dir_traverses_and_probes_subvolume_with_o_path() {
    use std::os::unix::fs::PermissionsExt as _;

    let (e0, _) = compiled_pair();
    let fx = Fixture::new(&e0);
    let inst = fx.path("instance");
    // Match node-manager's search-only `instance/` mode (`02710` for SPACE_CACHE_RW).
    std::fs::set_permissions(&inst, std::fs::Permissions::from_mode(0o111)).unwrap();
    let stubbed = fx.assess(false, fx.staged_uri());
    let sbx_fd = super::open_pinned_sandbox_dir(&fx.cache, &fx.id).unwrap();
    let inst_fd = super::open_pinned_subdir(&sbx_fd, &fx.id, "instance").unwrap();
    let probe_res = super::pinned_dir_is_btrfs_subvolume(&inst_fd);
    let real_outcome =
        assess_plaintext_upgrade_eligibility(&fx.conn, &fx.cache, &fx.row, false, fx.staged_uri());
    std::fs::set_permissions(&inst, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(
        matches!(stubbed, PlaintextUpgradeEligibility::Eligible { .. }),
        "{stubbed:?}"
    );
    assert!(
        matches!(probe_res, Ok(false)),
        "O_PATH statfs probe returned {probe_res:?}"
    );
    assert!(
        matches!(real_outcome, PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { ref reason } if reason.contains("not a btrfs subvolume")),
        "{real_outcome:?}"
    );
}

#[test]
fn c4_dm_mapper_and_loop_probe_uses_sys_block_and_rescans_disappearing_devices() {
    let tmp = tempfile::tempdir().unwrap();
    let sys_block = tmp.path().join("sys_block");
    let missing_mapper = tmp.path().join("no_dev_mapper");
    let cache = tmp.path().join("cache");
    let id = SandboxId::new().to_string();
    std::fs::create_dir_all(&sys_block).unwrap();
    std::fs::create_dir_all(cache.join(&id).join("instance")).unwrap();

    assert!(!dm_mapper_or_loop_present_in(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true
    ));
    assert!(dm_mapper_or_loop_present_in(
        &tmp.path().join("missing"),
        &missing_mapper,
        &cache,
        &id,
        true
    ));

    let dm0 = sys_block.join("dm-0/dm");
    std::fs::create_dir_all(&dm0).unwrap();
    for name in [
        format!("sbxroot-{id}-cow\n"),
        format!("sbxvol-{id}-snapshot\n"),
    ] {
        std::fs::write(dm0.join("name"), name).unwrap();
        assert!(dm_mapper_or_loop_present_in(
            &sys_block,
            &missing_mapper,
            &cache,
            &id,
            true
        ));
    }

    // Transient EINVAL on disappearing device rescans once and returns false.
    let (mut pass, mut pauses) = (0usize, Vec::new());
    let ok = dm_mapper_or_loop_present_in_with(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true,
        |_: &Path| {
            pass += 1;
            Err(if pass == 1 {
                std::io::Error::from_raw_os_error(libc::EINVAL)
            } else {
                std::io::Error::from(std::io::ErrorKind::NotFound)
            })
        },
        |d| pauses.push(d),
    );
    assert!(!ok);
    assert_eq!(pauses, vec![SYS_BLOCK_RESCAN_DELAYS[0]]);

    // Persistent ENODEV fails closed after bounded rescans; EACCES fails closed immediately.
    let mut pauses = Vec::new();
    assert!(dm_mapper_or_loop_present_in_with(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true,
        |_: &Path| Err(std::io::Error::from_raw_os_error(libc::ENODEV)),
        |d| pauses.push(d),
    ));
    assert_eq!(pauses, SYS_BLOCK_RESCAN_DELAYS.to_vec());

    let mut pauses = Vec::new();
    assert!(dm_mapper_or_loop_present_in_with(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true,
        |_: &Path| Err(std::io::Error::from_raw_os_error(libc::EACCES)),
        |d| pauses.push(d),
    ));
    assert!(pauses.is_empty());

    // Staggered disappearing devices: dm-0 fails on pass 0 then disappears on pass 1 while dm-1
    // first fails on pass 1 and resolves to this sandbox on pass 2 (or stays unreadable) — never
    // drop a newly failing entry by intersecting with the prior pass.
    let dm1 = sys_block.join("dm-1/dm");
    std::fs::create_dir_all(&dm1).unwrap();
    std::fs::write(dm1.join("name"), "").unwrap();
    let (mut dm0_reads, mut dm1_reads, mut pauses) = (0usize, 0usize, Vec::new());
    let detected = dm_mapper_or_loop_present_in_with(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true,
        |p: &Path| {
            if p.to_string_lossy().contains("dm-0") {
                dm0_reads += 1;
                Err(if dm0_reads == 1 {
                    std::io::Error::from_raw_os_error(libc::EINVAL)
                } else {
                    std::io::Error::from(std::io::ErrorKind::NotFound)
                })
            } else {
                dm1_reads += 1;
                match dm1_reads {
                    1 => Ok("other-unrelated\n".to_string()),
                    2 => Err(std::io::Error::from_raw_os_error(libc::ENODEV)),
                    _ => Ok(format!("sbxroot-{id}\n")),
                }
            }
        },
        |d| pauses.push(d),
    );
    assert!(detected, "staggered dm-1 must be rescanned and detected");
    assert_eq!(pauses.len(), 2);
    std::fs::remove_dir_all(sys_block.join("dm-1")).unwrap();
    std::fs::remove_dir_all(sys_block.join("dm-0")).unwrap();

    let loop0 = sys_block.join("loop0/loop");
    std::fs::create_dir_all(&loop0).unwrap();
    let backing = format!("{}/{id}/instance/cow.plain (deleted)\n", cache.display());
    std::fs::write(loop0.join("backing_file"), backing).unwrap();
    assert!(dm_mapper_or_loop_present_in(
        &sys_block,
        &missing_mapper,
        &cache,
        &id,
        true
    ));
    std::fs::remove_dir_all(sys_block.join("loop0")).unwrap();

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
    let missing_id = SandboxId::new().to_string();
    let snap_dir = cache.join(&sbx_id).join("snapshot");
    std::fs::create_dir_all(&snap_dir).unwrap();
    std::fs::write(snap_dir.join("vmstate"), b"v").unwrap();
    std::fs::write(snap_dir.join("memory"), b"m").unwrap();
    std::fs::write(snap_dir.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();

    let rem = |uri: Option<&str>, reason| RestoreLocality::Remote {
        storage_uri: uri.map(str::to_string),
        reason,
    };
    let other = "s3://bucket/other?region=us-east-1";
    let staged = "s3://bucket/already-staged?region=us-east-1";
    let newer = "s3://bucket/newer?region=us-east-1";
    let stale = "s3://bucket/stale?region=us-east-1";

    for (id, place, req, existing, replace, expected) in [
        (
            &sbx_id,
            SuspendRestorePlacement::SourceNode,
            Some(VALID_REMOTE_URI),
            None,
            false,
            RestoreLocality::Local,
        ),
        (
            &sbx_id,
            SuspendRestorePlacement::RemoteOnly,
            Some(VALID_REMOTE_URI),
            None,
            false,
            rem(
                Some(VALID_REMOTE_URI),
                RestoreSourceSelection::RemoteUriSelected,
            ),
        ),
        (
            &sbx_id,
            SuspendRestorePlacement::OtherNode,
            Some(other),
            None,
            false,
            rem(Some(other), RestoreSourceSelection::RemoteUriSelected),
        ),
        (
            &missing_id,
            SuspendRestorePlacement::SourceNode,
            None,
            None,
            false,
            rem(None, RestoreSourceSelection::RemoteLocalFilesMissing),
        ),
        (
            &sbx_id,
            SuspendRestorePlacement::SourceNode,
            None,
            Some(staged),
            false,
            rem(Some(staged), RestoreSourceSelection::RemoteUriSelected),
        ),
        (
            &sbx_id,
            SuspendRestorePlacement::RemoteOnly,
            Some(newer),
            Some(stale),
            false,
            rem(Some(newer), RestoreSourceSelection::RemoteUriSelected),
        ),
        (
            &sbx_id,
            SuspendRestorePlacement::SourceNode,
            Some(newer),
            Some(stale),
            true,
            rem(Some(newer), RestoreSourceSelection::RemoteUriSelected),
        ),
    ] {
        assert_eq!(
            classify_restore_locality(&cache, id, place, req, existing, replace),
            expected
        );
    }
}

#[tokio::test]
async fn c4_live_gate_query_fails_closed_when_capability_absent_or_off() {
    let cap = |launch, enabled| {
        Ok(CloneCapabilitiesResponse {
            attempt_disk_launch: launch,
            attempt_disk_launch_enabled: enabled,
            ..Default::default()
        })
    };
    for (label, resp, expected) in [
        ("flag off", cap(true, false), false),
        ("unsupported", cap(false, true), false),
        (
            "unimplemented",
            Err(Status::unimplemented("old node-manager")),
            false,
        ),
        ("open", cap(true, true), true),
    ] {
        let node = FakeNodeManager::default()
            .unary(
                "GetCloneCapabilities",
                move |_: CloneCapabilitiesRequest| resp.clone(),
            )
            .serve();
        assert_eq!(
            node_cold_boot_restore_gate_open(&node.connector()).await,
            expected,
            "{label}"
        );
    }

    let stalled = FakeNodeManager::default()
        .unary_async(
            "GetCloneCapabilities",
            |_: CloneCapabilitiesRequest| async {
                std::future::pending::<Result<CloneCapabilitiesResponse, Status>>().await
            },
        )
        .serve();
    assert!(
        !node_cold_boot_restore_gate_open_with_timeout(
            &stalled.connector(),
            Duration::from_millis(50)
        )
        .await
    );
}
