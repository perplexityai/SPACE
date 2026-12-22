//! Standalone tests for C4 plaintext skip-gate parity, restore locality
//! classification, disk eligibility, and live node-manager gate probing.

use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::time::Duration;

use pplx_space_artifact_model::{ExactStorageUri, SandboxArtifactMetadata};
use pplx_space_byte_size::MemorySize;
use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{ExecutionMetadata, HostCpu, SnapshotExecutionMetadata, VcpuCount};
use pplx_space_node_mgr_client::proto::{CloneCapabilitiesRequest, CloneCapabilitiesResponse};
use pplx_space_node_runtime_core::catalog::CompiledEnvironment;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::{ArtifactOrigin, LocalArtifactId};
use serde_json::{Value, json};
use tonic::Status;

use super::{
    DurableCopyEvidence, PlaintextUpgradeEligibility, RestoreLocality, SYS_BLOCK_RESCAN_DELAYS,
    assess_plaintext_upgrade_eligibility,
    assess_plaintext_upgrade_eligibility_with_subvolume_probe, classify_restore_locality,
    dm_mapper_or_loop_present_in, dm_mapper_or_loop_present_in_with,
    node_cold_boot_restore_gate_open, open_selected_plaintext_disk,
};
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::service::recovery_cross_node::{
    RestoreSourceSelection, SuspendRestorePlacement, insert_restoring_sandbox_row_from_snapshot,
    transition_restored_sandbox_to_suspended,
};
use crate::service::write_gate::{ArtifactWriteGuard, DrainCompatible, NodeWriteGate};
use crate::state::SandboxState;

const E0_DISK_BYTES: &[u8] = b"e0-plaintext-rootfs-contents-v0";
const ONE_MIB_BYTES: u64 = 1024 * 1024;
const VALID_REMOTE_URI: &str = "s3://bucket/snap?region=us-east-1";

fn compiled_pair() -> (ExecutionMetadata, ExecutionMetadata) {
    let compiled = CompiledEnvironment::for_architecture(Arch::X86_64).unwrap();
    let e0 = compiled[0].clone();
    let target = e0.upgrade_targets()[0];
    let e1 = compiled
        .iter()
        .find(|env| env.definition().reference() == target)
        .expect("certified upgrade target must exist");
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

fn snapshot_meta(
    id: &str,
    exec: Option<&ExecutionMetadata>,
    art: LocalArtifactId,
) -> crate::snapshot_upload::SnapshotMeta {
    let runtime = exec.map_or("fc", |e| e.runtime().kind.as_str());
    let exec = exec.map(|e| SnapshotExecutionMetadata::new(e.clone()).unwrap());
    serde_json::from_value(json!({
        "version": crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
        "execution": exec,
        "sandbox_id": id,
        "size_bytes": E0_DISK_BYTES.len(),
        "rootfs_size_bytes": E0_DISK_BYTES.len(),
        "created_at": "2026-12-18T00:00:00Z",
        "source": { "runtime": runtime, "template_id": "seed", "content_hash": "0".repeat(64) },
        "sandbox": {
            "owner": "test-owner",
            "snapshots_enabled": false,
            "process_env": {},
            "auto_lifecycle": pplx_space_auto_lifecycle::AutoLifecyclePolicy::default(),
        },
        "encrypted": false,
        "local_artifact_id": art,
        "artifact_kind": "full",
        "artifact_origin": "suspend",
    }))
    .unwrap()
}

fn write_snap_json(dir: &Path, meta: &crate::snapshot_upload::SnapshotMeta) {
    let mut root = serde_json::to_value(meta).unwrap();
    root["encrypted"] = json!(false);
    root["sandbox"]["volume_encryption"] = json!(false);
    std::fs::write(
        dir.join("snapshot/snapshot.json"),
        serde_json::to_vec(&root).unwrap(),
    )
    .unwrap();
}

fn write_disk_layout(
    sbx_dir: &Path,
    id: SandboxId,
    e0: &ExecutionMetadata,
    snap_exec: Option<&ExecutionMetadata>,
    art: LocalArtifactId,
    write_runtime: bool,
) -> crate::snapshot_upload::SnapshotMeta {
    std::fs::create_dir_all(sbx_dir.join("instance")).unwrap();
    std::fs::create_dir_all(sbx_dir.join("snapshot")).unwrap();
    std::fs::write(sbx_dir.join("instance/rootfs.ext4"), E0_DISK_BYTES).unwrap();
    let meta = SandboxArtifactMetadata::new(id, e0.clone(), "seed".parse().unwrap(), None);
    std::fs::write(
        sbx_dir.join("metadata.json"),
        serde_json::to_vec(&meta).unwrap(),
    )
    .unwrap();
    if write_runtime {
        let rt = SnapshotExecutionMetadata::new(e0.clone()).unwrap();
        std::fs::write(
            sbx_dir.join("snapshot/runtime.json"),
            serde_json::to_vec(&rt).unwrap(),
        )
        .unwrap();
    }
    let snap = snapshot_meta(&id.to_string(), snap_exec, art);
    write_snap_json(sbx_dir, &snap);
    snap
}

fn assert_skip(outcome: &PlaintextUpgradeEligibility, needle: &str, ctx: &str) {
    match outcome {
        PlaintextUpgradeEligibility::SkipToOrdinaryE0Restore { reason } => {
            if !needle.is_empty() {
                assert!(
                    reason.contains(needle),
                    "{ctx}: expected {needle:?} in {reason}"
                );
            }
        }
        other => panic!("{ctx}: expected Skip, got {other:?}"),
    }
}

struct Fixture {
    _tmp: tempfile::TempDir,
    cache: PathBuf,
    id: String,
    db: crate::db::SharedConnection,
    row: crate::db::SandboxRow,
    gate: NodeWriteGate,
    guard: ArtifactWriteGuard,
}

impl Fixture {
    fn new(e0: &ExecutionMetadata) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let cache = tmp.path().join("cache");
        let id = SandboxId::new();
        let (sbx_id, art) = (id.to_string(), LocalArtifactId::new());
        let sbx_dir = cache.join(&sbx_id);
        write_disk_layout(&sbx_dir, id, e0, Some(e0), art, true);
        let db = crate::db::SharedConnection::new(crate::db::test_conn());
        let row = {
            let conn = db.lock().unwrap();
            crate::db::fixture::insert_test_sandbox(&conn, &sbx_id, SandboxState::Suspended);
            crate::db::upsert_sandbox_execution_metadata(&conn, &sbx_id, e0).unwrap();
            let snap_dir = sbx_dir.join("snapshot");
            crate::db::adopt_suspended_local_artifact(
                &conn,
                &sbx_id,
                art,
                &snap_dir.to_string_lossy(),
            )
            .unwrap();
            let mut row = crate::db::get_sandbox(&conn, &sbx_id).unwrap().unwrap();
            row.runtime = e0.runtime().kind.as_str().to_string();
            row
        };
        let gate = NodeWriteGate::unsealed_for_test(
            crate::auto_lifecycle::AutoLifecycleCoordinator::default(),
        );
        let guard = gate.try_lock(&sbx_id, DrainCompatible::Suspend).unwrap();
        Self {
            _tmp: tmp,
            cache,
            id: sbx_id,
            db,
            row,
            gate,
            guard,
        }
    }

    fn guard_for(&self, id: &str) -> ArtifactWriteGuard {
        self.gate.try_lock(id, DrainCompatible::Suspend).unwrap()
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.cache.join(&self.id).join(rel)
    }

    fn snap(&self, f: impl FnOnce(&mut Value)) {
        let p = self.path("snapshot/snapshot.json");
        let mut val: Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        f(&mut val);
        std::fs::write(&p, serde_json::to_vec(&val).unwrap()).unwrap();
    }

    fn write_rt(&self, ex: &SnapshotExecutionMetadata) {
        std::fs::write(
            self.path("snapshot/runtime.json"),
            serde_json::to_vec(ex).unwrap(),
        )
        .unwrap();
    }

    fn set_len(&self, bytes: u64) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(self.path("instance/rootfs.ext4"))
            .unwrap()
            .set_len(bytes)
            .unwrap();
    }

    fn staged(&self) -> DurableCopyEvidence<'static> {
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
            &self.db,
            &self.cache,
            &self.row,
            &self.guard,
            mapper,
            durable,
            |_| Ok(true),
        )
    }

    fn assess_real(&self) -> PlaintextUpgradeEligibility {
        assess_plaintext_upgrade_eligibility(
            &self.db,
            &self.cache,
            &self.row,
            &self.guard,
            false,
            self.staged(),
        )
    }

    fn assess_with(
        &self,
        guard: &ArtifactWriteGuard,
        probe: impl FnMut(&std::fs::File) -> std::io::Result<bool>,
    ) -> PlaintextUpgradeEligibility {
        assess_plaintext_upgrade_eligibility_with_subvolume_probe(
            &self.db,
            &self.cache,
            &self.row,
            guard,
            false,
            self.staged(),
            probe,
        )
    }
}

#[test]
fn c4_skip_gate_parity_and_durability_matrix() {
    let (e0, _) = compiled_pair();
    let fx = Fixture::new(&e0);
    std::fs::remove_file(fx.path("snapshot/runtime.json")).unwrap();
    let pinned = fx.row.current_local_artifact_id;
    let l = fx.assess(
        false,
        dur(pinned, None, Some("2026-12-18T12:00:00Z"), false),
    );
    let r = fx.assess(false, fx.staged());
    assert!(matches!(l, PlaintextUpgradeEligibility::Eligible { .. }));
    assert_eq!(l, r);

    let (other, u, ts) = (
        Some(LocalArtifactId::new()),
        Some(VALID_REMOTE_URI),
        Some("1766059200"),
    );
    let (no_reg, emp_reg) = (
        Some("s3://bucket/missing-region"),
        Some("s3://bucket/empty-region?region="),
    );
    for (expect_ok, d) in [
        (true, dur(pinned, u, None, false)),
        (true, dur(pinned, None, ts, false)),
        (true, dur(pinned, None, Some("2026-12-18T12:00:00Z"), false)),
        (true, dur(pinned, None, None, true)),
        (false, DurableCopyEvidence::default()),
        (false, dur(None, u, ts, true)),
        (false, dur(other, u, None, false)),
        (false, dur(other, None, ts, false)),
        (false, dur(other, None, None, true)),
        (false, dur(pinned, Some("not-a-uri"), None, false)),
        (false, dur(pinned, no_reg, None, false)),
        (false, dur(pinned, emp_reg, None, false)),
        (false, dur(pinned, None, Some("not-a-timestamp"), false)),
    ] {
        let got = fx.assess(false, d);
        assert_eq!(
            matches!(got, PlaintextUpgradeEligibility::Eligible { .. }),
            expect_ok,
            "{d:?}"
        );
    }
}

#[test]
fn c4_eligibility_table_covers_encryption_cow_identity_capacity_and_subvolume() {
    let (e0, e1) = compiled_pair();
    let btrfs = crate::snapshot_upload::ROOTFS_DIFF_FORMAT_BTRFS_SEND_V1;
    let e0s = SnapshotExecutionMetadata::new(e0.clone()).unwrap();
    let e1s = SnapshotExecutionMetadata::new(e1.clone()).unwrap();
    let ok = |f: &dyn Fn(&mut Fixture)| {
        let mut fx = Fixture::new(&e0);
        f(&mut fx);
        assert!(matches!(
            fx.assess(false, fx.staged()),
            PlaintextUpgradeEligibility::Eligible { .. }
        ));
    };
    let skip = |needle: &str, f: &dyn Fn(&mut Fixture)| {
        let mut fx = Fixture::new(&e0);
        f(&mut fx);
        assert_skip(&fx.assess(false, fx.staged()), needle, needle);
    };

    for rel in [
        "instance/cow.plain",
        "instance/cow.luks",
        "instance/snapshot.luks",
        "snapshot/cow.plain",
        "snapshot/cow.luks",
        "snapshot/cow.ext4",
    ] {
        skip("", &|fx| std::fs::write(fx.path(rel), b"conflict").unwrap());
    }

    ok(&|fx| {
        fx.snap(|v| {
            v.as_object_mut().unwrap().remove("encrypted");
            v["sandbox"]
                .as_object_mut()
                .unwrap()
                .remove("volume_encryption");
        })
    });
    ok(&|fx| {
        let cpu = HostCpu::parse("genuineintel-6-85-7").unwrap();
        fx.write_rt(&e0s.clone().with_host_cpu(Some(cpu)));
    });
    for (src_mib, row_mb) in [(Some(1), Some(1)), (Some(1), None)] {
        ok(&|fx| {
            fx.set_len(ONE_MIB_BYTES);
            fx.row.rootfs_size_mb = row_mb;
            fx.snap(|v| {
                v["rootfs_diff_format"] = json!(btrfs);
                v["rootfs_size_bytes"] = json!(4096);
                if let Some(m) = src_mib {
                    v["source"]["rootfs_size_mib"] = json!(m);
                }
            });
        });
    }

    {
        let fx = Fixture::new(&e0);
        fx.snap(|v| {
            v.as_object_mut().unwrap().remove("encrypted");
        });
        assert_skip(&fx.assess(true, fx.staged()), "", "legacy + active mapper");
    }
    skip("", &|fx| {
        fx.snap(|v| {
            v.as_object_mut().unwrap().remove("encrypted");
            v["sandbox"]["volume_encryption"] = json!(true);
        })
    });
    skip("", &|fx| fx.row.volume_encryption = true);
    skip("", &|fx| fx.snap(|v| v["encrypted"] = json!(true)));
    skip("rootfs_encryption_source", &|fx| {
        fx.snap(|v| v["rootfs_encryption_source"] = json!(SandboxId::new().to_string()))
    });
    skip("", &|fx| {
        fx.snap(|v| v["sandbox"]["volume_encryption"] = json!("false"))
    });
    skip("", &|fx| {
        fx.snap(|v| v["execution"] = serde_json::to_value(&e1s).unwrap())
    });
    skip("", &|fx| fx.write_rt(&e1s));
    skip("allocation metadata", &|fx| {
        fx.write_rt(
            &e0s.clone()
                .with_cpu_budget(Some(VcpuCount::new(NonZeroU32::new(4).unwrap()))),
        )
    });
    skip("allocation metadata", &|fx| {
        fx.write_rt(
            &e0s.clone()
                .with_guest_memory(Some(MemorySize::mib(2048).unwrap())),
        )
    });
    skip("metadata.json", &|fx| {
        let m = SandboxArtifactMetadata::new(
            fx.id.parse().unwrap(),
            e0.clone(),
            "seed".parse().unwrap(),
            None,
        )
        .with_cpu_budget(Some(VcpuCount::new(NonZeroU32::new(4).unwrap())));
        std::fs::write(fx.path("metadata.json"), serde_json::to_vec(&m).unwrap()).unwrap();
    });
    skip("metadata.json", &|fx| {
        let m = SandboxArtifactMetadata::new(
            fx.id.parse().unwrap(),
            e0.clone(),
            "seed".parse().unwrap(),
            None,
        )
        .with_guest_memory(Some(MemorySize::mib(2048).unwrap()));
        std::fs::write(fx.path("metadata.json"), serde_json::to_vec(&m).unwrap()).unwrap();
    });
    skip("changed concurrently", &|fx| {
        fx.row.execution_metadata = Some(e1.clone())
    });
    skip("changed concurrently", &|fx| {
        fx.row.execution_metadata = None
    });
    skip("unsupported", &|fx| fx.snap(|v| v["version"] = json!(1)));
    skip("unsupported", &|fx| fx.snap(|v| v["version"] = json!(99)));
    skip("omits explicit execution metadata", &|fx| {
        fx.snap(|v| v["execution"] = Value::Null)
    });
    skip("", &|fx| {
        fx.snap(|v| v["rootfs_diff_format"] = json!("zstd-delta-v2"))
    });
    skip("", &|fx| {
        fx.snap(|v| v["rootfs_size_bytes"] = json!(E0_DISK_BYTES.len() as u64 + 4096))
    });
    skip("rootfs_size_mib", &|fx| {
        fx.set_len(ONE_MIB_BYTES);
        fx.snap(|v| {
            v["rootfs_diff_format"] = json!(btrfs);
            v["source"]["rootfs_size_mib"] = json!(2);
        });
    });
    for src_mib in [None, Some(1)] {
        skip("rootfs_size_mb", &|fx| {
            fx.set_len(ONE_MIB_BYTES);
            fx.row.rootfs_size_mb = Some(2);
            fx.snap(|v| {
                v["rootfs_diff_format"] = json!(btrfs);
                if let Some(m) = src_mib {
                    v["source"]["rootfs_size_mib"] = json!(m);
                }
            });
        });
    }
    skip("authoritative logical rootfs capacity", &|fx| {
        fx.set_len(ONE_MIB_BYTES);
        fx.row.rootfs_size_mb = Some(1);
        fx.snap(|v| {
            v["rootfs_diff_format"] = json!(btrfs);
            v["rootfs_size_bytes"] = json!(ONE_MIB_BYTES);
        });
    });
    skip("authoritative logical rootfs capacity", &|fx| {
        fx.snap(|v| {
            v.as_object_mut().unwrap().remove("rootfs_size_bytes");
        });
    });
    skip("invalid", &|fx| {
        fx.snap(|v| v["source"]["rootfs_size_mib"] = json!(0))
    });
    skip("rootfs_size_mib", &|fx| {
        fx.snap(|v| v["source"]["rootfs_size_mib"] = json!(1))
    });
    skip("", &|fx| {
        fx.snap(|v| v["sandbox_id"] = json!(SandboxId::new().to_string()))
    });
    skip("", &|fx| fx.row.current_local_artifact_id = None);
    skip("", &|fx| {
        fx.row.current_local_artifact_id = Some(LocalArtifactId::new())
    });
    skip("", &|fx| {
        fx.row.current_local_artifact_origin = Some(ArtifactOrigin::Fork)
    });
    skip("", &|fx| {
        fx.snap(|v| {
            v.as_object_mut().unwrap().remove("artifact_kind");
        })
    });
    skip("", &|fx| fx.row.runtime = "cloud-hypervisor".into());
    skip("", &|fx| fx.snap(|v| v["source"]["runtime"] = json!("ch")));
    skip("LUKS", &|fx| {
        let mut luks = b"LUKS\xba\xbe".to_vec();
        luks.resize(64, 0u8);
        std::fs::write(fx.path("instance/rootfs.ext4"), &luks).unwrap();
    });
    skip("", &|fx| {
        std::fs::write(fx.path("metadata.json"), b"{not-json").unwrap()
    });

    // Store pin, live sandbox state, and mid-probe concurrency checks.
    for (sql, needle) in [
        (
            "DELETE FROM local_artifacts WHERE local_artifact_id = ?2",
            "not registered in local_artifacts",
        ),
        (
            "UPDATE local_artifacts SET sandbox_id = ?3 WHERE local_artifact_id = ?2",
            "disagrees with full suspend checkpoint pin",
        ),
        (
            "UPDATE local_artifacts SET artifact_origin = 'snapshot', snapshot_name = 'snap-1' WHERE local_artifact_id = ?2",
            "disagrees with full suspend checkpoint pin",
        ),
        (
            "UPDATE sandboxes SET state = 'started' WHERE id = ?1",
            "no longer suspended with pinned checkpoint",
        ),
        (
            "UPDATE sandboxes SET execution_metadata_json = '{not-json' WHERE id = ?1",
            "corrupt execution_metadata_json",
        ),
    ] {
        let mut fx = Fixture::new(&e0);
        let (other, art) = (
            SandboxId::new().to_string(),
            fx.row.current_local_artifact_id.unwrap().to_string(),
        );
        {
            let conn = fx.db.lock().unwrap();
            crate::db::fixture::insert_test_sandbox(&conn, &other, SandboxState::Suspended);
            let mut stmt = conn.prepare(sql).unwrap();
            match stmt.parameter_count() {
                1 => stmt.execute([fx.id.as_str()]),
                2 => stmt.execute([fx.id.as_str(), art.as_str()]),
                _ => stmt.execute([fx.id.as_str(), art.as_str(), other.as_str()]),
            }
            .unwrap();
            if sql.contains("execution_metadata_json") {
                fx.row = crate::db::get_sandbox(&conn, &fx.id).unwrap().unwrap();
                fx.row.runtime = e0.runtime().kind.as_str().to_string();
                assert_eq!(fx.row.execution_metadata, None);
            }
        }
        assert_skip(&fx.assess(false, fx.staged()), needle, sql);
    }

    let fx = Fixture::new(&e0);
    let wrong_guard = fx.guard_for(&SandboxId::new().to_string());
    assert_skip(
        &fx.assess_with(&wrong_guard, |_| Ok(true)),
        "artifact lock witness belongs to",
        "mismatched artifact lock guard",
    );

    let fx = Fixture::new(&e0);
    let mid_drop = fx.assess_with(&fx.guard, |_| {
        let conn = fx.db.try_lock().expect("SQLite lock held across I/O");
        conn.execute(
            "UPDATE sandboxes SET current_local_artifact_id = NULL, current_local_artifact_kind = NULL, current_local_artifact_origin = NULL WHERE id = ?1",
            [fx.id.as_str()],
        )
        .unwrap();
        Ok(true)
    });
    assert_skip(
        &mid_drop,
        "no longer suspended with pinned checkpoint",
        "mid-probe pin drop",
    );

    let fx = Fixture::new(&e0);
    let mid_scope = fx.assess_with(&fx.guard, |_| {
        let conn = fx.db.try_lock().expect("SQLite lock held across I/O");
        let scope = pplx_space_snapshot_model::TransferScopeId::new();
        let owner = crate::db::RestoreTransferScopeRow {
            transfer_scope_id: scope,
            execution_generation: None,
            activation_attempt_id: None,
            staging_dir: crate::snapshot_restore::remote_restore_metadata_staging_dir(
                &fx.id, scope,
            )
            .to_string_lossy()
            .into_owned(),
        };
        assert!(crate::db::begin_in_place_restore(&conn, &fx.row, None, &owner).unwrap());
        Ok(true)
    });
    assert_skip(
        &mid_scope,
        "in-place restore transfer scope",
        "mid-probe in-place restore scope",
    );

    let fx = Fixture::new(&e0);
    assert_skip(
        &fx.assess_real(),
        "btrfs subvolume",
        "tempdir default probe",
    );
    for err in [false, true] {
        let out = fx.assess_with(&fx.guard, |_| {
            if err {
                Err(std::io::Error::other("statfs"))
            } else {
                Ok(false)
            }
        });
        assert_skip(&out, "btrfs subvolume", "subvolume probe");
    }
}

#[test]
fn c4_cross_node_materialization_stays_eligible_without_mutating_row_execution_metadata() {
    let (e0, _) = compiled_pair();
    let uri: ExactStorageUri = VALID_REMOTE_URI.parse().unwrap();
    for (exec, version, expect_ok) in [
        (
            Some(&e0),
            crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
            true,
        ),
        (
            None,
            crate::snapshot_upload::SNAPSHOT_METADATA_VERSION,
            false,
        ),
        (Some(&e0), 1, false),
    ] {
        let fx = Fixture::new(&e0);
        let id = SandboxId::new();
        let (sbx_id, art) = (id.to_string(), LocalArtifactId::new());
        let sbx_dir = fx.cache.join(&sbx_id);
        let mut snap_meta = write_disk_layout(&sbx_dir, id, &e0, exec, art, false);
        // Clean cross-node restore stages `instance/rootfs.ext4` and `snapshot/snapshot.json`
        // without sandbox-root `metadata.json` and keeps `execution_metadata_json` NULL.
        std::fs::remove_file(sbx_dir.join("metadata.json")).unwrap();
        snap_meta.version = version;
        write_snap_json(&sbx_dir, &snap_meta);
        let row = {
            let conn = fx.db.lock().unwrap();
            insert_restoring_sandbox_row_from_snapshot(&conn, &sbx_id, &snap_meta, &uri, None)
                .unwrap();
            transition_restored_sandbox_to_suspended(&conn, &sbx_id, &snap_meta).unwrap();
            crate::db::get_sandbox(&conn, &sbx_id).unwrap().unwrap()
        };
        assert_eq!(row.execution_metadata, None);
        let guard = fx.guard_for(&sbx_id);
        let out = assess_plaintext_upgrade_eligibility_with_subvolume_probe(
            &fx.db,
            &fx.cache,
            &row,
            &guard,
            false,
            dur(Some(art), Some(VALID_REMOTE_URI), None, false),
            |_| Ok(true),
        );
        assert_eq!(
            matches!(out, PlaintextUpgradeEligibility::Eligible { .. }),
            expect_ok,
            "{out:?}"
        );
        let conn = fx.db.lock().unwrap();
        let view = crate::db::read::sandbox_view(&conn, &sbx_id);
        assert!(view.exists().unwrap());
        assert!(matches!(
            view.execution_metadata().unwrap(),
            crate::db::read::Decoded::Absent
        ));
    }
}

#[test]
fn c4_pinned_path_traversal_rejects_symlinks_hardlinks_bad_sizes_and_eacces() {
    let (e0, _) = compiled_pair();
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

    let fx = Fixture::new(&e0);
    let rootfs = fx.path("instance/rootfs.ext4");
    std::fs::write(&rootfs, b"tiny").unwrap();
    open_selected_plaintext_disk(&fx.cache, &fx.id).unwrap_err();
    fx.set_len(pplx_space_sandbox_model::sandbox_storage::MAX_SANDBOX_ROOTFS_BYTES + 1);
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
        let (p, target) = (fx.path(rel), fx.path("symlink-target"));
        std::fs::rename(&p, &target).unwrap();
        std::os::unix::fs::symlink(&target, &p).unwrap();
        assert_skip(&fx.assess(false, fx.staged()), "", rel);
    }

    let alt = fx.path("alt_instance");
    std::fs::create_dir_all(&alt).unwrap();
    std::fs::write(alt.join("rootfs.ext4"), E0_DISK_BYTES).unwrap();
    std::fs::remove_dir_all(fx.path("instance")).unwrap();
    std::os::unix::fs::symlink(&alt, fx.path("instance")).unwrap();
    open_selected_plaintext_disk(&fx.cache, &fx.id).unwrap_err();

    // Unreadable rootfs (`EACCES` or `EIO`) fails closed because LUKS magic cannot be verified.
    let fx = Fixture::new(&e0);
    let sbx_fd = super::open_pinned_sandbox_dir(&fx.cache, &fx.id).unwrap();
    let inst_fd = super::open_pinned_subdir(&sbx_fd, &fx.id, "instance").unwrap();
    for errno in [nix::errno::Errno::EACCES, nix::errno::Errno::EIO] {
        super::open_selected_plaintext_disk_in_with(&inst_fd, &fx.id, |_, _| Err(errno))
            .expect_err("unreadable rootfs must fail closed");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn c4_search_only_instance_dir_traverses_with_o_path_and_rejects_non_btrfs() {
    // Positive real-btrfs `O_PATH` `fstatfs` coverage lives in
    // `pplx_space_btrfs::fd::tests::is_subvolume_probes_search_only_o_path_btrfs_subvolume`.
    use std::os::unix::fs::PermissionsExt as _;
    if !pplx_space_test_env::unprivileged_or_skip("enforce search-only directory permissions") {
        return;
    }

    let (e0, _) = compiled_pair();
    let fx = Fixture::new(&e0);
    let inst = fx.path("instance");
    std::fs::set_permissions(&inst, std::fs::Permissions::from_mode(0o111)).unwrap();
    let stubbed = fx.assess(false, fx.staged());
    let sbx_fd = super::open_pinned_sandbox_dir(&fx.cache, &fx.id).unwrap();
    let inst_fd = super::open_pinned_subdir(&sbx_fd, &fx.id, "instance").unwrap();
    let probe_res = super::pinned_dir_is_btrfs_subvolume(&inst_fd);
    let real_out = fx.assess_real();
    std::fs::set_permissions(&inst, std::fs::Permissions::from_mode(0o755)).unwrap();

    assert!(matches!(
        stubbed,
        PlaintextUpgradeEligibility::Eligible { .. }
    ));
    assert!(matches!(probe_res, Ok(false)), "{probe_res:?}");
    assert_skip(&real_out, "not a btrfs subvolume", "O_PATH real");
}

#[test]
fn c4_dm_mapper_and_loop_probe_uses_sys_block_and_rescans_disappearing_devices() {
    let tmp = tempfile::tempdir().unwrap();
    let (sb, no_mp, cache) = (
        tmp.path().join("sys_block"),
        tmp.path().join("no_mp"),
        tmp.path().join("cache"),
    );
    let id = SandboxId::new().to_string();
    std::fs::create_dir_all(&sb).unwrap();
    std::fs::create_dir_all(cache.join(&id).join("instance")).unwrap();
    let probe = |s: &Path, m: &Path| dm_mapper_or_loop_present_in(s, m, &cache, &id, true);

    assert!(!probe(&sb, &no_mp));
    assert!(probe(&tmp.path().join("missing"), &no_mp));

    let dm0 = sb.join("dm-0/dm");
    std::fs::create_dir_all(&dm0).unwrap();
    for name in [
        format!("sbxroot-{id}-cow\n"),
        format!("sbxvol-{id}-snapshot\n"),
    ] {
        std::fs::write(dm0.join("name"), name).unwrap();
        assert!(probe(&sb, &no_mp));
    }

    let probe_with = |r: &mut dyn FnMut(&Path) -> std::io::Result<String>,
                      p: &mut Vec<Duration>| {
        dm_mapper_or_loop_present_in_with(&sb, &no_mp, &cache, &id, true, r, |d| p.push(d))
    };

    let (mut pass, mut pauses) = (0usize, Vec::new());
    let ok = probe_with(
        &mut |_| {
            pass += 1;
            Err(if pass == 1 {
                std::io::Error::from_raw_os_error(libc::EINVAL)
            } else {
                std::io::Error::from(std::io::ErrorKind::NotFound)
            })
        },
        &mut pauses,
    );
    assert!(!ok && pauses == vec![SYS_BLOCK_RESCAN_DELAYS[0]]);

    for (errno, expected) in [
        (libc::ENODEV, SYS_BLOCK_RESCAN_DELAYS.to_vec()),
        (libc::EACCES, Vec::new()),
    ] {
        let mut pauses = Vec::new();
        assert!(probe_with(
            &mut |_| Err(std::io::Error::from_raw_os_error(errno)),
            &mut pauses
        ));
        assert_eq!(pauses, expected);
    }

    let dm1 = sb.join("dm-1/dm");
    std::fs::create_dir_all(&dm1).unwrap();
    std::fs::write(dm1.join("name"), "").unwrap();
    let (mut r0, mut r1, mut pauses) = (0usize, 0usize, Vec::new());
    let detected = probe_with(
        &mut |p| {
            if p.to_string_lossy().contains("dm-0") {
                r0 += 1;
                Err(if r0 == 1 {
                    std::io::Error::from_raw_os_error(libc::EINVAL)
                } else {
                    std::io::Error::from(std::io::ErrorKind::NotFound)
                })
            } else {
                r1 += 1;
                match r1 {
                    1 => Ok("other-unrelated\n".to_string()),
                    2 => Err(std::io::Error::from_raw_os_error(libc::ENODEV)),
                    _ => Ok(format!("sbxroot-{id}\n")),
                }
            }
        },
        &mut pauses,
    );
    assert!(detected && pauses.len() == 2);
    std::fs::remove_dir_all(sb.join("dm-1")).unwrap();
    std::fs::remove_dir_all(sb.join("dm-0")).unwrap();

    let loop0 = sb.join("loop0/loop");
    std::fs::create_dir_all(&loop0).unwrap();
    std::fs::write(
        loop0.join("backing_file"),
        format!("{}/{id}/instance/cow.plain (deleted)\n", cache.display()),
    )
    .unwrap();
    assert!(probe(&sb, &no_mp));
    std::fs::remove_dir_all(sb.join("loop0")).unwrap();

    let mp = tmp.path().join("dev_mapper");
    std::fs::create_dir_all(&mp).unwrap();
    std::os::unix::fs::symlink("../dm-9", mp.join(format!("sbxroot-{id}"))).unwrap();
    assert!(probe(&sb, &mp));
}

#[test]
fn c4_local_and_remote_restore_locality_classification() {
    let tmp = tempfile::tempdir().unwrap();
    let cache = tmp.path().join("cache");
    let (sbx_id, miss_id) = (SandboxId::new().to_string(), SandboxId::new().to_string());
    let snap = cache.join(&sbx_id).join("snapshot");
    std::fs::create_dir_all(&snap).unwrap();
    for (n, b) in [
        ("vmstate", b"v".as_slice()),
        ("memory", b"m"),
        ("rootfs.ext4", E0_DISK_BYTES),
    ] {
        std::fs::write(snap.join(n), b).unwrap();
    }
    let rem = |u: Option<&str>, reason| RestoreLocality::Remote {
        storage_uri: u.map(str::to_string),
        reason,
    };
    let go = |id: &str, p, r, ex, rep| classify_restore_locality(&cache, id, p, r, ex, rep);
    let (sel, miss) = (
        RestoreSourceSelection::RemoteUriSelected,
        RestoreSourceSelection::RemoteLocalFilesMissing,
    );
    let (src, ro) = (
        SuspendRestorePlacement::SourceNode,
        SuspendRestorePlacement::RemoteOnly,
    );
    let (u, o, st, nw, ol) = (
        Some(VALID_REMOTE_URI),
        Some("s3://b/o?region=us-east-1"),
        Some("s3://b/s?region=us-east-1"),
        Some("s3://b/n?region=us-east-1"),
        Some("s3://b/x?region=us-east-1"),
    );
    for placement in [
        SuspendRestorePlacement::Legacy,
        SuspendRestorePlacement::SourceNode,
        SuspendRestorePlacement::OtherNode,
        SuspendRestorePlacement::RemoteOnly,
    ] {
        let (uri, expected) = match placement {
            SuspendRestorePlacement::Legacy | SuspendRestorePlacement::SourceNode => {
                (u, RestoreLocality::Local)
            }
            SuspendRestorePlacement::OtherNode => (o, rem(o, sel)),
            SuspendRestorePlacement::RemoteOnly => (u, rem(u, sel)),
        };
        assert_eq!(
            go(&sbx_id, placement, uri, None, false),
            expected,
            "{placement:?}"
        );
    }
    assert_eq!(go(&miss_id, src, None, None, false), rem(None, miss));
    assert_eq!(
        go(&miss_id, SuspendRestorePlacement::Legacy, None, None, false),
        rem(None, miss)
    );
    assert_eq!(go(&sbx_id, src, None, st, false), rem(st, sel));
    assert_eq!(go(&sbx_id, src, st, st, false), rem(st, sel));
    assert_eq!(go(&sbx_id, ro, nw, ol, false), rem(nw, sel));
    assert_eq!(go(&sbx_id, src, nw, ol, true), rem(nw, sel));
    assert_eq!(go(&sbx_id, src, None, st, true), rem(None, miss));
}

#[tokio::test]
async fn c4_live_gate_query_fails_closed_when_capability_absent_or_off() {
    let cap = |l, e| {
        Ok(CloneCapabilitiesResponse {
            attempt_disk_launch: l,
            attempt_disk_launch_enabled: e,
            ..Default::default()
        })
    };
    for (label, resp, expected) in [
        ("flag off", cap(true, false), false),
        ("unsupported", cap(false, true), false),
        (
            "unimplemented",
            Err(Status::unimplemented("old node")),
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
    let received = std::sync::Arc::new(tokio::sync::Notify::new());
    let notify = std::sync::Arc::clone(&received);
    let stalled = FakeNodeManager::default()
        .unary_async(
            "GetCloneCapabilities",
            move |_: CloneCapabilitiesRequest| {
                notify.notify_one();
                std::future::pending::<Result<CloneCapabilitiesResponse, Status>>()
            },
        )
        .serve();
    let (conn, started) = (stalled.connector(), tokio::time::Instant::now());
    let probe = node_cold_boot_restore_gate_open(&conn);
    tokio::pin!(probe);
    tokio::select! {
        biased;
        open = &mut probe => panic!("probe completed before fake received request: {open}"),
        res = tokio::time::timeout(Duration::from_secs(2), received.notified()) => res.expect("fake never received request"),
    }
    tokio::time::pause();
    let (paused_at, deadline) = (tokio::time::Instant::now(), Duration::from_secs(5));
    let open = tokio::time::timeout(deadline + Duration::from_secs(1), &mut probe)
        .await
        .expect("probe outlived 5s deadline");
    let (from_start, from_pause) = (started.elapsed(), paused_at.elapsed());
    tokio::time::resume();
    assert!(!open);
    assert!(
        from_start >= deadline && from_pause <= deadline + Duration::from_millis(10),
        "probe resolved at {from_start:?} from start / {from_pause:?} from pause, expected 5s"
    );
}
