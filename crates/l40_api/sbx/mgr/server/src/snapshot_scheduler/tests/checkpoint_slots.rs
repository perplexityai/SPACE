//! A checkpoint of a VM with empty disk slots is complete only when its
//! `runtime.json` holds their count: the saved VM state names the slot
//! drives, and a restore boots the count that file records. A checkpoint
//! whose count is known and not recorded is deleted. One whose record is lost
//! is refused before the VM is touched when the VM's jail holds slot files,
//! or when no launch recorded its count and the jail cannot be listed. The
//! node's setting plays no part. A VM without slots checkpoints as it did
//! before the count existed.

use std::sync::{Arc, Mutex};

use pplx_space_cpu_arch::Arch;
use pplx_space_execution_spec::{ExecutionMetadata, HostCpu};
use pplx_space_node_mgr_client::proto::{
    CaptureVmStateResponse, CreateBtrfsSnapshotRequest, CreateBtrfsSnapshotResponse,
    DeleteBtrfsSnapshotRequest, DeleteBtrfsSnapshotResponse, SyncGuestResponse,
};
use pplx_space_template_model::TemplateName;

use super::*;

const NAME: &str = "f-manual-20261107T120000Z";

/// What the sandbox's `metadata.json` is when the checkpoint starts.
#[derive(Clone, Copy)]
enum Record {
    Absent,
    Slots(u8),
    Unreadable,
    /// A count above the largest a node can have.
    OverLimit,
    /// A directory at the file's name. A read of it fails for every user,
    /// root too, and not because the name is absent.
    Directory,
}

#[derive(Clone, Copy)]
struct Case {
    state: SandboxState,
    record: Record,
    /// The node's `empty_disk_slots` setting.
    setting: u8,
    runtime_json_writable: bool,
    builder: bool,
    /// Take the checkpoint as the schedule does: publish it when it completes.
    scheduled: bool,
    /// The files in the jail of the sandbox's VM; `None` is no jail.
    jail: Option<&'static [&'static str]>,
    /// A file takes the place of the jails' directory, so a look into any
    /// jail fails.
    jails_unreadable: bool,
    /// The count the VM was launched with; `None` when none was recorded.
    launched: Option<u8>,
}

impl Case {
    /// A paused sandbox on a node whose setting is 0, with a snapshot
    /// directory that takes a `runtime.json`.
    fn paused(record: Record) -> Self {
        Self {
            state: SandboxState::Paused,
            record,
            setting: 0,
            runtime_json_writable: true,
            builder: false,
            scheduled: false,
            jail: None,
            jails_unreadable: false,
            launched: Some(0),
        }
    }
}

struct Outcome {
    result: Result<CheckpointCompletion, String>,
    /// The `runtime.json` that was on disk when the memory capture was asked for.
    at_capture: Option<Vec<u8>>,
    /// Every node-manager call, in arrival order.
    calls: Vec<String>,
    /// The snapshot names node-manager was asked to delete.
    deleted: Vec<String>,
    state: SandboxStatus,
    /// The artifact rows of the database. The sandbox is its only one.
    artifacts: usize,
    snapshot_dir: PathBuf,
    _cache_root: tempfile::TempDir,
}

fn execution() -> ExecutionMetadata {
    ExecutionMetadata::initial_firecracker(Arch::X86_64, vec![])
}

/// Checkpoint a sandbox whose cache directory is under the test's own root.
/// Node-manager's create makes the snapshot directory there, as the real one
/// does, and its capture succeeds.
async fn checkpoint(case: Case) -> Outcome {
    let cache_root = tempfile::tempdir().unwrap();
    let (mut ctx, sandbox_id) = checkpoint_context(case.state);
    let sandbox_dir = cache_root.path().join(&sandbox_id);
    std::fs::create_dir_all(&sandbox_dir).unwrap();
    let record = match case.record {
        Record::Absent => None,
        Record::Slots(count) => Some(
            serde_json::to_vec_pretty(
                &SandboxArtifactMetadata::new(
                    sandbox_id.parse().unwrap(),
                    execution(),
                    TemplateName::parse("seed").unwrap(),
                    None,
                )
                .with_empty_disk_slots(EmptyDiskSlots::new(count).unwrap()),
            )
            .unwrap(),
        ),
        Record::Unreadable => Some(b"{".to_vec()),
        Record::OverLimit => Some(br#"{"empty_disk_slots":200}"#.to_vec()),
        Record::Directory => {
            std::fs::create_dir(sandbox_dir.join("metadata.json")).unwrap();
            None
        }
    };
    if let Some(record) = record {
        std::fs::write(sandbox_dir.join("metadata.json"), record).unwrap();
    }
    if let Some(files) = case.jail {
        let jail = cache_root.path().join("jails").join(&sandbox_id);
        std::fs::create_dir_all(&jail).unwrap();
        for file in files {
            std::fs::write(jail.join(file), b"").unwrap();
        }
    }
    if case.jails_unreadable {
        std::fs::write(cache_root.path().join("jails"), b"").unwrap();
    }
    let snapshot_dir = sandbox_dir.join("snapshots").join(NAME);
    let deleted = Arc::new(Mutex::new(Vec::new()));
    let at_capture = Arc::new(Mutex::new(None));
    let node = crate::node_manager_transport::fake::FakeNodeManager::default()
        .unary("SyncGuest", |_: SyncGuestRequest| Ok(SyncGuestResponse {}))
        .unary("CreateBtrfsSnapshot", {
            let snapshot_dir = snapshot_dir.clone();
            move |_: CreateBtrfsSnapshotRequest| {
                std::fs::create_dir_all(&snapshot_dir).unwrap();
                if !case.runtime_json_writable {
                    // A directory that is not empty holds the file's name, so
                    // no write can put the file there, as root too.
                    let taken = snapshot_dir.join("runtime.json");
                    std::fs::create_dir(&taken).unwrap();
                    std::fs::write(taken.join("taken"), b"").unwrap();
                }
                Ok(CreateBtrfsSnapshotResponse {})
            }
        })
        .unary("CaptureVmState", {
            let (seen, path) = (Arc::clone(&at_capture), snapshot_dir.join("runtime.json"));
            move |_: CaptureVmStateRequest| {
                *seen.lock().unwrap() = std::fs::read(&path).ok();
                Ok(CaptureVmStateResponse::default())
            }
        })
        .unary("DeleteBtrfsSnapshot", {
            let deleted = Arc::clone(&deleted);
            move |request: DeleteBtrfsSnapshotRequest| {
                deleted.lock().unwrap().push(request.snapshot_name);
                Ok(DeleteBtrfsSnapshotResponse {})
            }
        })
        .serve();
    ctx.node_manager = node.connector();
    ctx.cache_root = cache_root.path().to_path_buf();
    ctx.config.empty_disk_slots = EmptyDiskSlots::new(case.setting).unwrap();
    if case.builder {
        crate::db::update_user(
            &ctx.db.lock().unwrap(),
            &sandbox_id,
            &pplx_space_accounts::BUILDER_SANDBOX_OWNER,
        )
        .unwrap();
    }

    match case.launched {
        Some(count) if count > EmptyDiskSlots::MAX => ctx
            .db
            .lock()
            .unwrap()
            .execute(
                &format!("UPDATE sandboxes SET launched_empty_disk_slots = {count}"),
                [],
            )
            .map(|_| ()),
        Some(count) => crate::db::set_launched_empty_disk_slots(
            &ctx.db.lock().unwrap(),
            &sandbox_id,
            count.try_into().unwrap(),
        ),
        None => crate::db::forget_launched_empty_disk_slots(&ctx.db.lock().unwrap(), &sandbox_id),
    }
    .unwrap();

    let result = if case.scheduled {
        do_scheduled_checkpoint(&ctx, &sandbox_id, NAME).await
    } else {
        do_checkpoint(&ctx, &sandbox_id, NAME).await
    };

    let state = crate::db::get_sandbox(&ctx.db.lock().unwrap(), &sandbox_id)
        .unwrap()
        .unwrap()
        .state;
    let artifacts = crate::db::snapshot_gc::ArtifactScan::default()
        .next_page(&ctx.db.lock().unwrap())
        .unwrap()
        .examined;
    let deleted = deleted.lock().unwrap().clone();
    let at_capture = at_capture.lock().unwrap().clone();
    Outcome {
        result,
        at_capture,
        calls: node.calls(),
        deleted,
        state,
        artifacts,
        snapshot_dir,
        _cache_root: cache_root,
    }
}

#[tokio::test]
async fn a_checkpoint_with_slots_records_their_count() {
    let outcome = checkpoint(Case::paused(Record::Slots(2))).await;

    assert_eq!(outcome.result, Ok(CheckpointCompletion::Complete));
    let runtime: SnapshotExecutionMetadata =
        serde_json::from_slice(&std::fs::read(outcome.snapshot_dir.join("runtime.json")).unwrap())
            .unwrap();
    assert_eq!(runtime.empty_disk_slots().count(), 2);
    assert!(outcome.deleted.is_empty(), "{:?}", outcome.deleted);
}

/// Node-manager finishes a capture whose sandbox-manager stopped, and what it
/// leaves can be rolled back to: with slots the count is on disk before that.
#[tokio::test]
async fn the_count_of_a_vm_with_slots_is_written_before_the_memory_capture() {
    let outcome = checkpoint(Case {
        launched: Some(2),
        ..Case::paused(Record::Slots(2))
    })
    .await;

    let runtime: SnapshotExecutionMetadata =
        serde_json::from_slice(&outcome.at_capture.expect("runtime.json before the capture"))
            .unwrap();
    assert_eq!(runtime.empty_disk_slots().count(), 2);

    // Without slots the file is written after the capture, as on `main`.
    let outcome = checkpoint(Case::paused(Record::Slots(0))).await;
    assert_eq!(outcome.at_capture, None);
    assert!(outcome.snapshot_dir.join("runtime.json").is_file());
}

/// A count that cannot be written stops the checkpoint before the memory
/// capture. Without slots the capture runs as it did.
#[tokio::test]
async fn a_count_that_cannot_be_written_stops_before_the_memory_capture() {
    for (slots, captured) in [(2, false), (0, true)] {
        let outcome = checkpoint(Case {
            runtime_json_writable: false,
            launched: Some(slots),
            ..Case::paused(Record::Slots(slots))
        })
        .await;

        assert_eq!(
            outcome.calls.iter().any(|call| call == "CaptureVmState"),
            captured,
            "{slots}: {:?}",
            outcome.calls
        );
        assert_eq!(outcome.result.is_ok(), captured, "{slots}");
        assert_eq!(outcome.state, SandboxStatus::Unowned(SandboxState::Paused));
    }
}

/// The checkpoint is on disk and the VM is back in its state when the write
/// of `runtime.json` fails, so the failure deletes the directory and leaves
/// the row as it was.
#[tokio::test]
async fn a_checkpoint_with_slots_and_no_runtime_json_is_discarded() {
    let outcome = checkpoint(Case {
        runtime_json_writable: false,
        ..Case::paused(Record::Slots(2))
    })
    .await;

    let error = outcome.result.unwrap_err();
    assert!(error.contains("2 empty disk slots"), "{error}");
    assert_eq!(outcome.deleted, vec![NAME.to_string()]);
    assert_eq!(outcome.state, SandboxStatus::Unowned(SandboxState::Paused));
}

/// The schedule publishes a checkpoint only when it completes, so the one
/// that fails for its count leaves no artifact row; the same checkpoint with
/// its `runtime.json` written leaves one.
#[tokio::test]
async fn a_scheduled_checkpoint_with_slots_and_no_runtime_json_publishes_nothing() {
    let outcome = checkpoint(Case {
        scheduled: true,
        runtime_json_writable: false,
        ..Case::paused(Record::Slots(2))
    })
    .await;

    let error = outcome.result.unwrap_err();
    assert!(error.contains("2 empty disk slots"), "{error}");
    assert_eq!(outcome.artifacts, 0);
    assert_eq!(outcome.deleted, vec![NAME.to_string()]);

    let outcome = checkpoint(Case {
        scheduled: true,
        ..Case::paused(Record::Slots(2))
    })
    .await;

    assert_eq!(outcome.result, Ok(CheckpointCompletion::Complete));
    assert_eq!(outcome.artifacts, 1);
}

/// Without slots nothing changes: the checkpoint is complete with or without
/// `runtime.json`, and the file it writes is the one it wrote before the
/// count existed.
#[tokio::test]
async fn a_checkpoint_without_slots_stays_complete_without_runtime_json() {
    for record in [Record::Slots(0), Record::Absent] {
        let outcome = checkpoint(Case {
            runtime_json_writable: false,
            ..Case::paused(record)
        })
        .await;

        assert_eq!(outcome.result, Ok(CheckpointCompletion::Complete));
        assert!(outcome.deleted.is_empty(), "{:?}", outcome.deleted);
    }

    let outcome = checkpoint(Case::paused(Record::Slots(0))).await;

    assert_eq!(outcome.result, Ok(CheckpointCompletion::Complete));
    let written = std::fs::read(outcome.snapshot_dir.join("runtime.json")).unwrap();
    let document: serde_json::Value = serde_json::from_slice(&written).unwrap();
    assert_eq!(document.get("empty_disk_slots"), None);
    let without_a_count = SnapshotExecutionMetadata::new(execution())
        .unwrap()
        .with_host_cpu(HostCpu::current().cloned());
    assert_eq!(
        written,
        serde_json::to_vec_pretty(&without_a_count).unwrap()
    );
}

/// A VM with slots whose record is lost is not a VM without them: on a node
/// that gives slots, the slot files in its jail refuse the checkpoint, before
/// the row is written and before node-manager is reached.
#[tokio::test]
async fn slot_files_in_the_jail_refuse_a_checkpoint_with_a_lost_record() {
    for state in [SandboxState::Paused, SandboxState::Started] {
        for record in [Record::Unreadable, Record::Absent] {
            for jail in [
                &["slot_0.img", "slot_1.img"] as &'static [&'static str],
                &["slot_7.img"],
            ] {
                let outcome = checkpoint(Case {
                    state,
                    setting: 2,
                    jail: Some(jail),
                    ..Case::paused(record)
                })
                .await;

                let error = outcome.result.unwrap_err();
                assert!(error.contains(&jail.join(", ")), "{state:?}: {error}");
                assert_eq!(outcome.calls, Vec::<String>::new(), "{state:?}");
                assert_eq!(outcome.state, SandboxStatus::Unowned(state));
                assert_eq!(outcome.artifacts, 0, "{state:?}");
                assert!(
                    !outcome.snapshot_dir.parent().unwrap().exists(),
                    "{state:?}"
                );
            }
        }
    }
}

/// A node that gives no slot, of a VM with none recorded, checkpoints as if
/// there were no slots: it reads neither the record nor the jail.
#[tokio::test]
async fn a_checkpoint_at_no_slots_asks_neither_record_nor_jail() {
    for record in [Record::Unreadable, Record::Absent, Record::Directory] {
        let outcome = checkpoint(Case {
            jail: Some(&["slot_0.img"]),
            scheduled: true,
            ..Case::paused(record)
        })
        .await;

        assert!(outcome.result.is_ok(), "{:?}", outcome.result);
        assert_eq!(outcome.artifacts, 1);
    }
}

/// A jail with no slot file says the VM has no slot: a lost record stops no
/// checkpoint of it, on a node that gives slots too.
#[rstest::rstest]
#[case::the_node_gives_none(0)]
#[case::the_node_gives_slots(2)]
#[tokio::test]
async fn a_lost_record_does_not_stop_a_checkpoint_of_a_jail_without_slots(#[case] setting: u8) {
    for record in [Record::Unreadable, Record::Absent] {
        let outcome = checkpoint(Case {
            setting,
            jail: Some(&["rootfs.ext4"]),
            ..Case::paused(record)
        })
        .await;

        assert_eq!(outcome.result, Ok(CheckpointCompletion::Complete));
        let names: Vec<_> = std::fs::read_dir(&outcome.snapshot_dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, ["snapshot.json"]);
        assert!(outcome.deleted.is_empty(), "{:?}", outcome.deleted);
    }
}

/// A jail that is there and fails the look may hold slot files, so a lost
/// record with no launched count refuses the checkpoint where the node's
/// setting is above 0. A file where the jails' directory belongs fails the look
/// for every user, root too.
#[tokio::test]
async fn a_lost_record_and_a_failed_look_at_the_jail_refuse_the_checkpoint() {
    for state in [SandboxState::Paused, SandboxState::Started] {
        for record in [Record::Unreadable, Record::Absent] {
            let outcome = checkpoint(Case {
                state,
                launched: None,
                setting: 2,
                jails_unreadable: true,
                ..Case::paused(record)
            })
            .await;

            let error = outcome.result.unwrap_err();
            assert!(error.contains("; look at "), "{state:?}: {error}");
            assert_eq!(outcome.calls, Vec::<String>::new(), "{state:?}");
            assert_eq!(outcome.state, SandboxStatus::Unowned(state));
            assert_eq!(outcome.artifacts, 0, "{state:?}");
        }
    }

    // A record that gives the count needs no look.
    let outcome = checkpoint(Case {
        jails_unreadable: true,
        ..Case::paused(Record::Slots(0))
    })
    .await;
    assert_eq!(outcome.result, Ok(CheckpointCompletion::Complete));
}

/// The refusal comes before the row is written and before node-manager is
/// reached: a running VM is not paused and no snapshot directory is made.
#[tokio::test]
async fn a_record_that_cannot_be_read_refuses_the_checkpoint_where_the_node_gives_slots() {
    for state in [SandboxState::Paused, SandboxState::Started] {
        let outcome = checkpoint(Case {
            state,
            launched: None,
            setting: 2,
            ..Case::paused(Record::Unreadable)
        })
        .await;

        let error = outcome.result.unwrap_err();
        assert!(
            error.contains("cannot read the recorded empty disk slots"),
            "{state:?}: {error}"
        );
        assert_eq!(outcome.calls, Vec::<String>::new(), "{state:?}");
        assert_eq!(outcome.state, SandboxStatus::Unowned(state));
        assert!(
            !outcome.snapshot_dir.parent().unwrap().exists(),
            "{state:?}"
        );
    }
}

/// Where the node gives the sandbox no slot, by its setting or because the
/// sandbox is a template build, a record that is missing or cannot be read
/// stops nothing: the checkpoint completes without `runtime.json`, as it did
/// before.
#[tokio::test]
async fn a_record_that_cannot_be_read_does_not_stop_a_checkpoint_where_the_node_gives_none() {
    for (setting, builder) in [(0, false), (2, true)] {
        for record in [Record::Unreadable, Record::Absent] {
            let outcome = checkpoint(Case {
                setting,
                builder,
                ..Case::paused(record)
            })
            .await;

            assert_eq!(
                outcome.result,
                Ok(CheckpointCompletion::Complete),
                "setting {setting}"
            );
            let mut names: Vec<_> = std::fs::read_dir(&outcome.snapshot_dir)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            names.sort();
            assert_eq!(names, ["snapshot.json"], "setting {setting}");
            assert!(outcome.deleted.is_empty(), "{:?}", outcome.deleted);
        }
    }
}

/// A sandbox with no record, no launched count and no jail has a count that
/// is not known: its checkpoint is refused before the row is written and
/// before node-manager is reached.
#[tokio::test]
async fn a_sandbox_without_a_record_is_refused_a_checkpoint_where_the_node_gives_slots() {
    for state in [SandboxState::Paused, SandboxState::Started] {
        let outcome = checkpoint(Case {
            state,
            launched: None,
            setting: 2,
            scheduled: true,
            ..Case::paused(Record::Absent)
        })
        .await;

        let error = outcome.result.unwrap_err();
        assert!(error.contains("no metadata.json at "), "{state:?}: {error}");
        assert!(
            error.ends_with("stop and start the sandbox to write the record again"),
            "{state:?}: {error}"
        );
        assert_eq!(outcome.calls, Vec::<String>::new(), "{state:?}");
        assert_eq!(outcome.state, SandboxStatus::Unowned(state));
        assert_eq!(outcome.artifacts, 0, "{state:?}");
        assert!(
            !outcome.snapshot_dir.parent().unwrap().exists(),
            "{state:?}"
        );
    }
}

/// A record that is there and cannot be read is not an absent record. Where
/// the node gives slots the checkpoint is refused with the read error, before
/// the row is written and before node-manager is reached.
#[tokio::test]
async fn a_record_whose_read_fails_is_not_taken_as_absent_where_the_node_gives_slots() {
    let outcome = checkpoint(Case {
        launched: None,
        setting: 2,
        ..Case::paused(Record::Directory)
    })
    .await;

    let refusal = outcome.result.clone().err().unwrap_or_default();
    assert!(
        refusal.contains("cannot read the recorded empty disk slots"),
        "{:?}",
        outcome.result
    );
    assert!(refusal.contains(": read "), "{refusal}");
    assert_eq!(outcome.calls, Vec::<String>::new());
    assert_eq!(outcome.state, SandboxStatus::Unowned(SandboxState::Paused));
    assert!(!outcome.snapshot_dir.parent().unwrap().exists());
}

/// A VM launched without slots checkpoints as it did before the count
/// existed, whatever became of its record and its jail and whatever the node
/// gives now.
#[tokio::test]
async fn a_vm_launched_without_slots_checkpoints_whatever_is_lost() {
    for record in [Record::Absent, Record::Unreadable, Record::Directory] {
        for setting in [0, 2] {
            for jails_unreadable in [false, true] {
                let outcome = checkpoint(Case {
                    setting,
                    jails_unreadable,
                    ..Case::paused(record)
                })
                .await;

                assert_eq!(
                    outcome.result,
                    Ok(CheckpointCompletion::Complete),
                    "setting {setting}, unreadable {jails_unreadable}"
                );
            }
        }
    }
}

/// With no record, no launched count and no jail to list, the count is zero
/// where the node's setting is 0 and not known where it is above. A rebuilt row
/// of a restored VM with slots is such a sandbox.
#[tokio::test]
async fn a_count_nothing_gives_is_zero_only_where_the_nodes_setting_is_zero() {
    for jails_unreadable in [false, true] {
        for setting in [0, 2] {
            let outcome = checkpoint(Case {
                setting,
                jails_unreadable,
                launched: None,
                scheduled: true,
                ..Case::paused(Record::Absent)
            })
            .await;

            if setting == 0 {
                assert_eq!(
                    outcome.result,
                    Ok(CheckpointCompletion::Complete),
                    "unreadable {jails_unreadable}"
                );
            } else {
                let error = outcome.result.unwrap_err();
                assert!(error.contains("no launch recorded the count"), "{error}");
                assert_eq!(outcome.calls, Vec::<String>::new());
                assert_eq!(outcome.artifacts, 0);
            }
        }
    }
}

/// On a node whose setting is 0, a record that cannot be read and a jail that
/// cannot be looked at do not stop the checkpoint of a sandbox with no count.
#[tokio::test]
async fn a_record_that_cannot_be_read_and_a_failed_look_save_where_no_slot_is_recorded() {
    for record in [Record::Unreadable, Record::Directory] {
        let outcome = checkpoint(Case {
            launched: None,
            jails_unreadable: true,
            ..Case::paused(record)
        })
        .await;

        assert_eq!(outcome.result, Ok(CheckpointCompletion::Complete));
        assert!(outcome.deleted.is_empty(), "{:?}", outcome.deleted);
    }
}

/// The launched count of a VM with slots holds where the record is lost: a
/// checkpoint, which cannot write `runtime.json` without the record, is
/// discarded and not published as one without slots.
#[tokio::test]
async fn a_checkpoint_knows_the_launched_count_of_a_lost_record() {
    let outcome = checkpoint(Case {
        launched: Some(2),
        jails_unreadable: true,
        scheduled: true,
        ..Case::paused(Record::Absent)
    })
    .await;

    let error = outcome.result.unwrap_err();
    assert!(error.contains("2 empty disk slots"), "{error}");
    assert_eq!(outcome.artifacts, 0);
    assert_eq!(outcome.deleted, vec![NAME.to_string()]);
    assert_eq!(outcome.state, SandboxStatus::Unowned(SandboxState::Paused));
}

/// The host layout names one cache directory for every spelling of a sandbox
/// ID. The checkpoint reads the record from that directory, not from one
/// named by the spelling it was given.
#[test]
fn the_checkpoint_reads_the_metadata_file_the_host_layout_names() {
    let id = "019d84bd-280d-7331-99c6-b63377f3a3a2";
    for spelling in [
        id.to_string(),
        id.to_uppercase(),
        id.replace('-', ""),
        format!("{{{id}}}"),
        format!("urn:uuid:{id}"),
    ] {
        assert_eq!(
            sandbox_metadata_path_in(
                Path::new(pplx_space_host_layout::paths::SANDBOX_CACHE_DIR),
                &spelling
            ),
            PathBuf::from(pplx_space_host_layout::paths::sandbox_metadata_path(
                &spelling
            )),
            "{spelling}"
        );
    }
}

/// A stored count that no launch of this release can have written is not a
/// count of zero: the checkpoint is refused by name and the VM is left as it
/// was, at a setting of zero too and with a record that reads.
#[tokio::test]
async fn a_checkpoint_over_an_unreadable_launch_count_is_refused() {
    let outcome = checkpoint(Case {
        launched: Some(99),
        ..Case::paused(Record::Slots(2))
    })
    .await;

    let error = outcome.result.unwrap_err();
    assert!(error.contains("launch count in the database"), "{error}");
    assert!(outcome.calls.is_empty(), "{:?}", outcome.calls);
    assert_eq!(outcome.state, SandboxStatus::Unowned(SandboxState::Paused));
}

/// A row rebuilt for a lost sandbox has no launch count, which is not a count
/// of none: its record is read at a setting of zero too. Where the record
/// cannot be read and the jail cannot be seen, a node that gives no slot saves
/// the VM and a node that gives slots refuses.
#[tokio::test]
async fn a_rebuilt_row_reads_its_record_and_refuses_only_what_a_node_with_slots_cannot_see() {
    let outcome = checkpoint(Case {
        launched: None,
        ..Case::paused(Record::Slots(2))
    })
    .await;
    assert_eq!(outcome.result, Ok(CheckpointCompletion::Complete));
    let at_capture: SnapshotExecutionMetadata = serde_json::from_slice(
        &outcome
            .at_capture
            .expect("the count of its record, before the capture"),
    )
    .unwrap();
    assert_eq!(at_capture.empty_disk_slots().count(), 2);

    for (setting, saved) in [(0, true), (2, false)] {
        for jails_unreadable in [false, true] {
            let outcome = checkpoint(Case {
                setting,
                jails_unreadable,
                launched: None,
                ..Case::paused(Record::Unreadable)
            })
            .await;
            assert_eq!(
                outcome.result.is_ok(),
                saved,
                "setting {setting}, jails unreadable {jails_unreadable}: {:?}",
                outcome.result
            );
        }
    }

    // Slot files that are found refuse at a setting of zero too.
    let outcome = checkpoint(Case {
        launched: None,
        jail: Some(&["slot_0.img"]),
        ..Case::paused(Record::Unreadable)
    })
    .await;
    assert!(outcome.result.is_err(), "{:?}", outcome.result);
}

/// A record that holds a count no node can have is not one of no slots: the
/// checkpoint is refused by name before node-manager is reached, whatever the
/// launch recorded and though the jail holds no slot file.
#[tokio::test]
async fn a_record_over_the_limit_refuses_the_checkpoint() {
    for (setting, launched) in [(2, Some(0)), (2, Some(2)), (2, None), (0, None)] {
        let outcome = checkpoint(Case {
            setting,
            launched,
            jail: Some(&[]),
            ..Case::paused(Record::OverLimit)
        })
        .await;

        let case = format!("setting {setting}, launched {launched:?}");
        let error = outcome.result.expect_err(&case);
        assert!(
            error.contains("count that no node can have: 200"),
            "{case}: {error}"
        );
        assert!(outcome.calls.is_empty(), "{case}: {:?}", outcome.calls);
        assert_eq!(
            outcome.state,
            SandboxStatus::Unowned(SandboxState::Paused),
            "{case}"
        );
    }
}
