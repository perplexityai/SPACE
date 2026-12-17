use super::*;

const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";
const ATTEMPT: &str = "0193d1f4-6a2b-7c3d-8e4f-000000000001";

#[test]
fn attempt_ids_and_sandbox_ids_must_be_canonical() {
    let cases = [
        (SANDBOX, ATTEMPT, true),
        (SANDBOX, "0193D1F4-6A2B-7C3D-8E4F-000000000001", false),
        (SANDBOX, "0193d1f46a2b7c3d8e4f000000000001", false),
        (SANDBOX, "{0193d1f4-6a2b-7c3d-8e4f-000000000001}", false),
        (SANDBOX, "../instance", false),
        (SANDBOX, "", false),
        ("0193D1F4-6A2B-7C3D-8E4F-5A6B7C8D9E0F", ATTEMPT, false),
        ("not-a-sandbox", ATTEMPT, false),
    ];
    for (sandbox, attempt, accepted) in cases {
        let parsed = AttemptDisk::parse(sandbox, attempt);
        assert_eq!(parsed.is_ok(), accepted, "{sandbox} {attempt}: {parsed:?}");
        if let Err(error) = parsed {
            assert_eq!(error.code(), tonic::Code::InvalidArgument, "{attempt}");
        }
    }
}

#[test]
fn the_clone_is_an_internal_operation_snapshot_of_its_own_sandbox() {
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    assert_eq!(
        disk.snapshot_name(),
        format!("d-operation-restore-upgrade-{ATTEMPT}")
    );
    assert_eq!(
        disk.clone_dir(),
        format!(
            "{}/{SANDBOX}/snapshots/d-operation-restore-upgrade-{ATTEMPT}",
            super::super::CACHE_DIR
        )
    );
    super::super::validation::validate_snapshot_name(&disk.snapshot_name()).unwrap();
}

/// A device beside an attempt disk passes here; the bind checks it against
/// the clone. A memory restore never boots from one.
#[test]
fn an_attempt_disk_is_a_cold_boot() {
    let request = crate::proto::LaunchSandboxRequest {
        sandbox_id: SANDBOX.into(),
        rootfs_block_device_path: Some(format!("/dev/mapper/sbxroot-{SANDBOX}")),
        launch_disk_source: Some(crate::proto::LaunchDiskSource {
            attempt_id: ATTEMPT.into(),
        }),
        ..Default::default()
    };
    assert_eq!(
        launch_disk(&request).unwrap(),
        Some(AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap())
    );
    let memory_restore = crate::proto::LaunchSandboxRequest {
        rootfs_block_device_path: None,
        snapshot_restore: true,
        ..request.clone()
    };
    assert_eq!(
        launch_disk(&memory_restore).unwrap_err().code(),
        tonic::Code::FailedPrecondition
    );
    let ordinary = crate::proto::LaunchSandboxRequest {
        launch_disk_source: None,
        ..request
    };
    assert_eq!(launch_disk(&ordinary).unwrap(), None);
}

#[test]
fn a_missing_clone_is_absent_and_a_plain_directory_is_not_a_clone() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    std::fs::create_dir(root.join("instance")).unwrap();
    let sandbox = trusted_paths::open_directory(&root).unwrap();
    assert_eq!(inspect(&sandbox, &disk).unwrap(), AttemptDiskState::Absent);
    assert_eq!(
        open_pending_clone(&sandbox, &disk).unwrap_err().code(),
        tonic::Code::NotFound
    );
    // A planted directory under the clone's name has no btrfs lineage.
    std::fs::create_dir_all(root.join("snapshots").join(disk.snapshot_name())).unwrap();
    std::fs::write(
        root.join("snapshots")
            .join(disk.snapshot_name())
            .join("rootfs.ext4"),
        b"planted",
    )
    .unwrap();
    for error in [
        inspect(&sandbox, &disk).unwrap_err(),
        open_pending_clone(&sandbox, &disk).unwrap_err(),
    ] {
        assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    }
}

/// Rollback pruning and the restore guards key off this: only attempt disks
/// match, not the timeline or a runtime upgrade's preserved copy.
#[test]
fn only_attempt_disks_carry_an_attempt_name() {
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    assert!(is_attempt_name(OsStr::new(&disk.snapshot_name())));
    for other in [
        "d-1m-20990101T000000Z",
        "d-operation-runtime-upgrade-019a0000-0000-7000-8000-000000000001",
        "d-operation-other",
        "d-operation-restore-upgrade-manual",
        "d-operation-restore-upgrade-0193D1F4-6A2B-7C3D-8E4F-000000000001",
        "instance",
    ] {
        assert!(!is_attempt_name(OsStr::new(other)), "{other}");
    }
}

#[test]
fn a_failed_snapshots_lookup_refuses_an_ordinary_launch() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("not-a-directory");
    std::fs::write(&file, "").unwrap();
    // ENOTDIR stands in for EIO: neither is a confirmed absence.
    assert!(refuse_pending_trial_at(&file.join(SNAPSHOTS)).is_err());
    refuse_pending_trial_at(&temp.path().join(SNAPSHOTS)).unwrap();
}

/// Work on `instance/` waits only for a trial of `instance/`. A file, a link
/// or a directory that isn't a clone under an attempt name doesn't hold it
/// back, though the launch check still refuses on the same tree.
#[test]
fn only_a_trial_of_instance_holds_back_work_on_it() {
    let sandbox = tempfile::tempdir().unwrap();
    let snapshots = sandbox.path().join(SNAPSHOTS);
    let instance = sandbox.path().join(INSTANCE);
    std::fs::create_dir(&snapshots).unwrap();
    let open = || File::open(sandbox.path()).unwrap();
    let name = |n| {
        snapshots.join(format!(
            "d-operation-restore-upgrade-0193d1f4-6a2b-7c3d-8e4f-00000000000{n}"
        ))
    };
    std::fs::create_dir(&instance).unwrap();
    std::fs::create_dir(name(1)).unwrap();
    std::fs::write(name(2), "").unwrap();
    std::os::unix::fs::symlink(&instance, name(3)).unwrap();
    refuse_instance_trial_in(&open()).unwrap();
    assert!(refuse_pending_trial_at(&snapshots).is_err());
    std::fs::remove_dir(&instance).unwrap();
    refuse_instance_trial_in(&open()).unwrap();
}

#[test]
fn a_failed_lineage_lookup_fails_closed() {
    let directory = tempfile::tempdir().unwrap();
    let open = || File::open(directory.path()).unwrap();
    lineage(&open(), &open()).unwrap_err();
}

#[test]
fn a_failed_lineage_lookup_holds_back_work_on_instance() {
    let sandbox = tempfile::tempdir().unwrap();
    let clone = format!("d-operation-restore-upgrade-{ATTEMPT}");
    std::fs::create_dir_all(sandbox.path().join(SNAPSHOTS).join(clone)).unwrap();
    std::fs::create_dir(sandbox.path().join(INSTANCE)).unwrap();
    let open = || File::open(sandbox.path()).unwrap();
    refuse_trial_of(&open(), |_, _| Ok(None)).unwrap();
    let failed = refuse_trial_of(&open(), |_, _| Err(Status::unavailable("lookup failed")));
    assert_eq!(failed.unwrap_err().code(), tonic::Code::Unavailable);
}
