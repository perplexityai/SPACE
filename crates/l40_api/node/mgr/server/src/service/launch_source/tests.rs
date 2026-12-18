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
            "/space/cache/firecracker/.node-mgr-attempts/{SANDBOX}/d-operation-restore-upgrade-{ATTEMPT}"
        )
    );
    super::super::validation::validate_snapshot_name(&disk.snapshot_name()).unwrap();
}

#[test]
fn an_attempt_disk_is_refused_beside_an_encrypted_rootfs_device() {
    let request = crate::proto::LaunchSandboxRequest {
        sandbox_id: SANDBOX.into(),
        rootfs_block_device_path: Some(format!("/dev/mapper/sbxroot-{SANDBOX}")),
        launch_disk_source: Some(crate::proto::LaunchDiskSource {
            attempt_id: ATTEMPT.into(),
        }),
        ..Default::default()
    };
    let error = launch_disk(&request).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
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
    std::fs::create_dir(root.join("attempts")).unwrap();
    let dirs = |attempts: bool| AttemptDirs {
        sandbox: trusted_paths::open_directory(&root).unwrap(),
        attempts: attempts.then(|| trusted_paths::open_directory(&root.join("attempts")).unwrap()),
    };
    for attempts in [false, true] {
        assert_eq!(
            inspect(&dirs(attempts), &disk).unwrap(),
            AttemptDiskState::Absent
        );
        assert_eq!(
            open_pending_clone(&dirs(attempts), &disk)
                .unwrap_err()
                .code(),
            tonic::Code::NotFound
        );
    }
    // An attempt-named entry left in snapshots/ is never adopted, and it
    // isn't reported absent either.
    let legacy = root.join("snapshots").join(disk.snapshot_name());
    std::fs::create_dir_all(&legacy).unwrap();
    std::fs::write(legacy.join("rootfs.ext4"), b"legacy").unwrap();
    for attempts in [false, true] {
        for error in [
            inspect(&dirs(attempts), &disk).unwrap_err(),
            open_pending_clone(&dirs(attempts), &disk).unwrap_err(),
        ] {
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
        }
    }
    // A planted directory under the clone's name has no btrfs lineage.
    let planted = root.join("attempts").join(disk.snapshot_name());
    std::fs::create_dir_all(&planted).unwrap();
    std::fs::write(planted.join("rootfs.ext4"), b"planted").unwrap();
    for error in [
        inspect(&dirs(true), &disk).unwrap_err(),
        open_pending_clone(&dirs(true), &disk).unwrap_err(),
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

#[test]
fn an_attempt_capture_refuses_its_name_under_snapshots_sealed_or_not() {
    let temp = tempfile::tempdir().unwrap();
    let snapshots = temp.path().join("snapshots");
    let name = AttemptDisk::parse(SANDBOX, ATTEMPT)
        .unwrap()
        .snapshot_name();
    // No snapshots/ at all, then an empty one.
    refuse_legacy_name_at(&snapshots, name.as_ref()).unwrap();
    std::fs::create_dir(&snapshots).unwrap();
    refuse_legacy_name_at(&snapshots, name.as_ref()).unwrap();
    // Whatever is there under the name, it's never captured over.
    std::fs::create_dir(snapshots.join(&name)).unwrap();
    let error = refuse_legacy_name_at(&snapshots, name.as_ref()).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
}

#[test]
fn instance_replacement_waits_for_a_trial_in_the_namespace() {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    let level = top.join("firecracker/sandboxes").join(SANDBOX);
    std::fs::create_dir_all(&level).unwrap();
    let sandbox_dir = tempfile::tempdir().unwrap();
    let sandbox = File::open(sandbox_dir.path()).unwrap();
    let root = AttemptRoot::at(&top);
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    // Never made, a non-canonical id, and an empty level all pass.
    refuse_instance_replacement_during_trial(&root, &sandbox, SANDBOX).unwrap();
    root.create(disk.sandbox_id()).unwrap();
    refuse_instance_replacement_during_trial(&root, &sandbox, SANDBOX).unwrap();
    refuse_instance_replacement_during_trial(&root, &sandbox, "not-a-sandbox").unwrap();
    // A trial there, which a plain directory can't even prove sealed, refuses.
    std::fs::create_dir(root.attempt_path(disk.sandbox_id(), &disk.snapshot_name())).unwrap();
    refuse_instance_replacement_during_trial(&root, &sandbox, SANDBOX).unwrap_err();
}

#[test]
fn instance_replacement_waits_for_a_legacy_trial() {
    let temp = tempfile::tempdir().unwrap();
    let root = AttemptRoot::at(&temp.path().canonicalize().unwrap());
    let sandbox_dir = tempfile::tempdir().unwrap();
    let sandbox = File::open(sandbox_dir.path()).unwrap();
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    // An empty `snapshots/` passes.
    std::fs::create_dir(sandbox_dir.path().join("snapshots")).unwrap();
    refuse_instance_replacement_during_trial(&root, &sandbox, SANDBOX).unwrap();
    // A legacy trial an older node-manager left there, which a plain
    // directory can't prove sealed, refuses.
    std::fs::create_dir(
        sandbox_dir
            .path()
            .join("snapshots")
            .join(disk.snapshot_name()),
    )
    .unwrap();
    let error = refuse_instance_replacement_during_trial(&root, &sandbox, SANDBOX).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
}

#[test]
fn instance_mutation_waits_for_a_trial_even_without_the_sandbox_directory() {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    let root = AttemptRoot::at(&top);
    let sandbox_dir = top.join("sandbox");
    let disk = AttemptDisk::parse(SANDBOX, ATTEMPT).unwrap();
    // No sandbox directory and no namespace pass, as does a non-canonical id.
    refuse_pending_trial_for(&root, &sandbox_dir, SANDBOX).unwrap();
    refuse_pending_trial_for(&root, &sandbox_dir, "not-a-sandbox").unwrap();
    // A trial left in the namespace refuses though its sandbox directory is
    // gone, so delete or receive can't strand it.
    std::fs::create_dir_all(top.join("firecracker/sandboxes").join(SANDBOX)).unwrap();
    root.create(disk.sandbox_id()).unwrap();
    std::fs::create_dir(root.attempt_path(disk.sandbox_id(), &disk.snapshot_name())).unwrap();
    let error = refuse_pending_trial_for(&root, &sandbox_dir, SANDBOX).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
    // A legacy trial under the sandbox's `snapshots/` refuses as well.
    let legacy = AttemptRoot::at(&top.join("elsewhere"));
    std::fs::create_dir_all(sandbox_dir.join("snapshots").join(disk.snapshot_name())).unwrap();
    let error = refuse_pending_trial_for(&legacy, &sandbox_dir, SANDBOX).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
}
