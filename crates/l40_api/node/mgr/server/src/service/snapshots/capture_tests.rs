use super::*;

/// [`capture_instance_snapshot`] with no trial VM resident.
fn capture_idle(i: &Path, s: &Path, n: &std::ffi::OsStr, w: bool, e: bool) -> Result<(), Status> {
    capture_instance_snapshot(i, s, n, w, e, || Ok(()), || unreachable!())
}

#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn encrypted_capture_publishes_only_the_copy_permissions() {
    let Some(root) = std::env::var_os("SPACE_NODEMGR_TEST_BTRFS_DIR") else {
        return;
    };
    assert!(nix::unistd::geteuid().is_root());
    let fixture = tempfile::tempdir_in(root).unwrap();
    let root = fixture.path().canonicalize().unwrap();
    let parent = super::super::trusted_paths::open_directory(&root).unwrap();
    crate::btrfs::create(&parent, "instance".as_ref()).unwrap();
    let instance = root.join("instance");
    let cow = instance.join("cow.luks");
    std::fs::write(&cow, b"sealed disk state").unwrap();
    std::fs::set_permissions(&cow, std::fs::Permissions::from_mode(0o600)).unwrap();
    let snapshots = root.join("snapshots");
    capture_idle(&instance, &snapshots, "capture".as_ref(), false, true).unwrap();
    let source_mode = std::fs::metadata(&cow).unwrap().mode() & 0o777;
    let captured = snapshots.join("capture");
    let capture_mode = std::fs::metadata(captured.join("cow.luks")).unwrap().mode() & 0o777;
    let capture = super::super::trusted_paths::open_directory(&captured).unwrap();
    let readonly = crate::btrfs::is_readonly(&capture).unwrap();
    std::fs::write(&cow, b"later source writes").unwrap();
    let original_bytes = std::fs::read(captured.join("cow.luks")).unwrap();
    let replay = capture_idle(&instance, &snapshots, "capture".as_ref(), false, true);
    let snapshot_parent = super::super::trusted_paths::open_directory(&snapshots).unwrap();
    super::super::artifact_fs::remove_at(&snapshot_parent, "capture".as_ref()).unwrap();
    super::super::artifact_fs::remove_at(&parent, "instance".as_ref()).unwrap();
    assert_eq!(
        source_mode, 0o600,
        "capture loosened the live private backing"
    );
    assert_eq!(capture_mode, 0o660);
    assert!(readonly);
    assert_eq!(original_bytes, b"sealed disk state");
    assert!(
        replay.is_err(),
        "capture replaced an already published artifact"
    );
}

/// An encrypted attempt clone is refused before anything's published, so an
/// ordinary prepare or launch still passes the pending-trial check.
#[test]
fn an_encrypted_attempt_clone_is_refused_before_its_name_is_published() {
    let temp = tempfile::tempdir().unwrap();
    let instance = temp.path().join("instance");
    std::fs::create_dir(&instance).unwrap();
    std::fs::write(instance.join("cow.luks"), "sealed").unwrap();
    let snapshots = temp.path().join("snapshots");
    let attempt = super::super::launch_source::AttemptDisk::parse(
        "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f",
        "0193d1f4-6a2b-7c3d-8e4f-000000000001",
    )
    .unwrap()
    .snapshot_name();
    let refused = capture_idle(&instance, &snapshots, attempt.as_ref(), true, true).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        refused.message(),
        "attempt disks aren't supported for encrypted sandboxes"
    );
    assert!(!snapshots.exists(), "nothing was created or published");
    super::super::launch_source::refuse_pending_trial_at(&snapshots).unwrap();
}

/// A warm-pool disk's plaintext cow.plain, with no cow.luks, passes the
/// caller's encryption probe but is still refused before anything's published.
#[test]
fn a_pool_disk_attempt_clone_is_refused_before_its_name_is_published() {
    let temp = tempfile::tempdir().unwrap();
    let instance = temp.path().join("instance");
    std::fs::create_dir(&instance).unwrap();
    std::fs::write(instance.join("cow.plain"), "pool").unwrap();
    let snapshots = temp.path().join("snapshots");
    let attempt = super::super::launch_source::AttemptDisk::parse(
        "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f",
        "0193d1f4-6a2b-7c3d-8e4f-000000000001",
    )
    .unwrap()
    .snapshot_name();
    let refused = capture_idle(&instance, &snapshots, attempt.as_ref(), true, false).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        refused.message(),
        "attempt disks aren't supported for encrypted sandboxes"
    );
    assert!(!snapshots.exists(), "nothing was created or published");
}

/// A checkpoint of instance/ would miss a running trial's writes to its clone.
#[test]
fn a_disk_checkpoint_is_refused_while_a_trial_vm_runs() {
    let temp = tempfile::tempdir().unwrap();
    let (instance, snapshots) = (temp.path().join("instance"), temp.path().join("snapshots"));
    std::fs::create_dir(&instance).unwrap();
    let trial = || Err(Status::failed_precondition("trial"));
    let refused = capture_instance_snapshot(
        &instance,
        &snapshots,
        "d".as_ref(),
        false,
        false,
        trial,
        || unreachable!(),
    );
    assert_eq!(refused.unwrap_err().message(), "trial");
    assert!(!snapshots.exists(), "nothing was created or published");
}
