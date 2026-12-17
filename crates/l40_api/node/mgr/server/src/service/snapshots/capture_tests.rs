use super::*;

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn ram_retry_preserves_dirty_bytes_and_delayed_upload_after_restore() {
    use super::super::{artifact_fs, trusted_paths};
    use std::fs;
    use std::os::unix::fs::FileExt;
    let Some(root) = std::env::var_os("SPACE_NODEMGR_TEST_BTRFS_DIR") else {
        return;
    };
    assert!(nix::unistd::geteuid().is_root());
    let fixture = tempfile::tempdir_in(root).unwrap();
    let dir = fixture.path().canonicalize().unwrap();
    let jail = dir.join("root");
    let attempt = dir.join("attempt");
    let leases = dir.join("leases");
    for path in [&jail, &attempt, &leases] {
        fs::create_dir(path).unwrap();
    }
    let cleanup = || {
        cleanup_jail_root(
            jail.to_str().unwrap(),
            |path| unmount_if_present(path),
            || Ok(vec![]),
        )
        .unwrap();
    };
    let live = jail.join("memory");
    fs::write(&live, b"AB").unwrap();
    let published = ram::export(&jail, &attempt).unwrap().unwrap();
    fs::write(attempt.join("vmstate"), b"state").unwrap();
    fs::write(attempt.join("snapshot.json"), b"metadata").unwrap();
    crate::btrfs::create(&published, "disk".as_ref()).unwrap();
    let id = uuid::Uuid::now_v7();
    let root = trusted_paths::open_directory(&leases).unwrap();
    ram::stage(&published, &root, id).unwrap();
    let lease = leases.join(id.to_string());
    fs::write(lease.join("memory"), b"corrupt").unwrap_err();
    cleanup();
    fs::create_dir(&jail).unwrap();
    let (_, memory, target) = stage_plaintext_snapshot_inputs(&attempt, &jail, true).unwrap();
    let dst = trusted_paths::open_bind_target(&target, "memory".as_ref()).unwrap();
    trusted_paths::bind_pinned_files(&memory, &dst).unwrap();
    stage_plaintext_snapshot_inputs(&attempt, &jail, true).unwrap_err();
    stage_plaintext_snapshot_inputs(&attempt, &jail, false).unwrap_err();
    assert_eq!(fs::read(&live).unwrap(), b"AB");
    // Diff succeeded, but publication collides. The retry writes only the
    // second byte: reverting the base would silently lose the first change.
    let writer = fs::File::options().write(true).open(&live).unwrap();
    writer.write_all_at(b"D", 0).unwrap();
    let next = dir.join("next");
    fs::create_dir(&next).unwrap();
    fs::write(next.join("owner"), b"busy").unwrap();
    ram::export(&jail, &next).unwrap_err();
    fs::remove_file(next.join("owner")).unwrap();
    writer.write_all_at(b"E", 1).unwrap();
    ram::export(&jail, &next).unwrap().unwrap();
    assert_eq!(fs::read(attempt.join("memory")).unwrap(), b"AB");
    assert_eq!(fs::read(next.join("memory")).unwrap(), b"DE");
    assert!(!next.join("snapshot.json").exists());
    cleanup();
    artifact_fs::remove(&attempt).unwrap();
    artifact_fs::remove(&next).unwrap();
    assert_eq!(fs::read(lease.join("memory")).unwrap(), b"AB");
    artifact_fs::remove(&lease).unwrap();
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
    capture_instance_snapshot(&instance, &snapshots, "capture".as_ref(), false, true).unwrap();
    let source_mode = std::fs::metadata(&cow).unwrap().mode() & 0o777;
    let captured = snapshots.join("capture");
    let capture_mode = std::fs::metadata(captured.join("cow.luks")).unwrap().mode() & 0o777;
    let capture = super::super::trusted_paths::open_directory(&captured).unwrap();
    let readonly = crate::btrfs::is_readonly(&capture).unwrap();
    std::fs::write(&cow, b"later source writes").unwrap();
    let original_bytes = std::fs::read(captured.join("cow.luks")).unwrap();
    let replay = capture_instance_snapshot(&instance, &snapshots, "capture".as_ref(), false, true);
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
