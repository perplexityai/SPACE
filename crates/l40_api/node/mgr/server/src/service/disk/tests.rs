use super::*;

#[test]
fn directory_census_never_returns_a_successful_truncation() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("one")).unwrap();
    std::fs::create_dir(dir.path().join("two")).unwrap();
    std::fs::write(dir.path().join("ignored-file"), []).unwrap();
    for (remaining, age) in [(1, Duration::ZERO), (100, Duration::from_secs(3))] {
        DirectoryBudget {
            remaining,
            started: Instant::now() - age,
        }
        .directories(dir.path())
        .unwrap_err();
    }
    assert_eq!(
        DirectoryBudget::default()
            .directories(dir.path())
            .unwrap()
            .len(),
        2
    );
    DirectoryBudget::default()
        .directories(&dir.path().join("ignored-file"))
        .unwrap_err();
    assert!(
        DirectoryBudget::default()
            .directories(&dir.path().join("absent"))
            .unwrap()
            .is_empty()
    );
}

#[cfg(target_os = "linux")]
#[test]
fn extent_usage_counts_each_inode_once_and_never_follows_symlinks() {
    let Some(root) = std::env::var_os("SPACE_NOCOW_TEST_BTRFS_DIR") else {
        assert!(
            std::env::var_os("CI").is_none()
                && std::env::var_os("SPACE_CI_REQUIRE_TEST_DEPS").is_none(),
            "CI must provide the disposable NoCoW btrfs fixture"
        );
        eprintln!("not opted in: set SPACE_NOCOW_TEST_BTRFS_DIR to a disposable btrfs directory");
        return;
    };
    let outside = tempfile::tempdir_in(&root).unwrap();
    std::fs::write(outside.path().join("elsewhere"), vec![3; 32 * 1024]).unwrap();
    let measured = tempfile::tempdir_in(&root).unwrap();
    let path = measured.path();
    std::fs::write(path.join("image"), vec![1; 64 * 1024]).unwrap();
    std::fs::hard_link(path.join("image"), path.join("image-link")).unwrap();
    std::os::unix::fs::symlink(outside.path().join("elsewhere"), path.join("escape")).unwrap();
    std::fs::create_dir(path.join("nested")).unwrap();
    std::fs::write(path.join("nested/state"), vec![2; 4096]).unwrap();
    // Write back delayed allocation so the data has extent items.
    let directory = std::fs::File::open(path).unwrap();
    let descriptor = std::os::fd::AsRawFd::as_raw_fd(&directory);
    // SAFETY: syncfs only reads the live descriptor.
    let synced = unsafe { libc::syncfs(descriptor) };
    assert_eq!(synced, 0);

    let usage = btrfs_extent_usage(
        &path.to_string_lossy(),
        WrittenSince::OwnerCreation(path),
        Duration::from_secs(10),
    )
    .unwrap()
    .unwrap();
    assert_eq!(usage.allocated_bytes, 68 * 1024);
    assert_eq!(usage.written_bytes, Some(68 * 1024));
    std::os::unix::fs::symlink(path, outside.path().join("alias")).unwrap();
    let through_link = outside.path().join("alias/nested");
    assert!(
        btrfs_extent_usage(
            &through_link.to_string_lossy(),
            WrittenSince::Unmeasured,
            Duration::from_secs(10)
        )
        .is_err()
    );
    let gone = path.join("gone").to_string_lossy().into_owned();
    assert!(
        btrfs_extent_usage(
            &gone,
            WrittenSince::OwnerCreation(path),
            Duration::from_secs(10)
        )
        .unwrap()
        .is_none()
    );
}
