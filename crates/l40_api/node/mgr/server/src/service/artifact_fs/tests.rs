use super::*;
use std::os::unix::fs::symlink;

#[test]
fn copying_and_deletion_never_follow_cache_links() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let cache = root.join("cache");
    let outside = root.join("outside");
    std::fs::create_dir(&cache).unwrap();
    std::fs::create_dir(&outside).unwrap();
    let secret = outside.join("secret");
    std::fs::write(&secret, "do not copy or remove").unwrap();
    symlink(&outside, cache.join("link")).unwrap();
    let destination = trusted_paths::open_directory(&cache).unwrap();
    copy(&cache.join("link/secret"), &destination, "copy".as_ref()).unwrap_err();
    remove(&cache.join("link/secret")).unwrap_err();
    symlink(&secret, cache.join("secret")).unwrap();
    copy(&cache.join("secret"), &destination, "copy".as_ref()).unwrap_err();
    write_atomic(&cache.join("secret"), |mut output| {
        use std::io::Write;
        output.write_all(b"replacement").map_err(error)
    })
    .unwrap();
    assert_eq!(std::fs::read(cache.join("secret")).unwrap(), b"replacement");
    assert!(remove(&cache).unwrap());
    assert_eq!(
        std::fs::read_to_string(&secret).unwrap(),
        "do not copy or remove"
    );
}

#[test]
fn copy_uses_pinned_parent_after_directory_replacement() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let destination = root.join("destination");
    std::fs::create_dir(&destination).unwrap();
    let pinned = trusted_paths::open_directory(&destination).unwrap();
    std::fs::rename(&destination, root.join("original")).unwrap();
    std::fs::create_dir(&destination).unwrap();
    let source = root.join("source");
    std::fs::write(&source, "contents").unwrap();
    copy(&source, &pinned, "copied".as_ref()).unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("original/copied")).unwrap(),
        "contents"
    );
    assert!(!destination.join("copied").exists());
    write_atomic(&destination.join("metadata"), |mut output| {
        use std::io::Write;
        std::fs::rename(&destination, root.join("writer-pinned")).unwrap();
        symlink(root.join("original"), &destination).unwrap();
        output.write_all(b"metadata").map_err(error)
    })
    .unwrap();
    assert_eq!(
        std::fs::read(root.join("writer-pinned/metadata")).unwrap(),
        b"metadata"
    );
    assert!(!root.join("original/metadata").exists());
}

#[test]
fn failed_rollback_preserves_instance_and_retry_commits_complete_replacement() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let parent = trusted_paths::open_directory(&root).unwrap();
    std::fs::create_dir(root.join("instance")).unwrap();
    std::fs::write(root.join("instance/rootfs.ext4"), "current data").unwrap();
    std::fs::create_dir(root.join("snapshot")).unwrap();
    let source = directory(&parent, "snapshot".as_ref()).unwrap();
    let gid = nix::unistd::getegid().as_raw();
    rollback(&parent, &source, gid, DiskForm::Rootfs).unwrap_err();
    assert_eq!(
        std::fs::read_to_string(root.join("instance/rootfs.ext4")).unwrap(),
        "current data"
    );
    std::fs::write(root.join("snapshot/rootfs.ext4"), "restored data").unwrap();
    // Fail part-way through staging, not only on the initial existence check.
    symlink("rootfs.ext4", root.join("snapshot/poison")).unwrap();
    rollback(&parent, &source, gid, DiskForm::Rootfs).unwrap_err();
    assert_eq!(
        std::fs::read_to_string(root.join("instance/rootfs.ext4")).unwrap(),
        "current data"
    );
    std::fs::remove_file(root.join("snapshot/poison")).unwrap();
    rollback(&parent, &source, gid, DiskForm::Rootfs).unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("instance/rootfs.ext4")).unwrap(),
        "restored data"
    );
    assert!(!root.join(".instance-rollback").exists());
}

/// An encrypted instance preserved before its first start here holds only its
/// COW, over an origin the start clones from the template, and rolls back as
/// one. A snapshot with neither disk file, or an empty COW, still restores
/// nothing.
#[test]
fn an_encrypted_instance_without_its_origin_rolls_back_from_its_cow() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let parent = trusted_paths::open_directory(&root).unwrap();
    std::fs::create_dir(root.join("instance")).unwrap();
    std::fs::write(root.join("instance/rootfs.ext4"), "cloned origin").unwrap();
    std::fs::write(root.join("instance/cow.luks"), "booted writes").unwrap();
    std::fs::create_dir(root.join("snapshot")).unwrap();
    let source = directory(&parent, "snapshot".as_ref()).unwrap();
    let gid = nix::unistd::getegid().as_raw();

    let error = rollback(&parent, &source, gid, DiskForm::RootfsOrEncryptedCow).unwrap_err();
    assert!(error.message().contains("no rootfs"), "{error}");
    std::fs::write(root.join("snapshot/cow.luks"), "").unwrap();
    rollback(&parent, &source, gid, DiskForm::RootfsOrEncryptedCow).unwrap_err();
    assert_eq!(
        std::fs::read_to_string(root.join("instance/cow.luks")).unwrap(),
        "booted writes"
    );

    std::fs::write(root.join("snapshot/cow.luks"), "preserved writes").unwrap();
    // A user's disk snapshot restores only with its rootfs.
    rollback(&parent, &source, gid, DiskForm::Rootfs).unwrap_err();
    assert_eq!(
        std::fs::read_to_string(root.join("instance/cow.luks")).unwrap(),
        "booted writes"
    );
    rollback(&parent, &source, gid, DiskForm::RootfsOrEncryptedCow).unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("instance/cow.luks")).unwrap(),
        "preserved writes"
    );
    assert!(!root.join("instance/rootfs.ext4").exists());
}

/// Detaches a bind when the test unwinds, so a failed assertion cannot leave
/// the shared CI btrfs fixture busy.
#[cfg(target_os = "linux")]
struct DetachOnDrop(std::path::PathBuf);

#[cfg(target_os = "linux")]
impl Drop for DetachOnDrop {
    fn drop(&mut self) {
        let _ = crate::service::cleanup_helpers::unmount_existing_path(&self.0);
    }
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn btrfs_pinned_operations_survive_path_replacement_and_nested_cleanup() {
    // CI includes ignored tests; host mutation still requires explicit opt-in.
    let Some(root) = std::env::var_os("SPACE_NODEMGR_TEST_BTRFS_DIR") else {
        eprintln!("not opted in: set SPACE_NODEMGR_TEST_BTRFS_DIR to a disposable btrfs directory");
        return;
    };
    let root = std::path::PathBuf::from(root);
    assert!(nix::unistd::geteuid().is_root());
    let temp = tempfile::tempdir_in(root).unwrap();
    let root = temp.path().canonicalize().unwrap();
    let parent = trusted_paths::open_directory(&root).unwrap();
    btrfs::create(&parent, "template".as_ref()).unwrap();
    let template = directory(&parent, "template".as_ref()).unwrap();
    std::fs::write(root.join("template/rootfs.ext4"), "base").unwrap();
    let received = uuid::Uuid::now_v7();
    btrfs::stamp(&template, received).unwrap();
    btrfs::set_readonly(&template, true).unwrap();
    assert_eq!(
        btrfs::info(&template).unwrap().1.received_uuid,
        Some(received)
    );
    btrfs::snapshot(&template, &parent, "instance".as_ref(), false).unwrap();
    let instance = directory(&parent, "instance".as_ref()).unwrap();
    std::fs::write(root.join("instance/rootfs.ext4"), "changed").unwrap();
    btrfs::snapshot(&instance, &parent, "instance.ro".as_ref(), true).unwrap();
    let snapshot = directory(&parent, "instance.ro".as_ref()).unwrap();
    let stream = std::fs::File::create(root.join("stream")).unwrap();
    std::fs::rename(root.join("instance.ro"), root.join("renamed.ro")).unwrap();
    symlink("template", root.join("instance.ro")).unwrap();
    btrfs::send(&template, &snapshot, &stream).unwrap();
    assert!(stream.metadata().unwrap().len() > 16);
    rollback(
        &parent,
        &snapshot,
        nix::unistd::getegid().as_raw(),
        DiskForm::Rootfs,
    )
    .unwrap();
    assert_eq!(
        std::fs::read_to_string(root.join("instance/rootfs.ext4")).unwrap(),
        "changed"
    );
    btrfs::set_readonly(&template, false).unwrap();
    assert_eq!(btrfs::info(&template).unwrap().1.received_uuid, None);
    btrfs::create(&template, "nested".as_ref()).unwrap();
    remove_at(&parent, "template".as_ref()).unwrap();
    remove_at(&parent, "instance".as_ref()).unwrap();
    remove_at(&parent, "renamed.ro".as_ref()).unwrap();
    remove_at(&parent, "instance.ro".as_ref()).unwrap();
    assert!(!root.join("template").exists());

    // Restore memory can outlive the artifact name through its jail bind.
    // A later suspend must export that inode even after retention unlinks it.
    std::fs::write(root.join("restore-memory"), b"restored memory").unwrap();
    let source = trusted_paths::open_regular_file(&parent, "restore-memory".as_ref()).unwrap();
    let target = trusted_paths::open_bind_target(&parent, "memory".as_ref()).unwrap();
    trusted_paths::bind_pinned_files(&source, &target).unwrap();
    // Declared after `temp`, so the bind is gone before the directory is removed.
    let _bind = DetachOnDrop(root.join("memory"));
    std::fs::remove_file(root.join("restore-memory")).unwrap();
    let copied = copy(&root.join("memory"), &parent, "exported".as_ref());
    // Detach lazily, as node teardown does. A plain unmount fails with EBUSY
    // while anything else still references the bind, and this binary's other
    // tests fork children that can briefly inherit the copy's descriptor.
    assert!(crate::service::cleanup_helpers::unmount_existing_path(root.join("memory")).unwrap());
    copied.unwrap();
    assert_eq!(
        std::fs::read(root.join("exported")).unwrap(),
        b"restored memory"
    );
}

#[cfg(target_os = "linux")]
mod unlink_mount {
    use std::path::{Path, PathBuf};
    use std::process::Command;

    const CHILD: &str = "UNLINK_MOUNT_TEST_CHILD";

    /// Runs `body` alone in a child with its own user and mount namespace.
    fn in_private_mounts(name: &str, module: &str, body: fn()) {
        let test = format!("{}::{name}", module.split_once("::").unwrap().1);
        if std::env::var_os(CHILD).is_some() {
            body();
            println!("body finished: {test}");
            return;
        }
        let probe = Command::new("unshare")
            .args(["-Urm", "--", "true"])
            .output();
        if !probe.as_ref().is_ok_and(|p| p.status.success()) {
            println!("NOT RUN {test}: no user and mount namespace: {probe:?}");
            panic!("NOT RUN {test}");
        }
        let out = Command::new("unshare")
            .args(["-Urm", "--"])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", &test, "--nocapture", "--test-threads=1"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&out.stdout);
        print!("{stdout}");
        eprint!("{}", String::from_utf8_lossy(&out.stderr));
        assert!(
            out.status.success() && stdout.contains(&format!("body finished: {test}")),
            "{test}: {}",
            out.status
        );
        println!("{test}: ran with real mounts");
    }

    fn run(command: &str, args: &[&Path]) -> bool {
        Command::new(command).args(args).status().unwrap().success()
    }
    fn bind(source: &Path, target: &Path) {
        assert!(
            run("mount", &[Path::new("--bind"), source, target]),
            "mount --bind {target:?}"
        );
    }
    fn umount(target: &Path) {
        assert!(run("umount", &[target]), "umount {target:?}");
    }
    fn mounted(target: &Path) -> bool {
        let info = std::fs::read_to_string("/proc/self/mountinfo").unwrap();
        info.lines()
            .any(|line| line.split(' ').nth(4) == target.to_str())
    }
    fn dir(path: PathBuf) -> PathBuf {
        std::fs::create_dir_all(&path).unwrap();
        path
    }
    fn file(path: PathBuf, held: &str) -> PathBuf {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, held).unwrap();
        path
    }
    /// A volume outside the tree, with bytes that must not change.
    fn volume(root: &Path) -> PathBuf {
        let volume = dir(root.join("outside/volume"));
        file(volume.join("below/data"), "bytes of the volume");
        file(volume.join("top"), "more bytes");
        volume
    }
    fn assert_volume(volume: &Path) {
        for (name, held) in [("below/data", "bytes of the volume"), ("top", "more bytes")] {
            let read = std::fs::read_to_string(volume.join(name));
            println!("bytes of {name}: {read:?}");
            assert_eq!(
                read.ok().as_deref(),
                Some(held),
                "a file under the mount changed: {name}"
            );
        }
    }
    fn say<T: std::fmt::Debug, E: std::fmt::Display>(what: &str, result: &Result<T, E>) {
        match result {
            Ok(v) => println!("result of {what}: Ok({v:?})"),
            Err(e) => println!("result of {what}: Err({e})"),
        }
    }
    fn temp() -> (tempfile::TempDir, PathBuf) {
        let t = tempfile::tempdir().unwrap();
        let root = t.path().canonicalize().unwrap();
        (t, root)
    }

    #[test]
    fn remove_a_mount_seen_only_at_unlink_is_told_as_a_mount() {
        in_private_mounts(
            "remove_a_mount_seen_only_at_unlink_is_told_as_a_mount",
            module_path!(),
            || {
                let (_t, root) = temp();
                let volume = volume(&root);
                for leaf in ["folder", "file"] {
                    let tree = dir(root.join(format!("tree-{leaf}")));
                    let alias = dir(root.join(format!("alias-{leaf}")));
                    if leaf == "folder" {
                        dir(tree.join("m"));
                    } else {
                        file(tree.join("m"), "under");
                    }
                    bind(&tree, &alias);
                    let target = alias.join("m");
                    if leaf == "folder" {
                        bind(&volume, &target);
                    } else {
                        bind(&volume.join("top"), &target);
                    }
                    let result = super::super::remove(&tree);
                    say(&format!("{leaf} mounted by another path"), &result);
                    assert_volume(&volume);
                    assert!(mounted(&target), "still mounted");
                    let error = result.expect_err("refused");
                    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
                    assert!(
                        error
                            .message()
                            .ends_with(&format!("tree-{leaf}/m is a mount point")),
                        "{}",
                        error.message()
                    );
                    umount(&target);
                    assert!(super::super::remove(&tree).unwrap() && !tree.exists());
                }
            },
        );
    }
}
