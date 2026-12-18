use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use super::*;

const SANDBOX: &str = "0193d1f4-6a2b-7c3d-8e4f-5a6b7c8d9e0f";

fn sandbox_id() -> SandboxId {
    trusted_paths::canonical_sandbox_id(SANDBOX).unwrap()
}

/// `top/firecracker/sandboxes/<sandbox>` as on a node, with the given modes
/// on `top` and `firecracker/`.
fn layout(top: &Path, top_mode: u32, firecracker_mode: u32) -> AttemptRoot {
    std::fs::create_dir_all(top.join("firecracker/sandboxes").join(SANDBOX)).unwrap();
    chmod(top, top_mode);
    chmod(&top.join("firecracker"), firecracker_mode);
    AttemptRoot::at(top)
}

fn chmod(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o7777
}

fn namespace(top: &Path) -> PathBuf {
    top.join("firecracker").join(NODE_MANAGER_ATTEMPT_DIR_NAME)
}

fn refused<T: std::fmt::Debug>(result: Result<T, Status>) {
    let error = result.unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
}

#[test]
fn creating_makes_two_private_levels_that_open_finds_again() {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    // The node's modes: root-owned, group-writable and sticky.
    let root = layout(&top, 0o1775, 0o1775);
    let id = sandbox_id();
    assert!(root.open(&id).unwrap().attempts.is_none());
    assert!(root.open_if_made(&id).unwrap().is_none());
    assert!(root.open_root().unwrap().is_none());
    assert!(!remove_sandbox(&root, &id).unwrap());
    assert!(!namespace(&top).exists(), "opening never creates");

    assert!(root.create(&id).unwrap().attempts.is_some());
    assert_eq!(mode(&namespace(&top)), 0o700);
    assert_eq!(mode(&namespace(&top).join(SANDBOX)), 0o700);
    assert_eq!(
        root.attempt_path(&id, "d"),
        namespace(&top).join(SANDBOX).join("d")
    );
    // Creating again is idempotent; both opens now find it.
    root.create(&id).unwrap().attempts.unwrap();
    root.open(&id).unwrap().attempts.unwrap();
    root.open_if_made(&id).unwrap().unwrap().attempts.unwrap();

    std::fs::write(namespace(&top).join(SANDBOX).join("left"), b"").unwrap();
    assert!(remove_sandbox(&root, &id).unwrap());
    assert!(!namespace(&top).join(SANDBOX).exists());
    assert!(!remove_sandbox(&root, &id).unwrap());
    assert!(root.open(&id).unwrap().attempts.is_none());
}

#[test]
fn a_missing_sandbox_is_not_found_and_reads_as_no_trial_for_ordinary_work() {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    let root = layout(&top, 0o755, 0o755);
    root.create(&sandbox_id()).unwrap();
    let other =
        trusted_paths::canonical_sandbox_id("0193d1f4-6a2b-7c3d-8e4f-000000000009").unwrap();
    assert_eq!(root.open(&other).unwrap_err().code(), tonic::Code::NotFound);
    assert!(root.open_if_made(&other).unwrap().is_none());
    // A root that doesn't exist at all is ordinary work's no-trial case.
    let gone = AttemptRoot::at(&top.join("gone"));
    assert!(gone.open_if_made(&sandbox_id()).unwrap().is_none());
    assert!(!remove_sandbox(&gone, &sandbox_id()).unwrap());
}

#[test]
fn an_ancestor_another_user_can_rename_entries_in_is_refused_unless_sticky() {
    let id = sandbox_id();
    for (top_mode, firecracker_mode, accepted) in [
        (0o755, 0o755, true),
        (0o1775, 0o1775, true),
        (0o1777, 0o1777, true),
        (0o775, 0o1775, false),
        (0o1775, 0o775, false),
        (0o755, 0o757, false),
        (0o2775, 0o1775, false),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().canonicalize().unwrap();
        let root = layout(&top, top_mode, firecracker_mode);
        let case = format!("{top_mode:o} {firecracker_mode:o}");
        for result in [root.create(&id).map(|_| ()), root.open(&id).map(|_| ())] {
            match accepted {
                true => result.unwrap(),
                false => refused(result),
            }
        }
        assert_eq!(namespace(&top).exists(), accepted, "{case}");
        // Ordinary work fails closed too once a namespace exists.
        if !accepted {
            chmod(&top, 0o755);
            chmod(&top.join("firecracker"), 0o755);
            root.create(&id).unwrap();
            chmod(&top, top_mode);
            chmod(&top.join("firecracker"), firecracker_mode);
            refused(root.open_if_made(&id));
            refused(remove_sandbox(&root, &id));
        }
    }
}

#[test]
fn a_level_that_isnt_a_private_directory_is_refused_and_left_alone() {
    let id = sandbox_id();
    type Plant = fn(&Path);
    // Whether the bad level is the namespace root, which cleanup must
    // refuse too, or a sandbox level under a verified root, which cleanup
    // removes as the sandbox's own entry.
    let cases: [(&str, bool, Plant); 6] = [
        ("loose root", true, |ns| chmod(ns, 0o750)),
        ("loose sandbox level", false, |ns| {
            chmod(&ns.join(SANDBOX), 0o755)
        }),
        ("setgid sandbox level", false, |ns| {
            chmod(&ns.join(SANDBOX), 0o2700)
        }),
        ("symlinked root", true, |ns| {
            let elsewhere = ns.with_file_name("elsewhere");
            std::fs::rename(ns, &elsewhere).unwrap();
            std::os::unix::fs::symlink(&elsewhere, ns).unwrap();
        }),
        ("symlinked sandbox level", false, |ns| {
            let elsewhere = ns.join("elsewhere");
            std::fs::rename(ns.join(SANDBOX), &elsewhere).unwrap();
            std::os::unix::fs::symlink(&elsewhere, ns.join(SANDBOX)).unwrap();
        }),
        ("file at the root", true, |ns| {
            std::fs::remove_dir_all(ns).unwrap();
            std::fs::write(ns, b"").unwrap();
        }),
    ];
    for (case, at_root, plant) in cases {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().canonicalize().unwrap();
        let root = layout(&top, 0o755, 0o755);
        root.create(&id).unwrap();
        plant(&namespace(&top));
        let planted = if at_root {
            namespace(&top)
        } else {
            namespace(&top).join(SANDBOX)
        };
        let before = std::fs::symlink_metadata(&planted).unwrap();
        for result in [
            root.create(&id).map(|_| ()),
            root.open(&id).map(|_| ()),
            root.open_if_made(&id).map(|_| ()),
        ] {
            let error = result.unwrap_err();
            assert_eq!(
                error.code(),
                tonic::Code::FailedPrecondition,
                "{case}: {error}"
            );
        }
        let after = std::fs::symlink_metadata(&planted).unwrap();
        assert_eq!(before.ino(), after.ino(), "{case}: never replaced");
        if at_root {
            refused(remove_sandbox(&root, &id));
        } else {
            assert!(remove_sandbox(&root, &id).unwrap(), "{case}");
            assert!(std::fs::symlink_metadata(&planted).is_err(), "{case}");
            if case.starts_with("symlinked") {
                assert!(namespace(&top).join("elsewhere").is_dir(), "not followed");
            }
        }
    }
}

#[test]
fn a_symlinked_or_absent_firecracker_directory_is_refused() {
    let id = sandbox_id();
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    std::fs::create_dir(top.join("real")).unwrap();
    std::os::unix::fs::symlink(top.join("real"), top.join("firecracker")).unwrap();
    std::fs::create_dir_all(top.join("real/sandboxes").join(SANDBOX)).unwrap();
    let root = AttemptRoot::at(&top);
    refused(root.create(&id));
    assert!(
        !top.join("real")
            .join(NODE_MANAGER_ATTEMPT_DIR_NAME)
            .exists()
    );
    std::fs::remove_file(top.join("firecracker")).unwrap();
    // The sandbox isn't found before firecracker/ is even looked at.
    assert_eq!(root.create(&id).unwrap_err().code(), tonic::Code::NotFound);
}

/// A disposable directory on real btrfs, root-owned and traversable as
/// `/space/cache` is. `None` unless opted in.
#[cfg(target_os = "linux")]
fn btrfs_top() -> Option<tempfile::TempDir> {
    let Some(root) = std::env::var_os("SPACE_NODEMGR_TEST_BTRFS_DIR") else {
        eprintln!("not opted in: set SPACE_NODEMGR_TEST_BTRFS_DIR to a disposable btrfs directory");
        return None;
    };
    assert!(nix::unistd::geteuid().is_root());
    let temp = tempfile::tempdir_in(root).unwrap();
    chmod(temp.path(), 0o755);
    Some(temp)
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_separate_subvolume_or_mount_at_any_level_is_refused() {
    use crate::btrfs;
    use nix::mount::{MntFlags, MsFlags, mount, umount2};
    let id = sandbox_id();
    let Some(temp) = btrfs_top() else { return };
    let top = temp.path().canonicalize().unwrap();

    // The sandbox's cache directory as its own subvolume: no atomic exchange.
    let root = layout(&top, 0o1775, 0o1775);
    let sandboxes = trusted_paths::open_directory(&top.join("firecracker/sandboxes")).unwrap();
    std::fs::remove_dir(top.join("firecracker/sandboxes").join(SANDBOX)).unwrap();
    btrfs::create(&sandboxes, SANDBOX.as_ref()).unwrap();
    refused(root.create(&id));
    // Refused after creating the levels it could verify, never using them.
    assert!(namespace(&top).join(SANDBOX).is_dir());
    artifact_fs::remove_at(&sandboxes, SANDBOX.as_ref()).unwrap();
    std::fs::create_dir(top.join("firecracker/sandboxes").join(SANDBOX)).unwrap();
    root.open(&id).unwrap().attempts.unwrap();

    // The sandbox level as its own subvolume.
    let ns = trusted_paths::open_directory(&namespace(&top)).unwrap();
    std::fs::remove_dir(namespace(&top).join(SANDBOX)).unwrap();
    btrfs::create(&ns, SANDBOX.as_ref()).unwrap();
    chmod(&namespace(&top).join(SANDBOX), 0o700);
    refused(root.open(&id));
    artifact_fs::remove_at(&ns, SANDBOX.as_ref()).unwrap();
    root.create(&id).unwrap().attempts.unwrap();

    // A bind mount over the sandbox level: same device, another mount.
    let elsewhere = top.join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    chmod(&elsewhere, 0o700);
    let target = namespace(&top).join(SANDBOX);
    mount(
        Some(&elsewhere),
        &target,
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .unwrap();
    let result = root.open(&id).map(|_| ());
    umount2(&target, MntFlags::MNT_DETACH).unwrap();
    refused(result);
    root.open(&id).unwrap().attempts.unwrap();
    assert!(remove_sandbox(&root, &id).unwrap());
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires root and an explicitly supplied disposable btrfs fixture directory"]
fn a_non_root_cache_writer_can_neither_reach_nor_rename_the_namespace() {
    use std::os::unix::process::CommandExt;
    // sandbox-manager's position: a non-root user that can write the
    // sticky shared parents and the sandbox's own cache directory.
    const PEER: u32 = 4242;
    let id = sandbox_id();
    let Some(temp) = btrfs_top() else { return };
    let top = temp.path().canonicalize().unwrap();
    let root = layout(&top, 0o1777, 0o1777);
    let sandbox_dir = top.join("firecracker/sandboxes").join(SANDBOX);
    std::os::unix::fs::chown(&sandbox_dir, Some(PEER), Some(PEER)).unwrap();
    root.create(&id).unwrap();
    let clone = namespace(&top).join(SANDBOX).join("clone");
    std::fs::create_dir(&clone).unwrap();
    let peer = |script: &str| {
        std::process::Command::new("/bin/sh")
            .args(["-c", script])
            .uid(PEER)
            // Setting a uid also drops root's supplementary groups.
            .gid(PEER)
            .status()
            .unwrap()
            .success()
    };
    let (fc, ns) = (top.join("firecracker"), namespace(&top));
    let q = |p: &Path| format!("'{}'", p.display());
    // Controls: the peer can write where sandbox-manager can.
    assert!(peer(&format!(
        "touch {}/peer && mkdir {}/x",
        q(&fc),
        q(&sandbox_dir)
    )));
    // But nothing under the namespace, and it can't move it away.
    for denied in [
        format!("ls {}", q(&ns)),
        format!("ls {}", q(&clone)),
        format!("touch {}/planted", q(&ns.join(SANDBOX))),
        format!("mv {} {}/moved", q(&ns), q(&fc)),
        format!("mv {} {}/moved", q(&clone), q(&sandbox_dir)),
        format!("rm -rf {}", q(&ns)),
        format!("mv {}/sandboxes {}/moved", q(&fc), q(&top)),
    ] {
        assert!(!peer(&denied), "{denied}");
    }
    assert!(clone.is_dir());
    root.open(&id).unwrap().attempts.unwrap();
    // A peer that squats the name first only fails closed.
    std::fs::remove_dir_all(&ns).unwrap();
    assert!(peer(&format!("mkdir -m 0700 {}", q(&ns))));
    refused(root.create(&id));
    refused(root.open_if_made(&id));
}
