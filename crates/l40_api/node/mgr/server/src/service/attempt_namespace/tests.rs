use std::cell::Cell;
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

/// Permission bits: a setgid bit inherited from a `3775` parent is fine.
fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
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
    // The AMI's modes, and the boot-time and kind ones, which add setgid.
    for parents in [0o1775, 0o3775] {
        creates_under(parents);
    }
}

fn creates_under(parents: u32) {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    let root = layout(&top, parents, parents);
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
    root.open_if_made(&id).unwrap().unwrap();

    std::fs::write(namespace(&top).join(SANDBOX).join("left"), b"").unwrap();
    assert!(remove_sandbox(&root, &id).unwrap());
    assert!(!namespace(&top).join(SANDBOX).exists());
    assert!(!remove_sandbox(&root, &id).unwrap());
    assert!(root.open(&id).unwrap().attempts.is_none());
}

#[test]
fn a_newer_node_managers_records_are_refused_and_kept() {
    for record in [
        ".owner-d",
        ".displaced-d",
        ".staging-d",
        ".discarding-d",
        ".tmp.owner-d",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().canonicalize().unwrap();
        let root = layout(&top, 0o755, 0o755);
        let id = sandbox_id();
        root.create(&id).unwrap();
        let level = namespace(&top).join(SANDBOX);
        std::fs::create_dir(level.join("d")).unwrap();
        std::fs::write(level.join(record), b"").unwrap();
        for result in [
            root.open(&id).map(|_| ()),
            root.create(&id).map(|_| ()),
            root.open_if_made(&id).map(|_| ()),
            remove_sandbox(&root, &id).map(|_| ()),
        ] {
            let error = result.unwrap_err();
            assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{error}");
            assert!(error.message().contains("rollback-floor gate"), "{error}");
        }
        // Cleanup kept the disk and the record.
        assert!(level.join("d").is_dir());
        assert!(level.join(record).exists());
    }
    // This node-manager's own unrecorded disks are handled as before.
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    let root = layout(&top, 0o755, 0o755);
    let id = sandbox_id();
    root.create(&id).unwrap();
    let level = namespace(&top).join(SANDBOX);
    std::fs::create_dir(level.join("d")).unwrap();
    std::fs::write(level.join("left"), b"").unwrap();
    root.open(&id).unwrap().attempts.unwrap();
    root.open_if_made(&id).unwrap().unwrap();
    assert!(remove_sandbox(&root, &id).unwrap());
    assert!(!level.exists());
}

#[test]
fn cleanup_keeps_the_instance_when_the_attempt_level_is_refused() {
    // A newer node-manager's record, and a level that can't be trusted.
    let refusals: [fn(&Path); 2] = [
        |level| std::fs::write(level.join(".owner-d"), b"").unwrap(),
        |level| chmod(level, 0o755),
    ];
    for refuse in refusals {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().canonicalize().unwrap();
        let root = layout(&top, 0o755, 0o755);
        let id = sandbox_id();
        root.create(&id).unwrap();
        let level = namespace(&top).join(SANDBOX);
        std::fs::create_dir(level.join("d")).unwrap();
        let cache = top.join("cache");
        std::fs::create_dir_all(cache.join("instance")).unwrap();
        refuse(&level);
        let (errors, actions) =
            super::super::cleanup_inspect::remove_filesystem(&cache, &root, SANDBOX);
        assert!(actions.is_empty(), "{actions:?}");
        assert!(errors[0].starts_with("kept "), "{errors:?}");
        assert!(cache.join("instance").is_dir());
        assert!(level.join("d").is_dir());
        chmod(&level, 0o700);
    }
    // An ordinary level is removed with the cache directory, as before.
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    let root = layout(&top, 0o755, 0o755);
    let id = sandbox_id();
    root.create(&id).unwrap();
    std::fs::create_dir(namespace(&top).join(SANDBOX).join("d")).unwrap();
    let cache = top.join("cache");
    std::fs::create_dir_all(cache.join("instance")).unwrap();
    let (errors, actions) =
        super::super::cleanup_inspect::remove_filesystem(&cache, &root, SANDBOX);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(actions.len(), 2, "{actions:?}");
    assert!(!cache.exists());
    assert!(!namespace(&top).join(SANDBOX).exists());
}

/// A step that changes the namespace root's entry.
type Step = fn(&Path);

thread_local! {
    static BETWEEN_ROOT_LOOKUPS: Cell<Option<Step>> = const { Cell::new(None) };
}

/// Runs the armed step once, between `root_made`'s two lookups of the root.
pub(super) fn between_root_lookups(root: &Path) {
    if let Some(step) = BETWEEN_ROOT_LOOKUPS.take() {
        step(root);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_root_removed_or_replaced_between_lookups_is_never_adopted() {
    let replacements: [(&str, Step); 3] = [
        ("removed", |root| std::fs::remove_file(root).unwrap()),
        ("recreated loose", |root| {
            std::fs::remove_file(root).unwrap();
            std::fs::create_dir(root).unwrap();
            chmod(root, 0o755);
        }),
        ("swapped for a symlink", |root| {
            std::fs::remove_file(root).unwrap();
            std::os::unix::fs::symlink("sandboxes", root).unwrap();
        }),
    ];
    for (case, replace) in replacements {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().canonicalize().unwrap();
        let root = layout(&top, 0o755, 0o755);
        // Something that isn't node-manager's directory sends the check to
        // its second lookup, and the armed step replaces it there.
        std::fs::write(namespace(&top), b"").unwrap();
        BETWEEN_ROOT_LOOKUPS.set(Some(replace));
        assert!(
            root.open_if_made(&sandbox_id()).unwrap().is_none(),
            "{case}"
        );
        assert!(
            BETWEEN_ROOT_LOOKUPS.get().is_none(),
            "{case}: the second lookup didn't run"
        );
        // A later open sees no attempts either; only creating verifies.
        assert!(
            root.open(&sandbox_id()).unwrap().attempts.is_none(),
            "{case}"
        );
        if case == "removed" {
            assert!(!remove_sandbox(&root, &sandbox_id()).unwrap());
            root.create(&sandbox_id()).unwrap();
            assert_eq!(mode(&namespace(&top)), 0o700);
            continue;
        }
        // Creating verifies whatever is there now and refuses it.
        refused(root.create(&sandbox_id()));
        let left = std::fs::symlink_metadata(namespace(&top)).unwrap();
        assert!(
            left.is_symlink() || left.permissions().mode() & 0o777 == 0o755,
            "{case}"
        );
    }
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
fn ordinary_work_still_sees_a_trial_after_the_shared_directory_moves() {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().canonicalize().unwrap();
    let root = layout(&top, 0o755, 0o755);
    let id = sandbox_id();
    root.create(&id).unwrap();
    let sandboxes = top.join("firecracker/sandboxes");
    std::fs::rename(sandboxes.join(SANDBOX), sandboxes.join("moved")).unwrap();
    // An empty level is the cleanup case: nothing is left to settle.
    assert_eq!(root.open(&id).unwrap_err().code(), tonic::Code::NotFound);
    root.open_if_made(&id).unwrap().unwrap();
    // A disk left in the level isn't absent, so settling it refuses.
    std::fs::create_dir(namespace(&top).join(SANDBOX).join("left")).unwrap();
    refused(root.open(&id));
    root.create(&id).unwrap_err();
}

#[test]
fn an_ancestor_another_user_can_rename_entries_in_is_refused_unless_sticky() {
    let id = sandbox_id();
    for (top_mode, firecracker_mode, accepted) in [
        (0o755, 0o755, true),
        (0o1775, 0o1775, true),
        (0o1777, 0o1777, true),
        (0o3775, 0o3775, true),
        (0o775, 0o1775, false),
        (0o1775, 0o775, false),
        (0o755, 0o757, false),
        (0o2775, 0o1775, false),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().canonicalize().unwrap();
        let root = layout(&top, top_mode, firecracker_mode);
        let case = format!("{top_mode:o} {firecracker_mode:o}");
        match accepted {
            true => root.create(&id).map(|_| ()).unwrap(),
            false => refused(root.create(&id)),
        }
        assert_eq!(namespace(&top).exists(), accepted, "{case}");
        // Opening reads the ancestors only once a namespace was made.
        root.open(&id).unwrap();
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
    // The bool says whether this sandbox's work still refuses. A root that
    // isn't a private directory reads as never made unless it holds a level
    // for the sandbox.
    let cases: [(&str, bool, Plant); 7] = [
        // A loose root holding this sandbox's level isn't proven empty.
        ("loose root", true, |ns| chmod(ns, 0o750)),
        ("loose root without this sandbox", false, |ns| {
            std::fs::remove_dir(ns.join(SANDBOX)).unwrap();
            chmod(ns, 0o750);
        }),
        ("loose sandbox level", true, |ns| {
            chmod(&ns.join(SANDBOX), 0o705)
        }),
        ("group-readable sandbox level", true, |ns| {
            chmod(&ns.join(SANDBOX), 0o2740)
        }),
        ("symlinked root", false, |ns| {
            let elsewhere = ns.with_file_name("elsewhere");
            std::fs::rename(ns, &elsewhere).unwrap();
            std::os::unix::fs::symlink(&elsewhere, ns).unwrap();
        }),
        ("symlinked sandbox level", true, |ns| {
            let elsewhere = ns.join("elsewhere");
            std::fs::rename(ns.join(SANDBOX), &elsewhere).unwrap();
            std::os::unix::fs::symlink(&elsewhere, ns.join(SANDBOX)).unwrap();
        }),
        ("file at the root", false, |ns| {
            std::fs::remove_dir_all(ns).unwrap();
            std::fs::write(ns, b"").unwrap();
        }),
    ];
    let inodes = |top: &Path| {
        [namespace(top), namespace(top).join(SANDBOX)]
            .map(|p| std::fs::symlink_metadata(p).ok().map(|m| m.ino()))
    };
    for (case, made, plant) in cases {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().canonicalize().unwrap();
        let root = layout(&top, 0o755, 0o755);
        root.create(&id).unwrap();
        plant(&namespace(&top));
        let before = inodes(&top);
        refused_precondition(case, root.create(&id).map(|_| ()));
        match made {
            true => {
                refused_precondition(case, root.open(&id).map(|_| ()));
                refused_precondition(case, root.open_if_made(&id).map(|_| ()));
                // Cleanup verifies the level too, rather than emptying it.
                refused_precondition(case, remove_sandbox(&root, &id).map(|_| ()));
            }
            false => {
                assert!(root.open(&id).unwrap().attempts.is_none(), "{case}");
                assert!(root.open_if_made(&id).unwrap().is_none(), "{case}");
                assert!(!remove_sandbox(&root, &id).unwrap(), "{case}");
            }
        }
        assert_eq!(before, inodes(&top), "{case}: never replaced or removed");
    }
}

fn refused_precondition(case: &str, result: Result<(), Status>) {
    let error = result.unwrap_err();
    assert_eq!(
        error.code(),
        tonic::Code::FailedPrecondition,
        "{case}: {error}"
    );
}

/// What an older binary sees after a rollback: the namespace isn't under
/// `sandboxes/`, which is all any sandbox scan lists, and its name can't
/// parse as a sandbox, so nothing old enumerates, adopts or deletes it.
#[test]
fn the_namespace_is_outside_every_sandbox_scan() {
    let path = AttemptRoot::node().attempt_path(&sandbox_id(), "d");
    assert!(!path.starts_with(SANDBOX_CACHE_DIR), "{}", path.display());
    let firecracker = Path::new(pplx_space_host_layout::paths::FIRECRACKER_CACHE_DIR);
    assert_eq!(
        path.parent().unwrap().parent().unwrap(),
        firecracker.join(NODE_MANAGER_ATTEMPT_DIR_NAME)
    );
    trusted_paths::canonical_sandbox_id(NODE_MANAGER_ATTEMPT_DIR_NAME).unwrap_err();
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
    let root = crate::device_backing::tests::btrfs_fixture_dir()?;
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
    // Parents use a node's runtime mode.
    let root = layout(&top, 0o3775, 0o3775);
    let sandboxes = trusted_paths::open_directory(&top.join("firecracker/sandboxes")).unwrap();
    std::fs::remove_dir(top.join("firecracker/sandboxes").join(SANDBOX)).unwrap();
    btrfs::create(&sandboxes, SANDBOX.as_ref()).unwrap();
    refused(root.create(&id));
    // Refused before anything is made.
    assert!(!namespace(&top).exists());
    artifact_fs::remove_at(&sandboxes, SANDBOX.as_ref()).unwrap();
    std::fs::create_dir(top.join("firecracker/sandboxes").join(SANDBOX)).unwrap();
    root.create(&id).unwrap();
    root.open(&id).unwrap().attempts.unwrap();
    // With the root made, a sandbox elsewhere that never had a level still
    // reads as having no attempts; only creating one is refused.
    let other_id =
        trusted_paths::canonical_sandbox_id("0193d1f4-6a2b-7c3d-8e4f-000000000009").unwrap();
    btrfs::create(&sandboxes, other_id.to_string().as_ref()).unwrap();
    assert!(root.open(&other_id).unwrap().attempts.is_none());
    assert!(root.open_if_made(&other_id).unwrap().is_none());
    refused(root.create(&other_id));
    artifact_fs::remove_at(&sandboxes, other_id.to_string().as_ref()).unwrap();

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
    std::fs::write(elsewhere.join("sentinel"), b"").unwrap();
    let target = namespace(&top).join(SANDBOX);
    mount(
        Some(&elsewhere),
        &target,
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .unwrap();
    let opened = root.open(&id).map(|_| ());
    let removed = remove_sandbox(&root, &id);
    umount2(&target, MntFlags::MNT_DETACH).unwrap();
    refused(opened);
    refused(removed);
    assert!(
        elsewhere.join("sentinel").exists(),
        "cleanup never crossed the mount"
    );
    root.open(&id).unwrap().attempts.unwrap();

    // A bind mount over an attempt disk inside the level: cleanup refuses
    // rather than emptying it.
    let clone = namespace(&top).join(SANDBOX).join("clone");
    std::fs::create_dir(&clone).unwrap();
    mount(
        Some(&elsewhere),
        &clone,
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .unwrap();
    let removed = remove_sandbox(&root, &id);
    umount2(&clone, MntFlags::MNT_DETACH).unwrap();
    refused(removed);
    assert!(elsewhere.join("sentinel").exists(), "never crossed into it");

    // A foreign directory mounted over the namespace root is verified, not
    // read as a never-made root.
    let foreign = top.join("foreign");
    std::fs::create_dir(&foreign).unwrap();
    std::os::unix::fs::chown(&foreign, Some(4242), Some(4242)).unwrap();
    let ns_root = namespace(&top);
    mount(
        Some(&foreign),
        &ns_root,
        None::<&str>,
        MsFlags::MS_BIND,
        None::<&str>,
    )
    .unwrap();
    let pending = root.open_if_made(&id).map(|_| ());
    let opened = root.open(&id).map(|_| ());
    let removed = remove_sandbox(&root, &id);
    umount2(&ns_root, MntFlags::MNT_DETACH).unwrap();
    refused(pending);
    refused(opened);
    refused(removed);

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
    // A node's runtime mode, with the peer in the cache group.
    let root = layout(&top, 0o3775, 0o3775);
    for shared in [
        top.clone(),
        top.join("firecracker"),
        top.join("firecracker/sandboxes"),
    ] {
        std::os::unix::fs::chown(&shared, None, Some(PEER)).unwrap();
    }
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
    // A peer that squats the name first blocks attempt work, but ordinary
    // work reads it as never made and cleanup leaves it alone.
    for squat in [
        format!("mkdir -m 0700 {}", q(&ns)),
        format!("ln -s {} {}", q(&sandbox_dir), q(&ns)),
    ] {
        std::fs::remove_dir_all(&ns)
            .or_else(|_| std::fs::remove_file(&ns))
            .unwrap();
        assert!(peer(&squat), "{squat}");
        refused(root.create(&id));
        assert!(root.open(&id).unwrap().attempts.is_none(), "{squat}");
        assert!(root.open_if_made(&id).unwrap().is_none(), "{squat}");
        assert!(!remove_sandbox(&root, &id).unwrap(), "{squat}");
        assert!(std::fs::symlink_metadata(&ns).is_ok(), "{squat}");
    }
}
