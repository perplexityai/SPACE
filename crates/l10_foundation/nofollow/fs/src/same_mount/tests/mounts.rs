//! The same removal with real mounts. Each test runs again, by itself, in a
//! child of the test binary that has its own user and mount namespace, so it
//! can bind mount without root and leaves no mount behind.

use std::process::Command;

use super::*;

const CHILD: &str = "SPACE_SAME_MOUNT_CHILD";
const RAN: &str = "ran with real mounts";

fn in_private_mounts(test: &str, body: fn()) {
    if std::env::var_os(CHILD).is_some() {
        body();
        println!("{RAN}");
        return;
    }
    let probe = Command::new("unshare")
        .args(["-Urm", "--", "true"])
        .output();
    if !probe.as_ref().is_ok_and(|probe| probe.status.success()) {
        assert!(
            std::env::var_os("CI").is_none()
                && std::env::var_os("SPACE_CI_REQUIRE_TEST_DEPS").is_none(),
            "CI must allow a user and mount namespace: {probe:?}"
        );
        eprintln!("NOT RUN, no user and mount namespace here: {probe:?}");
        return;
    }
    let output = Command::new("unshare")
        .args(["-Urm", "--"])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture", "--test-threads=1"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains(RAN),
        "{test}: {}\n{stdout}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    eprintln!("{test}: {RAN}");
}

/// A bind mount, unmounted on drop, also on a panic. Declare it after the
/// tree: a temporary directory with a mount in it cannot be removed.
struct Bound(PathBuf);

impl Drop for Bound {
    fn drop(&mut self) {
        let status = Command::new("umount").arg(&self.0).status();
        let unmounted = status.as_ref().is_ok_and(|status| status.success());
        // A second panic would abort and hide the first.
        if !std::thread::panicking() {
            assert!(unmounted, "umount {}: {status:?}", self.0.display());
        }
    }
}

#[must_use = "the mount goes away when this is dropped"]
fn bind(source: &Path, target: &Path) -> Bound {
    let status = Command::new("mount")
        .arg("--bind")
        .arg(source)
        .arg(target)
        .status()
        .unwrap();
    assert!(status.success(), "mount --bind: {status}");
    Bound(target.to_owned())
}

/// The tree, and beside it a directory and a file to mount from.
fn tree_with_sources() -> Tree {
    let tree = Tree::new();
    tree.dir("volume/below");
    tree.file("volume/below/data", "data");
    tree.file("image", "image");
    tree
}

fn device(tree: &Tree, name: &str) -> u64 {
    fs::metadata(tree.path(name)).unwrap().dev()
}

#[test]
fn a_mount_from_the_same_file_system_keeps_the_tree() {
    in_private_mounts(
        "same_mount::tests::mounts::a_mount_from_the_same_file_system_keeps_the_tree",
        || {
            let tree = tree_with_sources();
            tree.dir("top/zz");
            let _mount = bind(&tree.path("volume"), &tree.path("top/zz"));
            // The device number cannot tell this mount from its surroundings.
            assert_eq!(device(&tree, "top/zz"), device(&tree, "top"));
            let before = tree.snapshot();
            assert_mounted(tree.remove(), "top/zz");
            assert_eq!(tree.snapshot(), before);
            let top = File::open(tree.path("top")).unwrap();
            match open_dir_same_mount(&top, "zz".as_ref()) {
                Err(SameMountError::Mounted { path }) => assert_eq!(path, Path::new("zz")),
                other => panic!("{other:?}"),
            }
        },
    );
}

#[test]
fn a_file_bound_on_a_file_deep_in_the_tree_keeps_the_tree() {
    in_private_mounts(
        "same_mount::tests::mounts::a_file_bound_on_a_file_deep_in_the_tree_keeps_the_tree",
        || {
            let tree = tree_with_sources();
            tree.dir("top/m/deep/deeper");
            tree.file("top/m/deep/deeper/file", "under");
            let _mount = bind(&tree.path("image"), &tree.path("top/m/deep/deeper/file"));
            assert_eq!(
                device(&tree, "top/m/deep/deeper/file"),
                device(&tree, "top")
            );
            let before = tree.snapshot();
            assert_mounted(tree.remove(), "top/m/deep/deeper/file");
            assert_eq!(tree.snapshot(), before);
        },
    );
}

#[test]
fn a_mount_on_the_top_directory_keeps_it() {
    in_private_mounts(
        "same_mount::tests::mounts::a_mount_on_the_top_directory_keeps_it",
        || {
            let tree = tree_with_sources();
            let _mount = bind(&tree.path("volume"), &tree.path("top"));
            let before = tree.snapshot();
            assert_mounted(tree.remove(), "top");
            assert_eq!(tree.snapshot(), before);
        },
    );
}

#[test]
fn a_file_bound_on_the_top_name_is_told_as_a_mount() {
    in_private_mounts(
        "same_mount::tests::mounts::a_file_bound_on_the_top_name_is_told_as_a_mount",
        || {
            let tree = Tree::empty();
            tree.file("top", "under");
            tree.file("image", "image");
            let _mount = bind(&tree.path("image"), &tree.path("top"));
            let done = tree.remove();
            println!("file bound on the top name: {done:?}");
            assert_mounted(done, "top");
            assert_eq!(fs::read_to_string(tree.path("image")).unwrap(), "image");
        },
    );
}

/// Mounts `source` on `target` when the first pass is over: the hook runs
/// first in the second. The mount is returned for the checks through it.
fn remove_with_a_late_mount(tree: &Tree, source: &str, target: &str) -> Option<Bound> {
    let mut mount = None;
    let mut hook = |_: &File| {
        if mount.is_none() {
            mount = Some(bind(&tree.path(source), &tree.path(target)));
        }
        Ok(Visit::Walk)
    };
    let result = remove_tree(&tree.parent, "top".as_ref(), &Limits::default(), &mut hook);
    assert_mounted(result, target);
    mount
}

#[test]
fn a_directory_mounted_between_the_passes_loses_nothing() {
    in_private_mounts(
        "same_mount::tests::mounts::a_directory_mounted_between_the_passes_loses_nothing",
        || {
            let tree = tree_with_sources();
            let _mount = remove_with_a_late_mount(&tree, "volume", "top/m");
            assert_eq!(
                fs::read_to_string(tree.path("volume/below/data")).unwrap(),
                "data"
            );
            assert_eq!(
                fs::read_to_string(tree.path("top/m/below/data")).unwrap(),
                "data"
            );
            assert!(tree.there("top/z"));
        },
    );
}

#[test]
fn a_file_mounted_between_the_passes_loses_nothing() {
    in_private_mounts(
        "same_mount::tests::mounts::a_file_mounted_between_the_passes_loses_nothing",
        || {
            let tree = tree_with_sources();
            let _mount = remove_with_a_late_mount(&tree, "image", "top/z");
            assert_eq!(fs::read_to_string(tree.path("image")).unwrap(), "image");
            assert_eq!(fs::read_to_string(tree.path("top/z")).unwrap(), "image");
        },
    );
}

#[test]
fn a_mount_over_an_entered_directory_is_not_removed() {
    in_private_mounts(
        "same_mount::tests::mounts::a_mount_over_an_entered_directory_is_not_removed",
        || {
            let tree = tree_with_sources();
            let entered = tree.inode("top/m");
            let mut mounts = Vec::new();
            let mut hook = |directory: &File| {
                if inode_of(directory) == entered {
                    mounts.push(bind(&tree.path("volume"), &tree.path("top/m")));
                }
                Ok(Visit::Walk)
            };
            let result = remove_tree(&tree.parent, "top".as_ref(), &Limits::default(), &mut hook);
            // The kernel refuses to remove the name of a mount point.
            assert_mounted(result, "top/m");
            assert_eq!(
                fs::read_to_string(tree.path("top/m/below/data")).unwrap(),
                "data"
            );
            assert!(tree.there("top/z"));
        },
    );
}

/// A mount that only the unlink can see: made through a second path of the tree.
#[test]
fn a_file_mounted_by_another_path_is_told_as_a_mount() {
    in_private_mounts(
        "same_mount::tests::mounts::a_file_mounted_by_another_path_is_told_as_a_mount",
        || {
            let tree = tree_with_sources();
            tree.dir("alias");
            let _alias = bind(&tree.path("top"), &tree.path("alias"));
            // Dropped first, as it is inside the other.
            let _inner = bind(&tree.path("image"), &tree.path("alias/m/inner"));
            let done = tree.remove();
            println!("file mounted by another path: {done:?}");
            assert_mounted(done, "top/m/inner");
            assert_eq!(fs::read_to_string(tree.path("image")).unwrap(), "image");
        },
    );
}
