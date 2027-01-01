//! Removals with real mounts. Each test runs again, by itself, in a child of
//! the test binary that has its own user and mount namespace, so it can bind
//! mount without root and leaves no mount behind.

use std::process::Command;

use super::*;

const CHILD: &str = "SPACE_CLONE_CLEANUP_CHILD";
const RAN: &str = "ran with real mounts";

fn in_private_mounts(test: &str, body: fn()) {
    run_in_private_mounts(&format!("clone_cleanup::tests::mounts::{test}"), body);
}

/// [`in_private_mounts`] for the test named `test` from the crate root.
pub(crate) fn run_in_private_mounts(test: &str, body: fn()) {
    let test = test.to_owned();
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
        .args(["--exact", &test, "--nocapture", "--test-threads=1"])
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
pub(crate) struct Bound(PathBuf);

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
pub(crate) fn bind(source: &Path, target: &Path) -> Bound {
    let status = Command::new("mount")
        .arg("--bind")
        .arg(source)
        .arg(target)
        .status()
        .unwrap();
    assert!(status.success(), "mount --bind: {status}");
    Bound(target.to_owned())
}

/// Puts a directory and a file in `top`, with a mount source outside it for
/// each. Returns what the two mount points are.
fn mount_points(outside: &Path, top: &Path) -> [(PathBuf, PathBuf); 2] {
    let volume = outside.join("volume");
    let image = outside.join("image");
    std::fs::create_dir_all(volume.join("below")).unwrap();
    std::fs::write(volume.join("below/data"), "data").unwrap();
    std::fs::write(&image, "image").unwrap();
    std::fs::create_dir_all(top.join("m/deep")).unwrap();
    std::fs::write(top.join("m/deep/file"), "under").unwrap();
    std::fs::create_dir_all(top.join("volume")).unwrap();
    [
        (volume, top.join("volume")),
        (image, top.join("m/deep/file")),
    ]
}

/// What a mount holds, read at its source and through the mount point.
fn assert_kept_and_mounted(source: &Path, target: &Path) {
    let (name, held) = if source.is_dir() {
        ("below/data", "data")
    } else {
        ("", "image")
    };
    for root in [source, target] {
        let path = if name.is_empty() {
            root.to_path_buf()
        } else {
            root.join(name)
        };
        let read = std::fs::read_to_string(&path);
        assert_eq!(read.ok().as_deref(), Some(held), "{}", path.display());
    }
}

fn assert_mounted<T: std::fmt::Debug>(result: Result<T, CloneDisposalError>, path: &str) {
    let message = result.map_err(|error| error.to_string());
    assert_eq!(
        message.as_ref().err().map(String::as_str),
        Some(format!("{path} is a mount point").as_str()),
        "{message:?}"
    );
}

fn remove_at_keeps(which: usize, path: &str) {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().join("top");
    let [directory, file] = mount_points(temp.path(), &top);
    let (source, target) = if which == 0 { directory } else { file };
    let _bound = bind(&source, &target);
    let parent = File::open(temp.path()).unwrap();
    let result = remove_at(&parent, "top".as_ref());
    assert_kept_and_mounted(&source, &target);
    assert_mounted(result, path);
}

#[test]
fn remove_at_keeps_a_mounted_directory() {
    in_private_mounts("remove_at_keeps_a_mounted_directory", || {
        remove_at_keeps(0, "top/volume");
    });
}

#[test]
fn remove_at_keeps_a_mounted_file() {
    in_private_mounts("remove_at_keeps_a_mounted_file", || {
        remove_at_keeps(1, "top/m/deep/file");
    });
}

#[test]
fn remove_at_keeps_a_mount_on_the_top() {
    in_private_mounts("remove_at_keeps_a_mount_on_the_top", || {
        let temp = tempfile::tempdir().unwrap();
        let [(volume, _), _] = mount_points(temp.path(), &temp.path().join("other"));
        let top = temp.path().join("top");
        std::fs::create_dir(&top).unwrap();
        let _bound = bind(&volume, &top);
        let parent = File::open(temp.path()).unwrap();
        let result = remove_at(&parent, "top".as_ref());
        assert_kept_and_mounted(&volume, &top);
        assert_mounted(result, "top");
    });
}

fn dispose_keeps(which: usize, path: &str) {
    let prepared = Prepared::new();
    let [directory, file] = mount_points(&prepared.root, &prepared.root.join("cache/target"));
    let (source, target) = if which == 0 { directory } else { file };
    let _bound = bind(&source, &target);
    let result = dispose(
        &prepared.root.join("cache"),
        &prepared.root.join("run"),
        "target",
        Some(&prepared.identity),
    );
    assert_kept_and_mounted(&source, &target);
    assert_mounted(result, path);
    assert!(prepared.root.join("run/target").is_dir());
}

#[test]
fn disposal_keeps_a_mounted_directory() {
    in_private_mounts("disposal_keeps_a_mounted_directory", || {
        dispose_keeps(0, "target/volume");
    });
}

#[test]
fn disposal_keeps_a_mounted_file() {
    in_private_mounts("disposal_keeps_a_mounted_file", || {
        dispose_keeps(1, "target/m/deep/file");
    });
}

#[test]
fn a_walk_for_subvolumes_does_not_enter_a_mount() {
    in_private_mounts("a_walk_for_subvolumes_does_not_enter_a_mount", || {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().join("top");
        let [(source, target), _] = mount_points(temp.path(), &top);
        let _bound = bind(&source, &target);
        let mut budget = Budget {
            remaining: 100,
            deadline: Instant::now() + Duration::from_secs(60),
            mounts: Mounts::default(),
        };
        let root = File::open(&top).unwrap();
        assert_mounted(walk_contents(&root, &mut budget, 0, true), "volume");
    });
}

#[test]
fn a_pinned_mount_is_not_deleted_as_a_subvolume() {
    in_private_mounts("a_pinned_mount_is_not_deleted_as_a_subvolume", || {
        let temp = tempfile::tempdir().unwrap();
        let top = temp.path().join("top");
        let [(source, target), _] = mount_points(temp.path(), &top);
        let _bound = bind(&source, &target);
        let pinned = File::open(&target).unwrap();
        let path = target.canonicalize().unwrap();
        assert_mounted(
            destroy_pinned_subvolume(&pinned),
            &path.display().to_string(),
        );
        assert_kept_and_mounted(&source, &target);
    });
}

#[test]
fn links_and_a_fifo_are_removed_without_being_followed() {
    in_private_mounts(
        "links_and_a_fifo_are_removed_without_being_followed",
        || {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().canonicalize().unwrap();
            let source = root.join("source");
            let elsewhere = root.join("elsewhere");
            std::fs::create_dir(&source).unwrap();
            std::fs::create_dir(&elsewhere).unwrap();
            std::fs::write(source.join("data"), b"bytes on another mount").unwrap();
            let _bound = bind(&source, &elsewhere);
            let top = root.join("top");
            std::fs::create_dir(&top).unwrap();
            std::os::unix::fs::symlink(elsewhere.join("data"), top.join("far")).unwrap();
            std::os::unix::fs::symlink(root.join("nowhere"), top.join("dangling")).unwrap();
            nix::unistd::mkfifo(
                &top.join("fifo"),
                nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
            )
            .unwrap();
            std::fs::write(top.join("plain"), b"x").unwrap();
            let parent = File::open(&root).unwrap();
            let (send, receive) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let result = remove_at(&parent, "top".as_ref());
                let _ = send.send(format!("{:?}", result.map_err(|error| error.to_string())));
            });
            let result = receive.recv_timeout(Duration::from_secs(5));
            assert_eq!(
                result.as_deref(),
                Ok("Ok(true)"),
                "remove_at of a tree with a far link, a dangling link, a FIFO and a file (Err(Timeout) is a hang)"
            );
            assert!(
                std::fs::symlink_metadata(&top).is_err(),
                "the tree is still there"
            );
            for path in [source.join("data"), elsewhere.join("data")] {
                assert_eq!(
                    std::fs::read(&path).ok().as_deref(),
                    Some(&b"bytes on another mount"[..]),
                    "{}",
                    path.display()
                );
            }
        },
    );
}

#[test]
fn a_subvolume_with_a_mount_below_is_not_deleted() {
    in_private_mounts("a_subvolume_with_a_mount_below_is_not_deleted", || {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        // The mount table writes a space as an escape.
        let below = temp.path().join("top/a b");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("data"), "data").unwrap();
        std::fs::create_dir_all(&below).unwrap();
        let _bound = bind(&source, &below);
        SUBVOLUMES.set(Some(Box::new(|_| panic!("offered to the delete"))));
        let result = destroy_pinned_subvolume(&File::open(temp.path().join("top")).unwrap());
        SUBVOLUMES.set(None);
        assert!(
            matches!(&result, Err(CloneDisposalError::Mounted { path }) if path.ends_with("top/a b")),
            "{result:?}"
        );
        assert!(below.join("data").is_file());
    });
}
