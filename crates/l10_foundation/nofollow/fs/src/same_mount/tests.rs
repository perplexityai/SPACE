use std::cell::{Cell, RefCell};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::time::Instant;

use super::*;

mod mounts;

/// A tree `top` with a file, a directory with a file, and a last file.
struct Tree {
    temp: tempfile::TempDir,
    parent: File,
}

impl Tree {
    fn new() -> Self {
        let tree = Self::empty();
        tree.dir("top/m");
        tree.file("top/a", "a");
        tree.file("top/m/inner", "inner");
        tree.file("top/z", "z");
        tree
    }

    fn empty() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let parent = File::open(temp.path()).unwrap();
        Self { temp, parent }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.temp.path().join(name)
    }

    fn dir(&self, name: &str) {
        fs::create_dir_all(self.path(name)).unwrap();
    }

    fn file(&self, name: &str, bytes: &str) {
        fs::write(self.path(name), bytes).unwrap();
    }

    fn inode(&self, name: &str) -> u64 {
        fs::symlink_metadata(self.path(name)).unwrap().ino()
    }

    fn there(&self, name: &str) -> bool {
        fs::symlink_metadata(self.path(name)).is_ok()
    }

    fn remove(&self) -> Result<bool, SameMountError> {
        remove_tree(&self.parent, "top".as_ref(), &Limits::default(), &mut walk)
    }

    fn remove_with_number(
        &self,
        number: &dyn Fn(&File) -> io::Result<u64>,
    ) -> Result<bool, SameMountError> {
        remove_with(
            number,
            &self.parent,
            "top".as_ref(),
            &Limits::default(),
            &mut walk,
        )
    }

    /// Every name below the temporary directory, with what a file holds.
    fn snapshot(&self) -> Vec<(PathBuf, String)> {
        let mut all = Vec::new();
        snapshot_into(self.temp.path(), &mut all);
        all.sort();
        all
    }
}

fn snapshot_into(directory: &Path, all: &mut Vec<(PathBuf, String)>) {
    for entry in fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        let kind = fs::symlink_metadata(&path).unwrap().file_type();
        let holds = if kind.is_dir() {
            snapshot_into(&path, all);
            "directory".to_owned()
        } else if kind.is_file() {
            fs::read_to_string(&path).unwrap()
        } else {
            "other".to_owned()
        };
        all.push((path, holds));
    }
}

fn walk(_: &File) -> io::Result<Visit> {
    Ok(Visit::Walk)
}

fn inode_of(file: &File) -> u64 {
    file.metadata().unwrap().ino()
}

#[track_caller]
fn assert_mounted(result: Result<bool, SameMountError>, at: &str) {
    match result {
        Err(SameMountError::Mounted { path }) => assert_eq!(path, Path::new(at)),
        other => panic!("expected a mount at {at}, got {other:?}"),
    }
}

#[track_caller]
fn assert_io(result: Result<bool, SameMountError>, at: &str) -> io::Error {
    match result {
        Err(SameMountError::Io { path, source, .. }) => {
            assert_eq!(path, Path::new(at));
            source
        }
        other => panic!("expected a failure at {at}, got {other:?}"),
    }
}

#[test]
fn removes_nested_and_empty_directories() {
    let tree = Tree::new();
    tree.dir("top/empty");
    tree.dir("top/m/deep/deeper");
    tree.file("beside", "kept");
    assert!(tree.remove().unwrap());
    assert!(!tree.there("top"));
    assert_eq!(tree.snapshot(), [(tree.path("beside"), "kept".to_owned())]);
}

#[test]
fn an_absent_top_is_false() {
    let tree = Tree::new();
    assert!(tree.remove().unwrap());
    assert!(!tree.remove().unwrap());
    assert!(!look(&tree.parent, "top".as_ref(), &Limits::default()).unwrap());
}

#[test]
fn links_are_removed_and_never_followed() {
    let tree = Tree::new();
    tree.dir("outside");
    tree.file("outside/kept", "kept");
    symlink("loop", tree.path("top/loop")).unwrap();
    symlink("no-such-name", tree.path("top/missing")).unwrap();
    symlink(tree.path("outside"), tree.path("top/to-directory")).unwrap();
    symlink(tree.path("outside/kept"), tree.path("top/to-file")).unwrap();
    assert!(tree.remove().unwrap());
    assert!(!tree.there("top"));
    assert_eq!(
        fs::read_to_string(tree.path("outside/kept")).unwrap(),
        "kept"
    );
}

#[test]
fn a_top_that_is_not_a_directory_is_refused_and_kept() {
    for link in [true, false] {
        let tree = Tree::empty();
        tree.dir("outside");
        tree.file("outside/kept", "kept");
        if link {
            symlink(tree.path("outside"), tree.path("top")).unwrap();
        } else {
            tree.file("top", "a file");
        }
        let before = tree.snapshot();
        match tree.remove() {
            Err(SameMountError::NotADirectory { path }) => assert_eq!(path, Path::new("top")),
            other => panic!("expected a refusal, got {other:?}"),
        }
        assert_eq!(tree.snapshot(), before);
    }
}

#[test]
fn a_name_that_is_not_one_component_is_refused() {
    let tree = Tree::new();
    let before = tree.snapshot();
    let top = File::open(tree.path("top")).unwrap();
    for name in ["", ".", "..", "m/inner", "/"] {
        let name = OsStr::new(name);
        for result in [
            remove_tree(&top, name, &Limits::default(), &mut walk),
            look(&top, name, &Limits::default()),
        ] {
            match result {
                Err(SameMountError::Name { .. }) => {}
                other => panic!("{name:?}: {other:?}"),
            }
        }
        match open_dir_same_mount(&top, name) {
            Err(SameMountError::Name { .. }) => {}
            other => panic!("{name:?}: {other:?}"),
        }
    }
    assert_eq!(tree.snapshot(), before);
}

#[test]
fn special_files_are_removed_as_names() {
    let tree = Tree::new();
    nix::unistd::mkfifo(&tree.path("top/fifo"), nix::sys::stat::Mode::S_IRWXU).unwrap();
    // A socket's address is short; the temporary directory's path may not be.
    let top = File::open(tree.path("top")).unwrap();
    let socket = UnixListener::bind(format!("/proc/self/fd/{}/socket", top.as_raw_fd())).unwrap();
    assert!(tree.there("top/socket"));
    assert!(tree.remove().unwrap());
    assert!(!tree.there("top"));
    drop(socket);
}

#[test]
fn the_other_name_of_a_hard_link_keeps_its_bytes_and_mode() {
    let tree = Tree::new();
    tree.file("other", "shared");
    fs::set_permissions(tree.path("other"), fs::Permissions::from_mode(0o640)).unwrap();
    fs::hard_link(tree.path("other"), tree.path("top/linked")).unwrap();
    assert!(tree.remove().unwrap());
    assert_eq!(fs::read_to_string(tree.path("other")).unwrap(), "shared");
    let other = fs::metadata(tree.path("other")).unwrap();
    assert_eq!(other.mode() & 0o7777, 0o640);
    assert_eq!(other.nlink(), 1);
}

#[test]
fn the_hook_takes_a_directory_over_whole() {
    let tree = Tree::new();
    let taken = tree.inode("top/m");
    let seen = RefCell::new(Vec::new());
    let mut hook = |directory: &File| {
        seen.borrow_mut().push(inode_of(directory));
        if inode_of(directory) != taken {
            return Ok(Visit::Walk);
        }
        fs::rename(tree.path("top/m"), tree.path("moved"))?;
        Ok(Visit::Handled)
    };
    let top = tree.inode("top");
    assert!(remove_tree(&tree.parent, "top".as_ref(), &Limits::default(), &mut hook).unwrap());
    assert_eq!(*seen.borrow(), [top, taken]);
    assert!(!tree.there("top"));
    // Not walked: what it held went with it.
    assert_eq!(
        fs::read_to_string(tree.path("moved/inner")).unwrap(),
        "inner"
    );
}

#[test]
fn a_hook_that_fails_stops_the_removal() {
    let tree = Tree::new();
    let before = tree.snapshot();
    let mut hook = |_: &File| Err(io::Error::other("no"));
    let result = remove_tree(&tree.parent, "top".as_ref(), &Limits::default(), &mut hook);
    assert_eq!(assert_io(result, "top").to_string(), "no");
    assert_eq!(tree.snapshot(), before);
}

#[test]
fn a_mount_number_that_cannot_be_read_keeps_the_whole_tree() {
    let tree = Tree::new();
    let before = tree.snapshot();
    let parent = inode_of(&tree.parent);
    for (inode, at) in [
        (parent, "top"),
        (tree.inode("top"), "top"),
        (tree.inode("top/a"), "top/a"),
        (tree.inode("top/m/inner"), "top/m/inner"),
        (tree.inode("top/z"), "top/z"),
    ] {
        let number = |file: &File| {
            if inode_of(file) == inode {
                return Err(io::Error::other("no number"));
            }
            mount_number(file)
        };
        let source = assert_io(tree.remove_with_number(&number), at);
        assert_eq!(source.to_string(), "no number");
        assert_eq!(tree.snapshot(), before, "{at}");
    }
}

#[test]
fn another_mount_number_stops_before_anything_is_removed() {
    let tree = Tree::new();
    let before = tree.snapshot();
    for name in ["top", "top/a", "top/m", "top/m/inner", "top/z"] {
        let inode = tree.inode(name);
        let number = |file: &File| {
            let real = mount_number(file)?;
            Ok(if inode_of(file) == inode {
                real + 1
            } else {
                real
            })
        };
        assert_mounted(tree.remove_with_number(&number), name);
        assert_eq!(tree.snapshot(), before, "{name}");
    }
}

#[test]
fn the_second_pass_checks_each_mount_number_again() {
    for (name, kept) in [("top/a", "top/a"), ("top/m", "top/m/inner")] {
        let tree = Tree::new();
        let inode = tree.inode(name);
        // The first pass sees each name as it is; the answer then changes.
        let looked = Cell::new(false);
        let number = |file: &File| {
            let real = mount_number(file)?;
            Ok(if looked.get() && inode_of(file) == inode {
                real + 1
            } else {
                real
            })
        };
        let mut hook = |_: &File| {
            looked.set(true);
            Ok(Visit::Walk)
        };
        let result = remove_with(
            &number,
            &tree.parent,
            "top".as_ref(),
            &Limits::default(),
            &mut hook,
        );
        assert_mounted(result, name);
        assert!(tree.there(kept), "{name}");
    }
}

#[test]
fn a_name_that_cannot_be_checked_stops_the_removal() {
    for second_pass in [false, true] {
        let tree = Tree::new();
        let last = tree.inode("top/z");
        let looked = Cell::new(!second_pass);
        let number = |file: &File| {
            if looked.get() && inode_of(file) == last {
                return Err(io::Error::from(io::ErrorKind::PermissionDenied));
            }
            mount_number(file)
        };
        let mut hook = |_: &File| {
            looked.set(true);
            Ok(Visit::Walk)
        };
        let result = remove_with(
            &number,
            &tree.parent,
            "top".as_ref(),
            &Limits::default(),
            &mut hook,
        );
        assert_eq!(
            assert_io(result, "top/z").kind(),
            io::ErrorKind::PermissionDenied
        );
        // The first pass removes nothing. The second removes in name order up
        // to the name that stops it.
        assert_eq!(tree.there("top/a"), !second_pass);
        assert_eq!(tree.there("top/m/inner"), !second_pass);
    }
}

#[test]
fn a_name_that_has_gone_is_passed_over_in_both_passes() {
    // What goes away, and the name whose check takes it away: before it is
    // opened, after it is pinned, and below a directory that is being listed.
    for (gone, when) in [
        ("top/z", "top/a"),
        ("top/z", "top/z"),
        ("top/m", "top/a"),
        ("top/m", "top/m"),
        ("top/m", "top/m/inner"),
        ("top", "top/z"),
    ] {
        for second_pass in [false, true] {
            let tree = Tree::new();
            let trigger = tree.inode(when);
            let looked = Cell::new(!second_pass);
            let done = Cell::new(false);
            let number = |file: &File| {
                if looked.get() && !done.get() && inode_of(file) == trigger {
                    done.set(true);
                    let path = tree.path(gone);
                    if path.is_dir() {
                        fs::remove_dir_all(path)?;
                    } else {
                        fs::remove_file(path)?;
                    }
                }
                mount_number(file)
            };
            let mut hook = |_: &File| {
                looked.set(true);
                Ok(Visit::Walk)
            };
            let result = remove_with(
                &number,
                &tree.parent,
                "top".as_ref(),
                &Limits::default(),
                &mut hook,
            );
            let case = format!("{gone} at {when}, second pass {second_pass}");
            assert!(result.is_ok(), "{case}: {result:?}");
            assert!(done.get(), "{case}: nothing went away");
            assert!(!tree.there("top"), "{case}");
        }
    }
}

#[test]
fn a_directory_that_cannot_be_listed_keeps_the_whole_tree() {
    if !pplx_space_test_env::unprivileged_or_skip("be refused an unreadable directory") {
        return;
    }
    assert_a_locked_directory_keeps_the_tree();
}

/// Runs `test` on a thread without the capabilities that let root pass a file
/// mode, so that the mode refuses root too.
#[cfg(target_os = "linux")]
fn with_file_modes_enforced(test: fn()) {
    use rustix::thread::{CapabilitySet, capabilities, set_capabilities};
    let run = std::thread::spawn(move || {
        let mut sets = capabilities(None).unwrap();
        sets.effective
            .remove(CapabilitySet::DAC_OVERRIDE | CapabilitySet::DAC_READ_SEARCH);
        set_capabilities(None, sets).unwrap();
        test();
    });
    if let Err(panic) = run.join() {
        std::panic::resume_unwind(panic);
    }
}

/// The same rule for a run as root, where the test above is skipped.
#[cfg(target_os = "linux")]
#[test]
fn a_directory_that_cannot_be_listed_keeps_the_whole_tree_also_for_root() {
    with_file_modes_enforced(assert_a_locked_directory_keeps_the_tree);
}

fn assert_a_locked_directory_keeps_the_tree() {
    let tree = Tree::new();
    let locked = tree.path("top/m");
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
    let result = tree.remove();
    assert_eq!(
        assert_io(result, "top/m").kind(),
        io::ErrorKind::PermissionDenied
    );
    fs::set_permissions(&locked, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(tree.there("top/a"));
    assert!(tree.there("top/m/inner"));
}

#[test]
fn a_limit_of_the_caller_keeps_the_whole_tree() {
    let tree = Tree::new();
    tree.dir("top/m/deeper");
    let before = tree.snapshot();
    let past = Instant::now();
    for (limits, what, at) in [
        (
            Limits {
                entries: Some(2),
                ..Limits::default()
            },
            "entries",
            "top",
        ),
        (
            Limits {
                deadline: Some(past),
                ..Limits::default()
            },
            "deadline",
            "top",
        ),
        (
            Limits {
                depth: 1,
                ..Limits::default()
            },
            "depth",
            "top/m/deeper",
        ),
    ] {
        match remove_tree(&tree.parent, "top".as_ref(), &limits, &mut walk) {
            Err(SameMountError::Limit { path, limit }) => {
                assert_eq!((limit, path.as_path()), (what, Path::new(at)));
            }
            other => panic!("{what}: {other:?}"),
        }
        assert_eq!(tree.snapshot(), before, "{what}");
    }
    let enough = Limits {
        entries: Some(5),
        depth: 2,
        deadline: None,
    };
    assert!(remove_tree(&tree.parent, "top".as_ref(), &enough, &mut walk).unwrap());
}

#[test]
fn opens_a_child_directory_but_no_link_or_file() {
    let tree = Tree::new();
    let top = File::open(tree.path("top")).unwrap();
    symlink("m", tree.path("top/link")).unwrap();
    let child = open_dir_same_mount(&top, "m".as_ref()).unwrap();
    assert_eq!(inode_of(&child), tree.inode("top/m"));
    for name in ["link", "a", "absent"] {
        match open_dir_same_mount(&top, name.as_ref()) {
            Err(SameMountError::Io { path, .. }) => assert_eq!(path, Path::new(name)),
            other => panic!("{name}: {other:?}"),
        }
    }
}

/// The tree deepens after the look, so only the removing pass can hold the
/// limit then.
#[test]
fn the_removing_pass_holds_the_depth_limit_below_the_first_level() {
    let tree = Tree::empty();
    tree.dir("top/m");
    let limits = Limits {
        depth: 1,
        ..Limits::default()
    };
    let mut deepened = false;
    let mut hook = |_: &File| {
        if !deepened {
            deepened = true;
            tree.dir("top/m/x/y");
        }
        Ok(Visit::Walk)
    };
    match remove_tree(&tree.parent, "top".as_ref(), &limits, &mut hook) {
        Err(SameMountError::Limit { path, limit }) => {
            assert_eq!((limit, path.as_path()), ("depth", Path::new("top/m/x")));
        }
        other => panic!("not refused at the limit: {other:?}"),
    }
    assert!(tree.there("top/m/x/y"));
}
