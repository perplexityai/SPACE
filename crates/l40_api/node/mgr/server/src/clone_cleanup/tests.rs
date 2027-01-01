use std::path::PathBuf;

use super::*;

#[cfg(target_os = "linux")]
pub(crate) mod mounts;

type Subvolumes = Box<dyn FnMut(&File) -> io::Result<bool>>;

thread_local! {
    static SUBVOLUMES: std::cell::RefCell<Option<Subvolumes>> = const {
        std::cell::RefCell::new(None)
    };
}

/// Whether a test stands in for the btrfs delete by ID on this thread.
pub(super) fn stands_in() -> bool {
    SUBVOLUMES.with_borrow(Option::is_some)
}

/// Lets a test stand in for the btrfs delete by ID on its own thread.
#[cfg(target_os = "linux")]
pub(super) fn stand_in(directory: &File) -> Option<io::Result<bool>> {
    SUBVOLUMES.with_borrow_mut(|delete| delete.as_mut().map(|delete| delete(directory)))
}

#[test]
fn disposal_budget_bounds_work_and_a_retry_finishes_partial_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    for name in ["first", "second", "third"] {
        std::fs::write(directory.path().join(name), b"partial clone").unwrap();
    }
    let root = File::open(directory.path()).unwrap();
    let mut budget = Budget {
        remaining: 1,
        deadline: Instant::now() + Duration::from_secs(60),
        mounts: Mounts::default(),
    };
    assert!(matches!(
        remove_contents(&root, &mut budget, 0),
        Err(CloneDisposalError::BudgetExhausted)
    ));
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 2);
    let mut retry_budget = Budget {
        remaining: 3,
        deadline: Instant::now() + Duration::from_secs(60),
        mounts: Mounts::default(),
    };
    remove_contents(&root, &mut retry_budget, 0).unwrap();
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
}

/// A prepared clone as disposal finds it before cloning finishes: a private
/// cache root with partial contents and an empty run directory.
struct Prepared {
    _temp: tempfile::TempDir,
    root: std::path::PathBuf,
    identity: CloneDirectoryIdentity,
}

impl Prepared {
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt;
        let temp = tempfile::tempdir().unwrap();
        // The roots are opened without following any symlinked component.
        let root = temp.path().canonicalize().unwrap();
        for directory in ["cache/target", "run/target"] {
            std::fs::create_dir_all(root.join(directory)).unwrap();
        }
        let target = root.join("cache/target");
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(target.join("partial"), b"partial clone").unwrap();
        let metadata = std::fs::metadata(&target).unwrap();
        Self {
            _temp: temp,
            identity: CloneDirectoryIdentity {
                device: metadata.dev(),
                inode: metadata.ino(),
            },
            root,
        }
    }

    fn intact(&self) -> bool {
        self.root.join("cache/target/partial").is_file() && self.root.join("run/target").is_dir()
    }
}

/// A symlinked directory above either root must not move disposal into the
/// tree it names, even when the caller's identity matches that tree.
#[test]
fn disposal_refuses_cache_and_run_roots_reached_through_a_symlink() {
    for linked in ["cache", "run"] {
        let prepared = Prepared::new();
        let sibling = Prepared::new();
        let link = prepared.root.join("linked");
        std::os::unix::fs::symlink(&sibling.root, &link).unwrap();
        let (cache, run, identity) = if linked == "cache" {
            (
                link.join("cache"),
                prepared.root.join("run"),
                &sibling.identity,
            )
        } else {
            (
                prepared.root.join("cache"),
                link.join("run"),
                &prepared.identity,
            )
        };
        let result = dispose(&cache, &run, "target", Some(identity));
        assert!(
            sibling.intact(),
            "{linked} linked: disposal removed the sibling tree"
        );
        assert!(
            prepared.intact(),
            "{linked} linked: disposal removed its own tree"
        );
        assert!(
            matches!(
                &result,
                Err(CloneDisposalError::Io(error)) if error.kind() == io::ErrorKind::PermissionDenied
            ),
            "{linked}: {result:?}"
        );
    }
}

fn there(path: &Path) -> bool {
    path.symlink_metadata().is_ok()
}

#[test]
fn a_tree_over_the_name_budget_goes_in_two_tries() {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().join("top");
    std::fs::create_dir(&top).unwrap();
    for name in 0..100_001 {
        File::create(top.join(name.to_string())).unwrap();
    }
    let parent = File::open(temp.path()).unwrap();
    assert!(matches!(
        remove_at(&parent, "top".as_ref()),
        Err(CloneDisposalError::BudgetExhausted)
    ));
    assert_eq!(std::fs::read_dir(&top).unwrap().count(), 1);
    assert!(remove_at(&parent, "top".as_ref()).unwrap());
    assert!(!there(&top));
}

#[test]
fn every_try_that_the_budget_cuts_leaves_less() {
    let temp = tempfile::tempdir().unwrap();
    for name in 0..10 {
        File::create(temp.path().join(name.to_string())).unwrap();
    }
    let root = File::open(temp.path()).unwrap();
    let there = || std::fs::read_dir(temp.path()).unwrap().count();
    let try_with = |remaining, deadline| {
        let mut budget = Budget {
            remaining,
            deadline,
            mounts: Mounts::default(),
        };
        remove_contents(&root, &mut budget, 0)
    };
    // A deadline that has passed removes nothing.
    assert!(matches!(
        try_with(usize::MAX, Instant::now()),
        Err(CloneDisposalError::BudgetExhausted)
    ));
    assert_eq!(there(), 10);
    // The entry budget cuts the walk at a set entry, however slow the machine.
    let (mut left, mut cut) = (10, 0);
    loop {
        let result = try_with(3, Instant::now() + Duration::from_secs(60));
        let now = there();
        match result {
            Ok(()) => {
                assert_eq!(now, 0);
                break;
            }
            Err(CloneDisposalError::BudgetExhausted) => assert!(now < left, "{now} of {left}"),
            Err(error) => panic!("{error}"),
        }
        (left, cut) = (now, cut + 1);
    }
    assert!(cut > 0, "no try was cut");
}

#[test]
fn a_file_or_a_link_at_the_top_is_removed() {
    let temp = tempfile::tempdir().unwrap();
    let kept = temp.path().join("kept");
    std::fs::write(&kept, b"kept").unwrap();
    std::fs::write(temp.path().join("file"), b"file").unwrap();
    std::os::unix::fs::symlink(&kept, temp.path().join("link")).unwrap();
    let parent = File::open(temp.path()).unwrap();
    for name in ["file", "link"] {
        assert!(remove_at(&parent, name.as_ref()).unwrap());
        assert!(!there(&temp.path().join(name)));
    }
    assert_eq!(std::fs::read(kept).unwrap(), b"kept");
}

#[test]
fn a_tree_is_removed_down_to_64_directories_below_its_top() {
    for below in [64, 65] {
        let temp = tempfile::tempdir().unwrap();
        let deepest: PathBuf = std::iter::repeat_n("d", below).collect();
        std::fs::create_dir_all(temp.path().join("top").join(deepest)).unwrap();
        let parent = File::open(temp.path()).unwrap();
        let result = remove_at(&parent, "top".as_ref());
        if below == 64 {
            assert!(result.unwrap());
        } else {
            assert!(matches!(result, Err(CloneDisposalError::BudgetExhausted)));
        }
    }
}

/// The name behind a descriptor, to remove it as the delete by ID would.
#[cfg(target_os = "linux")]
fn name_of(directory: &File) -> PathBuf {
    use std::os::fd::AsRawFd;
    std::fs::read_link(format!("/proc/self/fd/{}", directory.as_raw_fd())).unwrap()
}

#[cfg(target_os = "linux")]
#[test]
fn a_subvolume_goes_in_one_call_and_nothing_in_it_is_offered() {
    use std::{cell::RefCell, rc::Rc};
    for subvolume in ["top", "top/sub"] {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("top/sub/inner")).unwrap();
        std::fs::write(temp.path().join("top/sub/inner/file"), b"held").unwrap();
        let inode = |name: &str| temp.path().join(name).metadata().unwrap().ino();
        let (chosen, inside) = (inode(subvolume), inode("top/sub/inner"));
        let offered = Rc::new(RefCell::new(Vec::new()));
        let seen = Rc::clone(&offered);
        SUBVOLUMES.set(Some(Box::new(move |directory| {
            let offer = directory.metadata()?.ino();
            seen.borrow_mut().push(offer);
            if offer != chosen {
                return Ok(false);
            }
            std::fs::remove_dir_all(name_of(directory))?;
            Ok(true)
        })));
        let parent = File::open(temp.path()).unwrap();
        assert!(remove_at(&parent, "top".as_ref()).unwrap());
        SUBVOLUMES.set(None);
        let offered = offered.borrow();
        assert_eq!(offered.iter().filter(|offer| **offer == chosen).count(), 1);
        assert!(!offered.contains(&inside), "{subvolume}: looked inside");
        assert!(!there(&temp.path().join("top")));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_name_that_goes_during_a_removal_is_passed_over() {
    let temp = tempfile::tempdir().unwrap();
    let top = temp.path().join("top");
    for name in ["one", "two"] {
        std::fs::create_dir_all(top.join(name)).unwrap();
    }
    // Whichever of the two is met first takes the other one away.
    let directory = top.clone();
    SUBVOLUMES.set(Some(Box::new(move |offered| {
        let name = name_of(offered);
        for (met, other) in [("one", "two"), ("two", "one")] {
            if name.ends_with(met) && directory.join(other).exists() {
                std::fs::remove_dir(directory.join(other))?;
            }
        }
        Ok(false)
    })));
    let parent = File::open(temp.path()).unwrap();
    assert!(remove_at(&parent, "top".as_ref()).unwrap());
    SUBVOLUMES.set(None);
    assert!(!there(&top));
}

#[cfg(target_os = "linux")]
#[test]
fn a_plain_folder_passes_the_mount_check() {
    let temp = tempfile::tempdir().unwrap();
    let plain = temp.path().join("plain");
    std::fs::create_dir(&plain).unwrap();
    std::fs::write(plain.join("file"), b"x").unwrap();
    let directory = File::open(&plain).unwrap();
    let checked = require_no_mount_on(&directory, &Mounts::default());
    assert!(
        checked.is_ok(),
        "require_no_mount_on on a plain folder: {checked:?}"
    );
    let destroyed = destroy_pinned_subvolume(&directory);
    eprintln!(
        "destroy result: {destroyed:?}; file still there: {}",
        plain.join("file").exists()
    );
    assert!(
        !matches!(destroyed, Err(CloneDisposalError::Mounted { .. })),
        "destroy_pinned_subvolume on a plain folder: {destroyed:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn an_identity_of_a_folder_removes_neither_a_file_nor_a_link() {
    use std::os::unix::fs::MetadataExt;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let parent = File::open(&root).unwrap();
    let identity_of = |name: &str| {
        let path = root.join(name);
        std::fs::create_dir(&path).unwrap();
        let metadata = std::fs::metadata(&path).unwrap();
        // The folder stays alive elsewhere, so its inode is not used again.
        std::fs::rename(&path, root.join(format!("{name}-moved"))).unwrap();
        (metadata.dev(), metadata.ino())
    };
    let remove = |name: &str, identity| {
        format!(
            "{:?}",
            remove_identified_at(&parent, name.as_ref(), Some(identity))
                .map_err(|error| error.to_string())
        )
    };

    let identity = identity_of("now-a-file");
    std::fs::write(root.join("now-a-file"), b"file bytes").unwrap();
    let file_result = remove("now-a-file", identity);
    let file_kept = std::fs::read(root.join("now-a-file")).ok() == Some(b"file bytes".to_vec());

    let identity = identity_of("now-a-link");
    std::fs::write(root.join("target"), b"target bytes").unwrap();
    std::os::unix::fs::symlink(root.join("target"), root.join("now-a-link")).unwrap();
    let link_result = remove("now-a-link", identity);
    let link_kept = std::fs::read_link(root.join("now-a-link")).ok() == Some(root.join("target"))
        && std::fs::read(root.join("target")).ok() == Some(b"target bytes".to_vec());

    eprintln!(
        "identity check, file: {file_result} kept={file_kept}; link: {link_result} kept={link_kept}"
    );
    assert!(
        file_result.starts_with("Err(")
            && file_kept
            && link_result.starts_with("Err(")
            && link_kept,
        "file: {file_result} kept={file_kept}; link: {link_result} kept={link_kept}"
    );
}

type MountNumbers = Box<dyn FnMut(&File) -> Option<io::Result<u64>>>;

thread_local! {
    static MOUNT_NUMBERS: std::cell::RefCell<Option<MountNumbers>> = const {
        std::cell::RefCell::new(None)
    };
}

/// Lets a test stand in for the read of a mount number on its own thread.
#[cfg(target_os = "linux")]
pub(super) fn mount_stand_in(file: &File) -> Option<io::Result<u64>> {
    MOUNT_NUMBERS.with_borrow_mut(|read| read.as_mut().and_then(|read| read(file)))
}

#[cfg(target_os = "linux")]
fn no_mount_number_can_be_read() {
    MOUNT_NUMBERS.set(Some(Box::new(|_| {
        Some(Err(io::Error::other("no mount number")))
    })));
}

/// A directory with a directory, a file in it and a link.
#[cfg(target_os = "linux")]
fn fill(top: &Path) {
    std::fs::create_dir_all(top.join("sub/deeper")).unwrap();
    std::fs::write(top.join("sub/deeper/file"), b"held").unwrap();
    std::os::unix::fs::symlink("nowhere", top.join("sub/link")).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn disposal_goes_on_when_no_mount_number_can_be_read() {
    let prepared = Prepared::new();
    fill(&prepared.root.join("cache/target"));
    no_mount_number_can_be_read();
    dispose(
        &prepared.root.join("cache"),
        &prepared.root.join("run"),
        "target",
        Some(&prepared.identity),
    )
    .unwrap();
    assert!(!there(&prepared.root.join("cache/target")));
    assert!(!there(&prepared.root.join("run/target")));
}

#[cfg(target_os = "linux")]
#[test]
fn a_removal_by_name_goes_on_when_no_mount_number_can_be_read() {
    let temp = tempfile::tempdir().unwrap();
    fill(&temp.path().join("top"));
    std::fs::write(temp.path().join("file"), b"held").unwrap();
    no_mount_number_can_be_read();
    let parent = File::open(temp.path()).unwrap();
    for name in ["top", "file"] {
        assert!(remove_at(&parent, name.as_ref()).unwrap());
        assert!(!there(&temp.path().join(name)));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_pinned_subvolume_is_deleted_when_no_mount_number_can_be_read() {
    let temp = tempfile::tempdir().unwrap();
    SUBVOLUMES.set(Some(Box::new(|_| Ok(true))));
    no_mount_number_can_be_read();
    let pinned = File::open(temp.path()).unwrap();
    assert!(destroy_pinned_subvolume(&pinned).unwrap());
}

/// `..` cannot be opened from what is not a directory, which stops root too.
#[cfg(target_os = "linux")]
#[test]
fn a_pinned_subvolume_is_deleted_when_the_directory_above_cannot_be_opened() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("pinned");
    std::fs::write(&path, b"").unwrap();
    let pinned = File::open(&path).unwrap();
    SUBVOLUMES.set(Some(Box::new(|_| Ok(true))));
    let deleted = destroy_pinned_subvolume(&pinned);
    assert!(deleted.unwrap());
}

/// Also while the number of another directory cannot be read.
#[cfg(target_os = "linux")]
#[test]
fn a_mount_number_that_differs_still_refuses() {
    fn refused<T: std::fmt::Debug>(result: Result<T, CloneDisposalError>, end: &str) {
        assert!(
            matches!(&result, Err(CloneDisposalError::Mounted { path }) if path.ends_with(end)),
            "{result:?}"
        );
    }
    MOUNT_NUMBERS.set(Some(Box::new(|file| {
        let name = name_of(file);
        Some(if name.ends_with("unread") {
            Err(io::Error::other("no mount number"))
        } else {
            Ok(u64::from(name.ends_with("other")))
        })
    })));
    SUBVOLUMES.set(Some(Box::new(|directory| {
        assert!(!name_of(directory).ends_with("other"), "offered a mount");
        Ok(false)
    })));
    for other in ["other", "sub/other"] {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join("top/sub")).unwrap();
        std::fs::create_dir(temp.path().join("top/unread")).unwrap();
        std::fs::write(temp.path().join("top").join(other), b"held").unwrap();
        let parent = File::open(temp.path()).unwrap();
        refused(remove_at(&parent, "top".as_ref()), other);
        assert!(temp.path().join("top").join(other).is_file());
    }
    let prepared = Prepared::new();
    std::fs::create_dir(prepared.root.join("cache/target/other")).unwrap();
    refused(
        dispose(
            &prepared.root.join("cache"),
            &prepared.root.join("run"),
            "target",
            Some(&prepared.identity),
        ),
        "target/other",
    );
    assert!(there(&prepared.root.join("cache/target/other")));
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("other")).unwrap();
    let pinned = File::open(temp.path().join("other")).unwrap();
    refused(destroy_pinned_subvolume(&pinned), "other");
}

/// The top's own number cannot be read; what is below it is still compared.
#[cfg(target_os = "linux")]
#[test]
fn an_unread_parent_still_refuses_a_differing_child_deeper() {
    let temp = tempfile::tempdir().unwrap();
    let deep = temp.path().join("top/a/other");
    std::fs::create_dir_all(&deep).unwrap();
    MOUNT_NUMBERS.set(Some(Box::new(|file| {
        let name = name_of(file);
        Some(if name.ends_with("top") {
            Err(io::Error::other("no mount number"))
        } else {
            Ok(u64::from(name.ends_with("other")))
        })
    })));
    let parent = File::open(temp.path()).unwrap();
    let removed = remove_at(&parent, "top".as_ref());
    assert!(
        matches!(&removed, Err(CloneDisposalError::Mounted { path }) if path.ends_with("top/a/other")),
        "{removed:?}"
    );
    assert!(there(&deep));
}

/// A mount table that lists one mount, at `point`.
#[cfg(target_os = "linux")]
fn table_with(point: &Path) -> String {
    format!("2 1 0:1 / {} rw - tmpfs none rw\n", point.display())
}

#[cfg(target_os = "linux")]
#[test]
fn a_subvolume_with_a_mount_listed_below_is_not_deleted() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    std::fs::create_dir_all(root.join("top/below")).unwrap();
    std::fs::write(root.join("top/below/data"), "data").unwrap();
    listed_mounts::TABLE.set(Some(Ok(table_with(&root.join("top/below")).into_bytes())));
    SUBVOLUMES.set(Some(Box::new(|_| panic!("offered to the delete"))));
    for result in [
        destroy_pinned_subvolume(&File::open(root.join("top")).unwrap()),
        remove_at(&File::open(&root).unwrap(), "top".as_ref()),
    ] {
        assert!(
            matches!(&result, Err(CloneDisposalError::Mounted { path }) if path.ends_with("top/below")),
            "{result:?}"
        );
    }
    listed_mounts::TABLE.set(None);
    SUBVOLUMES.set(None);
    assert!(there(&root.join("top/below/data")));
}

#[cfg(target_os = "linux")]
#[test]
fn a_mount_listed_while_a_subvolume_is_emptied_stops_the_second_delete() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    std::fs::create_dir(root.join("top")).unwrap();
    let table = table_with(&root.join("top/late")).into_bytes();
    let mut calls = 0;
    listed_mounts::TABLE.set(Some(Ok(Vec::new())));
    SUBVOLUMES.set(Some(Box::new(move |_| {
        calls += 1;
        assert_eq!(calls, 1, "offered to the delete again");
        listed_mounts::TABLE.set(Some(Ok(table.clone())));
        Err(io::Error::from_raw_os_error(libc::ENOTEMPTY))
    })));
    let result = remove_at(&File::open(&root).unwrap(), "top".as_ref());
    listed_mounts::TABLE.set(None);
    SUBVOLUMES.set(None);
    assert!(
        matches!(&result, Err(CloneDisposalError::Mounted { path }) if path.ends_with("top/late")),
        "{result:?}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn a_mount_table_that_cannot_be_read_does_not_stop_a_delete() {
    let temp = tempfile::tempdir().unwrap();
    listed_mounts::TABLE.set(Some(Err(())));
    SUBVOLUMES.set(Some(Box::new(|_| Ok(true))));
    let destroyed = destroy_pinned_subvolume(&File::open(temp.path()).unwrap());
    listed_mounts::TABLE.set(None);
    SUBVOLUMES.set(None);
    assert!(matches!(destroyed, Ok(true)), "{destroyed:?}");
}

#[cfg(target_os = "linux")]
#[test]
fn a_mount_listed_below_a_name_that_is_not_utf8_is_found() {
    let temp = tempfile::tempdir().unwrap();
    let top = temp
        .path()
        .canonicalize()
        .unwrap()
        .join(OsStr::from_bytes(b"top\xff"));
    std::fs::create_dir_all(top.join("below")).unwrap();
    let mut table = b"2 1 0:1 / ".to_vec();
    table.extend_from_slice(top.join("below").as_os_str().as_bytes());
    table.extend_from_slice(b" rw - tmpfs none rw\n");
    listed_mounts::TABLE.set(Some(Ok(table)));
    let refused = require_no_mount_in_tree(&File::open(&top).unwrap());
    listed_mounts::TABLE.set(None);
    assert!(
        matches!(refused, Err(CloneDisposalError::Mounted { .. })),
        "{refused:?}"
    );
}

#[cfg(target_os = "linux")]
type MountNumberRead = fn(&File) -> Option<io::Result<u64>>;

/// Stands `read` in for the mount numbers on this thread, or ends that.
#[cfg(target_os = "linux")]
pub(crate) fn stand_in_for_mount_numbers(read: Option<MountNumberRead>) {
    MOUNT_NUMBERS.set(read.map(|read| Box::new(read) as _));
}
