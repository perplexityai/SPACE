//! Two probes of the filesystem under a test, for the two things that a tmpfs can lack: an
//! open with `O_DIRECT` (before Linux 6.6), and pages that leave the page cache. A test of
//! direct I/O or of the page cache calls its probe before the assertions that need the
//! thing. Where the thing is missing, the probe prints one line that starts with
//! `SKIPPED: ` and names the test, the filesystem type and what is missing, and the test
//! returns. So no test fails on a tmpfs for what a tmpfs lacks. A test of holes or of
//! `fallocate` has no probe: a tmpfs, ext4, xfs and btrfs have both, and on a filesystem
//! that refuses one the test fails with a message that names the call.

use crate::lsmt_file::sys;
use std::fs::OpenOptions;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

#[cfg(target_os = "linux")]
const TMPFS: &str = "tmpfs";

/// The line of a test that returns before the assertions that the filesystem cannot meet.
fn skipped(test: &str, filesystem: &str, missing: &str) -> String {
    format!("SKIPPED: {test} on {filesystem}: {missing}")
}

/// The name of a filesystem type of `statfs`, or its number for a type that is not listed.
#[cfg(target_os = "linux")]
fn filesystem_name(magic: i128) -> String {
    let names = [
        (libc::TMPFS_MAGIC, TMPFS),
        (libc::EXT4_SUPER_MAGIC, "ext2/ext3/ext4"),
        (libc::XFS_SUPER_MAGIC, "xfs"),
        (libc::BTRFS_SUPER_MAGIC, "btrfs"),
    ];
    names
        .iter()
        .find(|(known, _)| i128::from(*known) == magic)
        .map_or_else(
            || format!("type {magic:#x}"),
            |(_, name)| (*name).to_owned(),
        )
}

/// The filesystem type of `path` as `statfs` gives it.
#[cfg(target_os = "linux")]
fn filesystem_magic(path: &Path) -> i128 {
    use std::os::unix::ffi::OsStrExt;

    let name = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: `name` is a C string that lives over the call, and `stat` has room for the one
    // `statfs` that the call writes.
    let result = unsafe { libc::statfs(name.as_ptr(), stat.as_mut_ptr()) };
    let error = std::io::Error::last_os_error();
    assert_eq!(result, 0, "statfs {}: {error}", path.display());
    // SAFETY: the call returned 0, so it filled `stat`.
    let stat = unsafe { stat.assume_init() };
    // The integer type of the field is not the same in every C library.
    i128::from(stat.f_type)
}

/// The filesystem type of `path` from `statfs`, by name.
#[cfg(target_os = "linux")]
pub(crate) fn filesystem_type(path: &Path) -> String {
    filesystem_name(filesystem_magic(path))
}

/// Only the Linux arm reads the type. This arm is carried for the tests of the source,
/// which are not limited to Linux; it was not compiled.
#[cfg(not(target_os = "linux"))]
pub(crate) fn filesystem_type(_path: &Path) -> String {
    "a filesystem whose type is not read on this platform".to_owned()
}

/// Whether the filesystem of `dir` refuses the open of a file with the flag of direct I/O:
/// the error is `EINVAL`, which a tmpfs gives before Linux 6.6. Then one `SKIPPED: ` line is
/// printed for `test`, which must return. Any other error of the open fails the test.
#[must_use = "return from the test when this returns true"]
pub(crate) fn direct_io_is_refused(test: &str, dir: &Path) -> bool {
    // A platform without the flag sets direct I/O after the open, so the open refuses nothing.
    let Some(flag) = sys::direct_io_open_flag() else {
        return false;
    };
    let path = dir.join("probe-of-direct-io");
    let opened = OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(flag)
        .open(&path);
    match opened {
        Ok(_) => false,
        Err(err) if err.raw_os_error() == Some(libc::EINVAL) => {
            let missing = "the open with O_DIRECT is refused";
            eprintln!("{}", skipped(test, &filesystem_type(dir), missing));
            true
        }
        Err(err) => panic!("open {} with O_DIRECT: {err}", path.display()),
    }
}

/// Whether `dir` is on a tmpfs, which keeps its pages in the page cache: `evict_range` and
/// `evict_all` return `Ok` there and drop nothing. Then one `SKIPPED: ` line is printed for
/// `test`, which must return before it counts the pages.
#[cfg(target_os = "linux")]
#[must_use = "return from the test when this returns true"]
pub(crate) fn pages_stay_in_the_page_cache(test: &str, dir: &Path) -> bool {
    let filesystem = filesystem_type(dir);
    if filesystem != TMPFS {
        return false;
    }
    let missing = "a tmpfs keeps its pages in the page cache";
    eprintln!("{}", skipped(test, &filesystem, missing));
    true
}

/// The check that counts skipped tests looks for the start of this line.
#[test]
fn a_skipped_line_starts_with_the_marker_and_names_the_test_the_filesystem_and_the_lack() {
    assert_eq!(
        skipped("a_test", "tmpfs", "no direct I/O"),
        "SKIPPED: a_test on tmpfs: no direct I/O"
    );
}

/// `/proc` is a filesystem of one known type wherever the tests run, and it is not a tmpfs.
#[cfg(target_os = "linux")]
#[test]
fn the_filesystem_type_is_read_with_statfs_and_only_a_tmpfs_has_the_name_tmpfs() {
    let proc = Path::new("/proc");
    assert_eq!(filesystem_magic(proc), i128::from(libc::PROC_SUPER_MAGIC));
    assert_eq!(filesystem_type(proc), "type 0x9fa0");
    assert!(!pages_stay_in_the_page_cache("a_test", proc));
    assert_eq!(filesystem_name(i128::from(libc::TMPFS_MAGIC)), TMPFS);
    assert_ne!(filesystem_name(i128::from(libc::EXT4_SUPER_MAGIC)), TMPFS);
}
