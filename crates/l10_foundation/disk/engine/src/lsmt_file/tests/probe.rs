//! Two probes of the filesystem under a test, for the two things that the tests ask a probe for: an
//! open with `O_DIRECT` (a tmpfs before Linux 6.6), and pages that leave the page cache (a tmpfs;
//! an overlayfs whose upper directory is on a tmpfs). A test of direct I/O or of the page cache
//! calls its probe before the assertions that need the thing. Each probe decides by what the
//! filesystem does with a file of the probe's own, not by the name of the filesystem. Where the
//! thing is missing, the probe prints one line that starts with `SKIPPED: ` and names the test, the
//! filesystem type and what is missing, and the test returns. So no test fails on such a filesystem
//! for what the filesystem lacks. That holds where `SPACE_TEST_DISK_TMPDIR` is not set or is empty.
//! Where it is set, it promises a directory on a disk: there a probe that finds the thing missing
//! does not skip, it fails the test with a message that names the test, the filesystem type, what
//! is missing and the variable. Each probe has a part that asks the filesystem and a part that
//! decides from what was found, and both end in one function that reports. A test of holes or of
//! `fallocate` has no probe: a tmpfs, ext4, xfs and btrfs have both, and on a filesystem that
//! refuses one the test fails with a message that names the call.

use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::sys;
use pplx_space_test_env::DISK_TMPDIR;
use std::ffi::OsStr;
use std::fs::OpenOptions;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

/// The size of the file of the page cache probe: 64 pages of 4096 bytes.
#[cfg(target_os = "linux")]
const PAGE_PROBE_LEN: usize = 256 * 1024;

/// The line of a test that returns before the assertions that the filesystem cannot meet.
fn skipped(test: &str, filesystem: &str, missing: &str) -> String {
    format!("SKIPPED: {test} on {filesystem}: {missing}")
}

/// What a probe does where the filesystem lacks `missing`. `disk_tmpdir` is the value of
/// `SPACE_TEST_DISK_TMPDIR`. Not set or empty: `Ok` with the `SKIPPED: ` line. Set: the
/// variable promises a directory on a disk, so `Err` with the message that fails the test.
fn skip_or_fail(
    disk_tmpdir: Option<&OsStr>,
    test: &str,
    filesystem: &str,
    missing: &str,
) -> Result<String, String> {
    match disk_tmpdir {
        Some(root) if !root.is_empty() => Err(format!(
            "{test} on {filesystem}: {missing}, and {DISK_TMPDIR} is set to {}, which promises \
             a directory on a disk: the test must not skip",
            Path::new(root).display()
        )),
        _ => Ok(skipped(test, filesystem, missing)),
    }
}

/// Prints the `SKIPPED: ` line of `test`, or fails the test where `SPACE_TEST_DISK_TMPDIR`
/// is set and not empty.
fn report_the_lack(test: &str, filesystem: &str, missing: &str) {
    let disk_tmpdir = std::env::var_os(DISK_TMPDIR);
    match skip_or_fail(disk_tmpdir.as_deref(), test, filesystem, missing) {
        Ok(line) => eprintln!("{line}"),
        Err(message) => panic!("{message}"),
    }
}

/// The end of both probes. `lack` is what the probe found missing in the filesystem of `dir`, or
/// `None`. For `None` the answer is false and the test goes on. For a lack, the `SKIPPED: ` line of
/// `test` is printed, or the test fails where `SPACE_TEST_DISK_TMPDIR` is set and not empty; the
/// answer is true, and the test must return.
fn lack_is_reported(test: &str, dir: &Path, lack: Option<&str>) -> bool {
    let Some(missing) = lack else {
        return false;
    };
    report_the_lack(test, &filesystem_type(dir), missing);
    true
}

/// The name of a filesystem type of `statfs`, or its number for a type that is not listed.
#[cfg(target_os = "linux")]
fn filesystem_name(magic: i128) -> String {
    let names = [
        (libc::TMPFS_MAGIC, "tmpfs"),
        (libc::OVERLAYFS_SUPER_MAGIC, "overlayfs"),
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

/// What the direct I/O probe found. `error` is the error of its open with `O_DIRECT`, or `None` for
/// an open that worked. `EINVAL` is the refusal, which a tmpfs gives before Linux 6.6: the answer
/// is what is missing. Any other error fails the test.
fn direct_io_lack(error: Option<&std::io::Error>, path: &Path) -> Option<&'static str> {
    match error {
        None => None,
        Some(err) if err.raw_os_error() == Some(libc::EINVAL) => {
            Some("the open with O_DIRECT is refused")
        }
        Some(err) => panic!("open {} with O_DIRECT: {err}", path.display()),
    }
}

/// Whether direct I/O is refused by name for a file in `dir` that needs `reported`, the
/// alignment of memory and of offsets. False, with nothing done, where it needs no more than 512
/// bytes or nothing is reported. Else the open that `open` makes, with `truncate`, must be
/// refused with the error that names both numbers and must keep the bytes of the file; one line
/// that starts with `REFUSED BY NAME: ` is printed and the answer is true. It is no skip: the test
/// has checked what a caller gets on such a disk, also where `SPACE_TEST_DISK_TMPDIR` is set.
fn refusal_by_name_is_checked(
    test: &str,
    dir: &Path,
    reported: Option<(u32, u32)>,
    open: impl FnOnce(&Path) -> crate::lsmt_file::error::Result<LocalFile>,
) -> bool {
    let Some((memory, offset)) = reported.filter(|(memory, offset)| (*memory).max(*offset) > 512)
    else {
        return false;
    };
    let path = dir.join("probe-of-the-refusal");
    std::fs::write(&path, b"kept").unwrap();
    let refused = open(&path).expect_err("a file that needs more than 512 bytes is refused");
    assert_eq!(
        refused.to_string(),
        format!(
            "direct I/O on {} needs an alignment of {memory} bytes for memory and {offset} for \
             offsets; only 512 is supported",
            path.display()
        )
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"kept");
    std::fs::remove_file(&path).unwrap();
    eprintln!("REFUSED BY NAME: {test}: direct I/O needs {memory} and {offset} bytes");
    true
}

/// Whether the filesystem of `dir` refuses the open of a file with the flag of direct I/O
/// (`direct_io_lack`). Then one `SKIPPED: ` line is printed for `test`, which must return; where
/// `SPACE_TEST_DISK_TMPDIR` is set and not empty, the test fails instead. Any other error of the
/// open fails the test. The probe asks only whether the open is refused, not whether the filesystem
/// enforces the alignment of direct I/O.
///
/// Also true where the system reports that a file there needs an alignment above 512 bytes, after
/// the refusal by name is checked (`refusal_by_name_is_checked`).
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
    if lack_is_reported(test, dir, direct_io_lack(opened.as_ref().err(), &path)) {
        return true;
    }
    let reported = sys::direct_io_alignment(&opened.unwrap());
    refusal_by_name_is_checked(test, dir, reported, |path| {
        LocalFile::builder()
            .direct_io(true)
            .truncate(true)
            .open(path)
    })
}

/// How many pages of `[offset, offset + len)` of the file are in the page cache. The mapping
/// is never read, so the count does not change the cache.
#[cfg(target_os = "linux")]
pub(crate) fn resident_pages(path: &Path, offset: u64, len: usize) -> usize {
    use std::os::fd::AsRawFd;

    let file = std::fs::File::open(path).unwrap();
    let offset = libc::off_t::try_from(offset).unwrap();
    // SAFETY: a new shared read-only mapping of `len` bytes of `file`. The kernel picks the
    // address, and no reference to the memory is made.
    let addr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            offset,
        )
    };
    assert_ne!(
        addr,
        libc::MAP_FAILED,
        "{}",
        std::io::Error::last_os_error()
    );
    // One byte for each page of 4096 bytes; a larger page needs fewer.
    let mut pages = vec![0_u8; len.div_ceil(4096)];
    // SAFETY: `addr` is the mapping of `len` bytes made above, and `pages` has at least one
    // byte for each of its pages.
    let result = unsafe { libc::mincore(addr, len, pages.as_mut_ptr()) };
    let error = std::io::Error::last_os_error();
    // SAFETY: unmaps the mapping made above, which nothing refers to.
    let unmapped = unsafe { libc::munmap(addr, len) };
    assert_eq!(result, 0, "mincore: {error}");
    assert_eq!(unmapped, 0);
    pages.iter().filter(|page| **page & 1 == 1).count()
}

/// How many pages of a file in `dir` are in the page cache before
/// `posix_fadvise(POSIX_FADV_DONTNEED)` on the whole file, and how many after it. The file is the
/// probe's own: it is written with the standard library and synced, so its pages are clean, as
/// those of the tests are before their first eviction call, and it is removed after the second
/// count. The call is made here and not through `LocalFile`, so the answer does not change with the
/// code under test: a broken `evict_range` still fails its test wherever the filesystem drops the
/// pages.
#[cfg(target_os = "linux")]
fn pages_before_and_after_dontneed(dir: &Path) -> (usize, usize) {
    use std::io::Write;
    use std::os::fd::AsRawFd;

    let path = dir.join("probe-of-page-cache");
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap_or_else(|err| panic!("create {}: {err}", path.display()));
    file.write_all(&vec![1_u8; PAGE_PROBE_LEN]).unwrap();
    file.sync_all().unwrap();
    let before = resident_pages(&path, 0, PAGE_PROBE_LEN);
    // SAFETY: `file` is open over the call, which reads only its scalar arguments.
    let result = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    // The call returns the error number and does not set `errno`.
    assert_eq!(
        result,
        0,
        "posix_fadvise(POSIX_FADV_DONTNEED) on {}: {}",
        path.display(),
        std::io::Error::from_raw_os_error(result)
    );
    let after = resident_pages(&path, 0, PAGE_PROBE_LEN);
    drop(file);
    std::fs::remove_file(&path).unwrap();
    (before, after)
}

/// What the page cache probe found, from the pages of its file that were in the page cache `before`
/// the eviction call and `after` it. No page before the call: the filesystem does not keep a synced
/// file in the page cache, so a test cannot see a page leave. A page after the call: the filesystem
/// keeps its pages. Each of the two is what is missing. `None`: pages were there, and all of them
/// left.
#[cfg(target_os = "linux")]
fn page_cache_lack(before: usize, after: usize) -> Option<String> {
    if before == 0 {
        return Some(format!(
            "the filesystem does not keep a synced file in the page cache (0 pages of a synced \
             file of {PAGE_PROBE_LEN} bytes were in it before POSIX_FADV_DONTNEED)"
        ));
    }
    if after == 0 {
        return None;
    }
    Some(format!(
        "the filesystem keeps its pages after POSIX_FADV_DONTNEED ({after} pages of a synced \
         file of {PAGE_PROBE_LEN} bytes stayed in the page cache)"
    ))
}

/// Whether the filesystem of `dir` cannot show a page that leaves the page cache at
/// `posix_fadvise(POSIX_FADV_DONTNEED)`. It keeps the pages of a file after the call (a tmpfs; an
/// overlayfs whose upper directory is on a tmpfs): `evict_range` and `evict_all` return `Ok` there
/// and drop nothing. Or it does not keep a synced file in the page cache at all. The probe decides
/// by what the filesystem does with a file of the probe's own (`pages_before_and_after_dontneed`,
/// `page_cache_lack`), not by the name of the filesystem. Where it is true, one `SKIPPED: ` line is
/// printed for `test`, which must return before it counts the pages; where `SPACE_TEST_DISK_TMPDIR`
/// is set and not empty, the test fails instead.
#[cfg(target_os = "linux")]
#[must_use = "return from the test when this returns true"]
pub(crate) fn pages_stay_in_the_page_cache(test: &str, dir: &Path) -> bool {
    let (before, after) = pages_before_and_after_dontneed(dir);
    lack_is_reported(test, dir, page_cache_lack(before, after).as_deref())
}

/// The check that counts skipped tests looks for the start of this line.
#[test]
fn a_skipped_line_starts_with_the_marker_and_names_the_test_the_filesystem_and_the_lack() {
    assert_eq!(
        skipped("a_test", "tmpfs", "no direct I/O"),
        "SKIPPED: a_test on tmpfs: no direct I/O"
    );
}

/// `/proc` is a filesystem of one known type wherever the tests run, and its type is not in
/// the table of names. `0x794c7630` is the number of `statfs` for an overlayfs.
#[cfg(target_os = "linux")]
#[test]
fn the_filesystem_type_is_read_with_statfs_and_a_type_of_the_table_has_its_name() {
    let proc = Path::new("/proc");
    assert_eq!(filesystem_magic(proc), i128::from(libc::PROC_SUPER_MAGIC));
    assert_eq!(filesystem_type(proc), "type 0x9fa0");
    assert_eq!(filesystem_name(i128::from(libc::TMPFS_MAGIC)), "tmpfs");
    assert_eq!(filesystem_name(0x794c_7630), "overlayfs");
    assert_eq!(
        skipped("a_test", &filesystem_name(0x794c_7630), "pages stay"),
        "SKIPPED: a_test on overlayfs: pages stay"
    );
    assert_eq!(
        filesystem_name(i128::from(libc::EXT4_SUPER_MAGIC)),
        "ext2/ext3/ext4"
    );
}

/// The page cache probe removes its file, on every filesystem. Two calls in one directory both
/// return: the probe makes its file with `create_new`, so the second call fails where the first
/// left the file. The directory is empty after the two, so a test finds no file of the probe. The
/// eviction call adds no page, so there are never more pages after it than before it. How many
/// there are depends on the filesystem, and this test does not check it.
#[cfg(target_os = "linux")]
#[test]
fn the_page_cache_probe_removes_its_file_and_a_directory_can_be_probed_again() {
    let dir = tempfile::tempdir().unwrap();
    for _ in 0..2 {
        let (before, after) = pages_before_and_after_dontneed(dir.path());
        assert!(
            after <= before,
            "{before} pages before the call, {after} after it"
        );
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

/// What the page cache probe decides from its two counts, with made counts, so every arm runs on
/// every filesystem. Pages that were there and all left are no lack. A page that stays is one, and
/// so is a file with no page before the call.
#[cfg(target_os = "linux")]
#[test]
fn the_page_cache_probe_finds_a_lack_where_pages_stay_or_none_is_there_before_the_call() {
    assert_eq!(page_cache_lack(64, 0), None);
    assert_eq!(
        page_cache_lack(64, 64).unwrap(),
        "the filesystem keeps its pages after POSIX_FADV_DONTNEED (64 pages of a synced file \
         of 262144 bytes stayed in the page cache)"
    );
    assert!(page_cache_lack(64, 1).is_some());
    assert_eq!(
        page_cache_lack(0, 0).unwrap(),
        "the filesystem does not keep a synced file in the page cache (0 pages of a synced \
         file of 262144 bytes were in it before POSIX_FADV_DONTNEED)"
    );
}

/// What the direct I/O probe decides from the result of its open, with made errors, so every arm
/// runs on every filesystem. An open that works is no lack, and `EINVAL` is one. Any other error is
/// not a lack of the filesystem: it fails the test, with a message that names the file and the
/// error.
#[test]
fn the_direct_io_probe_finds_a_lack_where_the_open_is_refused_with_einval() {
    let path = Path::new("/a/probe");
    assert_eq!(direct_io_lack(None, path), None);
    let refused = std::io::Error::from_raw_os_error(libc::EINVAL);
    assert_eq!(
        direct_io_lack(Some(&refused), path),
        Some("the open with O_DIRECT is refused")
    );

    let panic = std::panic::catch_unwind(|| {
        let denied = std::io::Error::from_raw_os_error(libc::EACCES);
        direct_io_lack(Some(&denied), Path::new("/a/probe"))
    })
    .expect_err("an error that is not EINVAL fails the test");
    let message = panic
        .downcast_ref::<String>()
        .expect("the panic carries its message");
    let denied = std::io::Error::from_raw_os_error(libc::EACCES);
    assert_eq!(*message, format!("open /a/probe with O_DIRECT: {denied}"));
}

/// Without the variable, or with an empty one, a probe skips; with a directory in it, the
/// probe fails the test, and the message names the test, the filesystem type, what is
/// missing and the variable.
#[test]
fn a_probe_skips_without_the_variable_of_the_disk_directory_and_fails_with_it() {
    let line = "SKIPPED: a_test on tmpfs: no direct I/O";
    assert_eq!(
        skip_or_fail(None, "a_test", "tmpfs", "no direct I/O").unwrap(),
        line
    );
    let empty = Some(OsStr::new(""));
    assert_eq!(
        skip_or_fail(empty, "a_test", "tmpfs", "no direct I/O").unwrap(),
        line
    );
    let disk = Some(OsStr::new("/mnt/disk"));
    assert_eq!(
        skip_or_fail(disk, "a_test", "tmpfs", "no direct I/O").unwrap_err(),
        "a_test on tmpfs: no direct I/O, and SPACE_TEST_DISK_TMPDIR is set to /mnt/disk, \
         which promises a directory on a disk: the test must not skip"
    );
}

/// Both probes end in `lack_is_reported`, which reads the variable of this process. The variable
/// belongs to the process, and the other tests run in this one, so the test starts its own test
/// binary again for this test alone, with the variable set. There a probe that found a lack fails
/// the test: it panics with the message. The parent fails when the child fails or does not run the
/// test.
#[test]
fn a_probe_that_finds_a_lack_fails_the_test_where_the_disk_directory_is_set() {
    if !pplx_space_test_env::enter_test_process(&[(DISK_TMPDIR, Some(OsStr::new("/mnt/disk")))]) {
        return;
    }
    let dir = Path::new("/");
    let panic = std::panic::catch_unwind(|| lack_is_reported("a_test", dir, Some("no direct I/O")))
        .expect_err("the probe fails the test where the variable is set");
    let message = panic
        .downcast_ref::<String>()
        .expect("the panic carries its message");
    assert_eq!(
        *message,
        format!(
            "a_test on {}: no direct I/O, and SPACE_TEST_DISK_TMPDIR is set to /mnt/disk, which \
             promises a directory on a disk: the test must not skip",
            filesystem_type(dir)
        )
    );
}

/// In a child without the variable a probe that found a lack prints its line, does not fail the
/// test and is true; a probe that found none is false. The line goes to the output of the child,
/// which the parent shows only for a child that fails, so it is not a `SKIPPED: ` line of the run.
#[test]
fn a_probe_that_finds_a_lack_skips_where_the_disk_directory_is_not_set() {
    if !pplx_space_test_env::enter_test_process(&[(DISK_TMPDIR, None)]) {
        return;
    }
    assert_eq!(std::env::var_os(DISK_TMPDIR), None);
    let dir = Path::new("/");
    assert!(lack_is_reported("a_test", dir, Some("no direct I/O")));
    assert!(!lack_is_reported("a_test", dir, None));
}

/// What the probe does with a reported alignment, with made answers, so every arm runs on every
/// disk. 512 or less, or no answer, is no refusal and opens nothing. Above 512, for memory or for
/// offsets, the open must be refused by name; here the answer is given to `open_asking`. Those
/// opens have the flag of direct I/O, so where the filesystem refuses the flag, the test ends
/// before them as the direct I/O probe does.
#[test]
fn a_reported_alignment_above_512_is_checked_as_a_refusal_by_name() {
    let dir = tempfile::tempdir().unwrap();
    for reported in [None, Some((4, 512)), Some((512, 512))] {
        assert!(!refusal_by_name_is_checked(
            "a_test",
            dir.path(),
            reported,
            |_| panic!("nothing is opened"),
        ));
    }
    // A platform without the flag sets direct I/O after the open, so the open refuses nothing.
    let Some(flag) = sys::direct_io_open_flag() else {
        return;
    };
    let disk = pplx_space_test_env::disk_tempdir().unwrap();
    // Not `direct_io_is_refused`, which is also true on a disk that needs more than 512 bytes:
    // the cases below run there too.
    let path = disk.path().join("probe-of-direct-io");
    let opened = OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(flag)
        .open(&path);
    if lack_is_reported(
        "a_reported_alignment_above_512_is_checked_as_a_refusal_by_name",
        disk.path(),
        direct_io_lack(opened.as_ref().err(), &path),
    ) {
        return;
    }
    for reported in [(4096, 4096), (4, 4096), (4096, 512)] {
        assert!(refusal_by_name_is_checked(
            "a_test",
            disk.path(),
            Some(reported),
            |path| {
                LocalFile::builder()
                    .direct_io(true)
                    .truncate(true)
                    .open_asking(path, |_| Some(reported))
            },
        ));
    }
}
