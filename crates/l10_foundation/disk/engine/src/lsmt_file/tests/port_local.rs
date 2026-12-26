//! Tests of `LocalFile` on Linux beyond the upstream ones, which are in
//! `backend/local/tests.rs`: how the builder opens the file, the kind of each error, reads
//! that stop at the end of the file, and the calls for which the source has no test:
//! `seek_data`, `seek_hole`, `discard`, `preallocate`, `start_writeback`, `evict_range` and
//! `evict_all`.
//!
//! The tests of direct I/O and of the page cache take their directory from
//! `pplx_space_test_env::disk_tempdir`, and they call a probe of `super::probe` first, for the two
//! things that the tests ask a probe for: where the filesystem refuses the open with `O_DIRECT` (a
//! tmpfs before Linux 6.6), or keeps its pages after the eviction call (a tmpfs; an overlayfs whose
//! upper directory is on a tmpfs), the test prints one `SKIPPED: ` line and returns before the
//! assertions that need it. So no test fails on such a filesystem for what the filesystem lacks.
//! Where `SPACE_TEST_DISK_TMPDIR` is set and not empty, a probe that finds the thing missing does
//! not skip: it fails the test. A test of holes or of `fallocate` has no probe: a tmpfs, ext4, xfs
//! and btrfs have both, and on a filesystem that refuses one the test fails with a message that
//! names the call.

use crate::lsmt_file::backend::local::{
    LocalFile, LocalFileBuilder, check_direct_io_alignment, read_in_units,
};
use crate::lsmt_file::error::{FileError, FileErrorKind};
use crate::lsmt_file::io::virtual_file::{BlockingRead, VirtualFile};
use crate::lsmt_file::sys;
use crate::lsmt_file::tests::probe::{
    direct_io_is_refused, filesystem_type, pages_stay_in_the_page_cache, resident_pages,
};
use bytes::Bytes;
use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use pplx_space_test_env::{disk_tempdir, enter_test_process};
use std::error::Error;
use std::fs;
use std::future::Future;
use std::io::{self, PipeReader, PipeWriter};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

/// A size that is a multiple of the block size of every filesystem the tests run on.
const CHUNK: u64 = 64 * 1024;
const SECTOR: usize = 512;
const PAST_OFFSET_TYPE: u64 = i64::MAX as u64 + 1;
const DIGITS: &[u8] = b"0123456789";
/// Set for the child process of the test of the default mode: the file for what it saw.
const MODE_SEEN: &str = "SPACE_DISK_ENGINE_TEST_MODE_SEEN";

fn tempdir() -> TempDir {
    tempfile::tempdir().unwrap()
}

/// `len` bytes that differ from their neighbours and are not zero.
fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 + 1).collect()
}

/// The permission mask of this process, as the kernel reports it.
fn umask() -> u32 {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let mask = status
        .lines()
        .find_map(|line| line.strip_prefix("Umask:"))
        .expect("/proc/self/status has a line Umask");
    u32::from_str_radix(mask.trim(), 8).unwrap()
}

fn mode_of(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o7777
}

/// The open flags of each descriptor of this process that names `path`.
fn open_flags_of(path: &Path) -> Vec<i32> {
    let path = path.canonicalize().unwrap();
    let mut flags = Vec::new();
    for entry in fs::read_dir("/proc/self/fd").unwrap() {
        let entry = entry.unwrap();
        // A descriptor of another test thread can be closed between the two reads.
        if fs::read_link(entry.path()).ok().as_deref() != Some(path.as_path()) {
            continue;
        }
        let name = entry.file_name().into_string().unwrap();
        let info = fs::read_to_string(format!("/proc/self/fdinfo/{name}")).unwrap();
        let line = info
            .lines()
            .find_map(|line| line.strip_prefix("flags:"))
            .expect("fdinfo has a line flags");
        flags.push(i32::from_str_radix(line.trim(), 8).unwrap());
    }
    flags
}

/// The open flags of the descriptor of `file`.
fn open_flags_of_descriptor(file: &fs::File) -> i32 {
    let info = fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd())).unwrap();
    let line = info
        .lines()
        .find_map(|line| line.strip_prefix("flags:"))
        .expect("fdinfo has a line flags");
    i32::from_str_radix(line.trim(), 8).unwrap()
}

/// A file opened for direct I/O, in a directory whose filesystem takes the open: the test
/// calls `direct_io_is_refused` first.
fn open_direct(path: &Path) -> LocalFile {
    LocalFile::builder()
        .direct_io(true)
        .open(path)
        .unwrap_or_else(|err| panic!("open {} for direct I/O: {err}", path.display()))
}

/// A `LocalFile` on the read end of a pipe, a descriptor that takes no offset. The two ends
/// keep the pipe open.
fn pipe_file() -> (LocalFile, PipeReader, PipeWriter) {
    let (reader, writer) = io::pipe().unwrap();
    let file = LocalFile::builder()
        .write(false)
        .create(false)
        .open(format!("/proc/self/fd/{}", reader.as_raw_fd()))
        .unwrap();
    (file, reader, writer)
}

fn os(errno: Errno) -> FileErrorKind {
    FileErrorKind::Os(errno as i32)
}

/// The kind, the text and the text of the cause of an error with a message in front of it.
fn assert_context(err: &FileError, kind: FileErrorKind, text: &str, cause: &str) {
    assert_eq!(err.kind(), kind, "{err}");
    assert_eq!(err.to_string(), text);
    assert_eq!(format!("{err:#}"), text);
    assert_eq!(
        err.source().map(ToString::to_string).as_deref(),
        Some(cause)
    );
}

/// Without an option the builder opens for reading and writing, creates the file with the
/// mode `0o644`, and keeps the bytes of a file that is there. `Default` is the same builder.
#[tokio::test]
async fn the_builder_defaults_read_write_create_and_keep_the_bytes() {
    let dir = tempdir();
    let path = dir.path().join("defaults.bin");

    let file = LocalFile::builder().open(&path).unwrap();
    assert_eq!(mode_of(&path), 0o644 & !umask());
    assert_eq!(file.write_at(0, DIGITS).await.unwrap(), 10);
    drop(file);

    let file = LocalFileBuilder::default().open(&path).unwrap();
    assert_eq!(file.size().await.unwrap(), 10);
    assert_eq!(file.read_at(0, 10).await.unwrap().as_ref(), DIGITS);
    assert_eq!(file.write_at(10, b"ab").await.unwrap(), 2);
    assert_eq!(fs::read(&path).unwrap(), b"0123456789ab");
}

/// The default mode is `0o644` and no other mode that a usual umask turns into the same
/// number, such as `0o666` at a umask of `0o022`. The umask belongs to the process, and the
/// other tests run in this one, so the test starts its own test binary again for this test
/// alone, and that child sets its umask to 0 before it creates the file. The parent fails
/// when the child fails or does not run the test, and it reads what the child saw.
#[test]
fn a_new_file_has_the_mode_0o644_where_the_umask_takes_no_bit() {
    let dir = tempdir();
    let seen = dir.path().join("seen");
    if !enter_test_process(&[(MODE_SEEN, Some(seen.as_os_str()))]) {
        assert_eq!(
            fs::read_to_string(&seen).unwrap(),
            "mode 644 at umask 0",
            "the child process writes what it saw after its assertion"
        );
        return;
    }

    // SAFETY: `umask` only swaps the file mode mask of this process, which runs this test
    // and no other.
    unsafe { libc::umask(0) };
    assert_eq!(umask(), 0);
    let path = dir.path().join("default-mode.bin");
    LocalFile::builder().open(&path).unwrap();
    let mode = mode_of(&path);
    assert_eq!(mode, 0o644, "{mode:o}");
    let seen = std::env::var_os(MODE_SEEN).expect("the parent names the file of the child");
    fs::write(seen, format!("mode {mode:o} at umask {:o}", umask())).unwrap();
}

#[tokio::test]
async fn each_builder_option_changes_how_the_file_is_opened() {
    let dir = tempdir();
    let path = dir.path().join("options.bin");
    fs::write(&path, DIGITS).unwrap();

    let no_read = LocalFile::builder().read(false).open(&path).unwrap();
    assert_eq!(no_read.write_at(0, b"a").await.unwrap(), 1);
    let err = no_read.read_at(0, 1).await.unwrap_err();
    assert_eq!(err.kind(), os(Errno::EBADF), "{err}");

    let no_write = LocalFile::builder()
        .write(false)
        .create(false)
        .open(&path)
        .unwrap();
    assert_eq!(no_write.read_at(0, 2).await.unwrap().as_ref(), b"a1");
    let err = no_write.write_at(0, b"b").await.unwrap_err();
    assert_eq!(
        err.kind(),
        FileErrorKind::Io(std::io::ErrorKind::PermissionDenied),
        "{err}"
    );
    assert!(
        err.to_string().starts_with("LocalFile write_at refused: "),
        "{err}"
    );
    // `create` is true by default, and no file is created without write access: the open
    // fails also for a file that is there.
    LocalFile::builder().write(false).open(&path).unwrap_err();

    let missing = dir.path().join("missing.bin");
    let err = LocalFile::builder()
        .create(false)
        .open(&missing)
        .unwrap_err();
    assert_eq!(err.kind(), os(Errno::ENOENT), "{err}");
    assert!(!missing.exists());

    let truncated = LocalFile::builder().truncate(true).open(&path).unwrap();
    assert_eq!(truncated.size().await.unwrap(), 0);

    let private = dir.path().join("private.bin");
    LocalFile::builder().mode(0o600).open(&private).unwrap();
    assert_eq!(mode_of(&private), 0o600 & !umask());
}

/// `direct_io(true)` sets `O_DIRECT` on the descriptor, and without it the flag is not set.
#[test]
fn direct_io_opens_the_file_with_the_direct_flag() {
    let dir = disk_tempdir().unwrap();

    let buffered = dir.path().join("buffered.bin");
    let _buffered_file = LocalFile::builder().open(&buffered).unwrap();
    let flags = open_flags_of(&buffered);
    assert_eq!(flags.len(), 1, "{flags:?}");
    assert!(flags.iter().all(|flags| flags & libc::O_DIRECT == 0));

    if direct_io_is_refused("direct_io_opens_the_file_with_the_direct_flag", dir.path()) {
        return;
    }
    let direct = dir.path().join("direct.bin");
    let _direct_file = open_direct(&direct);
    let flags = open_flags_of(&direct);
    assert_eq!(flags.len(), 1, "{flags:?}");
    assert!(flags.iter().all(|flags| flags & libc::O_DIRECT != 0));
}

/// `open` asks the file that it has opened for its alignment, and an open that is refused for
/// the answer keeps the bytes, with `truncate` too.
#[test]
fn a_direct_open_asks_the_opened_file_and_a_refusal_keeps_its_bytes() {
    let dir = disk_tempdir().unwrap();
    if direct_io_is_refused(
        "a_direct_open_asks_the_opened_file_and_a_refusal_keeps_its_bytes",
        dir.path(),
    ) {
        return;
    }
    let path = dir.path().join("layer.bin");
    fs::write(&path, DIGITS).unwrap();
    let mut asked = None;
    let refused = LocalFile::builder()
        .direct_io(true)
        .truncate(true)
        .open_asking(&path, |file| {
            // The one descriptor of the file, with the flag: not a second open of the path.
            assert_eq!(open_flags_of(&path), [open_flags_of_descriptor(file)]);
            assert!(open_flags_of_descriptor(file) & libc::O_DIRECT != 0);
            asked = Some(file.metadata().unwrap().ino());
            Some((4096, 4096))
        })
        .unwrap_err();
    assert_eq!(asked, Some(fs::metadata(&path).unwrap().ino()));
    assert!(
        refused
            .to_string()
            .contains("needs an alignment of 4096 bytes for memory"),
        "{refused}"
    );
    assert_eq!(fs::read(&path).unwrap(), DIGITS);
}

/// `truncate(true)` empties a file that has bytes, buffered and with direct I/O, and
/// without it the open keeps the bytes in both modes.
#[test]
fn an_open_with_truncate_empties_a_file_that_has_bytes_buffered_and_with_direct_io() {
    let dir = disk_tempdir().unwrap();

    let buffered = dir.path().join("buffered.bin");
    fs::write(&buffered, DIGITS).unwrap();
    drop(LocalFile::builder().open(&buffered).unwrap());
    assert_eq!(fs::read(&buffered).unwrap(), DIGITS);
    let _buffered_file = LocalFile::builder().truncate(true).open(&buffered).unwrap();
    assert_eq!(fs::metadata(&buffered).unwrap().len(), 0);

    if direct_io_is_refused(
        "an_open_with_truncate_empties_a_file_that_has_bytes_buffered_and_with_direct_io",
        dir.path(),
    ) {
        return;
    }
    let direct = dir.path().join("direct.bin");
    fs::write(&direct, DIGITS).unwrap();
    drop(open_direct(&direct));
    assert_eq!(fs::read(&direct).unwrap(), DIGITS);
    let _direct_file = LocalFile::builder()
        .truncate(true)
        .direct_io(true)
        .open(&direct)
        .unwrap();
    assert_eq!(fs::metadata(&direct).unwrap().len(), 0);
    let flags = open_flags_of(&direct);
    assert_eq!(flags.len(), 1, "{flags:?}");
    assert!(flags.iter().all(|flags| flags & libc::O_DIRECT != 0));
}

/// An open with `truncate(true)` and `direct_io(true)` of a path that cannot be opened
/// returns the error of the open call and makes no file.
#[test]
fn a_failed_open_with_truncate_and_direct_io_returns_the_error_and_makes_no_file() {
    let dir = tempdir();
    let missing_dir = dir.path().join("missing");
    let path = missing_dir.join("file.bin");

    let err = LocalFile::builder()
        .truncate(true)
        .direct_io(true)
        .open(&path)
        .unwrap_err();
    assert_eq!(err.kind(), os(Errno::ENOENT), "{err}");
    assert!(!missing_dir.exists());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn new_creates_and_truncates_and_open_ro_and_open_rw_do_not_truncate() {
    let dir = tempdir();
    let path = dir.path().join("new.bin");
    let missing = dir.path().join("missing.bin");

    let file = LocalFile::new(&path).unwrap();
    file.write_at(0, DIGITS).await.unwrap();
    drop(file);
    let file = LocalFile::new(&path).unwrap();
    assert_eq!(file.size().await.unwrap(), 0);
    file.write_at(0, DIGITS).await.unwrap();
    drop(file);

    let err = LocalFile::open_ro(&missing).unwrap_err();
    assert_eq!(err.kind(), os(Errno::ENOENT), "{err}");
    assert!(!missing.exists());
    let read_only = LocalFile::open_ro(&path).unwrap();
    assert_eq!(read_only.read_at(0, 10).await.unwrap().as_ref(), DIGITS);
    let err = read_only.write_at(0, b"a").await.unwrap_err();
    assert_eq!(
        err.kind(),
        FileErrorKind::Io(std::io::ErrorKind::PermissionDenied),
        "{err}"
    );
    assert!(
        err.to_string().starts_with("LocalFile write_at refused: "),
        "{err}"
    );
    let err = read_only
        .write_bytes_at(0, Bytes::from_static(b"a"))
        .await
        .unwrap_err();
    assert_eq!(
        err.kind(),
        FileErrorKind::Io(std::io::ErrorKind::PermissionDenied),
        "{err}"
    );
    assert!(
        err.to_string()
            .starts_with("LocalFile write_bytes_at refused: "),
        "{err}"
    );

    let err = LocalFile::open_rw(&missing, false).unwrap_err();
    assert_eq!(err.kind(), os(Errno::ENOENT), "{err}");
    assert!(!missing.exists());
    let read_write = LocalFile::open_rw(&path, false).unwrap();
    assert_eq!(read_write.size().await.unwrap(), 10);
    read_write.write_at(10, b"ab").await.unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"0123456789ab");

    let created = LocalFile::open_rw(&missing, true).unwrap();
    assert_eq!(created.size().await.unwrap(), 0);
    let kept = LocalFile::open_rw(&path, true).unwrap();
    assert_eq!(kept.size().await.unwrap(), 12);
}

#[test]
fn path_and_debug_name_the_path() {
    let dir = tempdir();
    let path = dir.path().join("named.bin");
    let file = LocalFile::new(&path).unwrap();
    assert_eq!(file.path(), path);
    assert_eq!(
        format!("{file:?}"),
        format!("LocalFile {{ path: {path:?}, .. }}")
    );
}

/// Behind the trait object the file is still a `LocalFile`, and it has a synchronous read
/// that needs no runtime: it fills the buffer up to the end of the file.
#[test]
fn as_any_gives_the_local_file_and_into_blocking_read_reads_it() {
    let dir = tempdir();
    let path = dir.path().join("blocking.bin");
    fs::write(&path, DIGITS).unwrap();
    let file: Arc<dyn VirtualFile> = Arc::new(LocalFile::open_ro(&path).unwrap());

    let local = file
        .as_any()
        .and_then(|any| any.downcast_ref::<LocalFile>())
        .expect("as_any gives the LocalFile");
    assert_eq!(local.path(), path);

    let blocking = file
        .into_blocking_read()
        .expect("a local file has a synchronous read");
    let mut dst = [0_u8; 4];
    assert_eq!(blocking.read_at_into_sync(3, &mut dst).unwrap(), 4);
    assert_eq!(&dst, b"3456");
    let mut dst = [0xFF_u8; 8];
    assert_eq!(blocking.read_at_into_sync(6, &mut dst).unwrap(), 4);
    assert_eq!(&dst, b"6789\xFF\xFF\xFF\xFF");
    assert_eq!(blocking.read_at_into_sync(10, &mut dst).unwrap(), 0);
    assert_eq!(blocking.read_at_into_sync(0, &mut []).unwrap(), 0);
}

#[tokio::test]
async fn a_buffered_read_stops_at_the_end_of_the_file() {
    let dir = tempdir();
    let path = dir.path().join("buffered.bin");
    let data = pattern(1000);
    fs::write(&path, &data).unwrap();
    let file = LocalFile::open_ro(&path).unwrap();

    assert_eq!(file.read_at(0, 1000).await.unwrap().as_ref(), &data[..]);
    assert_eq!(file.read_at(900, 500).await.unwrap().as_ref(), &data[900..]);
    assert!(file.read_at(1000, 10).await.unwrap().is_empty());
    assert!(file.read_at(5000, 10).await.unwrap().is_empty());
    assert!(file.read_at(0, 0).await.unwrap().is_empty());

    let mut dst = [0_u8; 500];
    assert_eq!(file.read_at_into(900, &mut dst).await.unwrap(), 100);
    assert_eq!(&dst[..100], &data[900..]);
    assert_eq!(&dst[100..], &[0_u8; 400]);
    assert_eq!(file.read_at_into(0, &mut []).await.unwrap(), 0);
}

/// A direct read takes an offset and a length that are not multiples of the sector, and it
/// stops at the end of a file whose size is not a multiple either.
#[tokio::test]
async fn a_direct_read_takes_any_range_and_stops_at_the_end_of_the_file() {
    let dir = disk_tempdir().unwrap();
    let test = "a_direct_read_takes_any_range_and_stops_at_the_end_of_the_file";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let path = dir.path().join("direct-read.bin");
    let size = 3 * SECTOR + 100;
    let data = pattern(size);
    fs::write(&path, &data).unwrap();
    let file = open_direct(&path);
    assert_eq!(file.size().await.unwrap(), size as u64);

    assert_eq!(
        file.read_at(0, SECTOR).await.unwrap().as_ref(),
        &data[..512]
    );
    assert_eq!(
        file.read_at(100, 1000).await.unwrap().as_ref(),
        &data[100..1100]
    );
    assert_eq!(
        file.read_at(511, 2).await.unwrap().as_ref(),
        &data[511..513]
    );
    assert_eq!(
        file.read_at(1536, 100).await.unwrap().as_ref(),
        &data[1536..]
    );
    assert_eq!(
        file.read_at(1500, 1000).await.unwrap().as_ref(),
        &data[1500..]
    );
    assert!(file.read_at(size as u64, 10).await.unwrap().is_empty());
    assert!(file.read_at(4096, 10).await.unwrap().is_empty());
    assert!(file.read_at(1, 0).await.unwrap().is_empty());

    let mut dst = [0_u8; 1000];
    assert_eq!(file.read_at_into(100, &mut dst).await.unwrap(), 1000);
    assert_eq!(&dst[..], &data[100..1100]);
    let mut dst = [0xFF_u8; 1000];
    assert_eq!(file.read_at_into(1500, &mut dst).await.unwrap(), 136);
    assert_eq!(&dst[..136], &data[1500..]);
    assert_eq!(&dst[136..], &[0xFF_u8; 864]);
    assert_eq!(file.read_at_into(1, &mut []).await.unwrap(), 0);

    let mut dst = [0_u8; 7];
    assert_eq!(file.read_at_into_sync(1630, &mut dst).unwrap(), 6);
    assert_eq!(&dst[..6], &data[1630..]);
}

/// A direct read at the size of a file that ends on a sector is empty and not an error:
/// there is no sector to read.
#[tokio::test]
async fn a_direct_read_at_the_size_of_a_file_of_whole_sectors_is_empty() {
    let dir = disk_tempdir().unwrap();
    let test = "a_direct_read_at_the_size_of_a_file_of_whole_sectors_is_empty";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let path = dir.path().join("whole-sectors.bin");
    let data = pattern(2 * SECTOR);
    fs::write(&path, &data).unwrap();
    let file = open_direct(&path);

    assert!(file.read_at(1024, SECTOR).await.unwrap().is_empty());
    assert!(file.read_at(1024, 1).await.unwrap().is_empty());
    let mut dst = [0xFF_u8; SECTOR];
    assert_eq!(file.read_at_into(1024, &mut dst).await.unwrap(), 0);
    assert_eq!(dst, [0xFF_u8; SECTOR]);
    assert_eq!(
        file.read_at(512, SECTOR).await.unwrap().as_ref(),
        &data[512..]
    );
}

/// A direct read is cut at the end of the file before its buffer is made: a length far past
/// the end returns the bytes to the end and does not ask for a buffer of that length.
#[tokio::test]
async fn a_direct_read_with_a_length_far_past_the_end_returns_the_bytes_to_the_end() {
    let dir = disk_tempdir().unwrap();
    let test = "a_direct_read_with_a_length_far_past_the_end_returns_the_bytes_to_the_end";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let path = dir.path().join("small.bin");
    let data = pattern(2 * SECTOR + 100);
    fs::write(&path, &data).unwrap();
    let file = open_direct(&path);

    assert_eq!(file.read_at(0, 1 << 60).await.unwrap().as_ref(), &data[..]);
    assert_eq!(
        file.read_at(700, 1 << 60).await.unwrap().as_ref(),
        &data[700..]
    );
}

/// The test-only count of `write_calls`: one for each write that reaches the file, none for
/// an empty one.
#[tokio::test]
async fn each_write_counts_once_and_an_empty_write_does_not() {
    let dir = tempdir();
    let path = dir.path().join("counted.bin");
    let file = LocalFile::new(&path).unwrap();
    assert_eq!(file.write_calls(), 0);

    assert_eq!(file.write_at(7, &[]).await.unwrap(), 0);
    assert_eq!(file.write_bytes_at(7, Bytes::new()).await.unwrap(), 0);
    assert_eq!(file.write_calls(), 0);
    assert_eq!(file.size().await.unwrap(), 0);

    assert_eq!(file.write_at(0, b"abc").await.unwrap(), 3);
    assert_eq!(file.write_calls(), 1);
    let written = file.write_bytes_at(3, Bytes::from_static(b"de")).await;
    assert_eq!(written.unwrap(), 2);
    assert_eq!(file.write_calls(), 2);
    assert_eq!(fs::read(&path).unwrap(), b"abcde");
}

/// A direct write names the offset or the length that is not a multiple of the sector, and
/// the refused write does not reach the file. An empty write is taken at any offset.
#[tokio::test]
async fn a_direct_write_names_the_offset_or_the_length_that_is_not_aligned() {
    let dir = disk_tempdir().unwrap();
    let test = "a_direct_write_names_the_offset_or_the_length_that_is_not_aligned";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let path = dir.path().join("direct-write.bin");
    let file = open_direct(&path);

    let err = file.write_at(1, &[0_u8; SECTOR]).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "write_at_sync: offset 1 is not aligned to 512"
    );
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(err.source().is_none());

    let err = file.write_at(0, &[0_u8; 100]).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "write_at_sync: buf len 100 is not aligned to 512"
    );
    assert_eq!(err.kind(), FileErrorKind::Other);

    let sector = Bytes::from(vec![0_u8; SECTOR]);
    let err = file.write_bytes_at(513, sector).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "write_at_sync: offset 513 is not aligned to 512"
    );

    assert_eq!(file.write_at(1, &[]).await.unwrap(), 0);
    assert_eq!(file.write_calls(), 0);
    assert_eq!(file.size().await.unwrap(), 0);

    let data = pattern(2 * SECTOR);
    assert_eq!(file.write_at(512, &data).await.unwrap(), 1024);
    assert_eq!(file.write_calls(), 1);
    assert_eq!(fs::read(&path).unwrap()[512..], data[..]);
}

/// The offset of a direct write must be a multiple of the whole sector: half a sector is
/// refused, with a buffer of one sector, and the write does not reach the file.
#[tokio::test]
async fn a_direct_write_at_half_a_sector_is_refused() {
    let dir = disk_tempdir().unwrap();
    let test = "a_direct_write_at_half_a_sector_is_refused";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let path = dir.path().join("half-sector.bin");
    let file = open_direct(&path);

    let err = file.write_at(256, &[0x5A_u8; SECTOR]).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "write_at_sync: offset 256 is not aligned to 512"
    );
    assert_eq!(err.kind(), FileErrorKind::Other);
    let sector = Bytes::from(vec![0x5A_u8; SECTOR]);
    let err = file.write_bytes_at(256, sector).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "write_at_sync: offset 256 is not aligned to 512"
    );
    assert_eq!(file.write_calls(), 0);
    assert_eq!(file.size().await.unwrap(), 0);
}

#[tokio::test]
async fn size_follows_truncate_and_truncate_needs_a_file_open_for_writing() {
    let dir = tempdir();
    let path = dir.path().join("sized.bin");
    let file = LocalFile::new(&path).unwrap();
    assert_eq!(file.size().await.unwrap(), 0);
    file.write_at(0, &pattern(100)).await.unwrap();
    assert_eq!(file.size().await.unwrap(), 100);

    file.truncate(4096).await.unwrap();
    assert_eq!(file.size().await.unwrap(), 4096);
    assert_eq!(
        file.read_at(100, 4096).await.unwrap().as_ref(),
        &[0_u8; 3996]
    );

    file.truncate(10).await.unwrap();
    assert_eq!(file.size().await.unwrap(), 10);
    assert_eq!(
        file.read_at(0, 100).await.unwrap().as_ref(),
        &pattern(10)[..]
    );
    assert_eq!(fs::metadata(&path).unwrap().len(), 10);

    let read_only = LocalFile::open_ro(&path).unwrap();
    let err = read_only.truncate(0).await.unwrap_err();
    assert_eq!(
        err.kind(),
        FileErrorKind::Io(std::io::ErrorKind::PermissionDenied),
        "{err}"
    );
    assert!(
        err.to_string().starts_with("LocalFile truncate refused: "),
        "{err}"
    );
    assert_eq!(read_only.size().await.unwrap(), 10);
    read_only.sync().await.unwrap();
}

/// A file of 16 chunks with data in the fifth chunk only.
#[tokio::test]
async fn seek_data_and_seek_hole_find_the_data_of_a_sparse_file() {
    let dir = tempdir();
    let path = dir.path().join("sparse.bin");
    let file = LocalFile::new(&path).unwrap();
    file.truncate(16 * CHUNK).await.unwrap();
    file.write_at(4 * CHUNK, &pattern(CHUNK as usize))
        .await
        .unwrap();

    assert_eq!(
        file.seek_data(0).await.unwrap(),
        Some(4 * CHUNK),
        "the filesystem of {} ({}) must report the holes of a file",
        dir.path().display(),
        filesystem_type(dir.path())
    );
    assert_eq!(file.seek_hole(0).await.unwrap(), Some(0));
    assert_eq!(
        file.seek_data(4 * CHUNK + 5).await.unwrap(),
        Some(4 * CHUNK + 5)
    );
    assert_eq!(file.seek_hole(4 * CHUNK).await.unwrap(), Some(5 * CHUNK));
    assert_eq!(file.seek_hole(5 * CHUNK).await.unwrap(), Some(5 * CHUNK));

    // No data from the offset on, and an offset at or past the end of the file.
    assert_eq!(file.seek_data(5 * CHUNK).await.unwrap(), None);
    assert_eq!(file.seek_data(16 * CHUNK).await.unwrap(), None);
    assert_eq!(file.seek_hole(16 * CHUNK).await.unwrap(), None);
    assert_eq!(file.seek_data(17 * CHUNK).await.unwrap(), None);
    assert_eq!(file.seek_hole(17 * CHUNK).await.unwrap(), None);
}

#[tokio::test]
async fn seek_data_and_seek_hole_refuse_an_offset_past_the_offset_type_and_report_an_errno() {
    let dir = tempdir();
    let file = LocalFile::new(dir.path().join("seek.bin")).unwrap();
    let text = "offset 9223372036854775808 does not fit in off_t";
    let cause = i64::try_from(PAST_OFFSET_TYPE).unwrap_err().to_string();
    let err = file.seek_data(PAST_OFFSET_TYPE).await.unwrap_err();
    assert_context(&err, FileErrorKind::Other, text, &cause);
    let err = file.seek_hole(PAST_OFFSET_TYPE).await.unwrap_err();
    assert_context(&err, FileErrorKind::Other, text, &cause);

    let (pipe, _reader, _writer) = pipe_file();
    let err = pipe.seek_data(0).await.unwrap_err();
    assert_eq!(err.kind(), os(Errno::ESPIPE), "{err}");
    assert_eq!(err.to_string(), Errno::ESPIPE.to_string());
    let err = pipe.seek_hole(0).await.unwrap_err();
    assert_eq!(err.kind(), os(Errno::ESPIPE), "{err}");
}

/// Awaits `call` while the only thread of the blocking pool is held by a task that ends
/// when another task of the runtime runs. A call that waits for the pool gives that task
/// its turn; a call that makes its system call on the thread of the runtime ends first.
async fn assert_another_task_runs_while_it_waits<F: Future>(call: F) -> F::Output {
    let (release, released) = std::sync::mpsc::channel::<()>();
    drop(tokio::task::spawn_blocking(move || released.recv().is_ok()));
    let other = tokio::spawn(async move { release.send(()).unwrap() });
    let answer = call.await;
    assert!(
        other.is_finished(),
        "the call ended before the other task ran"
    );
    answer
}

#[test]
fn seek_data_and_seek_hole_wait_on_the_blocking_pool() {
    let dir = tempdir();
    let path = dir.path().join("seek-on-the-pool.bin");
    fs::write(&path, pattern(4096)).unwrap();
    let file = LocalFile::open_ro(&path).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let data = assert_another_task_runs_while_it_waits(file.seek_data(0)).await;
        assert_eq!(data.unwrap(), Some(0));
        let hole = assert_another_task_runs_while_it_waits(file.seek_hole(0)).await;
        assert_eq!(hole.unwrap(), Some(4096));
    });
}

/// `truncate` without `write` is refused before the open call, with or without `create` and
/// direct I/O: a file that is there keeps its bytes, and a path without a file gets none.
#[test]
fn truncate_without_write_access_is_refused_before_the_open() {
    let dir = tempdir();
    let path = dir.path().join("kept.bin");
    fs::write(&path, DIGITS).unwrap();
    let missing = dir.path().join("missing.bin");
    for (create, direct_io) in [(false, false), (false, true), (true, false), (true, true)] {
        for path in [&path, &missing] {
            let err = LocalFile::builder()
                .write(false)
                .truncate(true)
                .create(create)
                .direct_io(direct_io)
                .open(path)
                .unwrap_err();
            let text = format!("open {}", path.display());
            assert_context(
                &err,
                FileErrorKind::Io(io::ErrorKind::InvalidInput),
                &text,
                "truncate needs write access",
            );
        }
    }
    assert_eq!(fs::read(&path).unwrap(), DIGITS);
    assert!(!missing.exists());
}

/// A discard in the middle of a file of 16 chunks gives the blocks of the range back, keeps
/// the size and the bytes around it, and leaves a hole. On Linux the range then reads as
/// zeros.
#[tokio::test]
async fn discard_releases_the_blocks_of_the_range_and_keeps_the_size() {
    let dir = tempdir();
    let path = dir.path().join("discard.bin");
    let file = LocalFile::new(&path).unwrap();
    let data = pattern(16 * CHUNK as usize);
    file.write_at(0, &data).await.unwrap();
    file.sync().await.unwrap();
    let before = fs::metadata(&path).unwrap().blocks();
    assert!(before >= 16 * CHUNK / 512, "{before} blocks");

    let filesystem = filesystem_type(dir.path());
    file.discard(4 * CHUNK, 8 * CHUNK)
        .await
        .unwrap_or_else(|err| panic!("{filesystem} must be able to punch a hole: {err}"));

    let after = fs::metadata(&path).unwrap().blocks();
    assert!(
        after <= before - 8 * CHUNK / 512,
        "{filesystem} must release the blocks of a hole: {before} -> {after} blocks"
    );
    assert_eq!(file.size().await.unwrap(), 16 * CHUNK);
    assert_eq!(file.seek_hole(0).await.unwrap(), Some(4 * CHUNK));
    assert_eq!(file.seek_data(4 * CHUNK).await.unwrap(), Some(12 * CHUNK));

    let chunk = CHUNK as usize;
    let read = file.read_at(0, 16 * chunk).await.unwrap();
    assert_eq!(read.len(), 16 * chunk);
    assert_eq!(&read[..4 * chunk], &data[..4 * chunk]);
    assert!(read[4 * chunk..12 * chunk].iter().all(|byte| *byte == 0));
    assert_eq!(&read[12 * chunk..], &data[12 * chunk..]);
}

/// A discard of no bytes makes no call. A file that was not opened for writing refuses a
/// discard of any length. A discard that fails names its range, and its kind is that of the
/// error number.
#[tokio::test]
async fn an_empty_discard_does_nothing_and_a_failed_discard_names_its_range() {
    let dir = tempdir();
    let path = dir.path().join("kept.bin");
    fs::write(&path, pattern(8192)).unwrap();
    let read_only = LocalFile::open_ro(&path).unwrap();

    for len in [0, 4096] {
        let err = read_only.discard(0, len).await.unwrap_err();
        assert_eq!(
            err.kind(),
            FileErrorKind::Io(std::io::ErrorKind::PermissionDenied),
            "{err}"
        );
        assert!(
            err.to_string().starts_with("LocalFile discard refused: "),
            "{err}"
        );
    }

    let file = LocalFile::open_rw(&path, false).unwrap();
    file.discard(0, 0).await.unwrap();
    let err = file.discard(u64::MAX, 2).await.unwrap_err();
    assert_context(
        &err,
        os(Errno::EOVERFLOW),
        "discard 2 bytes at offset 18446744073709551615",
        &Errno::EOVERFLOW.to_string(),
    );
    assert_eq!(fs::read(&path).unwrap(), pattern(8192));
}

#[tokio::test]
async fn preallocate_extends_the_file_and_allocates_the_range() {
    let dir = tempdir();
    let path = dir.path().join("preallocated.bin");
    let file = LocalFile::new(&path).unwrap();
    file.write_at(0, DIGITS).await.unwrap();

    assert!(file.preallocate(20 * CHUNK, 0).await.unwrap());
    assert_eq!(file.size().await.unwrap(), 10);

    let filesystem = filesystem_type(dir.path());
    let done = file.preallocate(0, 16 * CHUNK).await;
    assert!(
        done.unwrap_or_else(|err| panic!("{filesystem} must be able to preallocate: {err}")),
        "{filesystem} must be able to preallocate"
    );
    assert_eq!(file.size().await.unwrap(), 16 * CHUNK);
    let blocks = fs::metadata(&path).unwrap().blocks();
    assert!(blocks >= 16 * CHUNK / 512, "{blocks} blocks");
    assert_eq!(
        file.read_at(0, 12).await.unwrap().as_ref(),
        b"0123456789\0\0"
    );

    // A range inside the file changes neither the size nor the bytes.
    assert!(file.preallocate(CHUNK, CHUNK).await.unwrap());
    assert_eq!(file.size().await.unwrap(), 16 * CHUNK);
    assert_eq!(file.read_at(0, 10).await.unwrap().as_ref(), DIGITS);
}

/// `false` is the answer for a file whose filesystem has no `fallocate`, as that of procfs.
/// Any other failure is an error that names the range.
#[tokio::test]
async fn preallocate_answers_false_without_fallocate_and_names_the_range_of_a_failure() {
    let no_fallocate = LocalFile::builder()
        .read(false)
        .create(false)
        .open("/proc/self/comm")
        .unwrap();
    assert!(!no_fallocate.preallocate(0, 4096).await.unwrap());

    let dir = tempdir();
    let path = dir.path().join("refused.bin");
    fs::write(&path, DIGITS).unwrap();
    let read_only = LocalFile::open_ro(&path).unwrap();
    for len in [4096, 0] {
        let err = read_only.preallocate(0, len).await.unwrap_err();
        assert_eq!(
            err.kind(),
            FileErrorKind::Io(std::io::ErrorKind::PermissionDenied),
            "{err}"
        );
        assert!(
            err.to_string()
                .starts_with("LocalFile preallocate refused: "),
            "{err}"
        );
    }

    let file = LocalFile::open_rw(&path, false).unwrap();
    let err = file.preallocate(PAST_OFFSET_TYPE, 1).await.unwrap_err();
    assert_context(
        &err,
        os(Errno::EOVERFLOW),
        "preallocate 1 bytes at offset 9223372036854775808",
        &Errno::EOVERFLOW.to_string(),
    );
    assert_eq!(file.size().await.unwrap(), 10);
}

/// Writeback is started for a buffered file. A file with direct I/O has nothing to write
/// back: the answer is `false`, and the call is not made, so a range that it would refuse
/// is not an error.
#[tokio::test]
async fn start_writeback_starts_it_for_a_buffered_file_and_not_for_direct_io() {
    let dir = disk_tempdir().unwrap();
    let buffered = LocalFile::new(dir.path().join("buffered.bin")).unwrap();
    buffered.write_at(0, &pattern(8192)).await.unwrap();
    assert!(buffered.start_writeback(0, 8192).await.unwrap());
    assert!(buffered.start_writeback(0, 0).await.unwrap());

    let err = buffered
        .start_writeback(PAST_OFFSET_TYPE, 1)
        .await
        .unwrap_err();
    assert_context(
        &err,
        os(Errno::EOVERFLOW),
        "start_writeback 1 bytes at offset 9223372036854775808",
        &Errno::EOVERFLOW.to_string(),
    );
    let (pipe, _reader, _writer) = pipe_file();
    assert!(pipe.start_writeback(0, 0).await.unwrap());
    let err = pipe.start_writeback(0, 1).await.unwrap_err();
    assert_context(
        &err,
        os(Errno::ESPIPE),
        "start_writeback 1 bytes at offset 0",
        &Errno::ESPIPE.to_string(),
    );

    let test = "start_writeback_starts_it_for_a_buffered_file_and_not_for_direct_io";
    if direct_io_is_refused(test, dir.path()) {
        return;
    }
    let direct = open_direct(&dir.path().join("direct.bin"));
    direct.write_at(0, &pattern(SECTOR)).await.unwrap();
    assert!(!direct.start_writeback(0, 512).await.unwrap());
    assert!(!direct.start_writeback(PAST_OFFSET_TYPE, 1).await.unwrap());
    assert!(direct.start_writeback(0, 0).await.unwrap());
}

/// `evict_range` drops the pages of its range and no other, and `evict_all` drops the rest. The
/// pages are clean: the file is synced first. A page that `sync` did not write is dirty, and a
/// dirty page stays; but an eviction call also starts the writeback of such a page, and it can end
/// before a later call. So the first count is made right after `sync` and the first call, with no
/// other call and no read before it. The test calls the probe before it writes its own file, so the
/// write, the sync and the eviction call of the probe do not stand between the `sync` of the test
/// and its first eviction call. On a filesystem that keeps its pages after the call (a tmpfs; an
/// overlayfs whose upper directory is on a tmpfs), or that does not keep a synced file in the page
/// cache, the test checks that the two calls return `Ok` and that the bytes read back.
#[tokio::test]
async fn evict_range_and_evict_all_drop_the_pages_from_the_page_cache() {
    let dir = disk_tempdir().unwrap();
    let test = "evict_range_and_evict_all_drop_the_pages_from_the_page_cache";
    let pages_stay = pages_stay_in_the_page_cache(test, dir.path());
    let path = dir.path().join("cached.bin");
    // Two parts of 2 MiB: no folio of the page cache lies across their border.
    let half = 32 * CHUNK;
    let len = half as usize;
    let data = pattern(2 * len);
    let file = LocalFile::new(&path).unwrap();
    file.write_at(0, &data).await.unwrap();
    file.sync().await.unwrap();

    if pages_stay {
        file.evict_range(0, half).await.unwrap();
        file.evict_all().await.unwrap();
        assert_eq!(file.read_at(0, 2 * len).await.unwrap().as_ref(), &data[..]);
        return;
    }
    let filesystem = filesystem_type(dir.path());
    assert!(resident_pages(&path, 0, len) > 0, "{filesystem}");
    assert!(resident_pages(&path, half, len) > 0, "{filesystem}");

    file.evict_range(0, half).await.unwrap();
    assert_eq!(resident_pages(&path, 0, len), 0, "{filesystem}");
    assert!(resident_pages(&path, half, len) > 0, "{filesystem}");

    file.evict_all().await.unwrap();
    assert_eq!(resident_pages(&path, 0, 2 * len), 0, "{filesystem}");
    // The bytes are read from the disk again.
    assert_eq!(file.read_at(0, 2 * len).await.unwrap().as_ref(), &data[..]);
}

/// `posix_fadvise` takes a length of 0 as "to the end of the file", and `evict_range` passes the
/// length on: it drops the pages from the offset to the end, and none before it. The count is made
/// right after `sync` and the call, as in the test above. On a filesystem that keeps its pages
/// after the call (a tmpfs; an overlayfs whose upper directory is on a tmpfs), or that does not
/// keep a synced file in the page cache, the test checks that the call returns `Ok` and that the
/// bytes read back.
#[tokio::test]
async fn evict_range_with_a_length_of_0_drops_the_pages_from_the_offset_to_the_end() {
    let dir = disk_tempdir().unwrap();
    let test = "evict_range_with_a_length_of_0_drops_the_pages_from_the_offset_to_the_end";
    let pages_stay = pages_stay_in_the_page_cache(test, dir.path());
    let path = dir.path().join("to-the-end.bin");
    // Two parts of 2 MiB: no folio of the page cache lies across their border.
    let half = 32 * CHUNK;
    let len = half as usize;
    let data = pattern(2 * len);
    let file = LocalFile::new(&path).unwrap();
    file.write_at(0, &data).await.unwrap();
    file.sync().await.unwrap();

    if pages_stay {
        file.evict_range(half, 0).await.unwrap();
        assert_eq!(file.read_at(0, 2 * len).await.unwrap().as_ref(), &data[..]);
        return;
    }
    let filesystem = filesystem_type(dir.path());
    assert!(resident_pages(&path, 0, len) > 0, "{filesystem}");
    assert!(resident_pages(&path, half, len) > 0, "{filesystem}");

    file.evict_range(half, 0).await.unwrap();
    assert!(resident_pages(&path, 0, len) > 0, "{filesystem}");
    assert_eq!(resident_pages(&path, half, len), 0, "{filesystem}");
    // The bytes are read from the disk again.
    assert_eq!(file.read_at(0, 2 * len).await.unwrap().as_ref(), &data[..]);
}

/// The two hints pass an error number on, without a message in front of it, as the source
/// does.
#[tokio::test]
async fn evict_range_and_evict_all_report_the_errno_of_a_failed_call() {
    let dir = tempdir();
    let file = LocalFile::new(dir.path().join("hint.bin")).unwrap();
    for (offset, len) in [(PAST_OFFSET_TYPE, 1), (0, PAST_OFFSET_TYPE)] {
        let err = file.evict_range(offset, len).await.unwrap_err();
        assert_eq!(err.kind(), os(Errno::EOVERFLOW), "{offset} {len}: {err}");
        assert_eq!(err.to_string(), Errno::EOVERFLOW.to_string());
        assert!(err.source().is_none());
    }

    let (pipe, _reader, _writer) = pipe_file();
    let err = pipe.evict_range(0, 4096).await.unwrap_err();
    assert_eq!(err.kind(), os(Errno::ESPIPE), "{err}");
    let err = pipe.evict_all().await.unwrap_err();
    assert_eq!(err.kind(), os(Errno::ESPIPE), "{err}");
    assert_eq!(err.to_string(), Errno::ESPIPE.to_string());
}

/// Each call that the source runs on the blocking pool, and `seek_data` and `seek_hole`, gets, on a runtime that is shut down,
/// an error that names that call, not a panic. An empty read and an empty write return before
/// the pool. `read_at_into` and `write_at` have this test in `port_local_offload.rs`.
#[test]
fn a_call_on_a_runtime_that_is_shut_down_is_an_error_that_names_the_call() {
    let dir = tempdir();
    let file = LocalFile::new(dir.path().join("stopped.bin")).unwrap();
    let stopped = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let handle = stopped.handle().clone();
    drop(stopped);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let failures = runtime.block_on(async {
        let _stopped = handle.enter();
        assert!(file.read_at(0, 0).await.unwrap().is_empty());
        assert_eq!(file.write_bytes_at(0, Bytes::new()).await.unwrap(), 0);
        let one = Bytes::from_static(b"1");
        [
            ("read_at", file.read_at(0, 16).await.err()),
            ("write_bytes_at", file.write_bytes_at(0, one).await.err()),
            ("truncate", file.truncate(8).await.err()),
            ("sync", file.sync().await.err()),
            ("discard", file.discard(0, 4096).await.err()),
            ("preallocate", file.preallocate(0, 4096).await.err()),
            ("start_writeback", file.start_writeback(0, 4096).await.err()),
            ("evict_range", file.evict_range(0, 4096).await.err()),
            ("evict_all", file.evict_all().await.err()),
            ("seek_data", file.seek_data(0).await.err()),
            ("seek_hole", file.seek_hole(0).await.err()),
        ]
    });
    for (call, err) in failures {
        let err = err.unwrap_or_else(|| panic!("{call} must fail on a runtime that is shut down"));
        let text = err.to_string();
        let start = format!("LocalFile {call} join blocking task failed: ");
        assert!(text.starts_with(&start), "{call}: {text}");
        assert_eq!(err.kind(), FileErrorKind::Other, "{call}");
        assert!(err.source().is_none(), "{call}");
    }
    // No call reached the file.
    assert_eq!(file.write_calls(), 0);
    assert_eq!(fs::metadata(file.path()).unwrap().len(), 0);
}

/// `LocalFile` does not override the four xattr calls: each gives the error of the default
/// of the trait.
#[tokio::test]
async fn the_four_xattr_calls_give_the_error_of_the_default_of_the_trait() {
    let dir = tempdir();
    let file = LocalFile::new(dir.path().join("xattr.bin")).unwrap();
    let errors = [
        (
            file.fgetxattr("user.a").await.err(),
            "fgetxattr is not supported",
        ),
        (file.flistxattr().await.err(), "flistxattr is not supported"),
        (
            file.fsetxattr("user.a", b"1", 0).await.err(),
            "fsetxattr is not supported",
        ),
        (
            file.fremovexattr("user.a").await.err(),
            "fremovexattr is not supported",
        ),
    ];
    for (err, text) in errors {
        let err = err.unwrap_or_else(|| panic!("the call must fail: {text}"));
        assert_eq!(err.to_string(), text);
        assert_eq!(err.kind(), FileErrorKind::Other, "{text}");
        assert!(err.source().is_none(), "{text}");
    }
}

/// When a file gets a new length during a read, `pread` can give a count that ends inside a
/// sector. A direct read stops there; a buffered read asks for the rest.
#[test]
fn a_read_in_sectors_stops_after_a_count_that_ends_inside_a_sector() {
    // Gives 512 bytes, then 100, then `third`. The result has the offsets that were asked.
    let read = |unit: usize, third: std::result::Result<usize, Errno>| {
        let mut offsets = Vec::new();
        let got = read_in_units(4096, &mut [0; 2048], unit, |_, at| {
            offsets.push(at);
            match offsets.len() {
                1 => Ok(512),
                2 => Ok(100),
                _ => third.map_err(std::io::Error::from),
            }
        });
        (got.map_err(|err| err.to_string()), offsets)
    };
    assert_eq!(read(512, Err(Errno::EINVAL)), (Ok(612), vec![4096, 4608]));
    assert_eq!(read(1, Ok(0)), (Ok(612), vec![4096, 4608, 4708]));
}

#[test]
fn direct_io_is_refused_for_a_file_that_needs_an_alignment_above_512() {
    let path = Path::new("/disk/layer");
    for supported in [None, Some((0, 0)), Some((4, 512)), Some((512, 512))] {
        check_direct_io_alignment(path, supported).unwrap();
    }
    for (memory, offset) in [(4096, 512), (512, 4096)] {
        let refused = check_direct_io_alignment(path, Some((memory, offset))).unwrap_err();
        assert_eq!(
            refused.to_string(),
            format!(
                "direct I/O on /disk/layer needs an alignment of {memory} bytes for memory \
                 and {offset} for offsets; only 512 is supported"
            )
        );
    }
}

/// A file that was opened for reading refuses each change by name, before the blocking pool:
/// there is no runtime here. The path is that of a descriptor that can write.
#[test]
fn a_read_only_open_refuses_each_change_by_name_without_the_pool() {
    let dir = tempdir();
    let path = dir.path().join("read-only.bin");
    fs::write(&path, DIGITS).unwrap();
    let writer = fs::OpenOptions::new().write(true).open(&path).unwrap();
    let file = LocalFile::open_ro(format!("/proc/self/fd/{}", writer.as_raw_fd())).unwrap();
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let one = Bytes::from_static(b"a");
    let mut calls = [
        (
            "write_at",
            Box::pin(async { file.write_at(0, b"a").await.map(drop) })
                as std::pin::Pin<Box<dyn Future<Output = Result<(), FileError>>>>,
        ),
        (
            "write_bytes_at",
            Box::pin(async { file.write_bytes_at(0, one).await.map(drop) }),
        ),
        ("truncate", Box::pin(async { file.truncate(0).await })),
        ("discard", Box::pin(async { file.discard(0, 4096).await })),
        (
            "preallocate",
            Box::pin(async { file.preallocate(0, 4096).await.map(drop) }),
        ),
    ];
    for (op, call) in &mut calls {
        let std::task::Poll::Ready(Err(err)) = call.as_mut().poll(&mut context) else {
            panic!("{op} must be refused at once");
        };
        let start = format!("LocalFile {op} refused: ");
        assert!(err.to_string().starts_with(&start), "{err}");
    }
    assert_eq!(fs::read(&path).unwrap(), DIGITS);
}

/// A descriptor of `path` for reads and writes, with `flags`, made without `LocalFile`.
fn descriptor(path: &Path, flags: i32) -> fs::File {
    fs::OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(flags)
        .open(path)
        .unwrap()
}

#[tokio::test]
async fn a_file_from_a_descriptor_is_the_file_of_its_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let by_path = LocalFile::new(&path).unwrap();
    by_path.write_at(0, DIGITS).await.unwrap();
    let label = dir.path().join("a name that no file has");
    let by_file = LocalFile::from_file(descriptor(&path, 0), label.clone()).unwrap();
    assert_eq!(by_file.path(), label);
    assert!(!label.exists());
    assert_eq!(by_file.size().await.unwrap(), 10);
    assert_eq!(by_file.read_at(0, 10).await.unwrap(), DIGITS);
    // Neither an offset nor a length of whole sectors: the file is buffered.
    by_file.write_at(3, b"ab").await.unwrap();
    by_file.sync().await.unwrap();
    assert_eq!(by_path.read_at(0, 10).await.unwrap(), &b"012ab56789"[..]);
}

#[tokio::test]
async fn a_descriptor_that_cannot_write_is_refused_every_change_by_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    fs::write(&path, DIGITS).unwrap();
    let file = LocalFile::from_file(fs::File::open(&path).unwrap(), path.clone()).unwrap();
    for (op, result) in [
        ("write_at", file.write_at(0, b"x").await.map(drop)),
        (
            "write_bytes_at",
            file.write_bytes_at(0, Bytes::from_static(b"x"))
                .await
                .map(drop),
        ),
        ("truncate", file.truncate(0).await),
        ("discard", file.discard(0, 4096).await),
        ("preallocate", file.preallocate(0, 4096).await.map(drop)),
    ] {
        let err = result.unwrap_err();
        let start = format!("LocalFile {op} refused: ");
        assert!(err.to_string().starts_with(&start), "{err}");
    }
    assert_eq!(file.read_at(0, 10).await.unwrap(), DIGITS);
    assert_eq!(fs::read(&path).unwrap(), DIGITS);

    let write_only = fs::OpenOptions::new().write(true).open(&path).unwrap();
    let file = LocalFile::from_file(write_only, path.clone()).unwrap();
    file.write_at(3, b"ab").await.unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"012ab56789");
}

#[tokio::test]
async fn a_descriptor_with_o_direct_has_the_rules_of_direct_io() {
    let dir = disk_tempdir().unwrap();
    if direct_io_is_refused("a_descriptor_with_o_direct", dir.path()) {
        return;
    }
    let path = dir.path().join("data");
    let by_path = open_direct(&path);
    let flag = sys::direct_io_open_flag().unwrap();
    let by_file = LocalFile::from_file(descriptor(&path, flag), path.clone()).unwrap();
    for (offset, len) in [(1, SECTOR), (0, 1)] {
        let data = vec![7u8; len];
        let want = by_path.write_at(offset, &data).await.unwrap_err();
        let got = by_file.write_at(offset, &data).await.unwrap_err();
        assert_eq!(got.to_string(), want.to_string());
    }
    by_file.write_at(0, &[7; SECTOR]).await.unwrap();
    by_file.sync().await.unwrap();
    assert_eq!(by_file.size().await.unwrap(), SECTOR as u64);
    assert_eq!(by_file.read_at(1, 3).await.unwrap(), &[7u8; 3][..]);
    assert_eq!(by_path.read_at(1, 3).await.unwrap(), &[7u8; 3][..]);
}

#[tokio::test]
async fn a_file_opened_under_a_folder_works_after_the_folder_is_renamed() {
    let dir = tempfile::tempdir().unwrap();
    let (old, new) = (dir.path().join("old"), dir.path().join("new"));
    fs::create_dir(&old).unwrap();
    let folder = fs::File::open(&old).unwrap();
    let fd = openat(
        &folder,
        "data",
        OFlag::O_RDWR | OFlag::O_CREAT,
        Mode::S_IRUSR | Mode::S_IWUSR,
    )
    .unwrap();
    let file = LocalFile::from_file(fd.into(), old.join("data")).unwrap();
    fs::rename(&old, &new).unwrap();
    file.write_at(0, DIGITS).await.unwrap();
    file.sync().await.unwrap();
    assert_eq!(file.read_at(0, 10).await.unwrap(), DIGITS);
    assert_eq!(fs::read(new.join("data")).unwrap(), DIGITS);
    assert!(!old.exists());
}

#[test]
fn a_descriptor_that_is_open_for_append_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    fs::write(&path, DIGITS).unwrap();
    let file = descriptor(&path, OFlag::O_APPEND.bits());
    let err = LocalFile::from_file(file, path.clone()).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "{} is open for append: a write would not go to its offset",
            path.display()
        )
    );
    assert_eq!(fs::read(&path).unwrap(), DIGITS);
}

/// Makes `fcntl(_, F_GETFL)` of the calling thread, and of no other, fail with `EBADF`, by
/// a seccomp filter. No open descriptor makes the call fail, and a `File` over a number
/// that names none aborts the process when it is dropped. The filter cannot be taken off:
/// it ends with the thread.
fn refuse_the_read_of_flags_in_this_thread() {
    /// The offsets of `nr` and of the low half of `args[1]` in `seccomp_data`, on a
    /// little-endian machine.
    const CALL: u32 = 0;
    const COMMAND: u32 = 24;
    let step = |code: u32, jt: u8, jf: u8, k: u32| libc::sock_filter {
        code: u16::try_from(code).unwrap(),
        jt,
        jf,
        k,
    };
    let load = libc::BPF_LD | libc::BPF_W | libc::BPF_ABS;
    let equal = libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K;
    let answer = libc::BPF_RET | libc::BPF_K;
    let mut filter = [
        step(load, 0, 0, CALL),
        step(equal, 0, 3, u32::try_from(libc::SYS_fcntl).unwrap()),
        step(load, 0, 0, COMMAND),
        step(equal, 0, 1, libc::F_GETFL.unsigned_abs()),
        step(
            answer,
            0,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EBADF.unsigned_abs(),
        ),
        step(answer, 0, 0, libc::SECCOMP_RET_ALLOW),
    ];
    let program = libc::sock_fprog {
        len: u16::try_from(filter.len()).unwrap(),
        filter: filter.as_mut_ptr(),
    };
    let (one, zero): (libc::c_ulong, libc::c_ulong) = (1, 0);
    let mode = libc::c_ulong::from(libc::SECCOMP_MODE_FILTER);
    // SAFETY: the call takes numbers only and changes the calling thread only.
    let kept = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, one, zero, zero, zero) };
    assert_eq!(kept, 0, "{}", io::Error::last_os_error());
    // SAFETY: `program` and the filter it points to live past the call, which copies them.
    let set = unsafe { libc::prctl(libc::PR_SET_SECCOMP, mode, &raw const program) };
    assert_eq!(set, 0, "{}", io::Error::last_os_error());
}

#[test]
fn a_descriptor_whose_flags_cannot_be_read_is_an_error_that_names_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    fs::write(&path, DIGITS).unwrap();
    let file = descriptor(&path, 0);
    let err = std::thread::spawn(move || {
        refuse_the_read_of_flags_in_this_thread();
        LocalFile::from_file(file, PathBuf::from("/no/flags")).unwrap_err()
    })
    .join()
    .unwrap();
    assert_context(
        &err,
        os(Errno::EBADF),
        "read the flags of /no/flags",
        &Errno::EBADF.to_string(),
    );
}

#[test]
fn a_refused_descriptor_is_closed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    fs::write(&path, DIGITS).unwrap();
    let file = descriptor(&path, OFlag::O_APPEND.bits());
    assert_eq!(open_flags_of(&path).len(), 1);
    LocalFile::from_file(file, path.clone()).unwrap_err();
    assert_eq!(open_flags_of(&path), Vec::<i32>::new());
}

#[test]
fn a_file_from_a_descriptor_leaves_no_descriptor_open_when_it_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    fs::write(&path, DIGITS).unwrap();
    let file = LocalFile::from_file(descriptor(&path, 0), path.clone()).unwrap();
    assert_eq!(open_flags_of(&path).len(), 1);
    drop(file);
    assert_eq!(open_flags_of(&path), Vec::<i32>::new());
}
