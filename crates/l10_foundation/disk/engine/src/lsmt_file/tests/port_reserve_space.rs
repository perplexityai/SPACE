//! Tests of `preallocate_extending` on Linux. The upstream tests of its file are all of
//! `reserve_space`, which is not ported yet.
//!
//! The tests of the allocation fail with a message where the filesystem of the temporary
//! directory has no `fallocate`.

use crate::lsmt_file::sys::{SysError, preallocate_extending};
use nix::errno::Errno;
use std::fs::{File, OpenOptions};
use std::os::fd::AsFd;
use std::os::unix::fs::{FileExt, MetadataExt};

const PAGE: u64 = 4096;
const CHUNK: u64 = 64 * 1024;
const PAST_OFFSET_TYPE: u64 = i64::MAX as u64 + 1;
const FILESYSTEM: &str = "the filesystem of the temporary directory";

/// A range past the end of the file gets blocks and moves the end of the file to the end of
/// the range. The bytes of the file stay, and the new ones read as zeros.
#[test]
fn preallocate_extending_allocates_the_range_and_extends_the_file() {
    let file = tempfile::tempfile().unwrap();
    file.write_all_at(b"0123456789", 0).unwrap();

    preallocate_extending(file.as_fd(), 0, 16 * CHUNK)
        .unwrap_or_else(|err| panic!("{FILESYSTEM} must be able to preallocate: {err}"));

    let metadata = file.metadata().unwrap();
    assert_eq!(metadata.len(), 16 * CHUNK);
    assert!(
        metadata.blocks() >= 16 * CHUNK / 512,
        "{FILESYSTEM}: {} blocks",
        metadata.blocks()
    );
    let mut head = [0xFF_u8; 12];
    file.read_exact_at(&mut head, 0).unwrap();
    assert_eq!(&head, b"0123456789\0\0");

    // A range that starts past the end of the file leaves a hole in front of it.
    preallocate_extending(file.as_fd(), 32 * CHUNK, CHUNK).unwrap();
    assert_eq!(file.metadata().unwrap().len(), 33 * CHUNK);
}

/// A range inside the file fills its holes and does not change the size.
#[test]
fn preallocate_extending_inside_the_file_keeps_the_size() {
    let file = tempfile::tempfile().unwrap();
    file.set_len(16 * CHUNK).unwrap();
    let before = file.metadata().unwrap().blocks();

    preallocate_extending(file.as_fd(), 4 * CHUNK, 4 * CHUNK)
        .unwrap_or_else(|err| panic!("{FILESYSTEM} must be able to preallocate: {err}"));

    let metadata = file.metadata().unwrap();
    assert_eq!(metadata.len(), 16 * CHUNK);
    assert!(
        metadata.blocks() >= before + 4 * CHUNK / 512,
        "{FILESYSTEM}: {before} -> {} blocks",
        metadata.blocks()
    );
}

#[test]
fn preallocate_extending_refuses_a_range_the_offset_type_cannot_hold() {
    let file = tempfile::tempfile().unwrap();
    file.set_len(PAGE).unwrap();
    for (offset, len) in [(PAST_OFFSET_TYPE, 1), (0, PAST_OFFSET_TYPE), (u64::MAX, 1)] {
        let result = preallocate_extending(file.as_fd(), offset, len);
        assert!(
            matches!(result, Err(SysError::Errno(Errno::EOVERFLOW))),
            "{offset} {len}: {result:?}"
        );
    }
    assert_eq!(file.metadata().unwrap().len(), PAGE);
}

/// A length of zero returns before the call. A failed call is an error number, but for a
/// file whose filesystem has no `fallocate`: that is `Unsupported` with the name of the
/// operation, so a caller can go on without the reservation. The file of procfs can be
/// written and its filesystem has no `fallocate`.
#[test]
fn preallocate_extending_reports_an_errno_and_names_a_filesystem_without_fallocate() {
    let (_reader, writer) = std::io::pipe().unwrap();
    preallocate_extending(writer.as_fd(), 0, 0).unwrap();
    let result = preallocate_extending(writer.as_fd(), 0, PAGE);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::ESPIPE))),
        "{result:?}"
    );

    let read_only = tempfile::NamedTempFile::new().unwrap();
    let read_only = File::open(read_only.path()).unwrap();
    let result = preallocate_extending(read_only.as_fd(), 0, PAGE);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::EBADF))),
        "{result:?}"
    );

    let no_fallocate: File = OpenOptions::new()
        .write(true)
        .open("/proc/self/comm")
        .unwrap();
    let result = preallocate_extending(no_fallocate.as_fd(), 0, PAGE);
    assert!(
        matches!(result, Err(SysError::Unsupported("preallocate_extending"))),
        "{result:?}"
    );
    assert!(result.unwrap_err().is_unsupported());
}
