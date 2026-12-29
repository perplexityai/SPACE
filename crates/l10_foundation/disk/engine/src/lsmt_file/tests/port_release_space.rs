//! Tests of `release_space_hint` on Linux beyond the upstream ones: the error number of a range
//! the offset type cannot hold, of a pipe and of a file whose filesystem has no `fallocate`.

use crate::lsmt_file::sys::{SysError, release_space_hint};
use nix::errno::Errno;
use std::fs::{File, OpenOptions};
use std::os::fd::AsFd;

const PAGE: u64 = 4096;
const PAST_OFFSET_TYPE: u64 = i64::MAX as u64 + 1;

#[test]
fn release_space_hint_refuses_a_range_the_offset_type_cannot_hold() {
    let file = tempfile::tempfile().unwrap();
    file.set_len(PAGE).unwrap();
    for (offset, len) in [(PAST_OFFSET_TYPE, 1), (0, PAST_OFFSET_TYPE), (u64::MAX, 1)] {
        let result = release_space_hint(file.as_fd(), offset, len);
        assert!(
            matches!(result, Err(SysError::Errno(Errno::EOVERFLOW))),
            "{offset} {len}: {result:?}"
        );
    }
    assert_eq!(file.metadata().unwrap().len(), PAGE);
}

/// A failed release is an error number, also where the filesystem cannot release at all: the
/// caller must see that no space came back. A length of zero returns before the call. The file
/// of procfs can be written and its filesystem has no `fallocate`.
#[test]
fn release_space_hint_reports_the_errno_of_a_pipe_and_of_a_file_without_fallocate() {
    let (_reader, writer) = std::io::pipe().unwrap();
    release_space_hint(writer.as_fd(), 0, 0).unwrap();
    let result = release_space_hint(writer.as_fd(), 0, PAGE);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::ESPIPE))),
        "{result:?}"
    );

    let no_fallocate: File = OpenOptions::new()
        .write(true)
        .open("/proc/self/comm")
        .unwrap();
    let result = release_space_hint(no_fallocate.as_fd(), 0, PAGE);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::EOPNOTSUPP))),
        "{result:?}"
    );
}
