//! Tests of `SysError` and of each primitive on Linux: the result on a regular
//! file, and the error of a descriptor or a range the call cannot take.

use crate::lsmt_file::sys::{
    SysError, direct_io_alignment, direct_io_open_flag, enable_direct_io, evict_page_cache,
    sparse_extents_are_reliable, start_writeback,
};
use nix::errno::Errno;
use pplx_space_test_env::disk_tempdir;
use std::error::Error;
use std::fs::File;
use std::os::fd::AsFd;

const PAGE: u64 = 4096;

fn file_of(len: u64) -> File {
    let file = tempfile::tempfile().unwrap();
    file.set_len(len).unwrap();
    file
}

#[test]
fn sys_error_prints_the_upstream_texts_and_has_no_source() {
    let unsupported = SysError::Unsupported("evict_page_cache");
    assert_eq!(
        unsupported.to_string(),
        "evict_page_cache is not supported on this platform"
    );
    assert!(unsupported.is_unsupported());
    assert!(unsupported.source().is_none());

    let failed = SysError::Errno(Errno::ENOSPC);
    assert_eq!(failed.to_string(), Errno::ENOSPC.to_string());
    assert_eq!(failed.to_string(), "ENOSPC: No space left on device");
    assert!(!failed.is_unsupported());
    assert!(failed.source().is_none());
}

/// A length of zero returns before the call, so even a pipe is accepted; a real range on a pipe
/// fails with `ESPIPE`.
#[test]
fn start_writeback_takes_a_file_range_and_reports_the_errno_of_a_pipe() {
    let file = file_of(2 * PAGE);
    start_writeback(file.as_fd(), 0, PAGE).unwrap();
    start_writeback(file.as_fd(), PAGE, PAGE).unwrap();

    let (reader, _writer) = std::io::pipe().unwrap();
    start_writeback(reader.as_fd(), 0, 0).unwrap();
    let result = start_writeback(reader.as_fd(), 0, 1);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::ESPIPE))),
        "{result:?}"
    );
}

#[test]
fn start_writeback_refuses_a_range_past_the_signed_offset_type() {
    let file = file_of(PAGE);
    let past = i64::MAX as u64 + 1;
    let result = start_writeback(file.as_fd(), past, 1);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::EOVERFLOW))),
        "{result:?}"
    );
    let result = start_writeback(file.as_fd(), 0, past);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::EOVERFLOW))),
        "{result:?}"
    );
}

#[test]
fn direct_io_is_an_open_flag_and_needs_no_step_after_open() {
    assert_eq!(direct_io_open_flag(), Some(libc::O_DIRECT));
    enable_direct_io(&file_of(PAGE)).unwrap();
}

/// `posix_fadvise` returns its error number and leaves `errno` alone; the error carries the
/// returned number.
#[test]
fn evict_page_cache_takes_a_file_range_and_reports_the_returned_error_of_a_pipe() {
    let file = file_of(2 * PAGE);
    evict_page_cache(file.as_fd(), 0, PAGE).unwrap();
    evict_page_cache(file.as_fd(), 0, 0).unwrap();

    let (reader, _writer) = std::io::pipe().unwrap();
    Errno::set_raw(libc::ENOENT);
    let result = evict_page_cache(reader.as_fd(), 0, PAGE);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::ESPIPE))),
        "{result:?}"
    );
}

#[test]
fn evict_page_cache_refuses_a_range_past_the_signed_offset_type() {
    let file = file_of(PAGE);
    let past = i64::MAX as u64 + 1;
    let result = evict_page_cache(file.as_fd(), past, 0);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::EOVERFLOW))),
        "{result:?}"
    );
    let result = evict_page_cache(file.as_fd(), 0, past);
    assert!(
        matches!(result, Err(SysError::Errno(Errno::EOVERFLOW))),
        "{result:?}"
    );
}

#[test]
fn sparse_extents_are_called_reliable_on_linux() {
    assert!(sparse_extents_are_reliable());
}

/// The error of `start_writeback` on a thread of its own, where a seccomp filter makes the kernel
/// answer `sync_file_range` with `errno`. The filter is on that thread only, matches
/// `sync_file_range` only and allows every other call. If it cannot be installed the test fails.
/// For x86_64 only: the filter does not check the architecture and was run nowhere else.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn error_of_start_writeback_where_the_call_fails_with(errno: i32) -> SysError {
    std::thread::spawn(move || {
        let file = file_of(PAGE);
        let op = |code: u32, jf: u8, k: u32| libc::sock_filter {
            code: u16::try_from(code).unwrap(),
            jt: 0,
            jf,
            k,
        };
        let call = u32::try_from(libc::SYS_sync_file_range).unwrap();
        let refuse = libc::SECCOMP_RET_ERRNO | u32::try_from(errno).unwrap();
        // Load the call number, the first field of `seccomp_data`; if it is not `call`, jump
        // over the refusal to the last line.
        let mut filter = [
            op(libc::BPF_LD | libc::BPF_W | libc::BPF_ABS, 0, 0),
            op(libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K, 1, call),
            op(libc::BPF_RET | libc::BPF_K, 0, refuse),
            op(libc::BPF_RET | libc::BPF_K, 0, libc::SECCOMP_RET_ALLOW),
        ];
        let program = libc::sock_fprog {
            len: 4,
            filter: filter.as_mut_ptr(),
        };
        let (one, zero, mode): (libc::c_ulong, libc::c_ulong, libc::c_ulong) =
            (1, 0, libc::SECCOMP_MODE_FILTER.into());
        // SAFETY: the call takes integers only. It is needed to install a filter without a
        // privilege, and it holds for this thread alone.
        let rc = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, one, zero, zero, zero) };
        assert_eq!(rc, 0, "PR_SET_NO_NEW_PRIVS: {}", Errno::last());
        // SAFETY: `program` points to the four instructions of `filter`, and both live past
        // the call; the kernel copies them. The filter is on this thread alone and ends with it.
        let rc = unsafe { libc::prctl(libc::PR_SET_SECCOMP, mode, &raw const program) };
        assert_eq!(rc, 0, "PR_SET_SECCOMP: {}", Errno::last());
        start_writeback(file.as_fd(), 0, PAGE).unwrap_err()
    })
    .join()
    .unwrap()
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn start_writeback_reports_unsupported_for_enosys_and_eopnotsupp() {
    for errno in [libc::ENOSYS, libc::EOPNOTSUPP] {
        let error = error_of_start_writeback_where_the_call_fails_with(errno);
        assert!(
            matches!(error, SysError::Unsupported("start_writeback")),
            "{errno}: {error:?}"
        );
        assert!(error.is_unsupported());
    }
}

/// `direct_io_alignment` of an open file gives what `statx` gives for its path: both numbers
/// where the kernel reports them, else nothing. Also nothing where there is no `statx` to ask: the
/// call is not known (`ENOSYS`) or is blocked (`EPERM`).
#[test]
fn the_alignment_of_an_open_file_is_the_one_that_statx_reports_for_its_path() {
    use std::os::unix::ffi::OsStrExt;

    let dir = disk_tempdir().unwrap();
    let file = tempfile::NamedTempFile::new_in(dir.path()).unwrap();
    let path = std::ffi::CString::new(file.path().as_os_str().as_bytes()).unwrap();
    // `STATX_DIOALIGN`; the mask is the first word of `struct statx`, and the two numbers are
    // at bytes 152 and 156.
    let asked: u32 = 0x2000;
    let mut words = [0u32; 64];
    // SAFETY: `path` is a C string and `words` has the 256 bytes of `struct statx`, which the
    // kernel writes. Both live through the call.
    let result = unsafe {
        libc::syscall(
            libc::SYS_statx,
            libc::AT_FDCWD,
            path.as_ptr(),
            0,
            asked,
            words.as_mut_ptr(),
        )
    };
    if result != 0 {
        let error = std::io::Error::last_os_error();
        assert!(
            matches!(error.raw_os_error(), Some(libc::ENOSYS | libc::EPERM)),
            "{error}"
        );
        assert_eq!(direct_io_alignment(file.as_file()), None);
        return;
    }
    let expected = (words[0] & asked != 0).then(|| (words[38], words[39]));
    assert_eq!(direct_io_alignment(file.as_file()), expected);
}
