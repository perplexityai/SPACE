// Ported from AgentENV storage/overlaybd/src/sys/file_sync.rs at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Synchronizing files, shared memory mappings, and directory entries.

use std::os::fd::BorrowedFd;

use super::SysResult;

/// Initiate non-blocking background writeback for `[offset, offset + len)`.
pub fn start_writeback(fd: BorrowedFd<'_>, offset: u64, len: u64) -> SysResult<()> {
    imp::start_writeback(fd, offset, len)
}

#[cfg(target_os = "linux")]
mod imp {
    use std::os::fd::{AsRawFd, BorrowedFd};

    use nix::errno::Errno;

    use super::super::{SysError, SysResult};

    pub(super) fn start_writeback(fd: BorrowedFd<'_>, offset: u64, len: u64) -> SysResult<()> {
        if len == 0 {
            return Ok(());
        }
        let offset =
            libc::off64_t::try_from(offset).map_err(|_| SysError::Errno(Errno::EOVERFLOW))?;
        let len = libc::off64_t::try_from(len).map_err(|_| SysError::Errno(Errno::EOVERFLOW))?;
        // SAFETY: `fd` is a live borrowed descriptor; `SYNC_FILE_RANGE_WRITE`
        // only initiates asynchronous writeback for `[offset, offset + len)`.
        if unsafe {
            libc::sync_file_range(fd.as_raw_fd(), offset, len, libc::SYNC_FILE_RANGE_WRITE)
        } != 0
        {
            let err = SysError::last();
            if matches!(err, SysError::Errno(Errno::ENOSYS | Errno::EOPNOTSUPP)) {
                return Err(SysError::Unsupported("start_writeback"));
            }
            return Err(err);
        }
        Ok(())
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use std::os::fd::BorrowedFd;

    use super::super::{SysError, SysResult};

    pub(super) fn start_writeback(_fd: BorrowedFd<'_>, _offset: u64, _len: u64) -> SysResult<()> {
        Err(SysError::Unsupported("start_writeback"))
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod imp {
    use std::os::fd::BorrowedFd;

    use super::super::{SysError, SysResult};

    pub(super) fn start_writeback(_fd: BorrowedFd<'_>, _offset: u64, _len: u64) -> SysResult<()> {
        Err(SysError::Unsupported("start_writeback"))
    }
}
