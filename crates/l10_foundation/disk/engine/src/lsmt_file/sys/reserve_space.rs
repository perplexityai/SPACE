// Ported from AgentENV storage/overlaybd/src/sys/reserve_space.rs L1-6 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/sys/reserve_space.rs L38-79 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/sys/reserve_space.rs L85-99 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/sys/reserve_space.rs L130-144 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// Ported from AgentENV storage/overlaybd/src/sys/reserve_space.rs L149-156 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Reserving storage for a byte range of a file without changing its size.

use std::os::fd::BorrowedFd;

use super::SysResult;

/// Preallocate storage for `[offset, offset + len)` and extend the file's
/// logical size (`i_size`) if `offset + len` exceeds EOF.
///
/// Unlike `reserve_space` (which passes `FALLOC_FL_KEEP_SIZE`), extending
/// `i_size` ahead of time lets subsequent concurrent `O_DIRECT` writes inside
/// the preallocated chunk avoid ext4's exclusive `inode_lock` and io_uring's
/// `IOCB_NOWAIT -> iou-wrk` fallback on extending writes.
pub fn preallocate_extending(fd: BorrowedFd<'_>, offset: u64, len: u64) -> SysResult<()> {
    if len == 0 {
        return Ok(());
    }
    imp::preallocate_extending(fd, offset, len)
}

#[cfg(target_os = "linux")]
mod imp {
    use std::os::fd::{AsRawFd, BorrowedFd};

    use nix::errno::Errno;

    use super::super::{SysError, SysResult, to_off_t};

    fn fallocate_range(
        fd: BorrowedFd<'_>,
        mode: libc::c_int,
        offset: u64,
        len: u64,
        op: &'static str,
    ) -> SysResult<()> {
        let offset = to_off_t(offset)?;
        let len = to_off_t(len)?;
        // SAFETY: `fd` is a live borrowed descriptor and `fallocate` only reads
        // its scalar arguments.
        if unsafe { libc::fallocate(fd.as_raw_fd(), mode, offset, len) } == 0 {
            return Ok(());
        }
        match Errno::last() {
            Errno::EOPNOTSUPP | Errno::ENOSYS => Err(SysError::Unsupported(op)),
            errno => Err(SysError::Errno(errno)),
        }
    }

    pub(super) fn preallocate_extending(
        fd: BorrowedFd<'_>,
        offset: u64,
        len: u64,
    ) -> SysResult<()> {
        fallocate_range(fd, 0, offset, len, "preallocate_extending")
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use std::os::fd::BorrowedFd;

    use super::super::{SysError, SysResult};

    pub(super) fn preallocate_extending(
        _fd: BorrowedFd<'_>,
        _offset: u64,
        _len: u64,
    ) -> SysResult<()> {
        Err(SysError::Unsupported("preallocate_extending"))
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod imp {
    use std::os::fd::BorrowedFd;

    use super::super::{SysError, SysResult};

    pub(super) fn preallocate_extending(
        _fd: BorrowedFd<'_>,
        _offset: u64,
        _len: u64,
    ) -> SysResult<()> {
        Err(SysError::Unsupported("preallocate_extending"))
    }
}
