// Ported from AgentENV storage/overlaybd/src/sys/open_flags.rs at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Open-time flags, and post-open setup, that differ by platform.

use std::fs::File;
use std::path::Path;

use super::SysResult;

/// The alignment that direct I/O on the file at `path` needs, for memory and for offsets, or
/// `None` where the kernel or the file system does not report it (`STATX_DIOALIGN`).
pub fn direct_io_alignment(path: &Path) -> Option<(u32, u32)> {
    imp::direct_io_alignment(path)
}

/// The open flag requesting cache-bypassing I/O, or `None` on platforms that
/// express it after open instead (see [`enable_direct_io`]).
pub fn direct_io_open_flag() -> Option<i32> {
    imp::DIRECT_IO_OPEN_FLAG
}

/// Finish enabling cache-bypassing I/O on a freshly opened file.
///
/// Call this after `open` whenever direct I/O was requested — on every
/// platform. Linux already got what it needed from [`direct_io_open_flag`] and
/// this is a no-op there; macOS does all of its work here.
///
/// # Platform differences
///
/// macOS has no `O_DIRECT`. The analogue is `fcntl(F_NOCACHE)`, which is weaker
/// in three ways worth knowing about:
///
/// 1. It is applied after open rather than being an open flag — hence this
///    function existing at all.
/// 2. It imposes no alignment requirements on offsets, lengths or buffers
///    (measured: a 100-byte write at offset 1 succeeds). Callers still get the
///    Linux alignment rules enforced, so that `direct_io` means one thing
///    everywhere and unaligned I/O cannot pass on macOS only to fail on Linux.
/// 3. It only keeps *new* pages out of the unified buffer cache; pages already
///    resident are still served from it. So unlike `O_DIRECT` this is **not** a
///    way to read around the cache and observe on-disk state.
///
/// Point 3 is fine for why this is used here — avoiding a second copy of data
/// overlaybd already caches itself — but would silently defeat anyone reaching
/// for direct I/O to bypass caching for correctness.
///
/// Point 2 is a rule for the caller. This function checks no offset, length or
/// buffer, and macOS does not either. `LocalFile` keeps the rules for its own
/// file: it refuses a direct write whose offset or length is not a multiple of
/// 512 bytes, and it aligns the buffer and its reads itself. Any other caller
/// keeps the Linux alignment rules on macOS itself.
pub fn enable_direct_io(file: &File) -> SysResult<()> {
    imp::enable_direct_io(file)
}

#[cfg(target_os = "linux")]
mod imp {
    use std::ffi::CString;
    use std::fs::File;
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    use super::super::SysResult;

    pub(super) const DIRECT_IO_OPEN_FLAG: Option<i32> = Some(libc::O_DIRECT);

    // `libc` does not give `statx` for every C library, so the call is made by number and
    // the result is read as 32-bit words, at the offsets of `struct statx`.
    const STATX_DIOALIGN: u32 = 0x2000;
    const MASK_WORD: usize = 0;
    const MEMORY_ALIGN_WORD: usize = 152 / 4;
    const OFFSET_ALIGN_WORD: usize = 156 / 4;

    pub(super) fn direct_io_alignment(path: &Path) -> Option<(u32, u32)> {
        let path = CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut words = [0u32; 256 / 4];
        // SAFETY: `path` is NUL-terminated and `words` has the 256 bytes of `struct statx`,
        // which the kernel writes. Both live through the call.
        let ret = unsafe {
            libc::syscall(
                libc::SYS_statx,
                libc::AT_FDCWD,
                path.as_ptr(),
                0,
                STATX_DIOALIGN,
                words.as_mut_ptr(),
            )
        };
        (ret == 0 && words[MASK_WORD] & STATX_DIOALIGN != 0)
            .then(|| (words[MEMORY_ALIGN_WORD], words[OFFSET_ALIGN_WORD]))
    }

    /// `O_DIRECT` was set at open time, so there is nothing left to do.
    pub(super) fn enable_direct_io(_file: &File) -> SysResult<()> {
        Ok(())
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use std::fs::File;
    use std::os::fd::AsRawFd;

    use super::super::{SysError, SysResult};

    /// Darwin has no open-time flag for this; see [`enable_direct_io`].
    pub(super) const DIRECT_IO_OPEN_FLAG: Option<i32> = None;

    /// Darwin has no alignment rule for this to report.
    pub(super) fn direct_io_alignment(_path: &std::path::Path) -> Option<(u32, u32)> {
        None
    }

    pub(super) fn enable_direct_io(file: &File) -> SysResult<()> {
        // SAFETY: `file` owns a live descriptor and `F_NOCACHE` takes an int by
        // value.
        let ret = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_NOCACHE, 1) };
        if ret != -1 {
            return Ok(());
        }
        Err(SysError::last())
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod imp {
    use std::fs::File;

    use super::super::{SysError, SysResult};

    pub(super) const DIRECT_IO_OPEN_FLAG: Option<i32> = None;

    pub(super) fn direct_io_alignment(_path: &std::path::Path) -> Option<(u32, u32)> {
        None
    }

    pub(super) fn enable_direct_io(_file: &File) -> SysResult<()> {
        Err(SysError::Unsupported("direct_io"))
    }
}
