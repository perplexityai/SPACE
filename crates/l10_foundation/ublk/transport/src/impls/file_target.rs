//! A target on one flat file, for tests and examples. Not from upstream.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

use pplx_space_ublk_uapi as ublk_sys;

use crate::errno::result_of;
use crate::target::SECTOR;
use crate::{
    BLOCK_SHIFT, IOBuffer, ServerLock, UVMUblkTarget, UblkDescOperation, WriteGuard, WriteMethod,
    basic_params, request_range,
};

/// Why a file is not served.
#[derive(Debug, thiserror::Error)]
pub enum FileTargetError {
    #[error("open the file")]
    Open(#[source] io::Error),
    #[error("a file of {len} bytes: not a positive multiple of 4096")]
    Size { len: u64 },
}

/// Serves a flat file as a disk with blocks of 4096 bytes.
///
/// It reads, writes and syncs with blocking calls on the thread of the queue,
/// so that a slow call stops every slot of that queue: a target for tests, not
/// for a volume. The file must keep its length while the target serves it.
#[derive(Debug)]
pub struct FileTarget {
    file: File,
    sectors: u64,
    guard: WriteGuard,
}

impl FileTarget {
    /// A writable disk on the write file of `lock`. No other path can be
    /// given.
    pub fn open(lock: &'static ServerLock) -> Result<Self, FileTargetError> {
        Self::open_with(lock.write_file(), WriteGuard::Lock(lock))
    }

    /// A read-only disk on the file at `path`. It takes no lock: the file is
    /// opened for reads only, and a write request is `EROFS`.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self, FileTargetError> {
        Self::open_with(path.as_ref(), WriteGuard::ReadOnly)
    }

    fn open_with(path: &Path, guard: WriteGuard) -> Result<Self, FileTargetError> {
        let file = OpenOptions::new()
            .read(true)
            .write(!guard.is_read_only())
            .open(path)
            .map_err(FileTargetError::Open)?;
        let len = file.metadata().map_err(FileTargetError::Open)?.len();
        if len == 0 || !len.is_multiple_of(1 << BLOCK_SHIFT) {
            return Err(FileTargetError::Size { len });
        }
        Ok(Self {
            file,
            sectors: len / SECTOR,
            guard,
        })
    }

    /// The bytes that are done, or the negated errno.
    fn serve(&self, io_desc: ublk_sys::ublksrv_io_desc, buf: &mut IOBuffer) -> Result<i32, i32> {
        match UblkDescOperation::of(&io_desc) {
            Ok(UblkDescOperation::Read) => {
                let (offset, len) = request_range(&io_desc, self.sectors, buf.len())?;
                let IOBuffer::User(user_buf) = buf;
                let data = user_buf.subslice_mut(0, len).map_err(|_| libc::EINVAL)?;
                self.file.read_exact_at(data, offset).map_err(errno)?;
                i32::try_from(len).map_err(|_| libc::EINVAL)
            }
            Ok(UblkDescOperation::Write) => {
                if self.guard.is_read_only() {
                    return Err(libc::EROFS);
                }
                let (offset, len) = request_range(&io_desc, self.sectors, buf.len())?;
                let IOBuffer::User(user_buf) = buf;
                let data = user_buf.subslice(0, len).map_err(|_| libc::EINVAL)?;
                self.file.write_all_at(data, offset).map_err(errno)?;
                i32::try_from(len).map_err(|_| libc::EINVAL)
            }
            Ok(UblkDescOperation::Flush) => {
                self.file.sync_data().map_err(errno)?;
                Ok(0)
            }
            _ => Err(libc::EOPNOTSUPP),
        }
    }
}

fn errno(error: io::Error) -> i32 {
    error.raw_os_error().unwrap_or(libc::EIO)
}

impl UVMUblkTarget for FileTarget {
    const DEV_NAME: &'static str = "file";

    fn write_guard(&self) -> WriteGuard {
        self.guard
    }

    fn write_method(&self) -> WriteMethod {
        if self.guard.is_read_only() {
            WriteMethod::NoWrites
        } else {
            WriteMethod::SystemCall
        }
    }

    fn ublk_dev_params(&self, dev_info: &ublk_sys::ublksrv_ctrl_dev_info) -> ublk_sys::ublk_params {
        basic_params(
            self.sectors,
            dev_info.max_io_buf_bytes,
            self.guard.is_read_only(),
            !self.guard.is_read_only(),
        )
    }

    async fn handle_io_request(
        &self,
        _qid: u16,
        _tag: u16,
        io_desc: ublk_sys::ublksrv_io_desc,
        buf: &mut IOBuffer,
    ) -> i32 {
        self.serve(io_desc, buf).unwrap_or_else(result_of)
    }
}
