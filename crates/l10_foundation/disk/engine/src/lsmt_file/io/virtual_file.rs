// Ported from AgentENV storage/overlaybd/src/io/virtual_file.rs L1-230 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
// src/core/fs.rs

use crate::lsmt_file::error::{Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use std::sync::Arc;

/// A synchronous positional read that needs no async runtime. Calls may run
/// on several threads at the same time.
pub trait BlockingRead: Send + Sync {
    /// Reads at `offset` into `dst` and returns the number of bytes read. A
    /// count below `dst.len()` means that the source ends there.
    fn read_at_into_sync(&self, offset: u64, dst: &mut [u8]) -> Result<usize>;
}

#[async_trait]
pub trait VirtualFile: Send + Sync {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes>;

    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        let data = self.read_at(offset, dst.len()).await?;
        let n = data.len().min(dst.len());
        let (dst, _) = dst.split_at_mut(n);
        let (data, _) = data.split_at(n);
        dst.copy_from_slice(data);
        Ok(n)
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize>;

    async fn write_bytes_at(&self, offset: u64, data: Bytes) -> Result<usize> {
        self.write_at(offset, &data).await
    }

    /// Optional downcast handle for concrete-type fast paths. The default
    /// returns `None`; implementations that want to expose their concrete
    /// type (e.g. `LocalFile` for the zfile sync-pwrite fast path) override
    /// this to return `Some(self)`.
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        None
    }

    /// This file as a [`BlockingRead`], when it has a synchronous read.
    fn into_blocking_read(self: Arc<Self>) -> Option<Arc<dyn BlockingRead>> {
        None
    }

    async fn size(&self) -> Result<u64>;

    /// Returns when no call of this file that changes it still runs on the blocking pool,
    /// also one whose future was dropped. The default returns at once: it is for a file
    /// that leaves no such work behind.
    async fn wait_for_pool_writes(&self) {}

    async fn truncate(&self, _size: u64) -> Result<()> {
        bail!("truncate is not supported")
    }

    async fn sync(&self) -> Result<()> {
        bail!("sync is not supported")
    }

    /// Not in the ported source, whose default returns `Ok(None)`, the answer of a file
    /// with no data at or after `offset`: a file that cannot search its extents returns
    /// an error, as `truncate` and `sync` do. With `Ok(None)` a scan for data would take
    /// such a file for an empty one.
    async fn seek_data(&self, _offset: u64) -> Result<Option<u64>> {
        bail!("seek_data is not supported")
    }

    /// Not in the ported source, whose default returns `Ok(None)`: an error, for the
    /// reason given at [`Self::seek_data`].
    async fn seek_hole(&self, _offset: u64) -> Result<Option<u64>> {
        bail!("seek_hole is not supported")
    }

    /// Not in the ported source. Whether a write of this range takes blocks of
    /// the disk that the file does not hold yet. A file that cannot say answers
    /// that it does.
    async fn needs_new_blocks(&self, _offset: u64, _len: u64) -> Result<bool> {
        Ok(true)
    }

    /// Discard a file range. Implementations may encode this as hole punching
    /// while preserving logical file size.
    async fn discard(&self, _offset: u64, _len: u64) -> Result<()> {
        bail!("discard is not supported")
    }

    /// Preallocate storage for `[offset, offset + len)` and extend logical size
    /// if needed so subsequent concurrent writes avoid extending-write
    /// serialization. Returns `Ok(true)` if storage was preallocated and
    /// `Ok(false)` when preallocation is unsupported by the backend or platform.
    async fn preallocate(&self, _offset: u64, _len: u64) -> Result<bool> {
        Ok(false)
    }

    /// Reserves storage for `[offset, offset + len)` without a change of the size, so
    /// that a later write there does not fail for lack of space. `Ok(false)` when the
    /// file cannot.
    async fn reserve(&self, _offset: u64, _len: u64) -> Result<bool> {
        Ok(false)
    }

    /// Initiate non-blocking background writeback for `[offset, offset + len)`.
    /// Returns `Ok(true)` if writeback was initiated and `Ok(false)` when
    /// unsupported or unnecessary (e.g. `O_DIRECT`, non-Linux, in-memory).
    async fn start_writeback(&self, _offset: u64, _len: u64) -> Result<bool> {
        Ok(false)
    }

    /// Hint that underlying cache/page-cache for a range can be evicted.
    /// Implementations may return Unsupported when not available.
    async fn evict_range(&self, _offset: u64, _len: u64) -> Result<()> {
        Ok(())
    }

    /// Hint that underlying cache/page-cache for the whole file can be evicted.
    /// Implementations may return Unsupported when not available.
    async fn evict_all(&self) -> Result<()> {
        Ok(())
    }

    /// File xattr operations, aligned with overlaybd IFileXAttr semantics.
    async fn fgetxattr(&self, _name: &str) -> Result<Vec<u8>> {
        bail!("fgetxattr is not supported")
    }

    async fn flistxattr(&self) -> Result<Vec<String>> {
        bail!("flistxattr is not supported")
    }

    async fn fsetxattr(&self, _name: &str, _value: &[u8], _flags: i32) -> Result<()> {
        bail!("fsetxattr is not supported")
    }

    async fn fremovexattr(&self, _name: &str) -> Result<()> {
        bail!("fremovexattr is not supported")
    }
}
