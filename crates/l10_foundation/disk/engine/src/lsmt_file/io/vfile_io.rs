// Ported from AgentENV storage/overlaybd/src/io/vfile_io.rs at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Strategy types that let generic code drive IO through a [`VirtualFile`]
//! while choosing between the plain methods and their `_with_ctx` counterparts
//! at the call site.
//!
//! Two implementations of each trait exist:
//! - [`DirectRead`] / [`DirectWrite`] dispatch to [`VirtualFile::read_at_into`]
//!   / [`VirtualFile::write_at`]. The resulting futures are `Send`, so
//!   background callers that submit work to a Tokio multi-thread runtime keep
//!   working unchanged.
//! - `CtxRead` / `CtxWrite` dispatch to the `_with_ctx` variants. The
//!   captured `IoCtx` borrows a `!Send` `AsyncIoRing`, so the future is
//!   also `!Send`; this matches the ublk queue handler, which runs on a
//!   `LocalSet` and submits SQEs to its own thread-local ring.
//!
//! The trait+ZST approach (instead of an `AsyncFn` closure) is required: async
//! closures that accept `&dyn VirtualFile` cannot produce HRTB-friendly
//! `AsyncFn` impls today.

use crate::lsmt_file::error::{Context, Result, bail};
use crate::lsmt_file::io::virtual_file::VirtualFile;
use bytes::Bytes;
use std::future::Future;

/// Reads bytes out of a [`VirtualFile`]. Implementations decide whether to
/// dispatch through the non-ctx [`VirtualFile`] methods or the ctx-aware
/// `_with_ctx` variants.
pub trait FileReader {
    /// Read into the caller-provided buffer. Mirrors
    /// [`VirtualFile::read_at_into`].
    fn read<'a>(
        &'a self,
        file: &'a dyn VirtualFile,
        offset: u64,
        dst: &'a mut [u8],
    ) -> impl Future<Output = Result<usize>> + 'a;

    /// Read and return an owned [`Bytes`]. Mirrors [`VirtualFile::read_at`].
    fn read_bytes<'a>(
        &'a self,
        file: &'a dyn VirtualFile,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Bytes>> + 'a;
}

/// Writes bytes into a [`VirtualFile`]. Mirrors [`FileReader`] for the write
/// path.
pub trait FileWriter {
    fn write<'a>(
        &'a self,
        file: &'a dyn VirtualFile,
        offset: u64,
        data: &'a [u8],
    ) -> impl Future<Output = Result<usize>> + 'a;

    /// Not in the ported source. Mirrors [`VirtualFile::write_bytes_at`].
    fn write_bytes<'a>(
        &'a self,
        file: &'a dyn VirtualFile,
        offset: u64,
        data: Bytes,
    ) -> impl Future<Output = Result<usize>> + Send + 'a;
}

/// Direct read strategy — dispatches to [`VirtualFile::read_at_into`].
/// Produces a `Send` future so background callers can `tokio::spawn` it.
pub struct DirectRead;

impl FileReader for DirectRead {
    fn read<'a>(
        &'a self,
        file: &'a dyn VirtualFile,
        offset: u64,
        dst: &'a mut [u8],
    ) -> impl Future<Output = Result<usize>> + 'a {
        file.read_at_into(offset, dst)
    }

    fn read_bytes<'a>(
        &'a self,
        file: &'a dyn VirtualFile,
        offset: u64,
        len: usize,
    ) -> impl Future<Output = Result<Bytes>> + 'a {
        file.read_at(offset, len)
    }
}

/// Direct write strategy — dispatches to [`VirtualFile::write_at`].
pub struct DirectWrite;

impl FileWriter for DirectWrite {
    fn write<'a>(
        &'a self,
        file: &'a dyn VirtualFile,
        offset: u64,
        data: &'a [u8],
    ) -> impl Future<Output = Result<usize>> + 'a {
        file.write_at(offset, data)
    }

    fn write_bytes<'a>(
        &'a self,
        file: &'a dyn VirtualFile,
        offset: u64,
        data: Bytes,
    ) -> impl Future<Output = Result<usize>> + Send + 'a {
        file.write_bytes_at(offset, data)
    }
}

/// Not in the ported source: the bytes that are left after a write that says it took
/// `count` of `left` bytes at `offset`. A write that takes nothing, or says it took more
/// than it was given, is an error: the caller would loop for good, or publish bytes that
/// no file holds.
fn check_written(offset: u64, left: usize, count: usize) -> Result<u64> {
    if count == 0 || count > left {
        bail!("a write of {left} byte(s) at offset {offset} took {count}");
    }
    offset.checked_add(count as u64).context("offset overflow")
}

/// Not in the ported source, which trusts one write: writes all of `data` at `offset`
/// with the given `writer`. Loops over short writes.
pub async fn write_exact<W: FileWriter>(
    writer: &W,
    file: &dyn VirtualFile,
    mut offset: u64,
    mut data: &[u8],
) -> Result<()> {
    while !data.is_empty() {
        let count = writer.write(file, offset, data).await?;
        offset = check_written(offset, data.len(), count)?;
        data = data.get(count..).unwrap_or_default();
    }
    Ok(())
}

/// [`write_exact`] for owned bytes, through [`FileWriter::write_bytes`].
pub async fn write_exact_bytes<W: FileWriter>(
    writer: &W,
    file: &dyn VirtualFile,
    mut offset: u64,
    mut data: Bytes,
) -> Result<()> {
    while !data.is_empty() {
        let count = writer.write_bytes(file, offset, data.clone()).await?;
        offset = check_written(offset, data.len(), count)?;
        data = data.slice(count..);
    }
    Ok(())
}

/// Read exactly `dst.len()` bytes from `file` starting at `offset` using the
/// given `reader`. Loops over short reads and fails on premature EOF.
///
/// Not in the ported source, which trusts the count and panics in `split_at_mut`: a
/// reader that reports more bytes than the buffer holds gives an error.
pub async fn read_exact<R: FileReader + ?Sized>(
    reader: &R,
    file: &dyn VirtualFile,
    mut offset: u64,
    mut dst: &mut [u8],
) -> Result<()> {
    while !dst.is_empty() {
        let n = reader.read(file, offset, dst).await?;
        if n == 0 {
            bail!("unexpected EOF: still need {} byte(s)", dst.len());
        }
        if n > dst.len() {
            bail!(
                "reader reported {n} byte(s) for a buffer of {} byte(s)",
                dst.len()
            );
        }
        let (_, rest) = dst.split_at_mut(n);
        dst = rest;
        offset = offset.checked_add(n as u64).context("offset overflow")?;
    }
    Ok(())
}
