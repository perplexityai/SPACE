// Ported from AgentENV storage/overlaybd/src/io/dispatch_file.rs L1-135 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
//! Dispatch `VirtualFile` operations onto a fixed tokio runtime.
//!
//! # Why this exists
//!
//! The remote backends (OSS via opendal/reqwest, registryfs via reqwest)
//! spawn per-connection driver tasks with a bare `tokio::spawn`, which binds
//! the task — and therefore the pooled HTTP connection — to whatever runtime
//! happens to poll the request. Meanwhile every ublk queue worker runs a
//! dedicated per-device `current_thread` runtime that is dropped when the
//! device is torn down. The reqwest connection pool is effectively shared
//! process-wide (opendal 0.55 defaults every operator to a global static
//! client, and `ImageService` caches operators per bucket on top of that),
//! so without dispatch, pooled connections end up owned by a random device's
//! runtime:
//!
//! * reads issued by device B may be driven by device A's queue thread, so
//!   B's latency couples to A's scheduling (and to anything blocking A's
//!   `LocalSet` thread), and
//! * tearing down device A drops its runtime and kills every connection
//!   task spawned there — including connections device B is actively using.
//!
//! Wrapping remote files in [`RuntimeDispatchFile`] pins all network I/O to
//! a fixed, long-lived runtime — a dedicated per-`ImageService` runtime, or
//! the `ImageService`'s constructing runtime when `remoteIoWorkers` is 0 —
//! decoupling connection lifetimes from any single device's lifecycle.

use crate::lsmt_file::error::{FileError, FileErrorKind, Result, bail};
use crate::lsmt_file::io::local_try;
use async_trait::async_trait;
use bytes::Bytes;
use std::fmt;
use std::future::Future;
use std::io::{self, ErrorKind};
use std::sync::Arc;
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::time::Instant;

use super::virtual_file::VirtualFile;
use crate::ranged_read::RangePlan;

/// How [`RuntimeDispatchFile`] splits a `read_at_into` that is larger than one
/// piece. Tests use small numbers.
#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub struct PieceSettings {
    /// The most bytes of one piece. Above 0.
    pub bytes: usize,
    /// The most attempts for one piece.
    pub attempts: u32,
    /// The time limit of all pieces of one read together.
    pub total: Duration,
}

impl Default for PieceSettings {
    /// A piece is what one plan of a ranged read holds, so a read that one plan
    /// can take is not split.
    fn default() -> Self {
        Self {
            bytes: usize::try_from(RangePlan::MAX_PLAN_BYTES).unwrap_or(usize::MAX),
            attempts: 3,
            total: Duration::from_secs(15 * 60),
        }
    }
}

/// Build the dedicated runtime that drives all remote image I/O of one
/// `ImageService`: [`RuntimeDispatchFile`] operations, the file-cache
/// background workers, and the background-download scheduler all run here
/// (see the module docs above). Only used when the overlaybd global config
/// sets `remoteIoWorkers` to a positive value; with `remoteIoWorkers = 0`
/// the `ImageService` dispatches onto the runtime that constructed it
/// instead (e.g. unit tests).
///
/// The owner must shut the runtime down with
/// [`Runtime::shutdown_background`] once it is done with it: `Runtime::drop`
/// shuts the blocking pool down with a blocking wait that panics inside an
/// async context, and `ImageService` teardown paths run inside one (tests,
/// the daemon's main runtime). See `ImageServiceInner`'s `Drop` impl.
///
/// [`Runtime::shutdown_background`]: tokio::runtime::Runtime::shutdown_background
///
/// # Panics
///
/// Panics when `workers` is 0.
pub fn build_remote_io_runtime(workers: usize) -> Result<tokio::runtime::Runtime> {
    let built = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .thread_name("obd-remote-io")
        .enable_all()
        .build();
    match built {
        Ok(runtime) => Ok(runtime),
        Err(err) => bail!("build remote io runtime: {err}"),
    }
}

/// [`VirtualFile`] wrapper for reads only. It runs `read_at` and `size` of the
/// inner file on a fixed runtime via `Handle::spawn` and awaits the result on
/// the caller's runtime.
///
/// Every call that would change the file is refused with an error that names
/// it, before a task is spawned or the inner file is touched: `write_at`,
/// `write_bytes_at` and `preallocate` here, `truncate`, `discard`, `fsetxattr`
/// and `fremovexattr` by the defaults of the trait. The other methods keep
/// their defaults too.
///
/// A read whose future is dropped goes on in the background, and its bytes are
/// thrown away. The task never has the caller's buffer: `read_at_into` reads
/// with `read_at` and copies in the caller's own future. So the buffer is the
/// caller's again as soon as that future is dropped, and nothing writes into it
/// later.
///
/// A `read_at_into` of more than one piece (1 GiB, what one plan of a ranged
/// read holds) is made of `read_at` calls of one piece each, in order, into the
/// one buffer. A piece that fails is asked for again, up to three times in all,
/// but not after an error of kind `InvalidData`, such as that of an object that
/// has changed. All pieces together have 15 minutes. The buffer counts only
/// after `Ok`, and a count below its length means that the file ends there.
pub struct RuntimeDispatchFile {
    inner: Arc<dyn VirtualFile>,
    handle: Handle,
    pieces: PieceSettings,
}

impl RuntimeDispatchFile {
    pub fn new(inner: Arc<dyn VirtualFile>, handle: Handle) -> Arc<Self> {
        Self::with_pieces(inner, handle, PieceSettings::default())
    }

    #[doc(hidden)]
    pub fn with_pieces(
        inner: Arc<dyn VirtualFile>,
        handle: Handle,
        pieces: PieceSettings,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner,
            handle,
            pieces,
        })
    }

    async fn read_in_pieces(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        let PieceSettings {
            bytes,
            attempts,
            total,
        } = self.pieces;
        let deadline = Instant::now() + total;
        let mut done = 0;
        for piece in dst.chunks_mut(bytes) {
            let at = offset.saturating_add(done as u64);
            let mut attempt = 1;
            let data = loop {
                match self.read_piece(at, piece.len(), deadline, total).await {
                    Ok(data) => break data,
                    Err(error)
                        if attempt < attempts
                            && error.kind() != FileErrorKind::Io(ErrorKind::InvalidData)
                            && Instant::now() < deadline =>
                    {
                        attempt += 1;
                    }
                    Err(error) => return Err(error),
                }
            };
            let read = copy_front(&data, piece);
            done += read;
            if read < piece.len() {
                break;
            }
        }
        Ok(done)
    }

    /// One `read_at` on the target runtime that ends at `deadline`. The timer
    /// is the target runtime's: the caller's runtime may have none.
    async fn read_piece(
        &self,
        offset: u64,
        len: usize,
        deadline: Instant,
        total: Duration,
    ) -> Result<Bytes> {
        let inner = Arc::clone(&self.inner);
        self.dispatch("read_at_into", async move {
            let left = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(left, inner.read_at(offset, len)).await {
                Ok(read) => read,
                Err(_) => Err(FileError::from(io::Error::new(
                    ErrorKind::TimedOut,
                    format!("a read in pieces did not end within {total:?}"),
                ))),
            }
        })
        .await
    }

    /// Run `fut` on the target runtime and await its completion here.
    async fn dispatch<T, F>(&self, op: &str, fut: F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        // The task is new: the try of the caller goes with it.
        match self
            .handle
            .spawn(local_try::carry(local_try::current(), fut))
            .await
        {
            Ok(result) => result,
            Err(err) => bail!("remote io {op} task failed to join: {err}"),
        }
    }
}

/// Copies the front of `data` into `dst` and returns the count of bytes.
fn copy_front(data: &[u8], dst: &mut [u8]) -> usize {
    let count = data.len().min(dst.len());
    let (dst, _) = dst.split_at_mut(count);
    let (data, _) = data.split_at(count);
    dst.copy_from_slice(data);
    count
}

impl fmt::Debug for RuntimeDispatchFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeDispatchFile")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl VirtualFile for RuntimeDispatchFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let inner = Arc::clone(&self.inner);
        self.dispatch("read_at", async move { inner.read_at(offset, len).await })
            .await
    }

    // The caller's `&mut [u8]` cannot cross into a spawned task, so each read
    // is copied once here.
    async fn read_at_into(&self, offset: u64, dst: &mut [u8]) -> Result<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        if dst.len() <= self.pieces.bytes {
            let data = self.read_at(offset, dst.len()).await?;
            return Ok(copy_front(&data, dst));
        }
        self.read_in_pieces(offset, dst).await
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("write_at is not supported")
    }

    async fn write_bytes_at(&self, _offset: u64, _data: Bytes) -> Result<usize> {
        bail!("write_bytes_at is not supported")
    }

    // The default answers `Ok(false)`, which is no refusal.
    async fn preallocate(&self, _offset: u64, _len: u64) -> Result<bool> {
        bail!("preallocate is not supported")
    }

    async fn size(&self) -> Result<u64> {
        let inner = Arc::clone(&self.inner);
        self.dispatch("size", async move { inner.size().await })
            .await
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod port_tests;
