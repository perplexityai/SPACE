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

use crate::lsmt_file::error::{Result, bail};
use async_trait::async_trait;
use bytes::Bytes;
use std::fmt;
use std::future::Future;
use std::sync::Arc;
use tokio::runtime::Handle;

use super::virtual_file::VirtualFile;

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

/// [`VirtualFile`] wrapper that runs every I/O operation on a fixed runtime
/// via `Handle::spawn` and awaits the result on the caller's runtime.
///
/// Only the operations remote backends actually implement are forwarded;
/// the remaining `VirtualFile` methods keep their defaults (truncate, sync,
/// xattr, seek and discard among them are not supported).
pub struct RuntimeDispatchFile {
    inner: Arc<dyn VirtualFile>,
    handle: Handle,
}

impl RuntimeDispatchFile {
    pub fn new(inner: Arc<dyn VirtualFile>, handle: Handle) -> Arc<Self> {
        Arc::new(Self { inner, handle })
    }

    /// Run `fut` on the target runtime and await its completion here.
    async fn dispatch<T, F>(&self, op: &str, fut: F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        match self.handle.spawn(fut).await {
            Ok(result) => result,
            Err(err) => bail!("remote io {op} task failed to join: {err}"),
        }
    }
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

    // `read_at_into` intentionally keeps the default (`read_at` + one copy):
    // the caller's `&mut [u8]` cannot cross into a spawned task, and remote
    // reads are bounded blocks, so the extra copy is negligible compared to
    // the network round trip.

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        let data = data.to_vec();
        self.dispatch(
            "write_at",
            async move { inner.write_at(offset, &data).await },
        )
        .await
    }

    async fn write_bytes_at(&self, offset: u64, data: Bytes) -> Result<usize> {
        let inner = Arc::clone(&self.inner);
        self.dispatch("write_bytes_at", async move {
            inner.write_bytes_at(offset, data).await
        })
        .await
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
