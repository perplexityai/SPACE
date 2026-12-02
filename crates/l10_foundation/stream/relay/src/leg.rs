//! Per-leg attribution for bidirectional relays.
//!
//! `copy_bidirectional` reports a single `io::Error` with no indication of
//! which peer produced it, so a downstream peer that hangs up mid-tunnel is
//! otherwise indistinguishable from an upstream failure. Wrapping each side
//! records the first fault, the first end-of-stream, and the bytes each peer
//! sent.

use std::io;
use std::pin::Pin;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Which peer of a relay an observation came from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Side {
    /// The first stream passed to [`crate::run`].
    Downstream,
    /// The second stream passed to [`crate::run`].
    Upstream,
}

/// The socket operation that failed on a relay leg.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Operation {
    Read,
    Write,
    Flush,
    Shutdown,
}

/// The first I/O failure in a relay: which side, and which operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RelayFault {
    side: Side,
    operation: Operation,
}

impl RelayFault {
    pub const fn side(self) -> Side {
        self.side
    }

    pub const fn operation(self) -> Operation {
        self.operation
    }
}

/// Shared first-fault and first-close cells. Both legs write to the same cells
/// so EOF describes the first observation by the relay, not causal ownership
/// of the connection close. Borrowed cells remain readable after cancellation.
#[derive(Default)]
pub(crate) struct RelayWitness {
    fault: OnceLock<RelayFault>,
    closed_by: OnceLock<Side>,
    downstream_bytes: AtomicU64,
    upstream_bytes: AtomicU64,
    downstream_written: AtomicU64,
    upstream_written: AtomicU64,
}

impl RelayWitness {
    pub(crate) fn fault(&self) -> Option<RelayFault> {
        self.fault.get().copied()
    }

    /// `None` until one peer reaches end-of-stream, so a relay torn down by
    /// shutdown is not misreported as a peer-initiated close.
    pub(crate) fn closed_by(&self) -> Option<Side> {
        self.closed_by.get().copied()
    }

    pub(crate) fn bytes(&self) -> (u64, u64) {
        (
            self.downstream_bytes.load(Ordering::Relaxed),
            self.upstream_bytes.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn written(&self) -> (u64, u64) {
        (
            self.upstream_written.load(Ordering::Relaxed),
            self.downstream_written.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn downstream<T>(&self, inner: T) -> RelayLeg<'_, T> {
        RelayLeg {
            inner,
            side: Side::Downstream,
            bytes: &self.downstream_bytes,
            written: &self.downstream_written,
            witness: self,
        }
    }

    pub(crate) fn upstream<T>(&self, inner: T) -> RelayLeg<'_, T> {
        RelayLeg {
            inner,
            side: Side::Upstream,
            bytes: &self.upstream_bytes,
            written: &self.upstream_written,
            witness: self,
        }
    }
}

pub(crate) struct RelayLeg<'a, T> {
    inner: T,
    side: Side,
    bytes: &'a AtomicU64,
    written: &'a AtomicU64,
    witness: &'a RelayWitness,
}

impl<T> RelayLeg<'_, T> {
    fn note(&self, operation: Operation, result: &Poll<io::Result<impl Sized>>) {
        if let Poll::Ready(Err(_)) = result {
            let _ = self.witness.fault.set(RelayFault {
                side: self.side,
                operation,
            });
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for RelayLeg<'_, T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(context, buffer);
        if let Poll::Ready(Ok(())) = &result {
            let read = buffer.filled().len().saturating_sub(before) as u64;
            if read == 0 {
                let _ = self.witness.closed_by.set(self.side);
            }
            self.bytes.fetch_add(read, Ordering::Relaxed);
        }
        self.note(Operation::Read, &result);
        result
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for RelayLeg<'_, T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(context, buffer);
        if let Poll::Ready(Ok(written)) = result {
            self.written.fetch_add(written as u64, Ordering::Relaxed);
        }
        self.note(Operation::Write, &result);
        result
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_flush(context);
        self.note(Operation::Flush, &result);
        result
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_shutdown(context);
        self.note(Operation::Shutdown, &result);
        result
    }
}

#[cfg(test)]
mod tests;
