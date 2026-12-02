//! Relay bytes both ways between two established streams until both
//! directions end, an I/O error, cancellation or an idle deadline, and report
//! the bytes read and written per direction, which side reached end of stream
//! first, and which side and operation failed first.
use std::{io, time::Duration};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::sync::CancellationToken;

mod leg;
use leg::RelayWitness;
pub use leg::{Operation, RelayFault, Side};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("relay cancelled")]
    Cancelled,
    #[error("relay idle deadline elapsed")]
    Idle,
    #[error("relay I/O failed ({kind:?})", kind = .0.kind())]
    Io(#[source] io::Error),
}

pub struct Report {
    pub result: Result<(), Error>,
    /// Bytes read from each peer, downstream first, including data still
    /// buffered at cancellation.
    pub read: (u64, u64),
    /// Bytes successfully written, downstream-to-upstream first.
    pub written: (u64, u64),
    pub fault: Option<RelayFault>,
    /// First observed EOF, not the initiator of a connection close.
    pub first_eof: Option<Side>,
}

/// Relay until both directions end, the copy fails with an I/O error,
/// `shutdown` is cancelled, or no byte is read for `idle_timeout` (`None`
/// disables it). Progress is sampled every ten seconds, so the idle stop comes
/// less than twenty seconds after the deadline. Cancellation wins when it is
/// ready at the same time as another outcome.
pub async fn run<D, U>(
    downstream: D,
    upstream: U,
    shutdown: &CancellationToken,
    idle_timeout: Option<Duration>,
) -> Report
where
    D: AsyncRead + AsyncWrite + Unpin,
    U: AsyncRead + AsyncWrite + Unpin,
{
    let witness = RelayWitness::default();
    let result = {
        let mut downstream = witness.downstream(downstream);
        let mut upstream = witness.upstream(upstream);
        let idle = async {
            let Some(timeout) = idle_timeout else {
                return std::future::pending().await;
            };
            let mut bytes = (0, 0);
            let mut last_progress = tokio::time::Instant::now();
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                let current = witness.bytes();
                if current != bytes {
                    bytes = current;
                    last_progress = tokio::time::Instant::now();
                }
                if last_progress.elapsed() >= timeout {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            () = shutdown.cancelled() => Err(Error::Cancelled),
            () = idle => Err(Error::Idle),
            result = tokio::io::copy_bidirectional(&mut downstream, &mut upstream) => result.map(|_| ()).map_err(Error::Io),
        }
    };
    Report {
        result,
        read: witness.bytes(),
        written: witness.written(),
        fault: witness.fault(),
        first_eof: witness.closed_by(),
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod fault_tests;
