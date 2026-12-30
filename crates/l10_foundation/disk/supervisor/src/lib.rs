//! The protocol between the ublk-mgr program of a volume and its caller.
//!
//! One ublk-mgr program serves one volume as a block device. [`control`] has
//! the call to that program, [`control::SocketControl`], and the serving side
//! of the same protocol.

use std::time::Duration;

use tokio::time::{Instant, timeout_at};

pub mod control;

/// The instant that is `limit` after now. `None` when the clock has no
/// such instant; that is no deadline. [`Duration::MAX`] is "no limit".
pub(crate) fn after(limit: Duration) -> Option<Instant> {
    Instant::now().checked_add(limit)
}

/// Runs `call` until `deadline`. `None` means that the deadline came first.
pub(crate) async fn within<T>(
    deadline: Option<Instant>,
    call: impl Future<Output = T>,
) -> Option<T> {
    match deadline {
        Some(deadline) => timeout_at(deadline, call).await.ok(),
        None => Some(call.await),
    }
}
