//! The protocol between the ublk-mgr program of a volume and its caller.
//!
//! One ublk-mgr program serves one volume as a block device. [`control`] has
//! the call to that program, [`control::SocketControl`], and the serving side
//! of the same protocol.
//!
//! The crate is for Linux: elsewhere it is empty.

#![cfg(target_os = "linux")]

use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use tokio::time::{Instant, timeout_at};

pub mod control;

/// The instant that is `limit` after now. `None` when the clock has no
/// such instant; that is no deadline. [`Duration::MAX`] is "no limit".
pub(crate) fn after(limit: Duration) -> Option<Instant> {
    Instant::now().checked_add(limit)
}

/// Whether `deadline` has come.
pub(crate) fn expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

/// Runs `call` until `deadline`. `None` means that the deadline came first:
/// `call` is not polled from then on, and what it ends with then is dropped.
pub(crate) async fn within<T>(
    deadline: Option<Instant>,
    call: impl Future<Output = T>,
) -> Option<T> {
    let Some(at) = deadline else {
        return Some(call.await);
    };
    let mut call = pin!(call);
    // `timeout_at` polls the call before it looks at the clock, and a call
    // that is ready by then would win however late it is.
    let call = std::future::poll_fn(|context| {
        if expired(deadline) {
            return Poll::Pending;
        }
        call.as_mut().poll(context)
    });
    let done = timeout_at(at, call).await.ok();
    done.filter(|_| !expired(deadline))
}
