//! What a command in flight holds, and the future of its result. Not from
//! upstream.

use std::future::Future;
use std::io;
use std::mem::ManuallyDrop;

use tokio::sync::oneshot;

use crate::PortError;

/// The closure that ends a command; a ring gets one with each command.
pub(crate) type Done = Box<dyn FnOnce(io::Result<i32>) + Send>;

/// What the kernel may still use while a command is in flight. A drop without
/// `release` leaks it.
struct InFlight<T>(ManuallyDrop<T>);

impl<T> InFlight<T> {
    fn new(held: T) -> Self {
        Self(ManuallyDrop::new(held))
    }

    /// For a command that completed, or that certainly did not reach the
    /// kernel: nothing names the value any more.
    fn release(self) -> T {
        ManuallyDrop::into_inner(self.0)
    }
}

/// Gives `send` the closure of one command that holds `back` and `free`, and
/// returns the future of [`prepare`].
pub(crate) fn command<B, F>(
    back: B,
    free: F,
    send: impl FnOnce(Done),
) -> impl Future<Output = Result<(i32, B), PortError>> + Send
where
    B: Send + 'static,
    F: Send + 'static,
{
    let (done, completion) = prepare(back, free);
    send(done);
    completion
}

/// The closure of one command that holds `back` and `free`, and the future of
/// its result.
///
/// When the closure runs, it drops `free` and gives `back`, with the result,
/// to the future. It drops `back` when the future is gone. A closure that is
/// dropped without a call leaks both, and the future then gives
/// [`PortError::CompletionLost`].
pub(crate) fn prepare<B, F>(
    back: B,
    free: F,
) -> (
    Done,
    impl Future<Output = Result<(i32, B), PortError>> + Send,
)
where
    B: Send + 'static,
    F: Send + 'static,
{
    let (sender, completion) = oneshot::channel();
    let in_flight = InFlight::new((back, free));
    let done: Done = Box::new(move |result| {
        let (back, free) = in_flight.release();
        drop(free);
        // The send fails when the future is gone. `back` is dropped here then,
        // after the completion.
        drop(sender.send(result.map(|res| (res, back))));
    });
    let completion = async move {
        match completion.await {
            Ok(result) => result.map_err(PortError::NotSent),
            // The closure was dropped without a call.
            Err(_dropped) => Err(PortError::CompletionLost),
        }
    };
    (done, completion)
}
