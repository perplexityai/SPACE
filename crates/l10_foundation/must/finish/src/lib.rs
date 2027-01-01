//! A call that must not be dropped unfinished without anyone knowing.
//!
//! A future runs only while it is awaited. A timeout, a `select!` or an early
//! return drops it, and then only `Drop` runs. A call that owns something
//! outside the process (a device, a lease, an upload) returns [`Guarded`], or
//! a future of its own that holds a [`MustFinish`], so that its [`Policy`]
//! runs when that happens. See the README.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

#[cfg(any(test, feature = "test-support"))]
pub mod sweep;

/// What a call does when it is dropped unfinished: end what it owns safely,
/// or fail loudly. There is no default: ending the process is right only where
/// the process owns the thing.
pub trait Policy {
    fn dropped_unfinished(&mut self);
}

/// Runs its policy when it is dropped before [`Self::finish`].
#[must_use = "the policy runs when this is dropped unfinished"]
#[derive(Debug)]
pub struct MustFinish<P: Policy>(Option<P>);

impl<P: Policy> MustFinish<P> {
    pub fn new(policy: P) -> Self {
        Self(Some(policy))
    }

    /// The call has ended: the policy does not run.
    pub fn finish(&mut self) {
        self.0 = None;
    }
}

impl<P: Policy> Drop for MustFinish<P> {
    fn drop(&mut self) {
        if let Some(mut policy) = self.0.take() {
            policy.dropped_unfinished();
        }
    }
}

/// `future`, guarded from before its first poll until it is ready. A drop
/// before that runs the policy, also the drop that follows a panic of a poll.
///
/// It is as `Send` as `future` and `P` are.
#[must_use = "a future does nothing unless awaited, and this one must finish"]
#[derive(Debug)]
pub struct Guarded<F, P: Policy> {
    /// First, so that the policy runs before anything of the call is dropped.
    guard: MustFinish<P>,
    future: Pin<Box<F>>,
}

impl<F: Future, P: Policy> Guarded<F, P> {
    pub fn new(policy: P, future: F) -> Self {
        Self {
            guard: MustFinish::new(policy),
            future: Box::pin(future),
        }
    }
}

impl<F: Future, P: Policy + Unpin> Future for Guarded<F, P> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        let output = ready!(this.future.as_mut().poll(cx));
        this.guard.finish();
        Poll::Ready(output)
    }
}

#[cfg(test)]
mod tests;
