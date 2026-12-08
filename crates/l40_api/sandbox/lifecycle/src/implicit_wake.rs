//! The queue guest access hands a waiting session's implicit wake to. Guest
//! access names only this trait; the service that owns lifecycle operations
//! implements it, so guest access does not reach into that service's routes
//! or operation engine.

use pplx_space_sandbox_store::direct::sandbox_listing::Sandbox;
use pplx_space_substrate::ExecutionActivityKind;
use std::fmt;

/// Queues, or joins, the system wake a session on a sandbox waits for.
#[tonic::async_trait]
pub trait ImplicitWakeQueue: Send + Sync {
    /// Queue, or join, the system wake a session on `sandbox` waits for, when
    /// it is at rest and its wake policy lets `activity` wake it. Answers
    /// whether the session should keep waiting: no only when nothing can
    /// wake `sandbox` for `activity`.
    async fn queue_implicit_wake(
        &self,
        sandbox: &Sandbox,
        activity: ExecutionActivityKind,
    ) -> Result<bool, ImplicitWakeQueueError>;
}

/// Why a wake could not be queued: the implementation's own error, which
/// formats with [`fmt::Debug`] exactly as that error does, for the caller to
/// report.
pub struct ImplicitWakeQueueError(Box<dyn fmt::Debug + Send + Sync>);

impl ImplicitWakeQueueError {
    pub fn new(error: impl fmt::Debug + Send + Sync + 'static) -> Self {
        Self(Box::new(error))
    }
}

impl fmt::Debug for ImplicitWakeQueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[cfg(test)]
mod tests;
