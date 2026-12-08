//! Test-only record of node-ctl's shutdown order, compiled in only with the
//! `test-hooks` feature. The binary-level handoff test reads it to check that
//! an instance releases the service mutex before its telemetry shutdown.
//!
//! Inert unless [`SHUTDOWN_EVENTS_FILE_ENV`] names a file: then each event
//! appends one line to it, in one synchronous `O_APPEND` write, so the file
//! holds the events in the order the process reached them. Without the
//! variable, an event costs one environment lookup and writes nothing.

use std::io::Write as _;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;

use pplx_space_service_mutex::ServiceMutex;

/// The file an instance appends its shutdown events to.
pub const SHUTDOWN_EVENTS_FILE_ENV: &str = "SPACE_NODE_CTL_TEST_SHUTDOWN_EVENTS_FILE";

/// A step of node-ctl's shutdown, recorded as one line of
/// [`Self::as_str`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShutdownEvent {
    /// The flock on the service mutex was released.
    ServiceMutexReleased,
    /// The binary began flushing and shutting down telemetry.
    TelemetryShutdownStarted,
    /// The binary's telemetry shutdown returned.
    TelemetryShutdownFinished,
}

impl ShutdownEvent {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ServiceMutexReleased => "service-mutex-released",
            Self::TelemetryShutdownStarted => "telemetry-shutdown-started",
            Self::TelemetryShutdownFinished => "telemetry-shutdown-finished",
        }
    }
}

/// Appends `event` to the file [`SHUTDOWN_EVENTS_FILE_ENV`] names, if any.
pub fn record(event: ShutdownEvent) {
    let Some(path) = std::env::var_os(SHUTDOWN_EVENTS_FILE_ENV) else {
        return;
    };
    record_at(Path::new(&path), event);
}

/// Appends `event` to `path`. `O_NONBLOCK` keeps the open from waiting for a
/// reader when `path` is a FIFO, which would block shutdown: the open fails
/// with `ENXIO` instead, handled like any other failure. A regular file
/// ignores the flag.
fn record_at(path: &Path, event: ShutdownEvent) {
    let line = format!("{}\n", event.as_str());
    let written = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .and_then(|mut file| file.write_all(line.as_bytes()));
    if let Err(error) = written {
        // The test that set the variable fails on the missing event.
        tracing::warn!(%error, event = event.as_str(), "failed to record a shutdown event");
    }
}

/// The service mutex once `run` starts serving, recording
/// [`ShutdownEvent::ServiceMutexReleased`] when its flock is released on any
/// path out of `run` from then on. A release on an error return during setup,
/// before `run` wraps the mutex, is not recorded.
pub(crate) struct ObservedServiceMutex(Option<ServiceMutex>);

impl ObservedServiceMutex {
    pub(crate) fn new(mutex: ServiceMutex) -> Self {
        Self(Some(mutex))
    }

    /// [`ServiceMutex::hard_exit`]: the kernel releases the flock at the
    /// process boundary, so nothing is recorded.
    pub(crate) fn hard_exit(mut self, exit_code: i32, reason: &'static str) -> ! {
        self.0
            .take()
            .expect("service mutex held until dropped")
            .hard_exit(exit_code, reason)
    }
}

impl Drop for ObservedServiceMutex {
    fn drop(&mut self) {
        if let Some(mutex) = self.0.take() {
            drop(mutex);
            record(ShutdownEvent::ServiceMutexReleased);
        }
    }
}

#[cfg(test)]
mod tests;
