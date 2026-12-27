//! Page-cache advice repeated once a pull output's writeback finishes.
//!
//! The advice issued right after a download is written drops only its clean
//! pages. The still-dirty rest stays cached after writeback, charged to this
//! container, and a later read marks it active, so it counts toward the
//! working set until the kernel reclaims it at the memory limit. Repeating the
//! advice after writeback has to wait for the disk, so it runs here, off the
//! transfer's completion path.
//!
//! The advice is only a hint, so the controller drops work rather than queue
//! it: at most [`WRITEBACK_ADVICE_CONCURRENCY`] waits run at once, which keeps
//! slow storage from filling the shared blocking pool, and nothing new starts
//! once shutdown begins. Running waits are tracked so the service can join
//! them before it releases the service mutex. The drain closes the controller
//! when it begins and joins it only after the transfer and admission drains,
//! under its own short deadline, so these hints never take time from work
//! that must reach durable state.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use pplx_space_page_cache as page_cache;
use tokio_util::task::TaskTracker;

/// Most writeback waits that run at once. Further outputs keep only the
/// immediate advice.
pub(super) const WRITEBACK_ADVICE_CONCURRENCY: usize = 2;

struct WritebackAdviceLifecycle {
    /// Set once shutdown begins. Held across admission so no task starts
    /// after the tracker closes.
    closed: std::sync::Mutex<bool>,
    permits: Arc<tokio::sync::Semaphore>,
    tasks: TaskTracker,
}

#[derive(Clone)]
pub struct WritebackAdviceController {
    inner: Arc<WritebackAdviceLifecycle>,
}

/// Whether a submitted output got a writeback wait.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum WritebackAdviceAdmission {
    Started,
    AtCapacity,
    ShuttingDown,
    OpenFailed,
}

impl WritebackAdviceController {
    pub(super) fn new() -> Self {
        Self::with_concurrency(WRITEBACK_ADVICE_CONCURRENCY)
    }

    pub(super) fn with_concurrency(concurrency: usize) -> Self {
        Self {
            inner: Arc::new(WritebackAdviceLifecycle {
                closed: std::sync::Mutex::new(false),
                permits: Arc::new(tokio::sync::Semaphore::new(concurrency)),
                tasks: TaskTracker::new(),
            }),
        }
    }

    /// Start a writeback wait for `path`, then advise its cache away.
    ///
    /// Call this while the caller still owns `path`, such as under the pull's
    /// destination lock. The file is opened here, so the wait and the advice
    /// apply to this output even if a later pull replaces the path first.
    pub(super) fn submit(&self, path: &Path, operation: &'static str) -> WritebackAdviceAdmission {
        self.submit_with(path, operation, move |file, path| {
            page_cache::advise_dontneed_after_writeback(&file, &path, operation);
        })
    }

    fn submit_with<F>(
        &self,
        path: &Path,
        operation: &'static str,
        wait: F,
    ) -> WritebackAdviceAdmission
    where
        F: FnOnce(std::fs::File, PathBuf) + Send + 'static,
    {
        let Ok(permit) = self.inner.permits.clone().try_acquire_owned() else {
            tracing::debug!(
                path = %path.display(),
                operation,
                "skipping page-cache advice after writeback; waits at capacity"
            );
            return WritebackAdviceAdmission::AtCapacity;
        };
        if self.is_closed() {
            return WritebackAdviceAdmission::ShuttingDown;
        }
        // Open before taking the admission lock, so a slow open delays only
        // this submission and never shutdown.
        let file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(error) => {
                tracing::debug!(
                    error = %error,
                    path = %path.display(),
                    operation,
                    "failed to open file for page-cache advice after writeback"
                );
                return WritebackAdviceAdmission::OpenFailed;
            }
        };
        let path = path.to_path_buf();
        let closed = self
            .inner
            .closed
            .lock()
            .expect("writeback advice admission lock poisoned");
        if *closed {
            return WritebackAdviceAdmission::ShuttingDown;
        }
        drop(self.inner.tasks.spawn_blocking(move || {
            let _permit = permit;
            wait(file, path);
        }));
        WritebackAdviceAdmission::Started
    }

    fn is_closed(&self) -> bool {
        *self
            .inner
            .closed
            .lock()
            .expect("writeback advice admission lock poisoned")
    }

    /// Stop starting waits. Running ones keep going until [`Self::wait`].
    pub fn close(&self) {
        let mut closed = self
            .inner
            .closed
            .lock()
            .expect("writeback advice admission lock poisoned");
        *closed = true;
        self.inner.tasks.close();
    }

    /// Join the running waits within `timeout`, after [`Self::close`].
    ///
    /// Returns `false` when a wait is still running at the deadline. The
    /// caller must then not release the service mutex through a normal exit.
    pub async fn wait(&self, timeout: std::time::Duration) -> bool {
        tokio::time::timeout(timeout, self.inner.tasks.wait())
            .await
            .is_ok()
    }
}

#[cfg(test)]
mod tests;
