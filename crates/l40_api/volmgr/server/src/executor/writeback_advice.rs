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
//! once shutdown begins. Running waits are tracked so the service drain can
//! join them before it releases the service mutex.

use std::path::Path;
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
        let Ok(permit) = self.inner.permits.clone().try_acquire_owned() else {
            tracing::debug!(
                path = %path.display(),
                operation,
                "skipping page-cache advice after writeback; waits at capacity"
            );
            return WritebackAdviceAdmission::AtCapacity;
        };
        let closed = self
            .inner
            .closed
            .lock()
            .expect("writeback advice admission lock poisoned");
        if *closed {
            return WritebackAdviceAdmission::ShuttingDown;
        }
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
        drop(self.inner.tasks.spawn_blocking(move || {
            let _permit = permit;
            page_cache::advise_dontneed_after_writeback(&file, &path, operation);
        }));
        WritebackAdviceAdmission::Started
    }

    /// Stop starting waits and join the running ones within `timeout`.
    ///
    /// Returns `false` when a wait is still running at the deadline. The
    /// caller must then not release the service mutex through a normal exit.
    pub async fn shutdown(&self, timeout: std::time::Duration) -> bool {
        {
            let mut closed = self
                .inner
                .closed
                .lock()
                .expect("writeback advice admission lock poisoned");
            *closed = true;
            self.inner.tasks.close();
        }
        tokio::time::timeout(timeout, self.inner.tasks.wait())
            .await
            .is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn written_file(dir: &tempfile::TempDir) -> std::path::PathBuf {
        let path = dir.path().join("rootfs.ext4");
        std::fs::write(&path, vec![0x5a; 64 * 1024]).unwrap();
        path
    }

    #[tokio::test]
    async fn submit_starts_a_tracked_wait_and_shutdown_joins_it() {
        let temp = tempfile::tempdir().unwrap();
        let path = written_file(&temp);
        let controller = WritebackAdviceController::new();

        assert_eq!(
            controller.submit(&path, "test"),
            WritebackAdviceAdmission::Started
        );
        assert!(
            controller
                .shutdown(std::time::Duration::from_secs(10))
                .await
        );
    }

    #[tokio::test]
    async fn submit_after_shutdown_starts_nothing() {
        let temp = tempfile::tempdir().unwrap();
        let path = written_file(&temp);
        let controller = WritebackAdviceController::new();

        assert!(controller.shutdown(std::time::Duration::from_secs(1)).await);
        assert_eq!(
            controller.submit(&path, "test"),
            WritebackAdviceAdmission::ShuttingDown
        );
    }

    #[tokio::test]
    async fn submit_at_capacity_is_skipped() {
        let temp = tempfile::tempdir().unwrap();
        let path = written_file(&temp);
        let controller = WritebackAdviceController::with_concurrency(0);

        assert_eq!(
            controller.submit(&path, "test"),
            WritebackAdviceAdmission::AtCapacity
        );
    }

    #[tokio::test]
    async fn submit_of_missing_file_is_skipped() {
        let temp = tempfile::tempdir().unwrap();
        let controller = WritebackAdviceController::new();

        assert_eq!(
            controller.submit(&temp.path().join("missing"), "test"),
            WritebackAdviceAdmission::OpenFailed
        );
        assert!(controller.shutdown(std::time::Duration::from_secs(1)).await);
    }
}
