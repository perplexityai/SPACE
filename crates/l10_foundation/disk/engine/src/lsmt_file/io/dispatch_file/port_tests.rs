//! Tests that are added with the port.

use super::*;
use crate::lsmt_file::error::{FileError, FileErrorKind};
use crate::lsmt_file::io::virtual_file::BlockingRead;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Mutex, PoisonError};
use std::task::Poll;
use std::thread::ThreadId;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("runtime")
}

/// A file that answers the calls itself and records what it was asked.
#[derive(Default)]
struct Recorder {
    calls: Mutex<Vec<String>>,
    write_bytes_thread: Mutex<Option<ThreadId>>,
    fail: bool,
}

impl Recorder {
    fn record(&self, call: String) -> Result<()> {
        self.calls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(call);
        if self.fail {
            return Err(FileError::from(std::io::Error::from_raw_os_error(
                libc::ENOSPC,
            )));
        }
        Ok(())
    }
}

impl BlockingRead for Recorder {
    fn read_at_into_sync(&self, _offset: u64, _dst: &mut [u8]) -> Result<usize> {
        Ok(0)
    }
}

#[async_trait]
impl VirtualFile for Recorder {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.record(format!("read_at {offset} {len}"))?;
        Ok(Bytes::from_static(b"r"))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.record(format!("write_at {offset} {data:?}"))?;
        Ok(11)
    }

    async fn write_bytes_at(&self, offset: u64, data: Bytes) -> Result<usize> {
        *self.write_bytes_thread.lock().unwrap() = Some(std::thread::current().id());
        self.record(format!("write_bytes_at {offset} {data:?}"))?;
        Ok(12)
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }

    fn into_blocking_read(self: Arc<Self>) -> Option<Arc<dyn BlockingRead>> {
        Some(self)
    }

    async fn size(&self) -> Result<u64> {
        self.record("size".into())?;
        Ok(13)
    }

    async fn truncate(&self, size: u64) -> Result<()> {
        self.record(format!("truncate {size}"))
    }

    async fn sync(&self) -> Result<()> {
        self.record("sync".into())
    }

    async fn seek_data(&self, offset: u64) -> Result<Option<u64>> {
        self.record(format!("seek_data {offset}"))?;
        Ok(Some(14))
    }

    async fn seek_hole(&self, offset: u64) -> Result<Option<u64>> {
        self.record(format!("seek_hole {offset}"))?;
        Ok(Some(15))
    }

    async fn discard(&self, offset: u64, len: u64) -> Result<()> {
        self.record(format!("discard {offset} {len}"))
    }

    async fn preallocate(&self, offset: u64, len: u64) -> Result<bool> {
        self.record(format!("preallocate {offset} {len}"))?;
        Ok(true)
    }

    async fn start_writeback(&self, offset: u64, len: u64) -> Result<bool> {
        self.record(format!("start_writeback {offset} {len}"))?;
        Ok(true)
    }

    async fn evict_range(&self, offset: u64, len: u64) -> Result<()> {
        self.record(format!("evict_range {offset} {len}"))
    }

    async fn evict_all(&self) -> Result<()> {
        self.record("evict_all".into())
    }

    async fn fgetxattr(&self, name: &str) -> Result<Vec<u8>> {
        self.record(format!("fgetxattr {name}"))?;
        Ok(vec![16])
    }

    async fn flistxattr(&self) -> Result<Vec<String>> {
        self.record("flistxattr".into())?;
        Ok(vec!["user.a".into()])
    }

    async fn fsetxattr(&self, name: &str, value: &[u8], flags: i32) -> Result<()> {
        self.record(format!("fsetxattr {name} {value:?} {flags}"))
    }

    async fn fremovexattr(&self, name: &str) -> Result<()> {
        self.record(format!("fremovexattr {name}"))
    }
}

#[tokio::test]
async fn a_call_that_is_not_forwarded_gives_the_default_and_reaches_no_inner_file() {
    let runtime = runtime();
    let inner = Arc::new(Recorder::default());
    let file = RuntimeDispatchFile::new(inner.clone(), runtime.handle().clone());

    let refused = [
        ("truncate", file.truncate(8).await.unwrap_err()),
        ("sync", file.sync().await.unwrap_err()),
        ("seek_data", file.seek_data(9).await.unwrap_err()),
        ("seek_hole", file.seek_hole(10).await.unwrap_err()),
        ("discard", file.discard(17, 18).await.unwrap_err()),
        ("fgetxattr", file.fgetxattr("user.g").await.unwrap_err()),
        ("flistxattr", file.flistxattr().await.unwrap_err()),
        (
            "fsetxattr",
            file.fsetxattr("user.s", &[25], 1).await.unwrap_err(),
        ),
        (
            "fremovexattr",
            file.fremovexattr("user.r").await.unwrap_err(),
        ),
    ];
    for (call, err) in refused {
        assert_eq!(err.to_string(), format!("{call} is not supported"));
    }
    assert!(!file.preallocate(19, 20).await.unwrap());
    assert!(!file.start_writeback(21, 22).await.unwrap());
    file.evict_range(23, 24).await.unwrap();
    file.evict_all().await.unwrap();

    assert!(inner.calls.lock().unwrap().is_empty());
    runtime.shutdown_background();
}

#[tokio::test]
async fn write_bytes_at_reaches_the_inner_file_on_the_runtime() {
    let runtime = runtime();
    let inner = Arc::new(Recorder::default());
    let file = RuntimeDispatchFile::new(inner.clone(), runtime.handle().clone());

    let data = Bytes::from_static(b"ab");
    assert_eq!(file.write_bytes_at(7, data).await.unwrap(), 12);

    assert_eq!(*inner.calls.lock().unwrap(), ["write_bytes_at 7 b\"ab\""]);
    let thread = inner.write_bytes_thread.lock().unwrap().unwrap();
    assert_ne!(thread, std::thread::current().id());
    runtime.shutdown_background();
}

/// A file that takes at most 3 bytes of each write.
#[derive(Default)]
struct Short {
    taken: Mutex<Vec<u8>>,
}

#[async_trait]
impl VirtualFile for Short {
    async fn read_at(&self, _offset: u64, _len: usize) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn write_at(&self, _offset: u64, data: &[u8]) -> Result<usize> {
        let taken = data.get(..3).unwrap_or(data);
        self.taken
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(taken);
        Ok(taken.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(0)
    }
}

#[tokio::test]
async fn a_short_write_of_the_inner_file_keeps_its_count() {
    let runtime = runtime();
    let inner = Arc::new(Short::default());
    let file = RuntimeDispatchFile::new(inner.clone(), runtime.handle().clone());

    assert_eq!(file.write_at(0, b"abcdefgh").await.unwrap(), 3);
    let data = Bytes::from_static(b"ijklmnop");
    assert_eq!(file.write_bytes_at(0, data).await.unwrap(), 3);

    assert_eq!(*inner.taken.lock().unwrap(), b"abcijk");
    runtime.shutdown_background();
}

#[tokio::test]
async fn the_wrapper_does_not_hand_out_the_inner_file() {
    let runtime = runtime();
    let inner: Arc<dyn VirtualFile> = Arc::new(Recorder::default());
    assert!(inner.as_any().is_some());
    assert!(Arc::clone(&inner).into_blocking_read().is_some());

    let file = RuntimeDispatchFile::new(inner, runtime.handle().clone());
    assert!(file.as_any().is_none());
    assert_eq!(format!("{file:?}"), "RuntimeDispatchFile { .. }");
    assert!(file.into_blocking_read().is_none());
    runtime.shutdown_background();
}

#[tokio::test]
async fn an_error_of_the_inner_file_keeps_its_kind() {
    let runtime = runtime();
    let inner = Arc::new(Recorder {
        fail: true,
        ..Recorder::default()
    });
    let file = RuntimeDispatchFile::new(inner, runtime.handle().clone());
    let err = file.read_at(0, 4).await.unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOSPC));
    let err = file.size().await.unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOSPC));
    runtime.shutdown_background();
}

#[tokio::test]
async fn a_task_that_cannot_join_is_an_error_that_names_the_call() {
    let runtime = runtime();
    let handle = runtime.handle().clone();
    runtime.shutdown_background();
    let file = RuntimeDispatchFile::new(Arc::new(Recorder::default()), handle);
    let err = file.size().await.unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Other);
    assert!(
        err.to_string()
            .starts_with("remote io size task failed to join: "),
        "{err}"
    );
}

/// A file whose write waits until the test lets it go on.
struct Held {
    release: Mutex<Receiver<()>>,
    done: Sender<()>,
}

#[async_trait]
impl VirtualFile for Held {
    async fn read_at(&self, _offset: u64, _len: usize) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn write_at(&self, _offset: u64, data: &[u8]) -> Result<usize> {
        self.release
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
        tokio::task::yield_now().await;
        self.done.send(()).unwrap();
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(0)
    }
}

#[tokio::test]
async fn a_dropped_call_still_runs_to_its_end() {
    let runtime = runtime();
    let (release, held) = channel();
    let (done, finished) = channel();
    let inner = Arc::new(Held {
        release: Mutex::new(held),
        done,
    });
    let file = RuntimeDispatchFile::new(inner, runtime.handle().clone());

    let mut call = file.write_at(0, b"x");
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(call);

    release.send(()).unwrap();
    finished.recv_timeout(Duration::from_secs(10)).unwrap();
    runtime.shutdown_background();
}

#[test]
#[should_panic(expected = "Worker threads cannot be set to 0")]
fn a_runtime_of_no_workers_panics() {
    let _ = build_remote_io_runtime(0);
}

/// A file that answers each write with the next count of a list.
struct Counts {
    left: Mutex<Vec<usize>>,
}

#[async_trait]
impl VirtualFile for Counts {
    async fn read_at(&self, _offset: u64, _len: usize) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        Ok(self.left.lock().unwrap().remove(0))
    }

    async fn size(&self) -> Result<u64> {
        Ok(0)
    }
}

#[tokio::test]
async fn each_write_gives_the_count_of_its_own_call() {
    let runtime = runtime();
    let inner = Arc::new(Counts {
        left: Mutex::new(vec![3, 0, 11, 5, 0, 1]),
    });
    let file = RuntimeDispatchFile::new(inner.clone(), runtime.handle().clone());

    let mut counts = Vec::new();
    for _ in 0..3 {
        counts.push(file.write_at(0, b"abcdefgh").await.unwrap());
    }
    for _ in 0..3 {
        let data = Bytes::from_static(b"ijklmnop");
        counts.push(file.write_bytes_at(0, data).await.unwrap());
    }

    assert_eq!(counts, [3, 0, 11, 5, 0, 1]);
    assert!(inner.left.lock().unwrap().is_empty());
    runtime.shutdown_background();
}

#[tokio::test]
async fn an_error_of_a_write_is_an_error_of_the_call_and_keeps_its_kind() {
    let runtime = runtime();
    let inner = Arc::new(Recorder {
        fail: true,
        ..Recorder::default()
    });
    let file = RuntimeDispatchFile::new(inner, runtime.handle().clone());

    let err = file.write_at(0, b"ab").await.unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOSPC));
    let data = Bytes::from_static(b"cd");
    let err = file.write_bytes_at(0, data).await.unwrap_err();
    assert_eq!(err.kind(), FileErrorKind::Os(libc::ENOSPC));
    runtime.shutdown_background();
}

#[tokio::test]
async fn a_join_error_names_each_of_the_four_calls() {
    let runtime = runtime();
    let handle = runtime.handle().clone();
    runtime.shutdown_background();
    let inner = Arc::new(Recorder::default());
    let file = RuntimeDispatchFile::new(inner.clone(), handle);

    let data = Bytes::from_static(b"ab");
    let errors = [
        ("read_at", file.read_at(0, 1).await.unwrap_err()),
        ("write_at", file.write_at(0, b"ab").await.unwrap_err()),
        (
            "write_bytes_at",
            file.write_bytes_at(0, data).await.unwrap_err(),
        ),
        ("size", file.size().await.unwrap_err()),
    ];
    for (call, err) in errors {
        let start = format!("remote io {call} task failed to join: ");
        assert!(err.to_string().starts_with(&start), "{call}: {err}");
    }
    assert!(inner.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_built_runtime_names_its_threads() {
    let runtime = build_remote_io_runtime(1).unwrap();
    let name = runtime
        .spawn(async { std::thread::current().name().map(str::to_owned) })
        .await
        .unwrap();
    assert_eq!(name.as_deref(), Some("obd-remote-io"));
    runtime.shutdown_background();
}
