// Ported from AgentENV storage/overlaybd/src/io/dispatch_file.rs L139-311 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::*;
use crate::lsmt_file::error::FileErrorKind;
use std::sync::Mutex;
use std::time::Duration;

struct MemoryFile {
    data: Mutex<Vec<u8>>,
    /// Records the thread each operation ran on, to prove dispatch.
    op_threads: Mutex<Vec<std::thread::ThreadId>>,
}

impl MemoryFile {
    fn new(data: Vec<u8>) -> Self {
        Self {
            data: Mutex::new(data),
            op_threads: Mutex::new(Vec::new()),
        }
    }

    fn record(&self) {
        self.op_threads
            .lock()
            .unwrap()
            .push(std::thread::current().id());
    }
}

#[async_trait]
impl VirtualFile for MemoryFile {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        self.record();
        let data = self.data.lock().unwrap();
        let offset = offset as usize;
        if offset >= data.len() {
            return Ok(Bytes::new());
        }
        let end = (offset + len).min(data.len());
        Ok(Bytes::copy_from_slice(&data[offset..end]))
    }

    async fn write_at(&self, offset: u64, data: &[u8]) -> Result<usize> {
        self.record();
        let mut guard = self.data.lock().unwrap();
        let offset = offset as usize;
        let end = offset + data.len();
        if guard.len() < end {
            guard.resize(end, 0);
        }
        guard[offset..end].copy_from_slice(data);
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        self.record();
        Ok(self.data.lock().unwrap().len() as u64)
    }
}

fn spawn_shared_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("shared runtime")
}

#[tokio::test]
async fn test_remote_io_runtime_worker_count() {
    let runtime = build_remote_io_runtime(2).expect("build runtime");
    assert_eq!(runtime.metrics().num_workers(), 2);
    // `Runtime::drop` panics inside an async context; owners shut down
    // in the background instead.
    runtime.shutdown_background();
}

#[tokio::test]
async fn test_dispatch_on_remote_io_runtime() {
    let runtime = build_remote_io_runtime(1).expect("build runtime");
    let inner = Arc::new(MemoryFile::new(b"dedicated".to_vec()));
    let file = RuntimeDispatchFile::new(inner.clone(), runtime.handle().clone());

    let data = file.read_at(0, 9).await.expect("read_at");
    assert_eq!(&data[..], b"dedicated");

    let op_threads = inner.op_threads.lock().unwrap();
    assert!(
        op_threads
            .iter()
            .all(|tid| *tid != std::thread::current().id())
    );
    drop(op_threads);
    runtime.shutdown_background();
}

#[tokio::test]
async fn test_dispatch_operations_run_on_target_runtime() {
    let shared = spawn_shared_runtime();
    let inner = Arc::new(MemoryFile::new(b"hello dispatch".to_vec()));
    let file = RuntimeDispatchFile::new(inner.clone(), shared.handle().clone());

    let caller_thread = std::thread::current().id();

    let size = file.size().await.expect("size");
    assert_eq!(size, 14);
    let data = file.read_at(0, 5).await.expect("read_at");
    assert_eq!(&data[..], b"hello");
    let data = file.read_at(6, 8).await.expect("read_at tail");
    assert_eq!(&data[..], b"dispatch");
    let refused = file.write_at(0, b"HELLO").await.expect_err("write_at");
    assert_eq!(refused.to_string(), "write_at is not supported");
    let data = file.read_at(0, 5).await.expect("re-read");
    assert_eq!(&data[..], b"hello");

    // Every operation must have executed on a shared-runtime worker,
    // never on the caller's (test runtime) thread.
    let op_threads = inner.op_threads.lock().unwrap();
    assert!(!op_threads.is_empty());
    assert!(op_threads.iter().all(|tid| *tid != caller_thread));

    // Dropping a runtime inside an async context is not allowed; shut it
    // down in the background instead.
    shared.shutdown_background();
}

#[tokio::test(flavor = "current_thread")]
async fn test_dispatch_survives_caller_runtime_drop() {
    let shared = spawn_shared_runtime();
    let inner = Arc::new(MemoryFile::new(b"stable".to_vec()));
    let file = RuntimeDispatchFile::new(inner.clone(), shared.handle().clone());

    // Simulate a per-device current_thread runtime on its own OS thread
    // (the ublk queue worker model): it issues I/O and is then torn down.
    let device_file = Arc::clone(&file);
    let (tx, rx) = std::sync::mpsc::channel();
    let device_thread = std::thread::spawn(move || {
        let device_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("device runtime");
        let result = device_rt.block_on(async { device_file.read_at(0, 6).await });
        let _ = tx.send(result);
        // `device_rt` is dropped here, on a plain thread (not inside an
        // async context), mirroring queue worker teardown.
    });
    let data = rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("device result")
        .expect("read from device runtime");
    assert_eq!(&data[..], b"stable");
    assert_ne!(
        inner.op_threads.lock().unwrap()[0],
        device_thread.thread().id()
    );
    device_thread.join().expect("join device thread");

    // The dispatch target is untouched; later reads from any other
    // runtime still work.
    let data = file.read_at(0, 6).await.expect("read after device drop");
    assert_eq!(&data[..], b"stable");

    shared.shutdown_background();
}

#[tokio::test]
async fn test_read_at_into_uses_dispatched_read() {
    let shared = spawn_shared_runtime();
    let inner = Arc::new(MemoryFile::new(b"buffered".to_vec()));
    let file = RuntimeDispatchFile::new(inner.clone(), shared.handle().clone());

    let mut buf = [0u8; 8];
    let n = file.read_at_into(0, &mut buf).await.expect("read_at_into");
    assert_eq!(n, 8);
    assert_eq!(&buf, b"buffered");

    let op_threads = inner.op_threads.lock().unwrap();
    assert!(
        op_threads
            .iter()
            .all(|tid| *tid != std::thread::current().id())
    );

    shared.shutdown_background();
}

/// Serves `data`, refuses a read above `cap`, and fails as `faults` says.
struct Capped {
    data: Vec<u8>,
    cap: usize,
    /// The offset and length of each read.
    asked: Mutex<Vec<(u64, usize)>>,
    /// The offset of a read and what it does instead of giving its bytes, once
    /// for each entry.
    faults: Mutex<Vec<(u64, Fault)>>,
}

#[derive(Clone, Copy)]
enum Fault {
    Fail(std::io::ErrorKind),
    Short,
    Slow(Duration),
}

impl Capped {
    fn new(len: usize, faults: Vec<(u64, Fault)>) -> Arc<Self> {
        Arc::new(Self {
            data: (0..len).map(|i| (i % 251) as u8).collect(),
            cap: 8,
            asked: Mutex::default(),
            faults: Mutex::new(faults),
        })
    }

    fn offsets(&self) -> Vec<u64> {
        self.asked
            .lock()
            .unwrap()
            .iter()
            .map(|read| read.0)
            .collect()
    }
}

#[async_trait]
impl VirtualFile for Capped {
    async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        if len > self.cap {
            bail!("a read of {len} bytes is above the cap");
        }
        self.asked.lock().unwrap().push((offset, len));
        let fault = {
            let mut faults = self.faults.lock().unwrap();
            let found = faults.iter().position(|fault| fault.0 == offset);
            found.map(|at| faults.remove(at).1)
        };
        let start = (offset as usize).min(self.data.len());
        let mut end = (start + len).min(self.data.len());
        match fault {
            Some(Fault::Fail(kind)) => return Err(std::io::Error::from(kind).into()),
            Some(Fault::Short) => end -= 1,
            Some(Fault::Slow(wait)) => tokio::time::sleep(wait).await,
            None => {}
        }
        Ok(Bytes::copy_from_slice(&self.data[start..end]))
    }

    async fn write_at(&self, _offset: u64, _data: &[u8]) -> Result<usize> {
        bail!("no write")
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.data.len() as u64)
    }
}

/// Reads `len` bytes of `inner` in pieces of its cap, with `total` for them all.
async fn read_capped(inner: &Arc<Capped>, len: usize, total: Duration) -> (Result<usize>, Vec<u8>) {
    let shared = spawn_shared_runtime();
    let pieces = PieceSettings {
        bytes: inner.cap,
        attempts: 3,
        total,
    };
    let file = RuntimeDispatchFile::with_pieces(inner.clone(), shared.handle().clone(), pieces);
    let mut buffer = vec![0; len];
    let read = file.read_at_into(0, &mut buffer).await;
    shared.shutdown_background();
    (read, buffer)
}

const LONG: Duration = Duration::from_secs(60);

#[tokio::test]
async fn a_read_above_the_cap_is_made_of_pieces() {
    for (len, offsets) in [(16, vec![0, 8]), (17, vec![0, 8, 16])] {
        let inner = Capped::new(len, Vec::new());
        let (read, buffer) = read_capped(&inner, len, LONG).await;
        assert_eq!(read.unwrap(), len);
        assert_eq!(buffer, inner.data);
        assert_eq!(inner.offsets(), offsets);
    }
}

#[tokio::test]
async fn a_short_later_piece_gives_a_short_count() {
    let inner = Capped::new(24, vec![(8, Fault::Short)]);
    let (read, _) = read_capped(&inner, 24, LONG).await;
    assert_eq!(read.unwrap(), 15);
    assert_eq!(inner.offsets(), [0, 8]);
}

#[tokio::test]
async fn a_failed_piece_alone_is_asked_for_again() {
    let other = Fault::Fail(std::io::ErrorKind::Other);
    let inner = Capped::new(24, vec![(8, other), (8, other)]);
    let (read, buffer) = read_capped(&inner, 24, LONG).await;
    assert_eq!(read.unwrap(), 24);
    assert_eq!(buffer, inner.data);
    assert_eq!(inner.offsets(), [0, 8, 8, 8, 16]);

    let inner = Capped::new(24, vec![(8, other), (8, other), (8, other)]);
    let (read, _) = read_capped(&inner, 24, LONG).await;
    read.unwrap_err();
    assert_eq!(inner.offsets(), [0, 8, 8, 8]);
}

#[tokio::test]
async fn a_piece_of_a_changed_object_is_not_asked_for_again() {
    let changed = Fault::Fail(std::io::ErrorKind::InvalidData);
    let inner = Capped::new(24, vec![(8, changed)]);
    let (read, _) = read_capped(&inner, 24, LONG).await;
    let kind = read.unwrap_err().kind();
    assert_eq!(kind, FileErrorKind::Io(std::io::ErrorKind::InvalidData));
    assert_eq!(inner.offsets(), [0, 8]);
}

#[tokio::test(start_paused = true)]
async fn all_pieces_together_have_one_time_limit() {
    // Each piece ends well inside the limit, and the three do not.
    let slow = Fault::Slow(Duration::from_millis(400));
    let inner = Capped::new(24, vec![(0, slow), (8, slow), (16, slow)]);
    // Only this runtime has the paused clock, so the pieces run on it.
    let pieces = PieceSettings {
        bytes: inner.cap,
        attempts: 3,
        total: Duration::from_millis(1000),
    };
    let handle = tokio::runtime::Handle::current();
    let file = RuntimeDispatchFile::with_pieces(inner.clone(), handle, pieces);
    let read = file.read_at_into(0, &mut [0; 24]).await;
    let kind = read.unwrap_err().kind();
    assert_eq!(kind, FileErrorKind::Io(std::io::ErrorKind::TimedOut));
    assert_eq!(inner.offsets(), [0, 8, 16]);
}
