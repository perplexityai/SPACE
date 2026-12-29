// Ported from AgentENV storage/overlaybd/src/io/dispatch_file.rs L139-311 at 468d29d6717d4a1256bbbf069a855b4c7f9dd5e9
// (https://github.com/kvcache-ai/AgentENV). Copyright (c) 2026 AgentENV. MIT License:
// see LICENSE-AgentENV.txt in this crate. Modified for SPACE by Perplexity AI.
use super::*;
use std::sync::Mutex;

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
