//! Tests of `wait_for_pool_writes`: which calls of `LocalFile` it waits for, that the
//! count returns to zero when a runtime drops a queued call, and the default of the trait.
//! The pool of one thread and the task that holds it are those of `port_local_offload.rs`.

use crate::lsmt_file::backend::local::LocalFile;
use crate::lsmt_file::error::Result;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use crate::lsmt_file::tests::port_local_offload::{hold_the_pool, runtime_with_one_pool_thread};
use async_trait::async_trait;
use bytes::Bytes;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

/// One poll of `call` with a waker that does nothing.
fn poll_once<F: Future + ?Sized>(call: Pin<&mut F>) -> Poll<F::Output> {
    call.poll(&mut Context::from_waker(Waker::noop()))
}

/// Polls `call` once, which starts its pool task, and drops it.
fn start_and_drop<F: Future>(call: F) {
    assert!(poll_once(std::pin::pin!(call)).is_pending());
}

#[test]
fn each_pool_write_of_a_local_file_is_waited_for_after_its_call_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let file = LocalFile::new(dir.path().join("counted.bin")).unwrap();
    let runtime = runtime_with_one_pool_thread();
    let _context = runtime.enter();
    let starts: [fn(&LocalFile); 5] = [
        |file| start_and_drop(file.write_at(0, b"bytes")),
        |file| start_and_drop(file.write_bytes_at(0, Bytes::from_static(b"bytes"))),
        |file| start_and_drop(file.truncate(4096)),
        |file| start_and_drop(file.discard(0, 4096)),
        |file| start_and_drop(file.preallocate(0, 4096)),
    ];
    for (call, start) in starts.into_iter().enumerate() {
        let release = hold_the_pool(&runtime);
        start(&file);
        let mut wait = file.wait_for_pool_writes();
        assert!(poll_once(wait.as_mut()).is_pending(), "call {call}");
        release.send(()).unwrap();
        runtime.block_on(wait);
    }
}

#[test]
fn a_pool_write_that_a_shutdown_drops_is_no_longer_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let file = LocalFile::new(dir.path().join("shut-down.bin")).unwrap();
    let runtime = runtime_with_one_pool_thread();
    let handle = runtime.handle().clone();
    let release = hold_the_pool(&runtime);
    {
        let _context = handle.enter();
        start_and_drop(file.write_at(0, b"queued"));
    }
    // The queued write is dropped, or made, when the held thread is free again.
    runtime.shutdown_background();
    release.send(()).unwrap();
    {
        // A call on a runtime that is shut down ends with its task never run.
        let _context = handle.enter();
        let mut late = file.write_at(0, b"late");
        let _ = poll_once(late.as_mut());
    }
    runtime_with_one_pool_thread().block_on(file.wait_for_pool_writes());
}

/// A file that does not say anything of its own about its writes.
struct Plain;

#[async_trait]
impl VirtualFile for Plain {
    async fn read_at(&self, _offset: u64, _len: usize) -> Result<Bytes> {
        Ok(Bytes::new())
    }

    async fn write_at(&self, _offset: u64, data: &[u8]) -> Result<usize> {
        Ok(data.len())
    }

    async fn size(&self) -> Result<u64> {
        Ok(0)
    }
}

#[test]
fn a_file_with_the_default_has_no_pool_write_to_wait_for() {
    let wait = Plain.wait_for_pool_writes();
    assert_eq!(poll_once(std::pin::pin!(wait)), Poll::Ready(()));
}
