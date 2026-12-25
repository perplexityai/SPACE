//! Tests that start a worker, which asks the kernel for a real io_uring.
//! Where the kernel or the sandbox refuses a ring they fail with the text of
//! `REFUSED`: they do not skip.
//!
//! Each wait of a test has the bound `LIMIT`: a completion that is lost, and
//! a worker that does not end, fail the test.

use io_uring::opcode::{Nop, Read};
use io_uring::squeue::{Entry, Entry128};
use io_uring::types::Fd;
use std::fmt::Debug;
use std::io::{Write, pipe};
use std::os::fd::AsRawFd;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::task::{Context, Poll, Waker};
use std::thread::JoinHandle;
use tokio::sync::mpsc;
use tokio::task::LocalSet;

use super::{Flag, Got, LIMIT, all, block_on, got, reporter};
use crate::io_ring::error::Error;
use crate::io_ring::uring::{AsyncIoRingBuilder, AsyncIoRingSQE};
use crate::io_ring::worker::{Completion, IoRingHandle, IoRingWorker, spawn_io_ring_worker};

const REFUSED: &str = "real_ring: the worker was refused. This test needs a kernel and a \
    sandbox that allow io_uring; it does not skip. The refused call and its errno";

/// Starts worker 3.
fn worker<S: AsyncIoRingSQE>() -> (IoRingHandle<S>, JoinHandle<Result<(), Error>>) {
    spawn_io_ring_worker(3).expect(REFUSED)
}

/// Waits for the end of the worker thread. Fails the test when the thread
/// does not end in `LIMIT`, when it panicked and when it gives an error.
fn ended_ok(thread: JoinHandle<Result<(), Error>>) {
    let (tx, rx) = channel();
    std::thread::spawn(move || tx.send(thread.join()));
    let joined = rx.recv_timeout(LIMIT);
    let ended = joined.expect("the worker did not end in the limit");
    let ended = ended.expect("the worker thread panicked");
    assert!(ended.is_ok(), "the worker ended with {ended:?}");
}

/// A closure that sends what it got to `tx`.
fn report_to<K>(tx: Sender<Got<K>>) -> impl FnOnce(Completion<K>) + Send + 'static
where
    K: Send + 'static,
{
    move |completion| {
        // A test that failed does not listen any more.
        let _test_gone = tx.send(got(completion));
    }
}

/// The `keep` of the next call of a closure, which must have a result of 0.
fn next_done<K: Debug>(rx: &Receiver<Got<K>>) -> K {
    match rx.recv_timeout(LIMIT) {
        Ok(Got::Done(0, keep)) => keep,
        other => panic!("not a result of 0 in the limit: {other:?}"),
    }
}

fn poll_once<F: Future>(fut: Pin<&mut F>) -> Poll<F::Output> {
    fut.poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn send_io_gives_the_result_of_a_nop() {
    let (handle, thread) = worker::<Entry>();
    assert_eq!(handle.worker_id, 3);
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    drop(handle);
    ended_ok(thread);
}

#[test]
fn send_io_gives_the_result_of_a_nop_on_entry128() {
    let (handle, thread) = worker::<Entry128>();
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build().into()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    drop(handle);
    ended_ok(thread);
}

#[test]
fn send_io_with_calls_the_closure_once_on_the_worker_thread() {
    let (handle, thread) = worker::<Entry>();
    let worker_thread = thread.thread().id();
    let (tx, rx) = channel();
    let report = move |completion| {
        let _test_gone = tx.send((std::thread::current().id(), got(completion)));
    };
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 5u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    assert_eq!(rx.recv_timeout(LIMIT), Ok((worker_thread, Got::Done(0, 5))));

    drop(handle);
    ended_ok(thread);
    // The closure is gone, and it made no second call.
    assert!(rx.try_iter().next().is_none());
}

#[test]
fn a_read_into_keep_fills_the_buffer_that_comes_back() {
    let (handle, thread) = worker::<Entry>();
    let (reader, mut writer) = pipe().expect("make a pipe");
    writer.write_all(b"abc").expect("write to the pipe");
    let mut keep = vec![0u8; 8];
    let entry = Read::new(Fd(reader.as_raw_fd()), keep.as_mut_ptr(), 8).build();
    let (tx, rx) = channel();
    // SAFETY: the entry names the heap memory of `keep`, which does not move
    // when `keep` moves.
    let sent = unsafe { handle.send_io_with(entry, keep, report_to(tx)) };
    assert!(sent.is_ok(), "{sent:?}");

    let filled = b"abc\0\0\0\0\0".to_vec();
    assert_eq!(rx.recv_timeout(LIMIT), Ok(Got::Done(3, filled)));
    drop(handle);
    ended_ok(thread);
}

#[test]
fn the_closure_is_called_when_nothing_awaits() {
    let (handle, thread) = worker::<Entry>();
    let (tx, rx) = channel();
    for keep in 0..3u8 {
        let report = report_to(tx.clone());
        // SAFETY: a no-op has no address in it.
        let sent = unsafe { handle.send_io_with(Nop::new().build(), keep, report) };
        assert!(sent.is_ok(), "{sent:?}");
    }
    // The test has no future, no runtime and no handle from here on: only
    // the worker knows of the three requests.
    drop((handle, tx));

    let mut keeps = [next_done(&rx), next_done(&rx), next_done(&rx)];
    keeps.sort_unstable();
    assert_eq!(keeps, [0, 1, 2]);
    ended_ok(thread);
    assert!(rx.try_iter().next().is_none());
}

#[test]
fn a_dropped_send_io_future_does_not_stop_the_request() {
    let (handle, thread) = worker::<Entry>();
    let (reader, mut writer) = pipe().expect("make a pipe");
    let buf = Box::leak(vec![0u8; 8].into_boxed_slice());
    let entry = Read::new(Fd(reader.as_raw_fd()), buf.as_mut_ptr(), 8).build();
    {
        // SAFETY: the entry names `buf`, which is leaked: it is never freed.
        let mut send = pin!(unsafe { handle.send_io(entry) });
        // The first poll puts the request in the channel of the worker.
        assert!(poll_once(send.as_mut()).is_pending());
    }

    writer.write_all(b"abc").expect("write to the pipe");
    // The worker ends after the completion of the read, and not before it.
    drop(handle);
    ended_ok(thread);
    assert_eq!(&buf[..3], b"abc");
}

#[test]
fn the_worker_ends_when_every_handle_is_dropped() {
    let (handle, thread) = worker::<Entry>();
    let clone = handle.clone();
    drop(handle);
    // One handle is left: the worker still answers.
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { clone.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    assert!(!thread.is_finished());

    drop(clone);
    ended_ok(thread);
}

#[test]
fn the_worker_waits_for_an_entry_in_flight_before_it_ends() {
    let (handle, thread) = worker::<Entry>();
    let (reader, mut writer) = pipe().expect("make a pipe");
    let mut keep = vec![0u8; 8];
    let entry = Read::new(Fd(reader.as_raw_fd()), keep.as_mut_ptr(), 8).build();
    let (tx, rx) = channel();
    // SAFETY: the entry names the heap memory of `keep`, which does not move
    // when `keep` moves.
    let sent = unsafe { handle.send_io_with(entry, keep, report_to(tx)) };
    assert!(sent.is_ok(), "{sent:?}");

    // No handle is left, and the pipe is empty: the read is in flight.
    drop(handle);
    assert!(!thread.is_finished());
    assert!(rx.try_iter().next().is_none());

    writer.write_all(b"abc").expect("write to the pipe");
    let filled = b"abc\0\0\0\0\0".to_vec();
    assert_eq!(rx.recv_timeout(LIMIT), Ok(Got::Done(3, filled)));
    ended_ok(thread);
}

#[test]
fn handles_on_two_threads_send_to_one_worker() {
    const EACH: u32 = 50;
    let (handle, thread) = worker::<Entry>();
    let (tx, rx) = channel();
    let send_all = |sender: u32| {
        let handle = handle.clone();
        let tx = tx.clone();
        move || {
            for seq in 0..EACH {
                let report = report_to(tx.clone());
                let entry = Nop::new().build();
                // SAFETY: a no-op has no address in it.
                let sent = unsafe { handle.send_io_with(entry, (sender, seq), report) };
                assert!(sent.is_ok(), "{sent:?}");
            }
        }
    };
    let senders = [0u32, 1].map(|sender| std::thread::spawn(send_all(sender)));
    for sender in senders {
        sender.join().expect("a sender thread panicked");
    }
    drop((handle, tx));

    let mut keeps: Vec<_> = (0..2 * EACH).map(|_| next_done(&rx)).collect();
    keeps.sort_unstable();
    let want = [0u32, 1].map(|sender| (0..EACH).map(move |seq| (sender, seq)));
    assert_eq!(keeps, want.into_iter().flatten().collect::<Vec<_>>());
    ended_ok(thread);
    assert!(rx.try_iter().next().is_none());
}

#[test]
fn a_closure_that_panics_does_not_stop_the_worker() {
    let (handle, thread) = worker::<Entry>();
    let (tx, rx) = channel();
    let panics = move |completion: Completion<u8>| {
        let _test_gone = tx.send(got(completion));
        panic!("the closure of this test panics: the worker must go on");
    };
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 1u8, panics) };
    assert!(sent.is_ok(), "{sent:?}");
    assert_eq!(rx.recv_timeout(LIMIT), Ok(Got::Done(0, 1)));

    // The worker still answers the next request.
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    drop(handle);
    ended_ok(thread);
}

#[test]
fn a_closure_may_send_the_next_entry() {
    let (handle, thread) = worker::<Entry>();
    let (tx, rx) = channel();
    let next = handle.clone();
    let last = report_to(tx.clone());
    let first = move |completion: Completion<u8>| {
        // SAFETY: a no-op has no address in it.
        let sent = unsafe { next.send_io_with(Nop::new().build(), 2u8, last) };
        let report = sent.map_or(Got::MayBeInFlight, |()| got(completion));
        let _test_gone = tx.send(report);
    };
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 1u8, first) };
    assert!(sent.is_ok(), "{sent:?}");
    // The closure has the last handle, and drops it on the worker thread
    // when the next request is in the channel.
    drop(handle);

    assert_eq!(rx.recv_timeout(LIMIT), Ok(Got::Done(0, 1)));
    assert_eq!(rx.recv_timeout(LIMIT), Ok(Got::Done(0, 2)));
    ended_ok(thread);
}

#[test]
fn a_worker_that_stops_with_an_entry_in_flight_reports_may_be_in_flight() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build a runtime");
    let local_set = LocalSet::new();
    let (request_tx, request_rx) = mpsc::channel(4);
    let handle = IoRingHandle {
        worker_id: 9,
        request_tx,
    };
    let (reader, _writer) = pipe().expect("make a pipe");
    let buf = Box::leak(vec![0u8; 8].into_boxed_slice());
    let entry = Read::new(Fd(reader.as_raw_fd()), buf.as_mut_ptr(), 8).build();
    let dropped = Arc::new(AtomicBool::new(false));
    let (report, rx) = reporter();
    // SAFETY: the entry names `buf`, which is leaked: it is never freed.
    let sent = unsafe { handle.send_io_with(entry, Flag(dropped.clone()), report) };
    assert!(sent.is_ok(), "{sent:?}");

    local_set.block_on(&rt, async {
        let uring = AsyncIoRingBuilder::<Entry>::new().build().expect(REFUSED);
        let ring = uring.clone();
        let worker = IoRingWorker {
            worker_id: 9,
            request_rx,
            uring,
        };
        let mut run = pin!(worker.run());
        // One poll of the worker takes the request and queues its entry.
        assert!(poll_once(run.as_mut()).is_pending());
        assert_eq!(ring.inflight_req(), 1);
        assert!(all(&rx).is_empty());
        // The worker stops here, as it does when its completion loop fails:
        // its future is dropped, with the receiver and the tasks in it.
    });
    {
        let _in_runtime = rt.enter();
        drop(local_set);
    }

    // The entry was queued, so the kernel may have it.
    assert!(matches!(all(&rx).as_slice(), [Got::MayBeInFlight]));
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(Arc::strong_count(&dropped), 2);
}
