//! Tests that start a worker, which asks the kernel for a real io_uring.
//! Where the kernel or the sandbox refuses a ring they fail with the text of
//! `REFUSED`: they do not skip.
//!
//! Each wait of a test has the bound `LIMIT`: a completion that is lost, and
//! a worker that does not end, fail the test.

use io_uring::opcode::{Fsync, Nop, Read, ReadFixed, Socket, Write as WriteEntry, WriteFixed};
use io_uring::squeue::{Entry, Entry128, Flags};
use io_uring::types::Fd;
use std::fmt::Debug;
use std::fs::File;
use std::io::{ErrorKind, Read as _, Write, pipe};
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::pin::{Pin, pin};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SendError, Sender, channel};
use std::task::{Context, Poll, Waker};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::{JoinSet, LocalSet};

use super::{ENDED, Flag, Got, LIMIT, all, block_on, channel_handle, got, reporter};
use crate::io_ring::error::Error;
use crate::io_ring::uring::{AsyncIoRing, AsyncIoRingBuilder, AsyncIoRingSQE};
use crate::io_ring::worker::{
    Completion, FileAndBuf, IoRingHandle, IoRingRequest, IoRingWorker, Reply, SendIoError,
    drop_tasks, logged_submit, push_request, spawn_io_ring_worker,
};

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
        limit: std::sync::Arc::new(tokio::sync::Semaphore::new(4096)),
        cancels: std::sync::Arc::new(tokio::sync::Semaphore::new(64)),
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
            submit: logged_submit(uring.clone(), 9),
            uring,
        };
        let mut run = pin!(worker.run(|| ()));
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

/// Starts worker 3 by hand on a thread of its own, as
/// `spawn_io_ring_worker` does, but with the submit that `submit` makes.
/// Returns the thread and the descriptor of the ring.
fn worker_with_submit(
    request_rx: mpsc::Receiver<IoRingRequest<Entry>>,
    submit: impl FnOnce(AsyncIoRing) -> Box<dyn Fn()> + Send + 'static,
) -> (RawFd, JoinHandle<Result<(), Error>>) {
    let (fd_tx, fd_rx) = channel();
    let thread = std::thread::spawn(move || {
        let uring = AsyncIoRingBuilder::<Entry>::new().build().expect(REFUSED);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build a runtime");
        let ring_fd = uring.ring.borrow().as_raw_fd();
        fd_tx.send(ring_fd).expect("the test waits");
        let worker = IoRingWorker {
            worker_id: 3,
            request_rx,
            submit: submit(uring.clone()),
            uring,
        };
        LocalSet::new().block_on(&rt, worker.run(|| ()))
    });
    (fd_rx.recv_timeout(LIMIT).expect(REFUSED), thread)
}

/// Puts `from` in the place of the descriptor `to`.
fn put_fd(from: &impl AsRawFd, to: RawFd) {
    // SAFETY: the call takes two numbers and no address.
    assert_eq!(unsafe { libc::dup2(from.as_raw_fd(), to) }, to);
}

/// The kernel refuses a submit: the descriptor of the ring is
/// /dev/null for that time. Then the descriptor is good again and nothing
/// else happens. The request gets its result.
#[test]
fn one_refused_submit_still_gets_an_answer() {
    let (handle, request_rx) = channel_handle(4);
    let (ring_fd, thread) = worker_with_submit(request_rx, |uring| logged_submit(uring, 3));
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    let null = std::fs::File::open("/dev/null").expect("open /dev/null");
    // SAFETY: `ring_fd` is open: the worker holds its ring while the handle
    // lives.
    let borrowed = unsafe { BorrowedFd::borrow_raw(ring_fd) };
    let saved = borrowed.try_clone_to_owned().expect("copy the descriptor");

    put_fd(&null, ring_fd);
    let (report, rx) = reporter();
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 1u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    let early = rx.recv_timeout(Duration::from_millis(100));
    put_fd(&saved, ring_fd);
    assert!(early.is_err(), "the submit was not refused: {early:?}");

    assert_eq!(next_done(&rx), 1);
    drop(handle);
    ended_ok(thread);
}

/// While the kernel refuses every submit, a caller waits its limit and gives
/// up. The worker keeps the buffer of the request and gives it back in the
/// closure, after the completion. Nothing writes it after that, and the ring
/// works on.
#[test]
fn a_request_given_up_under_a_lasting_refusal_keeps_its_buffer_to_the_completion() {
    let (handle, request_rx) = channel_handle(4);
    let (ring_fd, thread) = worker_with_submit(request_rx, |uring| logged_submit(uring, 3));
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    let null = std::fs::File::open("/dev/null").expect("open /dev/null");
    // SAFETY: `ring_fd` is open: the worker holds its ring while the handle
    // lives.
    let borrowed = unsafe { BorrowedFd::borrow_raw(ring_fd) };
    let saved = borrowed.try_clone_to_owned().expect("copy the descriptor");
    put_fd(&null, ring_fd);

    let (mut reader, mut writer) = pipe().expect("make a pipe");
    let mut byte = vec![0u8; 1];
    let read = Read::new(Fd(reader.as_raw_fd()), byte.as_mut_ptr(), 1).build();
    let (caller_tx, caller_rx) = channel();
    let (back_tx, back_rx) = channel();
    let report = move |completion: Completion<Vec<u8>>| {
        // A caller that gave up does not listen: the answer stays here, and
        // the test looks at the buffer in it.
        if let Err(SendError(late)) = caller_tx.send(got(completion)) {
            let _test_gone = back_tx.send(late);
        }
    };
    // SAFETY: the entry names the heap memory of the kept value.
    let sent = unsafe { handle.send_io_with(read, byte, report) };
    assert!(sent.is_ok(), "{sent:?}");
    // The limit of the caller. Then it gives up.
    let waited = caller_rx.recv_timeout(Duration::from_millis(100));
    assert!(
        waited.is_err(),
        "an answer while each submit fails: {waited:?}"
    );
    drop(caller_rx);
    let early = back_rx.recv_timeout(Duration::from_millis(100));
    assert!(early.is_err(), "the buffer came back too early: {early:?}");

    // The read can complete as soon as the kernel takes it.
    writer.write_all(&[7]).expect("write to the pipe");
    put_fd(&saved, ring_fd);
    let byte = match back_rx.recv_timeout(LIMIT) {
        Ok(Got::Done(1, byte)) => byte,
        other => panic!("not one byte in the limit: {other:?}"),
    };
    // A second byte, and then a new request.
    writer.write_all(&[9]).expect("write to the pipe");
    drop(writer);
    let (report, rx) = reporter();
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 2u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    assert_eq!(next_done(&rx), 2);
    // The buffer is as it came back, and the second byte is still in the pipe.
    assert_eq!(byte, [7]);
    let mut left = Vec::new();
    reader.read_to_end(&mut left).expect("read the pipe");
    assert_eq!(left, [9]);
    drop(handle);
    ended_ok(thread);
}

/// Makes the kernel refuse each submit of the ring: its descriptor is
/// /dev/null until the returned copy is put back with `put_fd`.
fn refuse_submits(ring_fd: RawFd) -> OwnedFd {
    let null = std::fs::File::open("/dev/null").expect("open /dev/null");
    // SAFETY: `ring_fd` is open: the worker holds its ring while a handle
    // lives or an entry is queued.
    let borrowed = unsafe { BorrowedFd::borrow_raw(ring_fd) };
    let saved = borrowed.try_clone_to_owned().expect("copy the descriptor");
    put_fd(&null, ring_fd);
    saved
}

/// A write that a caller gave up under a lasting refusal is still made, once
/// the kernel takes submits again: after a newer write of the same pipe.
#[test]
fn a_write_given_up_under_a_lasting_refusal_is_made_later() {
    let (handle, request_rx) = channel_handle(4);
    let (ring_fd, thread) = worker_with_submit(request_rx, |uring| logged_submit(uring, 3));
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    let saved = refuse_submits(ring_fd);

    let (mut reader, mut writer) = pipe().expect("make a pipe");
    let byte = vec![5u8];
    let write = WriteEntry::new(Fd(writer.as_raw_fd()), byte.as_ptr(), 1).build();
    let (caller_tx, caller_rx) = channel();
    let (back_tx, back_rx) = channel();
    let report = move |completion: Completion<Vec<u8>>| {
        if let Err(SendError(late)) = caller_tx.send(got(completion)) {
            let _test_gone = back_tx.send(late);
        }
    };
    // SAFETY: the entry names the heap memory of the kept value.
    let sent = unsafe { handle.send_io_with(write, byte, report) };
    assert!(sent.is_ok(), "{sent:?}");
    // The limit of the caller. Then it gives up.
    let waited = caller_rx.recv_timeout(Duration::from_millis(100));
    assert!(
        waited.is_err(),
        "an answer while each submit fails: {waited:?}"
    );
    drop(caller_rx);
    let mut fds = libc::pollfd {
        fd: reader.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `fds` is one `pollfd`, and the call gets the number 1.
    let ready = unsafe { libc::poll(&mut fds, 1, 0) };
    assert_eq!(ready, 0, "bytes in the pipe while each submit fails");
    // A newer write, not through the ring.
    writer.write_all(&[6]).expect("write to the pipe");

    put_fd(&saved, ring_fd);
    match back_rx.recv_timeout(LIMIT) {
        Ok(Got::Done(1, byte)) => assert_eq!(byte, [5]),
        other => panic!("the old write was not made in the limit: {other:?}"),
    }
    let mut both = [0u8; 2];
    reader.read_exact(&mut both).expect("read the pipe");
    assert_eq!(both, [6, 5], "the old write lands after the newer one");
    drop(handle);
    ended_ok(thread);
}

/// With each submit refused and each handle dropped, the thread of the worker
/// does not end. It ends once the kernel takes submits again.
#[test]
fn a_worker_with_a_queued_entry_ends_only_after_a_submit_is_taken() {
    let (handle, request_rx) = channel_handle(4);
    let (ring_fd, thread) = worker_with_submit(request_rx, |uring| logged_submit(uring, 3));
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    let saved = refuse_submits(ring_fd);

    let (report, rx) = reporter();
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 1u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    drop(handle);
    // No join here: it would not return.
    std::thread::sleep(Duration::from_millis(200));
    assert!(
        !thread.is_finished(),
        "the worker ended while a submit is refused"
    );
    let early = rx.try_recv();
    assert!(
        early.is_err(),
        "an answer while each submit fails: {early:?}"
    );

    put_fd(&saved, ring_fd);
    assert_eq!(next_done(&rx), 1);
    ended_ok(thread);
}

/// The kernel takes fewer entries than the queue holds, and the entry that
/// it takes does not complete: a read of an empty pipe. The entry behind it
/// gets its result all the same.
#[test]
fn an_entry_that_a_submit_leaves_queued_is_submitted_again() {
    let (handle, request_rx) = channel_handle(4);
    // Each submit takes one entry of the queue.
    let (_ring_fd, thread) = worker_with_submit(request_rx, |uring| {
        Box::new(move || {
            let ring = uring.ring.borrow();
            // SAFETY: the call gets no argument: it takes numbers only.
            let taken = unsafe { ring.submitter().enter::<libc::sigset_t>(1, 0, 0, None) };
            taken.expect("submit one entry");
        })
    });
    let (reader, mut writer) = pipe().expect("make a pipe");
    let (tx, rx) = channel();
    let mut byte = vec![0u8; 1];
    let read = Read::new(Fd(reader.as_raw_fd()), byte.as_mut_ptr(), 1).build();
    // The first closure runs on the worker thread, so both requests that it
    // sends are queued before the loop submits again. By then the worker is
    // past its start, where events of the new ring can wake it.
    let again = handle.clone();
    let send_both = move |_: Completion<()>| {
        let report = report_to(tx.clone());
        // SAFETY: the entry names the heap memory of the kept value.
        let sent = unsafe { again.send_io_with(read, byte, report) };
        assert!(sent.is_ok(), "{sent:?}");
        let report = report_to(tx);
        // SAFETY: a no-op has no address in it.
        let sent = unsafe { again.send_io_with(Nop::new().build(), Vec::new(), report) };
        assert!(sent.is_ok(), "{sent:?}");
    };
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), (), send_both) };
    assert!(sent.is_ok(), "{sent:?}");

    assert_eq!(next_done(&rx), Vec::<u8>::new());
    assert!(rx.try_recv().is_err(), "the read has no byte yet");
    writer.write_all(&[7]).expect("write to the pipe");
    match rx.recv_timeout(LIMIT) {
        Ok(Got::Done(1, byte)) => assert_eq!(byte, [7]),
        other => panic!("not one byte in the limit: {other:?}"),
    }
    // Only now: a closed channel would wake the worker for one more submit.
    drop(handle);
    ended_ok(thread);
}

/// While no submit is made, the worker waits between its tries and does
/// not spin. When the queue is empty again, it sleeps with no timer.
#[test]
fn a_submit_that_fails_for_long_is_tried_again_without_a_spin() {
    let (handle, request_rx) = channel_handle(4);
    let refused = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicUsize::new(0));
    let (refused_there, calls_there) = (refused.clone(), calls.clone());
    let (_ring_fd, thread) = worker_with_submit(request_rx, |uring| {
        Box::new(move || {
            calls_there.fetch_add(1, Ordering::SeqCst);
            if !refused_there.load(Ordering::SeqCst) {
                uring.submit_queued().expect("submit the queued entries");
            }
        })
    });
    let (report, rx) = reporter();
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 1u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    assert_eq!(rx.recv_timeout(Duration::from_millis(300)).ok(), None);
    let tries = calls.load(Ordering::SeqCst);
    assert!((4..100).contains(&tries), "{tries} tries in 300 ms");

    refused.store(false, Ordering::SeqCst);
    assert_eq!(next_done(&rx), 1);
    std::thread::sleep(Duration::from_millis(100));
    let settled = calls.load(Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(calls.load(Ordering::SeqCst), settled, "an idle worker woke");
    drop(handle);
    ended_ok(thread);
}

/// Runs `test` in a process of its own, for a test that changes a limit of
/// the whole process: other tests can run as threads of this one.
fn in_own_process(name: &str, test: impl FnOnce()) {
    const CHILD: &str = "IO_RING_CHILD_TEST";
    let module = module_path!();
    let module = module.split_once("::").map_or(module, |(_, rest)| rest);
    let name = format!("{module}::{name}");
    if std::env::var(CHILD).is_ok_and(|child| child == name) {
        return test();
    }
    let ran = Command::new(std::env::current_exe().expect("this test binary"))
        .args([name.as_str(), "--exact", "--test-threads=1"])
        .env(CHILD, &name)
        .output()
        .expect("run the test binary");
    let stdout = String::from_utf8_lossy(&ran.stdout);
    let stderr = String::from_utf8_lossy(&ran.stderr);
    assert!(
        ran.status.success() && stdout.contains("1 passed"),
        "{}\n{stdout}\n{stderr}",
        ran.status
    );
}

/// From now on the process may open no new descriptor.
fn allow_no_new_fd() {
    allow_fds_below(0);
}

#[test]
fn a_completion_loop_that_fails_is_the_error_of_the_worker() {
    in_own_process(
        "a_completion_loop_that_fails_is_the_error_of_the_worker",
        || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build a runtime");
            let (handle, request_rx) = channel_handle(8);
            let (report, rx) = reporter();
            // SAFETY: a no-op has no address in it.
            let sent = unsafe { handle.send_io_with(Nop::new().build(), 1u8, report) };
            assert!(sent.is_ok(), "{sent:?}");
            let uring = AsyncIoRingBuilder::<Entry>::new().build().expect(REFUSED);
            let worker = IoRingWorker {
                worker_id: 7,
                request_rx,
                submit: logged_submit(uring.clone(), 7),
                uring,
            };
            // The loop fails at its first call: the copy of the descriptor.
            allow_no_new_fd();
            let tasks = LocalSet::new();
            let ended = tasks.block_on(&rt, async {
                tokio::time::timeout(LIMIT, worker.run(|| ())).await
            });
            assert!(
                matches!(&ended, Ok(Err(Error::Kernel("dup ring fd", _)))),
                "{ended:?}"
            );
            drop_tasks(&rt, tasks);
            let answers = all(&rx);
            assert!(
                matches!(answers[..], [Got::NotQueued(..) | Got::MayBeInFlight]),
                "{answers:?}"
            );
        },
    );
}

/// A sender has its place in the channel when the completion loop fails, and
/// sends after that. The worker waits for the request and answers it, while
/// the handle lives.
#[test]
fn a_failed_worker_answers_a_request_sent_while_it_closes() {
    in_own_process(
        "a_failed_worker_answers_a_request_sent_while_it_closes",
        || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build a runtime");
            let (handle, request_rx) = channel_handle(8);
            let (queued_report, queued_rx) = reporter();
            // SAFETY: a no-op has no address in it.
            let sent = unsafe { handle.send_io_with(Nop::new().build(), 1u8, queued_report) };
            assert!(sent.is_ok(), "{sent:?}");
            let place = handle.request_tx.try_reserve().expect("a place");
            let uring = AsyncIoRingBuilder::<Entry>::new().build().expect(REFUSED);
            let worker = IoRingWorker {
                worker_id: 7,
                request_rx,
                submit: logged_submit(uring.clone(), 7),
                uring,
            };
            // The loop fails at its first call: the copy of the descriptor.
            allow_no_new_fd();
            let (report, rx) = reporter();
            let tasks = LocalSet::new();
            let ended = tasks.block_on(&rt, async {
                let mut run = pin!(worker.run(|| ()));
                assert!(
                    poll_once(run.as_mut()).is_pending(),
                    "the worker did not wait for the reserved place"
                );
                place.send(IoRingRequest::Io {
                    entry: Nop::new().build(),
                    tx: Reply::new(2u8, report),
                });
                tokio::time::timeout(LIMIT, run).await
            });
            assert!(
                matches!(&ended, Ok(Err(Error::Kernel("dup ring fd", _)))),
                "{ended:?}"
            );
            assert_eq!(all(&rx), [Got::NotQueued(ENDED.to_owned(), 2)]);
            drop_tasks(&rt, tasks);
            let queued = all(&queued_rx);
            assert!(
                matches!(queued[..], [Got::NotQueued(..) | Got::MayBeInFlight]),
                "{queued:?}"
            );
            assert_eq!(handle.limit.available_permits(), 4096);
        },
    );
}

#[test]
fn a_ring_that_is_refused_at_the_start_is_an_error() {
    in_own_process("a_ring_that_is_refused_at_the_start_is_an_error", || {
        // A worker first: where every ring is refused, this test must not
        // pass.
        let (handle, thread) = worker::<Entry>();
        drop(handle);
        ended_ok(thread);
        allow_no_new_fd();
        let refused = spawn_io_ring_worker::<Entry>(5).err();
        assert!(
            matches!(&refused, Some(Error::Kernel("create io uring", _))),
            "{refused:?}"
        );
    });
}

#[test]
fn a_push_that_is_refused_reports_not_queued() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build a runtime");
    let (report, rx) = reporter();
    LocalSet::new().block_on(&rt, async {
        let ring = AsyncIoRingBuilder::<Entry>::new().build().expect(REFUSED);
        let mut waits = JoinSet::new();
        let held = ring.ring.borrow_mut();
        let tx = Reply::new(1u8, report);
        push_request(&ring, Nop::new().build(), tx, &mut waits);
        drop(held);
        let joined = waits.join_next().await.expect("one task");
        assert!(joined.is_ok(), "{joined:?}");
        assert_eq!(ring.inflight_req(), 0);
    });
    let busy = "the ring is borrowed".to_owned();
    assert_eq!(all(&rx), [Got::NotQueued(busy, 1u8)]);
}

#[test]
fn an_entry_that_posts_no_completion_on_success_is_refused() {
    const REFUSAL: &str =
        "IOSQE_CQE_SKIP_SUCCESS is refused: a success of the entry would post no completion";
    let (handle, thread) = worker::<Entry>();
    let (report, rx) = reporter();
    let nop = Nop::new().build().flags(Flags::SKIP_SUCCESS);
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(nop, 1u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    let refused = Got::NotQueued(REFUSAL.to_owned(), 1u8);
    assert_eq!(rx.recv_timeout(LIMIT), Ok(refused));

    // With another flag beside it, and through `send_io`.
    let nop = Nop::new().build();
    let nop = nop.flags(Flags::ASYNC | Flags::SKIP_SUCCESS);
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(nop) });
    assert!(
        matches!(&sent, Err(SendIoError::NotQueued(err)) if err.to_string() == REFUSAL),
        "{sent:?}"
    );
    // Another flag alone is not refused.
    let nop = Nop::new().build().flags(Flags::ASYNC);
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(nop) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    drop(handle);
    ended_ok(thread);

    let (handle, thread) = worker::<Entry128>();
    let nop = Entry128::from(Nop::new().build()).flags(Flags::SKIP_SUCCESS);
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(nop) });
    assert!(matches!(sent, Err(SendIoError::NotQueued(_))), "{sent:?}");
    drop(handle);
    ended_ok(thread);
}

/// `send` refuses `entry` with `refusal`, in both entry sizes: no slot is
/// taken and nothing is queued. The worker answers "not queued" through both
/// of its send calls.
fn refused_on_every_path(entry: impl Fn() -> Entry, refusal: &str) {
    refused_by_send::<Entry>(entry(), refusal);
    refused_by_send::<Entry128>(entry().into(), refusal);

    let (handle, thread) = worker::<Entry>();
    let (report, rx) = reporter();
    // SAFETY: no entry of these tests has an address in it.
    let sent = unsafe { handle.send_io_with(entry(), 1u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    let refused = Got::NotQueued(refusal.to_owned(), 1u8);
    assert_eq!(rx.recv_timeout(LIMIT), Ok(refused));
    drop(handle);
    ended_ok(thread);

    let (handle, thread) = worker::<Entry128>();
    // SAFETY: as above.
    let sent = block_on(unsafe { handle.send_io(entry().into()) });
    assert!(
        matches!(&sent, Err(SendIoError::NotQueued(err)) if err.to_string() == refusal),
        "{sent:?}"
    );
    drop(handle);
    ended_ok(thread);
}

fn refused_by_send<S: AsyncIoRingSQE + From<Entry>>(entry: S, refusal: &str) {
    let ring = AsyncIoRingBuilder::<S>::new().build().expect(REFUSED);
    // SAFETY: no entry of these tests has an address in it.
    let sent = unsafe { ring.send(entry) };
    let refused = sent
        .map(|_| ())
        .map_err(|err| (err.kind(), err.to_string()));
    assert_eq!(refused, Err((ErrorKind::InvalidInput, refusal.to_owned())));
    assert_eq!(ring.inflight_req(), 0);
    assert_eq!(ring.submit_queued().expect("submit"), 0);
    // The next entry gets slot 0 in its first generation.
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { ring.send(Nop::new().build().into()) };
    assert_eq!(sent.expect("queue a no-op").as_user_data(), 1 << 32);
}

const LINK_REFUSAL: &str =
    "IOSQE_IO_LINK and IOSQE_IO_HARDLINK are refused: a submit can split a chain of entries";

#[test]
fn a_linked_entry_is_refused() {
    let entry = || Nop::new().build().flags(Flags::IO_LINK);
    refused_on_every_path(entry, LINK_REFUSAL);
}

#[test]
fn a_hard_linked_entry_is_refused() {
    let entry = || Nop::new().build().flags(Flags::IO_HARDLINK);
    refused_on_every_path(entry, LINK_REFUSAL);
}

#[test]
fn an_entry_that_lets_the_kernel_pick_its_buffer_is_refused() {
    let entry = || {
        let read = Read::new(Fd(0), std::ptr::null_mut(), 0).buf_group(0);
        read.build().flags(Flags::BUFFER_SELECT)
    };
    refused_on_every_path(
        entry,
        "IOSQE_BUFFER_SELECT is refused: the number of the buffer that the kernel picks would be lost",
    );
}

#[test]
fn an_entry_that_makes_a_descriptor_is_refused() {
    let entry = || Socket::new(libc::AF_UNIX, libc::SOCK_STREAM, 0).build();
    refused_on_every_path(
        entry,
        "the opcode of the entry is refused: send does not take it",
    );
}

/// The allowed opcodes that no other test sends.
#[test]
fn a_sync_and_fixed_io_are_taken() {
    let file = tempfile::tempfile().expect("make a file");
    let builder = AsyncIoRingBuilder::<Entry>::new().nr_sparse_buffer(1);
    let ring = builder.build().expect(REFUSED);
    let buf = Box::leak(Box::new([7u8; 4]));
    // SAFETY: the buffer is leaked, so it is valid for ever.
    let slot = unsafe { ring.register_buffer(buf) }.expect("register a buffer");
    let slot = u16::try_from(slot).expect("a small index");
    let fd = Fd(file.as_raw_fd());
    let entries = [
        WriteFixed::new(fd, buf.as_ptr(), 4, slot).build(),
        Fsync::new(fd).build(),
        ReadFixed::new(fd, buf.as_mut_ptr(), 4, slot).build(),
    ];
    for entry in entries {
        // SAFETY: the buffer is leaked and the file outlives the ring.
        let sent = unsafe { ring.send(entry) };
        assert!(sent.is_ok(), "{:?}", sent.err());
    }
    assert_eq!(ring.inflight_req(), 3);
}

/// The caller drops its file while the write is queued, and opens another
/// one, which would get the number of a closed descriptor. The bytes land in
/// the first file.
#[test]
fn a_write_keeps_its_file_when_the_caller_drops_it() {
    let dir = tempfile::tempdir().expect("make a directory");
    let (first, second) = (dir.path().join("first"), dir.path().join("second"));
    let (handle, request_rx) = channel_handle(4);
    let (ring_fd, thread) = worker_with_submit(request_rx, |uring| logged_submit(uring, 3));
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    let saved = refuse_submits(ring_fd);

    let file = Arc::new(File::create(&first).expect("create the first file"));
    let (report, rx) = reporter();
    let sent = handle.write_at(file.clone(), b"data".to_vec(), 0, report);
    assert!(sent.is_ok(), "{sent:?}");
    drop(file);
    let _other = File::create(&second).expect("create the second file");
    put_fd(&saved, ring_fd);
    let (result, bytes): (i32, &[u8]) = if kernel_takes_noappend() {
        (4, b"data")
    } else {
        (-libc::EOPNOTSUPP, b"")
    };
    match rx.recv_timeout(LIMIT) {
        Ok(Got::Done(got, (_, buf))) => {
            assert_eq!((got, buf.as_slice()), (result, &b"data"[..]));
        }
        other => panic!("no result in the limit: {other:?}"),
    }
    assert_eq!(std::fs::read(&first).expect("read the first file"), bytes);
    assert_eq!(std::fs::read(&second).expect("read the second file"), b"");
    drop(handle);
    ended_ok(thread);
}

#[test]
fn a_read_at_an_offset_fills_the_buffer_that_comes_back() {
    let dir = tempfile::tempdir().expect("make a directory");
    let path = dir.path().join("file");
    std::fs::write(&path, b"abcdef").expect("write the file");
    let (handle, thread) = worker::<Entry128>();
    let file = Arc::new(File::open(&path).expect("open the file"));
    let (report, rx) = reporter();
    let sent = handle.read_at(file, vec![0u8; 3], 2, report);
    assert!(sent.is_ok(), "{sent:?}");
    match rx.recv_timeout(LIMIT) {
        Ok(Got::Done(3, (_, buf))) => assert_eq!(buf, b"cde"),
        other => panic!("not three bytes read in the limit: {other:?}"),
    }
    drop(handle);
    ended_ok(thread);
}

/// The bytes land at the offset, and not at the start or at the end.
#[test]
fn a_write_at_an_offset_lands_at_the_offset() {
    let dir = tempfile::tempdir().expect("make a directory");
    let path = dir.path().join("file");
    std::fs::write(&path, b"abcdef").expect("write the file");
    let (handle, thread) = worker::<Entry>();
    let file = File::options().write(true).open(&path);
    let file = Arc::new(file.expect("open the file"));
    let (report, rx) = reporter();
    let sent = handle.write_at(file, b"xy".to_vec(), 3, report);
    assert!(sent.is_ok(), "{sent:?}");
    let (result, bytes) = if kernel_takes_noappend() {
        (2, b"abcxyf")
    } else {
        (-libc::EOPNOTSUPP, b"abcdef")
    };
    match rx.recv_timeout(LIMIT) {
        Ok(Got::Done(got, (_, buf))) => {
            assert_eq!((got, buf.as_slice()), (result, &b"xy"[..]));
        }
        other => panic!("no result in the limit: {other:?}"),
    }
    assert_eq!(std::fs::read(&path).expect("read the file"), bytes);
    drop(handle);
    ended_ok(thread);
}

/// Says if the kernel takes `RWF_NOAPPEND`, which `write_at` sets: it does
/// from Linux 6.9. An older one refuses the write and writes nothing.
fn kernel_takes_noappend() -> bool {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease");
    let release = release.expect("read the kernel release");
    let mut numbers = release.split(|c: char| !c.is_ascii_digit());
    let mut next = || numbers.next().and_then(|n| n.parse::<u32>().ok());
    (next(), next()) >= (Some(6), Some(9))
}

/// Sets `O_APPEND` on the open file of `file`.
fn set_append(file: &File) {
    // SAFETY: the call takes a number and no memory.
    let set = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETFL, libc::O_APPEND) };
    assert_eq!(set, 0, "{}", std::io::Error::last_os_error());
}

/// `ab` was written at offset 2 of the file `0123456789` while it had
/// `O_APPEND`.
fn landed_at_the_offset(rx: &Receiver<Got<FileAndBuf>>, path: &std::path::Path) {
    let (result, bytes) = if kernel_takes_noappend() {
        (2, "01ab456789")
    } else {
        (-libc::EOPNOTSUPP, "0123456789")
    };
    match rx.recv_timeout(LIMIT) {
        Ok(Got::Done(got, _)) => assert_eq!(got, result),
        other => panic!("no result in the limit: {other:?}"),
    }
    assert_eq!(std::fs::read_to_string(path).expect("read the file"), bytes);
}

#[test]
fn a_write_at_an_offset_of_an_append_file_does_not_append() {
    let dir = tempfile::tempdir().expect("make a directory");
    let path = dir.path().join("file");
    std::fs::write(&path, b"0123456789").expect("write the file");
    let (handle, thread) = worker::<Entry>();
    let file = File::options().append(true).open(&path);
    let file = Arc::new(file.expect("open the file"));
    let (report, rx) = reporter();
    let sent = handle.write_at(file, b"ab".to_vec(), 2, report);
    assert!(sent.is_ok(), "{sent:?}");
    landed_at_the_offset(&rx, &path);
    drop(handle);
    ended_ok(thread);
}

/// Another descriptor of the same open file sets `O_APPEND` while the write
/// waits for its submit.
#[test]
fn a_write_at_an_offset_does_not_append_when_the_flag_is_set_later() {
    let dir = tempfile::tempdir().expect("make a directory");
    let path = dir.path().join("file");
    std::fs::write(&path, b"0123456789").expect("write the file");
    let (handle, request_rx) = channel_handle(4);
    let (ring_fd, thread) = worker_with_submit(request_rx, |uring| logged_submit(uring, 3));
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    assert!(matches!(sent, Ok(0)), "{sent:?}");
    let saved = refuse_submits(ring_fd);

    let file = File::options().write(true).open(&path);
    let file = Arc::new(file.expect("open the file"));
    let other = file.try_clone().expect("duplicate the descriptor");
    let (report, rx) = reporter();
    let sent = handle.write_at(file, b"ab".to_vec(), 2, report);
    assert!(sent.is_ok(), "{sent:?}");
    set_append(&other);
    put_fd(&saved, ring_fd);
    landed_at_the_offset(&rx, &path);
    drop(handle);
    ended_ok(thread);
}

/// An entry that is refused for its skip flag is not counted as in flight,
/// and takes no slot: the next entry gets slot 0 in its first generation.
#[test]
fn a_refused_skip_flag_takes_no_slot() {
    let ring = AsyncIoRingBuilder::<Entry>::new().build().expect(REFUSED);
    let skip = Nop::new().build().flags(Flags::SKIP_SUCCESS);
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { ring.send(skip) };
    assert!(sent.is_err());
    assert_eq!(ring.inflight_req(), 0);
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { ring.send(Nop::new().build()) };
    let fut = sent.expect("queue a no-op");
    assert_eq!(fut.as_user_data(), 1 << 32);
}

/// The kernel reads the offset `u64::MAX` as "at the position of the file".
#[test]
fn an_offset_above_the_largest_is_refused_by_read_at_and_write_at() {
    let dir = tempfile::tempdir().expect("make a directory");
    let path = dir.path().join("file");
    std::fs::write(&path, b"abcdef").expect("write the file");
    let (handle, thread) = worker::<Entry>();
    let file = File::options().read(true).write(true).open(&path);
    let file = Arc::new(file.expect("open the file"));
    for offset in [u64::MAX, 1 << 63] {
        let (report, _rx) = reporter();
        let sent = handle.write_at(file.clone(), b"xy".to_vec(), offset, report);
        let back = sent.expect_err("a write at this offset is refused");
        assert_eq!(format!("{:?}", back.reason), "OffsetTooLarge");
        assert_eq!(back.keep.1, b"xy");

        let (report, _rx) = reporter();
        let sent = handle.read_at(file.clone(), vec![0u8; 3], offset, report);
        let back = sent.expect_err("a read at this offset is refused");
        assert_eq!(format!("{:?}", back.reason), "OffsetTooLarge");
    }
    // The largest offset itself is sent, and the kernel answers it.
    let (report, rx) = reporter();
    let sent = handle.read_at(file, vec![0u8; 3], u64::MAX >> 1, report);
    assert!(sent.is_ok(), "{sent:?}");
    let answer = rx.recv_timeout(LIMIT);
    assert!(matches!(answer, Ok(Got::Done(..))), "{answer:?}");
    assert_eq!(std::fs::read(&path).expect("read the file"), b"abcdef");
    drop(handle);
    ended_ok(thread);
}

/// The worker has at most 4096 requests without an end. The next one is
/// refused with every part, `send_io` waits, and both work again when the
/// requests have ended.
#[test]
fn a_worker_holds_at_most_4096_requests() {
    let (handle, thread) = worker::<Entry>();
    let (reader, writer) = pipe().expect("make a pipe");
    let reader = Arc::new(File::from(OwnedFd::from(reader)));
    let (done_tx, done_rx) = channel();
    for _ in 0..4096 {
        let done_tx = done_tx.clone();
        let sent = handle.read_at(reader.clone(), vec![0u8; 1], 0, move |completion| {
            let ended = matches!(completion, Completion::Done { result: 0, .. });
            let _test_gone = done_tx.send(ended);
        });
        assert!(sent.is_ok(), "{sent:?}");
    }
    // The channel is empty again, so a refusal is not one of a full channel.
    let empty = Instant::now();
    while handle.request_tx.capacity() < handle.request_tx.max_capacity() {
        assert!(
            empty.elapsed() < LIMIT,
            "the worker did not take the requests"
        );
        std::thread::yield_now();
    }
    let (report, _rx) = reporter();
    let sent = handle.read_at(reader, vec![0u8; 3], 0, report);
    let back = sent.expect_err("the request over the limit is refused");
    assert_eq!(format!("{:?}", back.reason), "QueueFull");
    assert_eq!(back.keep.1.len(), 3);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build a runtime");
    rt.block_on(async {
        // SAFETY: a no-op has no address in it.
        let mut waits = pin!(unsafe { handle.send_io(Nop::new().build()) });
        let early = tokio::time::timeout(Duration::from_millis(200), waits.as_mut()).await;
        assert!(early.is_err(), "send_io did not wait: {early:?}");
        drop(writer);
        let ended = tokio::time::timeout(LIMIT, waits).await;
        assert!(matches!(ended, Ok(Ok(0))), "{ended:?}");
    });
    for _ in 0..4096 {
        assert_eq!(done_rx.recv_timeout(LIMIT), Ok(true));
    }
    let (report, rx) = reporter();
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 1u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    assert_eq!(rx.recv_timeout(LIMIT), Ok(Got::Done(0, 1)));
    drop(handle);
    ended_ok(thread);
}

/// Runs `send` on the worker thread, beside a local task of the worker that
/// yields until the returned flag is set: the thread does not sleep.
fn beside_a_yielding_task(
    handle: &IoRingHandle,
    send: impl FnOnce(&IoRingHandle) + Send + 'static,
) -> Arc<AtomicBool> {
    let stop = Arc::new(AtomicBool::new(false));
    let (next, stopped) = (handle.clone(), stop.clone());
    let start = move |_: Completion<()>| {
        tokio::task::spawn_local(async move {
            while !stopped.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        });
        send(&next);
    };
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), (), start) };
    assert!(sent.is_ok(), "{sent:?}");
    stop
}

#[test]
fn a_read_completes_while_a_local_task_keeps_yielding() {
    let (handle, thread) = worker::<Entry>();
    let zero = Arc::new(File::open("/dev/zero").expect("open /dev/zero"));
    let (report, rx) = reporter();
    let stop = beside_a_yielding_task(&handle, move |handle| {
        let sent = handle.read_at(zero, vec![9u8; 1], 0, report);
        assert!(sent.is_ok(), "{sent:?}");
    });
    let answer = rx.recv_timeout(LIMIT);
    stop.store(true, Ordering::SeqCst);
    assert!(
        matches!(&answer, Ok(Got::Done(1, (_, buf))) if buf == &[0]),
        "no byte while the task yields: {answer:?}"
    );
    drop(handle);
    ended_ok(thread);
}

/// The kernel refuses the entry before the read, and takes the read all the
/// same.
#[test]
fn a_read_behind_a_refused_entry_completes_while_a_task_keeps_yielding() {
    let (handle, thread) = worker::<Entry>();
    let zero = Arc::new(File::open("/dev/zero").expect("open /dev/zero"));
    let (bad_report, bad_rx) = reporter();
    let (report, rx) = reporter();
    let stop = beside_a_yielding_task(&handle, move |handle| {
        let flags = io_uring::types::FsyncFlags::from_bits_retain(2);
        let bad = Fsync::new(Fd(zero.as_raw_fd())).flags(flags).build();
        // SAFETY: a sync has no address in it, and `zero` is kept.
        let sent = unsafe { handle.send_io_with(bad, zero.clone(), bad_report) };
        assert!(sent.is_ok(), "{sent:?}");
        let sent = handle.read_at(zero, vec![9u8; 1], 0, report);
        assert!(sent.is_ok(), "{sent:?}");
    });
    let bad = bad_rx.recv_timeout(LIMIT);
    let answer = rx.recv_timeout(LIMIT);
    stop.store(true, Ordering::SeqCst);
    assert!(
        matches!(bad, Ok(Got::Done(code, _)) if code == -libc::EINVAL),
        "the first entry was not refused: {bad:?}"
    );
    assert!(
        matches!(&answer, Ok(Got::Done(1, (_, buf))) if buf == &[0]),
        "no byte while the task yields: {answer:?}"
    );
    drop(handle);
    ended_ok(thread);
}

/// The kernel takes every entry behind one that it refuses, so a burst of
/// refused entries does not cost the cancel behind it a submit for each.
#[test]
fn a_cancel_behind_refused_entries_takes_no_submit_for_each() {
    let (handle, request_rx) = channel_handle(128);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let (_ring_fd, thread) = worker_with_submit(request_rx, |uring| {
        let submit = logged_submit(uring, 3);
        Box::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            submit();
        })
    });
    let (reader, writer) = pipe().expect("make a pipe");
    let reader = Arc::new(File::from(OwnedFd::from(reader)));
    let (report, read_rx) = reporter();
    let sent = handle.read_at(reader, vec![0u8; 1], 0, report);
    assert!(sent.is_ok(), "{sent:?}");

    let (bad_tx, bad_rx) = channel();
    let (report, cancel_rx) = reporter();
    let (before_tx, before_rx) = channel();
    let (next, counted) = (handle.clone(), calls.clone());
    // Runs on the worker thread, so the worker finds all 65 requests queued.
    let send_all = move |_: Completion<()>| {
        let _test_gone = before_tx.send(counted.load(Ordering::SeqCst));
        for _ in 0..64 {
            let flags = io_uring::types::FsyncFlags::from_bits_retain(2);
            let bad = Fsync::new(Fd(-1)).flags(flags).build();
            // SAFETY: a sync has no address in it.
            let sent = unsafe { next.send_io_with(bad, (), report_to(bad_tx.clone())) };
            assert!(sent.is_ok(), "{sent:?}");
        }
        // SAFETY: a cancel of every request has no address in it.
        let sent = unsafe { next.send_io_with(cancel_all(), (), report) };
        assert!(sent.is_ok(), "{sent:?}");
    };
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), (), send_all) };
    assert!(sent.is_ok(), "{sent:?}");

    assert_canceled(&read_rx);
    assert_eq!(cancel_rx.recv_timeout(LIMIT), Ok(Got::Done(1, ())));
    let before = before_rx.recv_timeout(LIMIT).expect("the burst was sent");
    let submits = calls.load(Ordering::SeqCst) - before;
    // The worker submits after each batch of at most 32 requests.
    assert!(submits <= 3, "{submits} submits for 65 entries");
    for _ in 0..64 {
        let bad = bad_rx.recv_timeout(LIMIT);
        assert_eq!(bad, Ok(Got::Done(-libc::EINVAL, ())));
    }
    drop(handle);
    ended_ok(thread);
    drop(writer);
}

/// A cancel of every request of the ring.
fn cancel_all() -> Entry {
    let every = io_uring::types::CancelBuilder::any();
    io_uring::opcode::AsyncCancel2::new(every).build()
}

fn assert_canceled<K: Debug>(rx: &Receiver<Got<K>>) {
    match rx.recv_timeout(LIMIT) {
        Ok(Got::Done(code, _)) if code == -libc::ECANCELED => {}
        other => panic!("not canceled in the limit: {other:?}"),
    }
}

/// Fills a worker with 4096 reads of a pipe whose writer stays open, has
/// `cancel` send `cancel_all`, and drops the handle: the worker ends.
fn a_full_worker_is_canceled_by(cancel: impl FnOnce(&IoRingHandle)) {
    let (handle, thread) = worker::<Entry>();
    let (reader, writer) = pipe().expect("make a pipe");
    let reader = Arc::new(File::from(OwnedFd::from(reader)));
    let (tx, rx) = channel();
    for _ in 0..4096 {
        let sent = handle.read_at(reader.clone(), vec![0u8; 1], 0, report_to(tx.clone()));
        assert!(sent.is_ok(), "{sent:?}");
    }
    cancel(&handle);
    for _ in 0..4096 {
        assert_canceled(&rx);
    }
    drop(handle);
    ended_ok(thread);
    drop(writer);
}

#[test]
fn a_full_worker_takes_a_cancel_from_send_io_with() {
    a_full_worker_is_canceled_by(|handle| {
        let (report, rx) = reporter();
        // SAFETY: a cancel of every request has no address in it.
        let sent = unsafe { handle.send_io_with(cancel_all(), (), report) };
        assert!(sent.is_ok(), "the cancel was refused: {sent:?}");
        assert_eq!(rx.recv_timeout(LIMIT), Ok(Got::Done(4096, ())));
    });
}

#[test]
fn a_full_worker_takes_a_cancel_from_send_io() {
    a_full_worker_is_canceled_by(|handle| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build a runtime");
        let canceled = rt.block_on(async {
            // SAFETY: a cancel of every request has no address in it.
            let cancel = unsafe { handle.send_io(cancel_all()) };
            tokio::time::timeout(LIMIT, cancel).await
        });
        assert!(matches!(canceled, Ok(Ok(4096))), "{canceled:?}");
    });
}

const DRAIN_REFUSAL: &str =
    "IOSQE_IO_DRAIN is refused: it holds later entries, a cancel too, behind all earlier ones";

#[test]
fn a_drained_entry_is_refused() {
    let entry = || Nop::new().build().flags(Flags::IO_DRAIN);
    refused_on_every_path(entry, DRAIN_REFUSAL);
}

/// A drained no-op behind a read that does not end would hold the cancel
/// behind it for ever.
#[test]
fn a_cancel_behind_a_drain_still_ends_the_read() {
    let (handle, thread) = worker::<Entry>();
    let (reader, writer) = pipe().expect("make a pipe");
    let reader = Arc::new(File::from(OwnedFd::from(reader)));
    let (report, read_rx) = reporter();
    let sent = handle.read_at(reader, vec![0u8; 1], 0, report);
    assert!(sent.is_ok(), "{sent:?}");
    let (report, drain_rx) = reporter();
    let drain = Nop::new().build().flags(Flags::IO_DRAIN);
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(drain, 1u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    let (report, _cancel_rx) = reporter();
    // SAFETY: a cancel of every request has no address in it.
    let sent = unsafe { handle.send_io_with(cancel_all(), (), report) };
    assert!(sent.is_ok(), "{sent:?}");

    assert_canceled(&read_rx);
    let refused = Got::NotQueued(DRAIN_REFUSAL.to_owned(), 1u8);
    assert_eq!(drain_rx.recv_timeout(LIMIT), Ok(refused));
    drop(handle);
    ended_ok(thread);
    drop(writer);
}

/// Lets the process open no descriptor of the number `limit` or above.
fn allow_fds_below(limit: libc::rlim_t) {
    let mut now = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `now` is a valid rlimit for the call to write.
    let read = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut now) };
    assert_eq!(read, 0);
    now.rlim_cur = limit;
    // SAFETY: `now` is a valid rlimit for the call to read.
    let set = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &now) };
    assert_eq!(set, 0);
}

/// Raises the limit on descriptors one by one, so that each step of the start
/// is the first to be refused at some limit. A worker that `spawn` returns
/// has all it needs.
#[test]
fn a_ring_that_cannot_be_watched_is_an_error_of_spawn() {
    in_own_process("a_ring_that_cannot_be_watched_is_an_error_of_spawn", || {
        let (handle, thread) = worker::<Entry>();
        drop(handle);
        ended_ok(thread);
        let mut watch_refused = false;
        for limit in 3..256 {
            allow_fds_below(limit);
            match spawn_io_ring_worker::<Entry>(5) {
                Err(Error::Kernel("dup ring fd", _)) => watch_refused = true,
                Err(_) => {}
                Ok((handle, thread)) => {
                    drop(handle);
                    ended_ok(thread);
                    assert!(watch_refused, "no limit refused the watcher");
                    return;
                }
            }
        }
        panic!("no worker below the limit");
    });
}
