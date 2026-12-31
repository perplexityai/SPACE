//! Tests of the guard of a request, and of a handle on a channel that no
//! worker reads. None of them makes a ring. The tests that start a worker
//! are in `real_ring`.

mod real_ring;

use io_uring::opcode::Nop;
use io_uring::squeue::Entry;
use std::error::Error as _;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::LocalSet;

use super::{
    Completion, IoRingHandle, IoRingRequest, NotSentReason, Reply, SendIoError, drop_tasks,
};

/// The bound of each wait of these tests.
const LIMIT: Duration = Duration::from_secs(10);

const ENDED: &str = "the io ring worker has ended";

/// What a closure got, in a form that a test can compare.
#[derive(Debug, PartialEq)]
enum Got<K> {
    Done(i32, K),
    NotQueued(String, K),
    MayBeInFlight,
}

fn got<K>(completion: Completion<K>) -> Got<K> {
    match completion {
        Completion::Done { result, keep } => Got::Done(result, keep),
        Completion::NotQueued { error, keep } => Got::NotQueued(error.to_string(), keep),
        Completion::MayBeInFlight => Got::MayBeInFlight,
    }
}

/// A closure that sends what it got to the returned receiver.
fn reporter<K>() -> (
    impl FnOnce(Completion<K>) + Send + 'static,
    Receiver<Got<K>>,
)
where
    K: Send + 'static,
{
    let (tx, rx) = channel();
    let report = move |completion| {
        // A test that has failed drops its receiver before the closure is
        // called from a drop. A panic here would then come during the
        // unwind of the first one and abort the test.
        let _ = tx.send(got(completion));
    };
    (report, rx)
}

/// A guard that keeps `keep`, with a closure of `reporter`.
fn guard<K: Send + 'static>(keep: K) -> (Reply, Receiver<Got<K>>) {
    let (report, rx) = reporter();
    (Reply::new(keep, report), rx)
}

/// Every value that the closure got. The closure is gone, so no more comes.
fn all<K>(rx: &Receiver<Got<K>>) -> Vec<Got<K>> {
    rx.try_iter().collect()
}

/// Sets its flag when it is dropped.
struct Flag(Arc<AtomicBool>);

impl Drop for Flag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// A handle on a channel of `depth` requests, and the end of the channel
/// that a worker reads.
fn channel_handle(depth: usize) -> (IoRingHandle, mpsc::Receiver<IoRingRequest<Entry>>) {
    let (request_tx, request_rx) = mpsc::channel(depth);
    let handle = IoRingHandle {
        worker_id: 7,
        request_tx,
        limit: std::sync::Arc::new(tokio::sync::Semaphore::new(4096)),
        cancels: std::sync::Arc::new(tokio::sync::Semaphore::new(64)),
    };
    (handle, request_rx)
}

/// Runs `test` on a runtime with a timer and nothing else, and fails it
/// after `LIMIT`. A handle needs no more of its caller.
fn block_on<T>(test: impl Future<Output = T>) -> T {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("build a runtime");
    let ended = rt.block_on(async { tokio::time::timeout(LIMIT, test).await });
    ended.expect("the test did not end in the limit")
}

/// The result of a `send_io` whose request `worker` gets.
fn send_io_to(worker: impl FnOnce(Reply)) -> Result<i32, SendIoError> {
    let (handle, mut request_rx) = channel_handle(4);
    block_on(async {
        // SAFETY: a no-op has no address in it.
        let send = unsafe { handle.send_io(Nop::new().build()) };
        let take = async {
            let request = request_rx.recv().await;
            let IoRingRequest::Io { tx, .. } = request.expect("a request");
            worker(tx);
        };
        tokio::join!(send, take).0
    })
}

#[test]
fn done_gives_keep_back_to_the_closure() {
    let (reply, rx) = guard(vec![1u8, 2, 3]);
    reply.done(7);
    assert_eq!(all(&rx), [Got::Done(7, vec![1, 2, 3])]);
}

#[test]
fn not_queued_gives_keep_back_to_the_closure() {
    let (reply, rx) = guard(vec![1u8, 2, 3]);
    reply.not_queued(io::Error::other("no room"));
    let no_room = "no room".to_owned();
    assert_eq!(all(&rx), [Got::NotQueued(no_room, vec![1, 2, 3])]);
}

#[test]
fn a_guard_dropped_in_flight_reports_may_be_in_flight_and_does_not_drop_keep() {
    let dropped = Arc::new(AtomicBool::new(false));
    let (mut reply, rx) = guard(Flag(dropped.clone()));
    reply.pushed();
    drop(reply);

    assert!(matches!(all(&rx).as_slice(), [Got::MayBeInFlight]));
    // The kernel may still use what `keep` owns: it is leaked, not dropped.
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(Arc::strong_count(&dropped), 2);
}

#[test]
fn a_guard_dropped_before_the_push_reports_not_queued_with_keep() {
    let dropped = Arc::new(AtomicBool::new(false));
    let (reply, rx) = guard(Flag(dropped.clone()));
    drop(reply);

    let mut got = all(&rx);
    let Some(Got::NotQueued(text, keep)) = got.pop() else {
        panic!("the closure did not get \"not queued\"");
    };
    assert_eq!((text.as_str(), got.len()), (ENDED, 0));
    // `keep` came back whole: the closure drops it, and the guard did not.
    assert!(!dropped.load(Ordering::SeqCst));
    drop(keep);
    assert!(dropped.load(Ordering::SeqCst));
}

#[test]
fn the_closure_is_called_exactly_once() {
    let ends: [fn(Reply); 5] = [
        |reply| reply.done(0),
        |reply| reply.not_queued(io::Error::other("no room")),
        drop,
        |mut reply| {
            reply.pushed();
            drop(reply);
        },
        |mut reply| {
            reply.pushed();
            reply.done(0);
        },
    ];
    for (path, end) in ends.into_iter().enumerate() {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let reply = Reply::new((), move |_| {
            seen.fetch_add(1, Ordering::SeqCst);
        });
        assert_eq!(calls.load(Ordering::SeqCst), 0, "path {path}");
        end(reply);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "path {path}");
        // The guard is gone, and its closure with it.
        assert_eq!(Arc::strong_count(&calls), 1, "path {path}");
    }
}

#[test]
fn send_io_with_on_a_closed_channel_gives_every_part_back() {
    let (handle, request_rx) = channel_handle(4);
    drop(request_rx);
    let (report, rx) = reporter();
    let entry = Nop::new().build().user_data(42);
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(entry, vec![9u8], report) };

    let not_sent = sent.expect_err("the channel is closed");
    assert_eq!(not_sent.reason, NotSentReason::WorkerEnded);
    let debug = format!("{not_sent:?}");
    assert_eq!(debug, "NotSent { reason: WorkerEnded, .. }");
    assert_eq!(not_sent.entry.get_user_data(), 42);
    // The closure was not called, and it is the caller's to call.
    assert!(all(&rx).is_empty());
    let completion = Completion::Done {
        result: 1,
        keep: not_sent.keep,
    };
    (not_sent.on_completion)(completion);
    assert_eq!(all(&rx), [Got::Done(1, vec![9])]);
}

#[test]
fn send_io_with_on_a_full_channel_gives_every_part_back() {
    let (handle, request_rx) = channel_handle(1);
    let (first_report, first_rx) = reporter();
    // SAFETY: a no-op has no address in it.
    let first = unsafe { handle.send_io_with(Nop::new().build(), 1u8, first_report) };
    first.expect("the channel has room for one request");

    let (report, rx) = reporter();
    let entry = Nop::new().build().user_data(42);
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(entry, 2u8, report) };
    let not_sent = sent.expect_err("the channel is full");
    assert_eq!(not_sent.reason, NotSentReason::QueueFull);
    assert_eq!((not_sent.entry.get_user_data(), not_sent.keep), (42, 2));
    assert!(all(&first_rx).is_empty() && all(&rx).is_empty());
    (not_sent.on_completion)(Completion::MayBeInFlight);
    assert_eq!(all(&rx), [Got::MayBeInFlight]);

    // The request that waits in the channel is not queued when its worker
    // goes away.
    drop(request_rx);
    assert_eq!(all(&first_rx), [Got::NotQueued(ENDED.to_owned(), 1)]);
}

#[test]
fn send_io_on_a_closed_channel_is_not_queued() {
    let (handle, request_rx) = channel_handle(4);
    drop(request_rx);
    // SAFETY: a no-op has no address in it.
    let sent = block_on(unsafe { handle.send_io(Nop::new().build()) });
    let Err(SendIoError::NotQueued(source)) = sent else {
        panic!("not \"not queued\": {sent:?}");
    };
    assert_eq!(source.to_string(), ENDED);
}

#[test]
fn send_io_whose_request_is_dropped_in_flight_is_may_be_in_flight() {
    let sent = send_io_to(|mut tx| {
        tx.pushed();
        drop(tx);
    });
    assert!(matches!(sent, Err(SendIoError::MayBeInFlight)), "{sent:?}");

    // The other ends of a request, each with its own answer.
    let sent = send_io_to(drop);
    assert!(matches!(sent, Err(SendIoError::NotQueued(_))), "{sent:?}");
    let sent = send_io_to(|tx| tx.not_queued(io::Error::other("no room")));
    let Err(SendIoError::NotQueued(source)) = sent else {
        panic!("not \"not queued\": {sent:?}");
    };
    assert_eq!(source.to_string(), "no room");
    let sent = send_io_to(|mut tx| {
        tx.pushed();
        tx.done(-5);
    });
    assert!(matches!(sent, Ok(-5)), "{sent:?}");
}

#[test]
fn each_send_io_error_has_its_text() {
    let not_queued = SendIoError::NotQueued(io::Error::other("no room"));
    assert_eq!(not_queued.to_string(), "the entry was not queued");
    let source = not_queued.source().map(|source| source.to_string());
    assert_eq!(source.as_deref(), Some("no room"));

    let in_flight = SendIoError::MayBeInFlight;
    let text = "the worker ended; the entry may be in flight";
    assert_eq!(in_flight.to_string(), text);
    assert!(in_flight.source().is_none());
}

#[test]
fn the_handle_is_send_sync_and_clone() {
    fn send_and_sync<T: Send + Sync + 'static>(_: &T) {}
    fn send<T: Send>(_: &T) {}

    let (handle, _request_rx) = channel_handle(4);
    send_and_sync(&handle);
    let clone = handle.clone();
    assert_eq!(clone.worker_id, 7);
    assert_eq!(format!("{clone:?}"), "IoRingHandle { worker_id: 7, .. }");
    // SAFETY: a no-op has no address in it, and the future is never polled.
    let future = unsafe { clone.send_io(Nop::new().build()) };
    send(&future);
}

#[test]
fn closures_that_panic_in_the_channel_do_not_end_the_process() {
    let (handle, request_rx) = channel_handle(4);
    for keep in 0..2u8 {
        // SAFETY: a no-op has no address in it.
        let sent = unsafe {
            handle.send_io_with(Nop::new().build(), keep, |_| {
                panic!("the closure of this test panics")
            })
        };
        assert!(sent.is_ok(), "{sent:?}");
    }
    let (report, rx) = reporter();
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), 2u8, report) };
    assert!(sent.is_ok(), "{sent:?}");
    drop(request_rx);
    assert_eq!(all(&rx), [Got::NotQueued(ENDED.to_owned(), 2)]);
}

/// Records if it was dropped inside a runtime.
struct InRuntime(Arc<AtomicBool>);

impl Drop for InRuntime {
    fn drop(&mut self) {
        let inside = tokio::runtime::Handle::try_current().is_ok();
        self.0.store(inside, Ordering::SeqCst);
    }
}

#[test]
fn the_tasks_of_a_worker_are_dropped_inside_its_runtime() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("build a runtime");
    let tasks = LocalSet::new();
    let inside = Arc::new(AtomicBool::new(false));
    let probe = InRuntime(inside.clone());
    tasks.spawn_local(async move {
        let _probe = probe;
        std::future::pending::<()>().await;
    });
    drop_tasks(&rt, tasks);
    assert!(inside.load(Ordering::SeqCst));
}

#[test]
fn cancels_have_64_places_of_their_own() {
    let (handle, _request_rx) = channel_handle(128);
    let cancel = || {
        let every = io_uring::types::CancelBuilder::any();
        let entry = io_uring::opcode::AsyncCancel2::new(every).build();
        // SAFETY: a cancel of every request has no address in it.
        unsafe { handle.send_io_with(entry, (), |_: Completion<()>| {}) }
    };
    for _ in 0..64 {
        let sent = cancel();
        assert!(sent.is_ok(), "{sent:?}");
    }
    let over = cancel().map_err(|back| back.reason);
    assert_eq!(over, Err(NotSentReason::QueueFull));
    // Another entry still has its place.
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { handle.send_io_with(Nop::new().build(), (), |_: Completion<()>| {}) };
    assert!(sent.is_ok(), "{sent:?}");
}
