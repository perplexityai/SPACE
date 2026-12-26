//! Tests of `send` and of the completion loop on a real io_uring. Each test
//! runs on a current-thread runtime, inside a `LocalSet`, and ends after
//! `LIMIT` at the latest: a completion that is lost fails the test.
//!
//! No runtime of these tests submits for them. A test calls `submit_queued`
//! where a thread of a caller would call it before it sleeps.

use io_uring::opcode::{
    AsyncCancel, AsyncCancel2, MsgRingData, MsgRingSendFd, Nop, PollAdd, Read, Splice, Tee,
    Write as WriteEntry,
};
use io_uring::squeue::{Entry, Entry128};
use io_uring::types::{CancelBuilder, DestinationSlot, Fd, Fixed};
use std::cell::RefCell;
use std::io::{ErrorKind, Read as _, Write, pipe};
use std::os::fd::{AsRawFd, RawFd};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::task::{JoinHandle, LocalSet};

use super::REFUSED;
use crate::io_ring::{AsyncIoRing, AsyncIoRingBuilder, AsyncIoRingSQE, Error, RingFuture};

const LIMIT: Duration = Duration::from_secs(10);

fn sized<S: AsyncIoRingSQE>(sqe: usize, cqe: usize) -> AsyncIoRingBuilder<'static, S> {
    AsyncIoRingBuilder::new().sqe_entries(sqe).cqe_entries(cqe)
}

/// Runs `test` on a current-thread runtime, inside a `LocalSet`.
fn in_runtime(test: impl Future<Output = ()>) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build a runtime");
    let bounded = async { tokio::time::timeout(LIMIT, test).await };
    let ended = LocalSet::new().block_on(&rt, bounded);
    assert!(ended.is_ok(), "no end in {LIMIT:?}: a completion was lost");
}

fn spawn_loop<S: AsyncIoRingSQE>(ring: &AsyncIoRing<S>) -> JoinHandle<Result<(), Error>> {
    let ring = ring.clone();
    tokio::task::spawn_local(async move { ring.handle_completion().await })
}

/// Makes a ring, runs its completion loop as a local task and runs `test`.
fn on_ring<S, T, F>(builder: AsyncIoRingBuilder<'static, S>, test: T)
where
    S: AsyncIoRingSQE,
    T: FnOnce(AsyncIoRing<S>) -> F,
    F: Future<Output = ()>,
{
    in_runtime(async move {
        let ring = builder.build().expect(REFUSED);
        let completion = spawn_loop(&ring);
        test(ring).await;
        assert!(!completion.is_finished(), "the completion loop ended");
        completion.abort();
    });
}

/// Sends a no-op.
fn nop<S: AsyncIoRingSQE + From<Entry>>(ring: &AsyncIoRing<S>) -> RingFuture {
    // SAFETY: a no-op has no address in it.
    let sent = unsafe { ring.send(Nop::new().build().into()) };
    sent.expect("send a no-op")
}

/// Sends a read of `fd` into leaked memory of `len` bytes. Returns the
/// future and the memory, for the test to read after the completion.
fn read(ring: &AsyncIoRing, fd: RawFd, len: usize) -> (RingFuture, &'static mut [u8]) {
    let buf = Box::leak(vec![0; len].into_boxed_slice());
    let len = u32::try_from(len).expect("a short read");
    let entry = Read::new(Fd(fd), buf.as_mut_ptr(), len).build();
    // SAFETY: the entry names `buf`, which is leaked: it is valid for ever,
    // also when a failed test leaves the entry in flight.
    let sent = unsafe { ring.send(entry) };
    (sent.expect("send a read"), buf)
}

/// Pushes a no-op past `send`, with a `user_data` of the test.
fn push_foreign(ring: &AsyncIoRing, user_data: u64) {
    let entry = Nop::new().build().user_data(user_data);
    let mut ring = ring.ring.borrow_mut();
    let mut queue = ring.submission();
    // SAFETY: a no-op has no address in it.
    let pushed = unsafe { queue.push(&entry) };
    pushed.expect("room in the submission queue");
}

fn submit<S: AsyncIoRingSQE>(ring: &AsyncIoRing<S>) -> usize {
    ring.submit_queued().expect("submit the queued entries")
}

/// Sends a no-op and waits for it. The completion queue keeps the order, so
/// every completion that the kernel made before this call is reaped when it
/// returns.
async fn settle(ring: &AsyncIoRing) {
    let fut = nop(ring);
    submit(ring);
    assert_eq!(fut.await, 0);
}

/// Enters the kernel and lets the completion loop run, until `done` holds.
/// The limit of the test bounds it.
async fn until<S: AsyncIoRingSQE>(ring: &AsyncIoRing<S>, done: impl Fn(&AsyncIoRing<S>) -> bool) {
    while !done(ring) {
        submit(ring);
        tokio::task::yield_now().await;
    }
}

fn is_pending(fut: &mut RingFuture) -> bool {
    let mut cx = Context::from_waker(Waker::noop());
    Pin::new(fut).poll(&mut cx).is_pending()
}

/// The low half of a `user_data`: the index of its slot.
fn index_of(fut: &RingFuture) -> u64 {
    fut.as_user_data() & 0xffff_ffff
}

#[test]
fn a_nop_completes_with_zero() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let fut = nop(&ring);
        assert!(fut.as_user_data() >= 1 << 32);
        assert_eq!(ring.inflight_req(), 1);
        assert_eq!(submit(&ring), 1);
        assert_eq!(fut.await, 0);
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 0));
    });
}

#[test]
fn a_nop_completes_on_a_ring_of_entry128() {
    on_ring(sized::<Entry128>(8, 16), |ring| async move {
        let fut = nop(&ring);
        assert_eq!(submit(&ring), 1);
        assert_eq!(fut.await, 0);
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 0));
    });
}

#[test]
fn a_read_fills_the_buffer_and_gives_its_length() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let (reader, mut writer) = pipe().expect("a pipe");
        writer.write_all(b"ring").expect("write to the pipe");
        let (fut, buf) = read(&ring, reader.as_raw_fd(), 16);
        submit(&ring);
        assert_eq!(fut.await, 4);
        assert_eq!(buf[..4], *b"ring");
        assert_eq!(buf[4..], [0; 12]);
    });
}

#[test]
fn each_future_gets_the_result_of_its_own_entry() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let (reader, mut writer) = pipe().expect("a pipe");
        writer.write_all(b"abc").expect("write to the pipe");
        let no_op = nop(&ring);
        let (three_bytes, buf) = read(&ring, reader.as_raw_fd(), 8);
        let (bad_fd, _) = read(&ring, -1, 8);
        assert_eq!(submit(&ring), 3);

        // The order of the awaits is not the order of the sends.
        assert_eq!(bad_fd.await, -libc::EBADF);
        assert_eq!(three_bytes.await, 3);
        assert_eq!(no_op.await, 0);
        assert_eq!(buf[..3], *b"abc");
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 0));
    });
}

#[test]
fn more_sends_than_the_submit_queue_holds_are_all_queued() {
    on_ring(sized::<Entry>(8, 128), |ring| async move {
        let futs: Vec<RingFuture> = (0..100).map(|_| nop(&ring)).collect();
        // `send` gave the queue to the kernel each time it was full: 96 of
        // the entries are gone, and the last 4 wait for a submit.
        assert_eq!(submit(&ring), 4);
        for fut in futs {
            assert_eq!(fut.await, 0);
        }
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 0));
    });
}

#[test]
fn more_completions_than_the_complete_queue_holds_all_arrive() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let futs: Vec<RingFuture> = (0..200).map(|_| nop(&ring)).collect();
        // The kernel keeps the completions that a queue of 16 cannot hold,
        // and gives them when it is entered again.
        until(&ring, |ring| ring.inflight_req() == 0).await;
        for fut in futs {
            assert_eq!(fut.await, 0);
        }
        assert_eq!(ring.stray_completions(), 0);
    });
}

#[test]
fn completions_that_came_before_the_loop_started_are_reaped() {
    in_runtime(async {
        let ring: AsyncIoRing = sized(8, 16).build().expect(REFUSED);
        let futs = [0; 3].map(|_| nop(&ring));
        // The kernel completes a no-op inside the submit, so the three
        // completions are in the queue before the loop starts.
        assert_eq!(submit(&ring), 3);
        let completion = spawn_loop(&ring);
        for fut in futs {
            assert_eq!(fut.await, 0);
        }
        assert!(!completion.is_finished(), "the completion loop ended");
        completion.abort();
    });
}

#[test]
fn a_dropped_future_gives_its_slot_back_after_the_completion() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let (reader, mut writer) = pipe().expect("a pipe");
        let (fut, _) = read(&ring, reader.as_raw_fd(), 8);
        submit(&ring);
        drop(fut);

        // The kernel still has the read: its slot is not given out.
        settle(&ring).await;
        assert_eq!(ring.inflight_req(), 1);
        let waits = nop(&ring);
        assert_eq!(index_of(&waits), 1);
        submit(&ring);
        assert_eq!(waits.await, 0);

        writer.write_all(b"x").expect("write to the pipe");
        until(&ring, |ring| ring.inflight_req() == 0).await;
        assert_eq!(ring.stray_completions(), 0);
        // Two new requests take the two slots that the table has.
        let mut indexes = [0; 2].map(|_| index_of(&nop(&ring)));
        indexes.sort_unstable();
        assert_eq!(indexes, [0, 1]);
    });
}

#[test]
fn a_foreign_entry_on_the_ring_reaches_no_future() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let (reader, mut writer) = pipe().expect("a pipe");
        let (mut fut, _) = read(&ring, reader.as_raw_fd(), 8);

        // The `user_data` of an entry that sets none, and the slot of the
        // read under another generation.
        push_foreign(&ring, 0);
        push_foreign(&ring, fut.as_user_data() + (1 << 32));
        assert_eq!(submit(&ring), 3);
        settle(&ring).await;

        assert_eq!((ring.inflight_req(), ring.stray_completions()), (1, 2));
        assert!(is_pending(&mut fut));
        writer.write_all(b"x").expect("write to the pipe");
        assert_eq!(fut.await, 1);
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 2));
    });
}

#[test]
fn a_second_completion_for_an_id_is_dropped() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let (reader, mut writer) = pipe().expect("a pipe");
        let (fut, _) = read(&ring, reader.as_raw_fd(), 8);

        // A no-op with the `user_data` of the read: its completion comes
        // first, and the read takes it.
        push_foreign(&ring, fut.as_user_data());
        assert_eq!(submit(&ring), 2);
        assert_eq!(fut.await, 0);
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 0));

        // The completion of the read itself is the second one for the id.
        let next = nop(&ring);
        writer.write_all(b"x").expect("write to the pipe");
        until(&ring, |ring| ring.stray_completions() == 1).await;
        assert_eq!(next.await, 0);
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 1));
    });
}

#[test]
fn a_multishot_entry_completes_at_its_last_completion() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let (reader, mut writer) = pipe().expect("a pipe");
        let readable = u32::try_from(libc::POLLIN).expect("POLLIN is positive");
        let entry = PollAdd::new(Fd(reader.as_raw_fd()), readable).multi(true);
        // SAFETY: a poll has no address in it.
        let sent = unsafe { ring.send(entry.build()) };
        let mut poll = sent.expect("send a poll");
        submit(&ring);

        // Each write makes one completion that says "more follow".
        for _ in 0..2 {
            writer.write_all(b"x").expect("write to the pipe");
            settle(&ring).await;
            assert!(is_pending(&mut poll));
        }
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (1, 0));

        let entry = AsyncCancel::new(poll.as_user_data()).build();
        // SAFETY: a cancel has no address in it.
        let sent = unsafe { ring.send(entry) };
        let cancel = sent.expect("send a cancel");
        submit(&ring);
        assert_eq!(cancel.await, 0);
        assert_eq!(poll.await, -libc::ECANCELED);
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 0));
    });
}

#[test]
fn inflight_req_counts_entries_that_wait() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let (reader, mut writer) = pipe().expect("a pipe");
        assert_eq!(ring.inflight_req(), 0);
        let no_ops = [0; 2].map(|_| nop(&ring));
        let (waits, _) = read(&ring, reader.as_raw_fd(), 8);
        // An entry counts from its `send`, before any submit.
        assert_eq!(ring.inflight_req(), 3);

        submit(&ring);
        for fut in no_ops {
            assert_eq!(fut.await, 0);
        }
        assert_eq!(ring.inflight_req(), 1);
        writer.write_all(b"x").expect("write to the pipe");
        assert_eq!(waits.await, 1);
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 0));
    });
}

#[test]
fn send_on_a_borrowed_ring_is_not_queued() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let held = ring.ring.borrow_mut();
        // SAFETY: a no-op has no address in it.
        let sent = unsafe { ring.send(Nop::new().build()) };
        let refused = sent.err().map(|err| err.kind());
        assert_eq!(refused, Some(ErrorKind::ResourceBusy));
        let submitted = ring.submit_queued().err().map(|err| err.kind());
        assert_eq!(submitted, Some(ErrorKind::ResourceBusy));
        drop(held);

        // The slot of the refused entry is free again, and nothing is queued.
        assert_eq!((ring.inflight_req(), submit(&ring)), (0, 0));
        let fut = nop(&ring);
        assert_eq!(index_of(&fut), 0);
        submit(&ring);
        assert_eq!(fut.await, 0);

        // A shared borrow, which `borrow` gives, stops `send` but no submit.
        let fut = nop(&ring);
        {
            let held = ring.borrow();
            // SAFETY: a no-op has no address in it.
            let sent = unsafe { ring.send(Nop::new().build()) };
            let refused = sent.err().map(|err| err.kind());
            assert_eq!(refused, Some(ErrorKind::ResourceBusy));
            assert_eq!(ring.submit_queued().ok(), Some(1));
            drop(held);
        }
        assert_eq!(fut.await, 0);
    });
}

/// The completion loop owns every completion of its ring: the completion of an
/// entry that a caller pushes through `borrow` is counted and is not left in
/// the queue for that caller.
#[test]
fn the_completion_loop_takes_the_completion_of_a_raw_entry() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let raw = Nop::new().build().user_data(7);
        {
            let held = ring.borrow();
            // SAFETY: no other view of the submission queue lives: the test
            // has one thread and calls nothing of the ring in this block.
            let mut queue = unsafe { held.submission_shared() };
            // SAFETY: a no-op has no address in it.
            let pushed = unsafe { queue.push(&raw) };
            pushed.expect("room in the submission queue");
        }
        assert_eq!(submit(&ring), 1);
        settle(&ring).await;

        assert_eq!(ring.stray_completions(), 1);
        let held = ring.borrow();
        // SAFETY: no other view of the completion queue lives: the loop runs
        // only at an await, and there is none below.
        let left = unsafe { held.completion_shared() };
        assert!(left.is_empty());
    });
}

#[test]
fn nothing_completes_before_submit_queued() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let mut fut = nop(&ring);
        // The completion loop gets its turns, and has nothing to take.
        for _ in 0..3 {
            tokio::task::yield_now().await;
            assert!(is_pending(&mut fut));
        }
        assert_eq!(ring.inflight_req(), 1);

        // `send` did not enter the kernel: the entry is still in the queue.
        assert_eq!(submit(&ring), 1);
        assert_eq!(fut.await, 0);
    });
}

#[test]
fn handle_completion_outside_a_runtime_is_an_error() {
    let ring: AsyncIoRing = sized(8, 16).build().expect(REFUSED);
    let mut completion = pin!(ring.handle_completion());
    let mut cx = Context::from_waker(Waker::noop());
    let Poll::Ready(ended) = completion.as_mut().poll(&mut cx) else {
        panic!("the completion loop waits with no runtime");
    };
    assert!(matches!(ended, Err(Error::NoRuntime(_))), "{ended:?}");
}

/// The ring is borrowed when the completion loop starts: the loop yields,
/// and works when the borrow has ended.
#[test]
#[expect(
    clippy::await_holding_refcell_ref,
    reason = "the test holds the borrow over an await, as a caller could"
)]
fn a_borrow_over_the_start_of_the_loop_only_delays_it() {
    in_runtime(async {
        let ring: AsyncIoRing = sized(8, 16).build().expect(REFUSED);
        let same: Rc<RefCell<_>> = ring.ring.clone();
        let held = same.borrow_mut();
        let completion = spawn_loop(&ring);
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        assert!(!completion.is_finished());
        drop(held);
        settle(&ring).await;
        assert!(!completion.is_finished());
        completion.abort();
    });
}

#[test]
#[expect(
    clippy::await_holding_refcell_ref,
    reason = "the test holds the borrow over an await, as a caller could"
)]
fn a_borrow_over_the_loop_loses_no_completion() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        // The loop starts and waits for its descriptor.
        settle(&ring).await;
        let futs = [0; 3].map(|_| nop(&ring));
        submit(&ring);
        let same: Rc<RefCell<_>> = ring.ring.clone();
        let held = same.borrow_mut();
        // Real time, so that the reactor reports the ring to the loop.
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(ring.inflight_req(), 3);
        drop(held);
        for fut in futs {
            assert_eq!(fut.await, 0);
        }
        assert_eq!((ring.inflight_req(), ring.stray_completions()), (0, 0));
    });
}

#[test]
fn a_submit_of_the_queue_that_is_interrupted_is_tried_again() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let fut = nop(&ring);
        let mut calls = 0;
        let submitted = ring.submit_queued_by(|uring| {
            calls += 1;
            match calls {
                1 => Err(std::io::Error::from_raw_os_error(libc::EINTR)),
                _ => uring.submit(),
            }
        });
        assert_eq!((submitted.ok(), calls), (Some(1), 2));
        assert_eq!(fut.await, 0);
    });
}

/// Says if the call was refused because a request names the index. The error
/// is read as text, so this also builds where no such error exists.
fn in_use<T: std::fmt::Debug>(called: &Result<T, Error>) -> bool {
    format!("{called:?}").starts_with("Err(IndexInUse(")
}

/// A queued write names a slot, and its future is dropped. Until the write
/// has ended the slot is not emptied and gets no other file.
#[test]
fn an_index_that_a_queued_write_names_keeps_its_file() {
    let (mut first, first_writer) = pipe().expect("make a pipe");
    let (_second, second_writer) = pipe().expect("make a pipe");
    let builder = sized::<Entry>(8, 16).nr_sparse_file(4);
    on_ring(builder, |ring| async move {
        let slot = ring.register_fd(&first_writer).expect("register a pipe");
        let byte: &'static [u8] = b"x";
        let write = WriteEntry::new(Fixed(slot), byte.as_ptr(), 1).build();
        // SAFETY: the entry names a static byte.
        let dropped = unsafe { ring.send(write) };
        drop(dropped.expect("queue a write"));

        let emptied = ring.unregister_fd_sync(slot);
        assert!(in_use(&emptied), "{emptied:?}");
        let other = ring.register_fd(&second_writer).expect("register a pipe");
        assert_ne!(other, slot);

        submit(&ring);
        until(&ring, |ring| ring.inflight_req() == 0).await;
        ring.unregister_fd_sync(slot).expect("no request names it");
        let mut got = [0; 1];
        first.read_exact(&mut got).expect("read the byte");
        assert_eq!(&got, b"x");
    });
}

/// A queued read names a slot with no file. No file is put there before the
/// read has ended.
#[test]
fn an_empty_index_that_a_queued_read_names_is_not_filled() {
    let (reader, _writer) = pipe().expect("make a pipe");
    let builder = sized::<Entry>(8, 16).nr_sparse_file(4);
    on_ring(builder, |ring| async move {
        let buf = Box::leak(Box::new([0u8; 1]));
        let read = Read::new(Fixed(0), buf.as_mut_ptr(), 1).build();
        // SAFETY: the entry names a leaked byte.
        let sent = unsafe { ring.send(read) };
        let sent = sent.expect("queue a read");

        let filled = ring.register_fd(&reader);
        assert!(in_use(&filled), "{filled:?}");

        submit(&ring);
        assert_eq!(sent.await, -libc::EBADF);
        assert_eq!(ring.register_fd(&reader).expect("register a pipe"), 0);
    });
}

/// The input of a splice and of a tee, and a cancel by slot, name a slot in
/// other places than the `fd` of a fixed entry.
#[test]
fn splice_tee_and_cancel_hold_the_index_that_they_name() {
    let (reader, mut writer) = pipe().expect("make a pipe");
    let (_out_reader, out) = pipe().expect("make a pipe");
    writer.write_all(b"ab").expect("fill the pipe");
    let builder = sized::<Entry>(8, 16).nr_sparse_file(4);
    on_ring(builder, |ring| async move {
        let slot = ring.register_fd(&reader).expect("register a pipe");
        let out = Fd(out.as_raw_fd());
        let entries = [
            Splice::new(Fixed(slot), -1, out, -1, 1).build(),
            Tee::new(Fixed(slot), out, 1).build(),
            AsyncCancel2::new(CancelBuilder::fd(Fixed(slot))).build(),
        ];
        for entry in entries {
            // SAFETY: none of the three entries has an address in it, and
            // `out` stays open until each has ended.
            let sent = unsafe { ring.send(entry) };
            let sent = sent.expect("queue an entry");
            let emptied = ring.unregister_fd_sync(slot);
            assert!(in_use(&emptied), "{emptied:?}");
            submit(&ring);
            sent.await;
        }
        ring.unregister_fd_sync(slot).expect("no request names it");
    });
}

/// More completions than the completion queue holds, and then nothing more is
/// sent: each future still gets its value.
#[test]
fn a_caller_that_only_waits_gets_what_did_not_fit_in_the_queue() {
    on_ring(sized::<Entry>(8, 16), |ring| async move {
        let sent: Vec<RingFuture> = (0..24).map(|_| nop(&ring)).collect();
        submit(&ring);
        for fut in sent {
            assert_eq!(fut.await, 0);
        }
    });
}

/// A message to a ring posts a completion there with a `user_data` that the
/// sender chooses. One that names a request of the target is refused; one
/// below `1 << 32` arrives and is counted as a stray.
#[test]
fn a_message_that_names_a_request_of_its_target_is_refused() {
    on_ring(sized::<Entry>(8, 16), |target| async move {
        let sender: AsyncIoRing = sized(8, 16).build().expect(REFUSED);
        let (reader, mut writer) = pipe().expect("a pipe");
        let (pending, buf) = read(&target, reader.as_raw_fd(), 4);
        submit(&target);
        let to_target = target.borrow().as_raw_fd();
        let named = pending.as_user_data();
        let slot = DestinationSlot::try_from_slot_target(0).expect("slot 0");
        let forged = [
            MsgRingData::new(Fd(to_target), 7, named, None).build(),
            MsgRingSendFd::new(Fd(to_target), Fixed(0), slot, named).build(),
        ];
        for entry in forged {
            // SAFETY: a message to a ring has no address of this process.
            let sent = unsafe { sender.send(entry) };
            let kind = sent.map(|_| ()).map_err(|err| err.kind());
            assert_eq!(kind, Err(ErrorKind::InvalidInput));
        }
        let stray = MsgRingData::new(Fd(to_target), 7, u64::from(u32::MAX), None).build();
        // SAFETY: a message to a ring has no address of this process.
        let sent = unsafe { sender.send(stray) };
        let _message = sent.expect("send a stray message");
        submit(&sender);
        while target.stray_completions() == 0 {
            tokio::task::yield_now().await;
        }
        writer.write_all(b"data").expect("write to the pipe");
        assert_eq!(pending.await, 4);
        assert_eq!(&buf[..], b"data");
    });
}
