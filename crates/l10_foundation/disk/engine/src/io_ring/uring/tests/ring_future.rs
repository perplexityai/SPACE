//! Tests of `RingFuture` on a table of requests. None of them makes a ring:
//! the test plays the completion loop and gives the completions to the table.

use std::cell::RefCell;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use crate::io_ring::future_store::FutureStore;
use crate::io_ring::uring::RingFuture;

/// A waker that counts its wakes and does nothing else. The test counts the
/// owners of its `Arc` to see who keeps a waker.
#[derive(Default)]
struct Idle {
    wakes: AtomicUsize,
}

impl Wake for Idle {
    fn wake(self: Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
    }
}

fn table() -> Rc<RefCell<FutureStore>> {
    Rc::new(RefCell::new(FutureStore::new()))
}

/// What `send` makes for a new entry, without the ring.
fn future(store: &Rc<RefCell<FutureStore>>) -> RingFuture {
    let user_data = store.borrow_mut().insert().expect("the table has room");
    RingFuture {
        user_data,
        store: store.clone(),
    }
}

fn poll(fut: &mut RingFuture, waker: &Waker) -> Poll<i32> {
    Pin::new(fut).poll(&mut Context::from_waker(waker))
}

fn complete(store: &Rc<RefCell<FutureStore>>, id: u64, result: i32) -> Option<Waker> {
    store.borrow_mut().complete(id, result, false)
}

/// The requests in flight and the strays of the table.
fn counts(store: &Rc<RefCell<FutureStore>>) -> (usize, u64) {
    let store = store.borrow();
    (store.in_flight(), store.strays())
}

#[test]
fn poll_stores_the_waker_and_is_pending_before_the_completion() {
    let store = table();
    let mut fut = future(&store);
    let idle = Arc::new(Idle::default());
    let waker = Waker::from(idle.clone());

    assert_eq!(poll(&mut fut, &waker), Poll::Pending);
    // The test, `waker` and the table have the waker.
    assert_eq!(Arc::strong_count(&idle), 3);
    assert_eq!(poll(&mut fut, &waker), Poll::Pending);
    assert_eq!(Arc::strong_count(&idle), 3);

    // The completion takes the waker out of the table and returns it.
    let kept = complete(&store, fut.as_user_data(), 3);
    assert_eq!(Arc::strong_count(&idle), 3);
    assert_eq!(idle.wakes.load(Ordering::Relaxed), 0);
    // It is the waker of the test: its wake is counted, and the wake drops it.
    kept.expect("the table gives the waker back").wake();
    assert_eq!(idle.wakes.load(Ordering::Relaxed), 1);
    assert_eq!(Arc::strong_count(&idle), 2);
}

#[test]
fn poll_gives_the_result_after_the_completion_and_again_on_a_second_poll() {
    let store = table();
    let mut fut = future(&store);
    assert!(complete(&store, fut.as_user_data(), -5).is_none());

    let idle = Arc::new(Idle::default());
    let waker = Waker::from(idle.clone());
    assert_eq!(poll(&mut fut, &waker), Poll::Ready(-5));
    assert_eq!(poll(&mut fut, &waker), Poll::Ready(-5));
    // A poll that gives the result keeps no waker.
    assert_eq!(Arc::strong_count(&idle), 2);
    assert_eq!(counts(&store), (0, 0));
}

#[test]
fn drop_after_the_result_frees_the_slot() {
    let store = table();
    let fut = future(&store);
    let id = fut.as_user_data();
    assert!(complete(&store, id, 0).is_none());
    drop(fut);

    // The next request takes the slot, under the next generation.
    let next = future(&store);
    assert_eq!(next.as_user_data(), id + (1 << 32));
    assert_eq!(counts(&store), (1, 0));
}

#[test]
fn drop_before_the_result_keeps_the_slot_in_flight() {
    let store = table();
    let mut fut = future(&store);
    let id = fut.as_user_data();
    let idle = Arc::new(Idle::default());
    assert_eq!(poll(&mut fut, &Waker::from(idle.clone())), Poll::Pending);
    assert_eq!(Arc::strong_count(&idle), 2);
    drop(fut);

    // The drop let the waker go, and the kernel still has the entry.
    assert_eq!(Arc::strong_count(&idle), 1);
    assert_eq!(counts(&store), (1, 0));
    let other = future(&store);
    assert_eq!(other.as_user_data(), (1 << 32) | 1);

    // The completion frees the slot, and it is not a stray.
    assert!(complete(&store, id, 0).is_none());
    assert_eq!(counts(&store), (1, 0));
    assert_eq!(future(&store).as_user_data(), id + (1 << 32));
}
