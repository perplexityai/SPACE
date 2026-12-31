//! Tests of the table of requests. None of them makes a ring: the table
//! makes no kernel call, and it hands each waker to its caller.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Poll, Wake, Waker};

use super::FutureStore;

/// Counts the calls of its waker.
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Count {
    fn calls(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

fn counter() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count(AtomicUsize::new(0)));
    (count.clone(), Waker::from(count))
}

/// The low half of an id: the index of its slot.
fn index_of(id: u64) -> u64 {
    id & 0xffff_ffff
}

/// The high half of an id: the generation of its slot.
fn generation_of(id: u64) -> u64 {
    id >> 32
}

fn insert(store: &mut FutureStore) -> u64 {
    store.insert().expect("the table has room")
}

/// What a poll of the request gives. The waker that the table keeps for
/// the request stays the one it was.
fn poll(store: &mut FutureStore, id: u64) -> Poll<i32> {
    let (poll, replaced) = store.poll(id, Waker::noop().clone());
    if let (Poll::Pending, Some(waker)) = (poll, replaced) {
        drop(store.poll(id, waker));
    }
    poll
}

/// Polls a request that waits, and returns the counter of the waker that
/// the table keeps for it.
fn wait(store: &mut FutureStore, id: u64) -> Arc<Count> {
    let (count, waker) = counter();
    let (poll, unused) = store.poll(id, waker);
    assert_eq!(poll, Poll::Pending);
    assert!(unused.is_none(), "the table keeps the first waker");
    count
}

#[test]
fn the_first_id_has_a_generation_above_zero() {
    let mut store = FutureStore::new();
    let id = insert(&mut store);
    assert_eq!((index_of(id), generation_of(id)), (0, 1));
    assert!(id >= 1 << 32);

    // An id of 0 is what an entry has that did not go through `send`.
    assert!(store.complete(0, 7, false).is_none());
    assert_eq!((store.strays(), store.in_flight()), (1, 1));
    assert_eq!(poll(&mut store, id), Poll::Pending);
}

#[test]
fn a_completion_of_an_unknown_id_touches_no_slot() {
    let mut store = FutureStore::new();
    let waits = insert(&mut store);
    let count = wait(&mut store, waits);
    let freed = insert(&mut store);
    assert!(store.give_back(freed).is_none());

    let out_of_range = (1 << 32) | 9;
    let free_slot = freed + (1 << 32);
    let other_generation = waits + (1 << 32);
    let strays = [out_of_range, free_slot, other_generation, freed];
    for (seen, id) in (1u64..).zip(strays) {
        assert!(store.complete(id, 7, false).is_none(), "id {id:#x}");
        assert_eq!(store.strays(), seen, "id {id:#x}");
    }

    assert_eq!((store.in_flight(), count.calls()), (1, 0));
    assert_eq!(poll(&mut store, waits), Poll::Pending);
    // The slot that was free is still free, with the generation it had.
    assert_eq!(insert(&mut store), free_slot);
    // The request that waits still gets its own completion.
    assert!(store.complete(waits, 5, false).is_some());
    assert_eq!(poll(&mut store, waits), Poll::Ready(5));
}

#[test]
fn a_second_completion_of_the_same_id_keeps_the_first_result() {
    let mut store = FutureStore::new();
    let id = insert(&mut store);
    let _count = wait(&mut store, id);
    assert!(store.complete(id, 5, false).is_some());

    assert!(store.complete(id, 9, false).is_none());
    assert_eq!((store.strays(), store.in_flight()), (1, 0));
    assert_eq!(poll(&mut store, id), Poll::Ready(5));
}

#[test]
fn a_late_completion_does_not_reach_the_request_that_reuses_the_slot() {
    let mut store = FutureStore::new();
    let first = insert(&mut store);
    assert!(store.complete(first, 1, false).is_none());
    assert_eq!(poll(&mut store, first), Poll::Ready(1));
    assert!(store.drop_future(first).is_none());

    let second = insert(&mut store);
    assert_eq!(index_of(second), index_of(first));
    assert_eq!(generation_of(second), generation_of(first) + 1);
    let count = wait(&mut store, second);

    // A second completion for the first request comes late.
    assert!(store.complete(first, 2, false).is_none());
    assert_eq!((store.strays(), store.in_flight()), (1, 1));
    assert_eq!(count.calls(), 0);
    assert_eq!(poll(&mut store, second), Poll::Pending);

    let waker = store.complete(second, 3, false);
    waker.expect("the waker of the second request").wake();
    assert_eq!(count.calls(), 1);
    assert_eq!(poll(&mut store, second), Poll::Ready(3));
}

#[test]
fn a_dropped_future_keeps_its_slot_until_the_completion() {
    let mut store = FutureStore::new();
    let dropped = insert(&mut store);
    let count = wait(&mut store, dropped);
    let waker = store.drop_future(dropped);
    assert!(waker.is_some(), "the drop takes the waker out");

    // The kernel still has the entry, so no new request gets its slot.
    let other = insert(&mut store);
    assert_ne!(index_of(other), index_of(dropped));
    assert_eq!(store.in_flight(), 2);

    assert!(store.complete(dropped, 0, false).is_none());
    assert_eq!((store.in_flight(), store.strays()), (1, 0));
    assert_eq!(count.calls(), 0);
    // After the completion the slot is free, under a new generation.
    assert_eq!(insert(&mut store), dropped + (1 << 32));
}

#[test]
fn a_completion_for_a_dropped_future_frees_only_that_slot() {
    let mut store = FutureStore::new();
    let ids = [0; 3].map(|_| insert(&mut store));
    let counts = ids.map(|id| wait(&mut store, id));
    let [first, dropped, last] = ids;

    drop(store.drop_future(dropped));
    assert!(store.complete(dropped, 4, false).is_none());

    assert_eq!((store.in_flight(), store.strays()), (2, 0));
    assert_eq!(counts.each_ref().map(|count| count.calls()), [0; 3]);
    assert_eq!(poll(&mut store, first), Poll::Pending);
    assert_eq!(poll(&mut store, last), Poll::Pending);
    // One slot is free: the next request takes it, and the one after that
    // gets a new slot.
    assert_eq!(insert(&mut store), dropped + (1 << 32));
    assert_eq!(insert(&mut store), (1 << 32) | 3);
}

#[test]
fn a_completion_with_the_more_flag_does_not_complete_the_slot() {
    let mut store = FutureStore::new();
    let id = insert(&mut store);
    let _count = wait(&mut store, id);

    assert!(store.complete(id, 1, true).is_none());
    assert_eq!((store.in_flight(), store.strays()), (1, 0));
    assert_eq!(poll(&mut store, id), Poll::Pending);

    assert!(store.complete(id, 2, false).is_some());
    assert_eq!(store.in_flight(), 0);
    assert_eq!(poll(&mut store, id), Poll::Ready(2));
}

#[test]
fn in_flight_counts_slots_that_wait_and_never_goes_below_zero() {
    let mut store = FutureStore::new();
    assert_eq!(store.in_flight(), 0);
    let [completed, given_back, dropped] = [0; 3].map(|_| insert(&mut store));
    assert_eq!(store.in_flight(), 3);

    // A stray does not change the count.
    for _ in 0..5 {
        assert!(store.complete(0, 0, false).is_none());
    }
    assert_eq!(store.in_flight(), 3);

    assert!(store.complete(completed, 0, false).is_none());
    assert_eq!(store.in_flight(), 2);
    assert!(store.complete(completed, 0, false).is_none());
    assert_eq!(store.in_flight(), 2);

    assert!(store.give_back(given_back).is_none());
    assert_eq!(store.in_flight(), 1);
    assert!(store.give_back(given_back).is_none());
    assert_eq!(store.in_flight(), 1);

    // A dropped future is in flight until its completion.
    assert!(store.drop_future(dropped).is_none());
    assert_eq!(store.in_flight(), 1);
    assert!(store.complete(dropped, 0, false).is_none());
    assert_eq!(store.in_flight(), 0);

    for id in [0, completed, given_back, dropped] {
        assert!(store.complete(id, 0, false).is_none());
    }
    assert_eq!((store.in_flight(), store.strays()), (0, 10));
}

#[test]
fn a_slot_at_the_last_generation_is_retired() {
    let mut store = FutureStore::new();
    let first = insert(&mut store);
    assert!(store.give_back(first).is_none());
    store.slots[0].generation = u32::MAX;

    let last = insert(&mut store);
    assert_eq!((index_of(last), generation_of(last)), (0, 0xffff_ffff));
    assert!(store.give_back(last).is_none());

    // No generation is left for the slot, so it is never given out again.
    assert!(store.free.is_empty());
    assert_eq!(insert(&mut store), (1 << 32) | 1);
    assert_eq!(store.slots.len(), 2);
    assert!(store.complete(last, 0, false).is_none());
    assert_eq!((store.strays(), store.in_flight()), (1, 1));
}

#[test]
fn a_failed_send_frees_its_slot_at_once() {
    let mut store = FutureStore::new();
    for generation in 1..=1000 {
        let id = insert(&mut store);
        assert_eq!((index_of(id), generation_of(id)), (0, generation));
        assert!(store.give_back(id).is_none());
    }
    assert_eq!((store.slots.len(), store.in_flight()), (1, 0));

    // A request that was polled gives its waker back with the slot.
    let id = insert(&mut store);
    let count = wait(&mut store, id);
    assert!(store.give_back(id).is_some());
    assert_eq!((store.in_flight(), count.calls()), (0, 0));
}

#[test]
fn the_waker_is_returned_after_the_result_is_stored() {
    let mut store = FutureStore::new();
    let id = insert(&mut store);
    let (count, waker) = counter();
    let (_, unused) = store.poll(id, waker);
    assert!(unused.is_none());

    // A second poll puts its waker in the place of the first one, and the
    // first one comes back to the caller.
    let (second_count, second) = counter();
    let (_, replaced) = store.poll(id, second);
    replaced.expect("the first waker").wake();
    assert_eq!((count.calls(), second_count.calls()), (1, 0));

    let returned = store.complete(id, 6, false).expect("the kept waker");
    // The table has the result before the waker is called, and it does not
    // call the waker: the caller does, after its borrow of the table.
    assert_eq!(poll(&mut store, id), Poll::Ready(6));
    assert_eq!((count.calls(), second_count.calls()), (1, 0));
    returned.wake();
    assert_eq!((count.calls(), second_count.calls()), (1, 1));
}

#[test]
fn a_poll_of_an_unknown_id_is_pending() {
    let mut store = FutureStore::new();
    let id = insert(&mut store);
    for unknown in [0, id + 1, id + (1 << 32), u64::MAX] {
        let (got, unused) = store.poll(unknown, Waker::noop().clone());
        assert_eq!(got, Poll::Pending, "id {unknown:#x}");
        assert!(unused.is_some(), "id {unknown:#x}");
    }
    assert_eq!((store.in_flight(), store.strays()), (1, 0));
}

#[test]
fn a_completed_request_is_not_given_back() {
    let mut store = FutureStore::new();
    let id = insert(&mut store);
    assert!(store.complete(id, 8, false).is_none());
    assert!(store.give_back(id).is_none());
    assert_eq!(poll(&mut store, id), Poll::Ready(8));
    assert_eq!(store.in_flight(), 0);
}

/// The table keeps the size of the largest burst. A look at one slot of the
/// file table must not walk it: 10,000 looks in a table of 131,072 places.
#[test]
fn a_named_file_slot_is_found_without_a_walk_of_the_table() {
    let mut store = FutureStore::new();
    let burst: Vec<u64> = (0..1 << 17).filter_map(|_| store.insert()).collect();
    let [first, second, third] = burst[..3] else {
        panic!("a burst of {} requests", burst.len());
    };
    // Three requests name slot 7, the second one twice.
    store.name_files(first, [Some(7), None]);
    store.name_files(second, [Some(7), Some(7)]);
    store.name_files(third, [Some(7), None]);
    // A dropped future keeps the slot named; an entry that was not queued
    // does not.
    drop(store.drop_future(first));
    drop(store.give_back(third));
    drop(store.complete(second, 0, false));
    assert!(store.names_file(7), "the dropped request still runs");
    for user_data in burst {
        drop(store.complete(user_data, 0, false));
    }

    let started = std::time::Instant::now();
    let named = (0..10_000).filter(|_| store.names_file(std::hint::black_box(7)));
    assert_eq!(named.count(), 0);
    let took = started.elapsed();
    println!("10,000 looks took {took:?}");
    assert!(took < std::time::Duration::from_secs(1), "{took:?}");
}
