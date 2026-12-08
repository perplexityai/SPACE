use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::SeqCst;
use std::task::{Context, Poll, Waker};
use std::time::Instant;

use futures_util::FutureExt;

use super::{OVERLAP_BUDGET, OVERLAP_ROUNDS, YieldBarrier};
use crate::KeyedLock;

#[tokio::test]
async fn same_key_serializes() {
    let locks = Arc::new(KeyedLock::new());
    let held = locks.owned_gate("a").lock().await;

    let mut waiting = pin!(locks.owned_gate("a").lock());
    assert!(futures_util::poll!(&mut waiting).is_pending());

    drop(held);
    assert!(futures_util::poll!(&mut waiting).is_ready());
}

#[tokio::test]
async fn distinct_keys_do_not_block_each_other() {
    let locks = Arc::new(KeyedLock::new());
    let _held_a = locks.owned_gate("a").lock().await;

    let held_b = locks.owned_gate("b").lock().now_or_never();
    assert!(held_b.is_some());
    assert_eq!(locks.len(), 2);
}

#[tokio::test]
async fn entry_is_removed_after_the_last_holder_drops() {
    let locks = Arc::new(KeyedLock::new());
    let held = locks.owned_gate("a").lock().await;
    let gate = locks.owned_gate("a");
    assert_eq!(locks.len(), 1);

    drop(held);
    assert_eq!(locks.len(), 1, "a live gate keeps the entry");

    let held = gate.lock().await;
    assert_eq!(locks.len(), 1, "a live guard keeps the entry");

    drop(held);
    assert!(locks.is_empty());
}

#[tokio::test]
async fn dropped_waiter_leaves_no_entry() {
    let locks = Arc::new(KeyedLock::new());
    let held = locks.owned_gate("a").lock().await;

    let mut waiter = Box::pin(locks.owned_gate("a").lock());
    assert!(futures_util::poll!(&mut waiter).is_pending());

    // The holder leaves first, so only the waiter's own drop can retire it.
    drop(held);
    assert_eq!(locks.len(), 1, "the waiting gate keeps the entry");

    drop(waiter);
    assert!(locks.is_empty());
}

#[tokio::test]
async fn aborted_waiter_task_leaves_no_entry() {
    let locks = Arc::new(KeyedLock::new());
    let held = locks.owned_gate("a").lock().await;

    let waiter = tokio::spawn(locks.owned_gate("a").lock());
    tokio::task::yield_now().await;
    assert!(!waiter.is_finished(), "the waiter parks behind the holder");

    // The holder leaves first, so only the waiter's own drop can retire it.
    drop(held);
    assert_eq!(locks.len(), 1, "the waiting gate keeps the entry");

    waiter.abort();
    let Err(error) = waiter.await else {
        panic!("an aborted waiter must not take the mutex");
    };
    assert!(error.is_cancelled());
    assert!(locks.is_empty());
}

#[tokio::test]
async fn try_lock_on_a_held_key_fails_and_leaves_the_holders_entry() {
    let locks = Arc::new(KeyedLock::new());
    let held = locks.owned_gate("a").lock().await;

    locks.owned_gate("a").try_lock().unwrap_err();
    assert_eq!(locks.len(), 1, "the holder keeps the entry");

    drop(held);
    assert!(locks.is_empty());
}

#[test]
fn try_lock_on_a_free_key_takes_it() {
    let locks = Arc::new(KeyedLock::new());
    let held = locks.owned_gate("a").try_lock().unwrap();
    locks.owned_gate("a").try_lock().unwrap_err();
    assert_eq!(locks.len(), 1);

    drop(held);
    assert!(locks.is_empty());
}

#[test]
fn gate_guard_and_lock_future_can_move_to_another_task() {
    fn assert_send_static<T: Send + 'static>(_: &T) {}
    let locks = Arc::new(KeyedLock::<String>::new());

    let gate = locks.owned_gate("a".to_string());
    assert_send_static(&gate);
    let guard = gate.try_lock().unwrap();
    assert_send_static(&guard);
    let waiting = locks.owned_gate("a".to_string()).lock();
    assert_send_static(&waiting);
}

/// The owned twin of `overlapping_final_drops_leave_no_entry`: two threads
/// drop the last two owned gates of one key at the same moment.
#[test]
fn overlapping_final_gate_drops_leave_no_entry() {
    let locks = Arc::new(KeyedLock::new());
    assert_overlapping_final_drops_leave_no_entry(
        &locks,
        || Some(locks.owned_gate("a")),
        || Some(locks.owned_gate("a")),
    );
}

/// A guard and a waiter parked behind it drop at the same moment. Each
/// holds two references: the guard's gate and its mutex guard, the waiter's
/// gate and its pending `lock_owned` future.
#[test]
fn overlapping_guard_and_parked_waiter_drops_leave_no_entry() {
    let locks = Arc::new(KeyedLock::new());
    assert_overlapping_final_drops_leave_no_entry(
        &locks,
        || locks.owned_gate("a").try_lock().ok(),
        || {
            let mut waiting = Box::pin(locks.owned_gate("a").lock());
            poll_once(waiting.as_mut()).is_pending().then_some(waiting)
        },
    );
}

/// Each round, one thread takes `first`, then the other takes `second`,
/// both drop what they took at the same moment, and the map must be empty.
/// Like `overlapping_final_drops_leave_no_entry`, `OVERLAP_BUDGET` only
/// stops it early on a loaded machine. A side that cannot take its holder
/// returns `None`: the run stops after that round and the test fails. A
/// panic inside a thread would leave the other one waiting at the barrier.
fn assert_overlapping_final_drops_leave_no_entry<A, B>(
    locks: &KeyedLock<&'static str>,
    first: impl Fn() -> Option<A> + Sync,
    second: impl Fn() -> Option<B> + Sync,
) {
    let barrier = YieldBarrier::default();
    let started = Instant::now();
    let stop = AtomicBool::new(false);
    let not_taken = AtomicBool::new(false);
    let failed_round = AtomicUsize::new(usize::MAX);
    std::thread::scope(|scope| {
        let (barrier, stop, not_taken, failed_round) = (&barrier, &stop, &not_taken, &failed_round);
        let (first, second) = (&first, &second);
        scope.spawn(move || {
            for round in 0..OVERLAP_ROUNDS {
                let held = first();
                if held.is_none() {
                    not_taken.store(true, SeqCst);
                }
                barrier.wait();
                barrier.wait();
                drop(held);
                barrier.wait();
                let left_entry = !locks.is_empty();
                if left_entry {
                    failed_round.store(round, SeqCst);
                }
                let over_budget = started.elapsed() > OVERLAP_BUDGET;
                stop.store(left_entry || over_budget || not_taken.load(SeqCst), SeqCst);
                barrier.wait();
                if stop.load(SeqCst) {
                    break;
                }
            }
        });
        scope.spawn(move || {
            for _ in 0..OVERLAP_ROUNDS {
                barrier.wait();
                let held = second();
                if held.is_none() {
                    not_taken.store(true, SeqCst);
                }
                barrier.wait();
                drop(held);
                barrier.wait();
                barrier.wait();
                if stop.load(SeqCst) {
                    break;
                }
            }
        });
    });
    assert!(
        !not_taken.load(SeqCst),
        "a thread could not take its holder: the key was not free, or the waiter did not park"
    );
    let failed_round = failed_round.load(SeqCst);
    assert_eq!(
        failed_round,
        usize::MAX,
        "round {failed_round} left an entry"
    );
}

fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}
