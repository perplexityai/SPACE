use std::pin::pin;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use futures_util::FutureExt;

use super::KeyedLock;

#[tokio::test]
async fn same_key_serializes() {
    let locks = KeyedLock::new();
    let key = "a";
    let holder = locks.gate(&key);
    let held = holder.lock().await;

    let waiter = locks.gate(&key);
    let mut waiting = pin!(waiter.lock());
    assert!(futures_util::poll!(&mut waiting).is_pending());

    drop(held);
    assert!(futures_util::poll!(&mut waiting).is_ready());
}

#[tokio::test]
async fn distinct_keys_do_not_block_each_other() {
    let locks = KeyedLock::new();
    let (a, b) = ("a", "b");
    let gate_a = locks.gate(&a);
    let _held_a = gate_a.lock().await;

    let gate_b = locks.gate(&b);
    assert!(gate_b.lock().now_or_never().is_some());
    assert_eq!(locks.len(), 2);
}

#[tokio::test]
async fn entry_is_removed_after_the_last_gate_drops() {
    let locks = KeyedLock::new();
    let key = "a";
    let first = locks.gate(&key);
    let second = locks.gate(&key);
    let held = first.lock().await;
    assert_eq!(locks.len(), 1);

    drop(held);
    drop(first);
    assert_eq!(locks.len(), 1, "a live gate keeps the entry");

    drop(second);
    assert!(locks.is_empty());
}

#[tokio::test]
async fn dropped_waiter_leaves_no_entry() {
    let locks = KeyedLock::new();
    let key = "a";
    let holder = locks.gate(&key);
    let held = holder.lock().await;

    let mut waiter = Box::pin(async {
        let gate = locks.gate(&key);
        let _guard = gate.lock().await;
    });
    assert!(futures_util::poll!(&mut waiter).is_pending());

    // The holder leaves first, so only the waiter's own drop can retire it.
    drop(held);
    drop(holder);
    assert_eq!(locks.len(), 1, "the waiting gate keeps the entry");

    drop(waiter);
    assert!(locks.is_empty());
}

/// Two threads drop the last two gates of one key at the same moment, and
/// the map must be empty after every round. The race this pins is a few
/// instructions wide, so the test runs many rounds; `OVERLAP_BUDGET` only
/// stops it early on a loaded machine.
#[test]
fn overlapping_final_drops_leave_no_entry() {
    let locks = KeyedLock::new();
    let key = "a";
    let barrier = YieldBarrier::default();
    let started = Instant::now();
    let stop = AtomicBool::new(false);
    let failed_round = AtomicUsize::new(usize::MAX);
    std::thread::scope(|scope| {
        for checker in [true, false] {
            let (locks, barrier, stop, failed_round) = (&locks, &barrier, &stop, &failed_round);
            scope.spawn(move || {
                for round in 0..OVERLAP_ROUNDS {
                    let gate = locks.gate(&key);
                    barrier.wait();
                    drop(gate);
                    barrier.wait();
                    if checker {
                        let left_entry = !locks.is_empty();
                        if left_entry {
                            failed_round.store(round, SeqCst);
                        }
                        let over_budget = started.elapsed() > OVERLAP_BUDGET;
                        stop.store(left_entry || over_budget, SeqCst);
                    }
                    barrier.wait();
                    if stop.load(SeqCst) {
                        break;
                    }
                }
            });
        }
    });
    let failed_round = failed_round.load(SeqCst);
    assert_eq!(
        failed_round,
        usize::MAX,
        "round {failed_round} left an entry"
    );
}

const OVERLAP_ROUNDS: usize = 200_000;
const OVERLAP_BUDGET: Duration = Duration::from_secs(1);

/// A reusable two-thread barrier that yields instead of parking, so rounds
/// are short enough to repeat many times.
#[derive(Default)]
struct YieldBarrier {
    arrived: AtomicUsize,
    generation: AtomicUsize,
}

impl YieldBarrier {
    fn wait(&self) {
        let generation = self.generation.load(SeqCst);
        if self.arrived.fetch_add(1, SeqCst) == 1 {
            self.arrived.store(0, SeqCst);
            self.generation.fetch_add(1, SeqCst);
        } else {
            while self.generation.load(SeqCst) == generation {
                std::thread::yield_now();
            }
        }
    }
}

mod owned;
