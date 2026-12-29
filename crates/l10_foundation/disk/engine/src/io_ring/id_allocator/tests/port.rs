//! New tests that ship with the port. Each one kills mutants that the carried
//! tests miss, or pins a line the port changed.

use crate::io_ring::id_allocator::ReloadableIDAllocator;

/// Allocates `count` ids and returns them in the order the allocator gave them.
fn take(allocator: &ReloadableIDAllocator, count: usize) -> Vec<u32> {
    (0..count).map(|_| allocator.allocate()).collect()
}

#[test]
fn recycle_of_an_id_that_was_never_handed_out_is_ignored() {
    let allocator = ReloadableIDAllocator::new(5);
    allocator.recycle(5);
    allocator.recycle(9);
    assert!(allocator.is_free(5));
    assert!(allocator.is_free(9));
    assert_eq!(take(&allocator, 3), [5, 6, 7]);
}

#[test]
fn recycled_ids_come_back_first_in_first_out() {
    let allocator = ReloadableIDAllocator::new(0);
    assert_eq!(take(&allocator, 5), [0, 1, 2, 3, 4]);
    for id in [3, 1, 4] {
        allocator.recycle(id);
    }
    assert_eq!(take(&allocator, 4), [3, 1, 4, 5]);
}

#[test]
fn occupy_idx_takes_a_recycled_id_off_the_free_list() {
    let allocator = ReloadableIDAllocator::new(0);
    assert_eq!(take(&allocator, 4), [0, 1, 2, 3]);
    for id in [1, 2, 3] {
        allocator.recycle(id);
    }
    allocator.occupy_idx(2);
    assert!(allocator.is_occupied(2));
    assert_eq!(take(&allocator, 3), [1, 3, 4]);
}

#[test]
fn occupy_idx_above_next_id_frees_the_gap_in_order() {
    let allocator = ReloadableIDAllocator::new(3);
    allocator.occupy_idx(7);
    for id in 3..7 {
        assert!(allocator.is_free(id), "{id}");
    }
    assert!(allocator.is_occupied(7));
    assert!(allocator.is_free(8));
    assert_eq!(take(&allocator, 5), [3, 4, 5, 6, 8]);
}

#[test]
fn occupy_idx_of_next_id_moves_next_id_past_it() {
    let allocator = ReloadableIDAllocator::new(3);
    allocator.occupy_idx(3);
    assert!(allocator.is_occupied(3));
    assert_eq!(take(&allocator, 2), [4, 5]);
}

#[test]
fn occupy_idx_accepts_100_000() {
    let allocator = ReloadableIDAllocator::new(99_998);
    allocator.occupy_idx(100_000);
    assert!(allocator.is_occupied(100_000));
    assert_eq!(take(&allocator, 3), [99_998, 99_999, 100_001]);
}

#[test]
#[should_panic(expected = "try occupy big id 100001")]
fn occupy_idx_panics_above_100_000() {
    ReloadableIDAllocator::new(0).occupy_idx(100_001);
}

/// Upstream's comment said that this call panics. The code returns and changes
/// nothing, and the port keeps that: `next_id` does not move back.
#[test]
fn occupy_idx_of_an_id_that_is_not_free_changes_nothing() {
    let allocator = ReloadableIDAllocator::new(0);
    assert_eq!(take(&allocator, 3), [0, 1, 2]);
    allocator.recycle(1);
    allocator.occupy_idx(2);
    allocator.occupy_idx(0);
    assert!(allocator.is_occupied(0));
    assert!(allocator.is_free(1));
    assert!(allocator.is_occupied(2));
    assert_eq!(take(&allocator, 2), [1, 3]);
}

#[test]
fn is_occupied_is_the_opposite_of_is_free() {
    let allocator = ReloadableIDAllocator::new(0);
    assert!(!allocator.is_occupied(0));
    assert_eq!(allocator.allocate(), 0);
    assert!(allocator.is_occupied(0));
    allocator.recycle(0);
    assert!(!allocator.is_occupied(0));
}

/// Upstream's ring allocates and then compares the id with the table size, so
/// each call on a full table takes one more id. `allocate_below` takes none.
#[test]
fn a_full_range_fails_every_time_and_takes_no_id() {
    let allocator = ReloadableIDAllocator::new(0);
    let taken: Vec<_> = (0..3).map(|_| allocator.allocate_below(3)).collect();
    assert_eq!(taken, [Some(0), Some(1), Some(2)]);
    for _ in 0..100 {
        assert_eq!(allocator.allocate_below(3), None);
    }
    assert!(allocator.is_free(3));
    assert_eq!(allocator.allocate_below(4), Some(3));
}

#[test]
fn the_first_call_after_a_release_succeeds() {
    let allocator = ReloadableIDAllocator::new(0);
    assert_eq!(take(&allocator, 3), [0, 1, 2]);
    assert_eq!(allocator.allocate_below(3), None);
    allocator.recycle(1);
    assert_eq!(allocator.allocate_below(3), Some(1));
    assert_eq!(allocator.allocate_below(3), None);
}

/// `occupy_idx(5)` puts 0 to 4 in the free queue. A caller with limit 3 gets
/// 0, 1, 2 and then nothing; 3 and 4 keep their place, and the scan goes past
/// them to an id below the limit that is recycled later.
#[test]
fn an_id_at_or_over_the_limit_stays_in_the_free_queue() {
    let allocator = ReloadableIDAllocator::new(0);
    allocator.occupy_idx(5);
    let below: Vec<_> = (0..4).map(|_| allocator.allocate_below(3)).collect();
    assert_eq!(below, [Some(0), Some(1), Some(2), None]);
    allocator.recycle(1);
    assert_eq!(allocator.allocate_below(3), Some(1));
    assert_eq!(take(&allocator, 3), [3, 4, 6]);
}

#[test]
fn a_limit_of_zero_gives_nothing() {
    let allocator = ReloadableIDAllocator::new(0);
    assert_eq!(allocator.allocate_below(0), None);
    assert!(allocator.is_free(0));
    assert_eq!(allocator.allocate(), 0);
}

/// `allocate_below` compares `next_id` with the limit before it adds 1, so
/// the add cannot overflow, not even at the highest limit.
#[test]
fn the_highest_limit_gives_its_last_id_and_then_nothing() {
    let allocator = ReloadableIDAllocator::new(u32::MAX - 1);
    let next_id = || allocator.inner.lock().unwrap().next_id;
    assert_eq!(allocator.allocate_below(u32::MAX), Some(u32::MAX - 1));
    assert_eq!(next_id(), u32::MAX);
    assert_eq!(allocator.allocate_below(u32::MAX), None);
    assert_eq!(allocator.allocate_below(u32::MAX), None);
    assert_eq!(next_id(), u32::MAX);
    assert!(allocator.is_occupied(u32::MAX - 1));
}

/// Builds the state the poisoned-lock test starts from: ids 0 to 3 handed out,
/// then 1 recycled.
fn used_allocator() -> ReloadableIDAllocator {
    let allocator = ReloadableIDAllocator::new(0);
    assert_eq!(take(&allocator, 4), [0, 1, 2, 3]);
    allocator.recycle(1);
    allocator
}

/// Calls each of the five functions that take the lock, and returns what they
/// answered.
fn use_every_locking_function(allocator: &ReloadableIDAllocator) -> (bool, bool, Vec<u32>) {
    let free = (allocator.is_free(1), allocator.is_free(2));
    allocator.recycle(2);
    allocator.occupy_idx(6);
    let below = allocator.allocate_below(2).into_iter();
    (free.0, free.1, below.chain(take(allocator, 4)).collect())
}

/// Upstream unwrapped the lock, so a panic while the lock was held made every
/// later call panic. The port takes a poisoned lock as it is, and the next
/// caller gets the answer it would have had. Under the lock, no line of the
/// crate can panic but the add in `allocate`, which is compiled for tests
/// only; it panics before the write, with overflow checks on.
#[test]
fn a_poisoned_lock_does_not_stop_the_next_caller() {
    let poisoned = used_allocator();
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                let _guard = poisoned.inner.lock().unwrap();
                panic!("poison the allocator lock");
            })
            .join()
            .expect_err("the thread panics while it holds the lock");
    });
    assert!(poisoned.inner.is_poisoned());

    let expected = (true, false, vec![1, 2, 4, 5, 7]);
    assert_eq!(use_every_locking_function(&poisoned), expected);
    assert_eq!(use_every_locking_function(&used_allocator()), expected);
    assert!(poisoned.inner.is_poisoned());
}
