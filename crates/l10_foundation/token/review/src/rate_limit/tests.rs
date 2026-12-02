use std::time::Duration;

use super::*;

#[test]
fn review_rate_limiter_caps_burst_then_refills() {
    let limiter = ReviewRateLimiter::new(10); // 10/s, burst 10
    let start = Instant::now();
    // Burst of 10 succeeds, the 11th in the same instant is shed.
    for _ in 0..10 {
        assert!(limiter.try_acquire_at(start));
    }
    assert!(!limiter.try_acquire_at(start));
    // After ~1s, the bucket has refilled.
    assert!(limiter.try_acquire_at(start + Duration::from_secs(1)));
}

#[test]
fn review_rate_limiter_ignores_out_of_order_timestamps() {
    // Models concurrent callers whose pre-lock `Instant::now()` snapshots
    // are reordered. The bug: a stale snapshot regresses `last_refill`, so a
    // subsequent newer call recomputes elapsed from the stale base and mints
    // extra tokens. Alternating stale/newer calls must not exceed the burst.
    let limiter = ReviewRateLimiter::new(5); // 5/s, burst 5
    let t_old = Instant::now();
    let t_new = t_old + Duration::from_secs(10); // large gap → a buggy refill over-mints obviously
    // Drain the initial burst.
    for _ in 0..5 {
        assert!(limiter.try_acquire_at(t_old));
    }
    let mut granted = 0;
    for _ in 0..100 {
        if limiter.try_acquire_at(t_old) {
            granted += 1; // stale
        }
        if limiter.try_acquire_at(t_new) {
            granted += 1; // newer — only the first should refill
        }
    }
    // Fixed: only the first `t_new` call refills (to the burst of 5); stale
    // `t_old` calls add nothing and never regress `last_refill`, so total
    // grants ≈ the burst. Buggy: each `t_new` after a stale regression
    // re-mints ~5 tokens, so `granted` would be in the hundreds.
    assert!(
        granted <= 6,
        "out-of-order timestamps minted extra tokens: granted {granted} (burst 5)"
    );
}
