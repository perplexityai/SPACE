//! What the sender and receiver of usage reports agree on.

use std::time::{Duration, Instant};

/// A sender waits this long and then treats its report as lost, so an older
/// one must not be applied.
pub const MAX_AGE: Duration = Duration::from_secs(1);

/// How far `instant_at` may be off.
const PRECISION: Duration = Duration::from_millis(1);
const CLOCK_READS: usize = 10;

/// `CLOCK_MONOTONIC`, which every process on the host shares.
pub fn monotonic_nanos() -> Option<u64> {
    let time = nix::time::clock_gettime(nix::time::ClockId::CLOCK_MONOTONIC).ok()?;
    u64::try_from(Duration::from(time).as_nanos()).ok()
}

/// The instant another process stamped. `None` for a stamp that is absent or
/// in the future.
pub fn instant_at(stamp_nanos: u64) -> Option<Instant> {
    if stamp_nanos == 0 {
        return None;
    }
    // Retried because a thread can lose its CPU between the two clock reads.
    (0..CLOCK_READS).find_map(|_| {
        let now = Instant::now();
        let age = Duration::from_nanos(monotonic_nanos()?.checked_sub(stamp_nanos)?);
        (now.elapsed() <= PRECISION).then(|| now.checked_sub(age))?
    })
}
