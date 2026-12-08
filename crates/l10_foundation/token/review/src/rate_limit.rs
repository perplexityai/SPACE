use std::sync::Mutex;
use std::time::Instant;

use super::lock_or_recover;

/// Token-bucket rate limiter for apiserver TokenReview calls. A caller's
/// concurrency limit bounds how many reviews run at once but not the *rate*:
/// fast reviews free permits immediately, so a spray of distinct invalid tokens
/// could still drive sustained high QPS at the apiserver. This caps the
/// per-second rate (with a short burst) regardless of review latency.
pub struct ReviewRateLimiter {
    state: Mutex<RateLimiterState>,
    refill_per_sec: f64,
    burst: f64,
}

struct RateLimiterState {
    tokens: f64,
    last_refill: Instant,
}

impl ReviewRateLimiter {
    /// Allows `rate_per_sec` acquisitions a second (at least one), with a
    /// burst of as many.
    pub fn new(rate_per_sec: u64) -> Self {
        let burst = rate_per_sec.max(1) as f64;
        Self {
            state: Mutex::new(RateLimiterState {
                tokens: burst,
                last_refill: Instant::now(),
            }),
            refill_per_sec: burst,
            burst,
        }
    }

    /// Takes a token if one is available, and returns whether it did.
    pub fn try_acquire(&self) -> bool {
        self.try_acquire_at(Instant::now())
    }

    fn try_acquire_at(&self, now: Instant) -> bool {
        let mut state = lock_or_recover(&self.state);
        // `now` is captured before the lock, so a thread that wins the lock late
        // can carry an older timestamp than a thread that already refilled.
        // `saturating_duration_since` keeps a stale `now` from over-refilling
        // here, and clamping `last_refill` upward keeps it from regressing —
        // otherwise the next call would compute elapsed from a stale base and
        // mint extra tokens, weakening the rate limit.
        let elapsed = now
            .saturating_duration_since(state.last_refill)
            .as_secs_f64();
        state.tokens = (state.tokens + elapsed * self.refill_per_sec).min(self.burst);
        state.last_refill = state.last_refill.max(now);
        if state.tokens >= 1.0 {
            state.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests;
