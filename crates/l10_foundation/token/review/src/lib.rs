//! Caching and rate limiting around Kubernetes `TokenReview` calls: verdicts
//! cached by token digest and audience, with concurrent reviews of one token
//! collapsed into one, and a token bucket that caps how fast reviews start.

use std::sync::{Mutex, MutexGuard};

pub mod cache;
pub mod rate_limit;

fn lock_or_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}
