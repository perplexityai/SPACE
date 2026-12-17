//! Redis token-bucket health, split by backend (cluster or standalone).
//! Each check contributes one counter and one total duration. For the store
//! error rate divide non-ok checks by all checks; a quota rejection is ok.
//! Pool samples are request-weighted, not a periodic census of idle clients.

use std::time::Instant;

use deadpool::managed::Status;
use pplx_space_metrics_emit::{counter, distribution, tag};

use super::{Backend, BucketError};

/// Record outside the timeout so a deadline hit is visible even when it
/// cancels checkout. Only checks that got a connection have a command time.
pub(super) fn record(
    backend: &Backend,
    started: Instant,
    checkout: Option<(Instant, Status)>,
    error: Option<&BucketError>,
) {
    let end = Instant::now();
    // A saturated pool may have only failed checkouts. In that case sample
    // when the caller stops waiting instead of losing the busiest periods.
    let (name, status) = match backend {
        Backend::Cluster(pool) => (
            "cluster",
            checkout.map_or_else(|| pool.status(), |(_, s)| s),
        ),
        Backend::Standalone(pool) => (
            "standalone",
            checkout.map_or_else(|| pool.status(), |(_, s)| s),
        ),
    };
    let outcome = match (error, checkout.is_some()) {
        (None, _) => "ok",
        (Some(BucketError::Timeout(_)), false) => "checkout_timeout",
        (Some(BucketError::Timeout(_)), true) => "command_timeout",
        (Some(_), false) => "checkout_error",
        (Some(_), true) => "command_error",
    };
    let tags = [tag("backend", name), tag("outcome", outcome)];
    let ms = |from: Instant, to: Instant| (to - from).as_secs_f64() * 1000.0;
    counter("redis.limiter.checks", 1, &tags);
    distribution("redis.limiter.duration_ms", ms(started, end), &tags);
    let acquired = checkout.as_ref().map_or(end, |(at, _)| *at);
    distribution("redis.limiter.checkout_ms", ms(started, acquired), &tags);
    if let Some((at, _)) = checkout {
        distribution("redis.limiter.command_ms", ms(at, end), &tags);
    }
    // Deadpool counts waiting callers separately. Logical cluster
    // connections are not TCP sockets.
    let in_use = status.size.saturating_sub(status.available);
    let pool_tags = &tags[..1];
    distribution(
        "redis.limiter.pool.connections_in_use",
        in_use as f64,
        pool_tags,
    );
    distribution(
        "redis.limiter.pool.waiting",
        status.waiting as f64,
        pool_tags,
    );
}
