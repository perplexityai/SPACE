//! A loop that calls a callback on a fixed interval until a cancellation
//! token fires.

use std::time::Duration;

use tokio_util::sync::CancellationToken;

/// Call `emit` every `interval` until `shutdown_token` fires.
///
/// The first tick is due immediately rather than one interval in, so a
/// short-lived loop still reports — though a loop whose token is already
/// cancelled when it is first polled returns without emitting, because the
/// `select!` below is biased toward shutdown.
///
/// When the loop starts is the caller's choice.
///
/// `MissedTickBehavior::Delay` is a choice about count fidelity: tokio's
/// default discharges every missed tick at once, so a stalled runtime would
/// leave its stall window empty and then over-report the next one. No test
/// distinguishes the two — the behaviors diverge only once a deadline is
/// actually missed. The `biased;` below is likewise unpinned: the branches
/// only race when a shutdown coincides with a due tick, which no test
/// arranges.
///
/// # Panics
///
/// Panics when first polled if `interval` is zero: `tokio::time::interval`
/// requires a non-zero period.
pub async fn run_heartbeat(
    interval: Duration,
    shutdown_token: CancellationToken,
    mut emit: impl FnMut(),
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            // Biased so a shutdown that coincides with a due tick ends the loop
            // instead of emitting one more point at random.
            biased;
            _ = shutdown_token.cancelled() => return,
            _ = ticker.tick() => {}
        }
        emit();
    }
}

#[cfg(test)]
mod tests;
