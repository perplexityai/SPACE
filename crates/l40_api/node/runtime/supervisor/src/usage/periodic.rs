//! The loop that reports every metered VM once per interval.

use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::UsageMeters;

/// One interval is spread over this many passes, so a node full of VMs does
/// not read all their cgroups at once.
const SLOTS: u8 = 60;

pub(crate) async fn run(meters: UsageMeters, interval: Duration, shutdown: CancellationToken) {
    let mut ticks = tokio::time::interval(interval / u32::from(SLOTS));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    for slot in (0..SLOTS).cycle() {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = ticks.tick() => {}
        }
        let meters = meters.clone();
        // Joined even during shutdown, so nothing is reported after the finals.
        let pass = tokio::task::spawn_blocking(move || meters.observe_slot(slot, SLOTS));
        if let Err(error) = pass.await {
            tracing::warn!(%error, "sandbox usage pass failed");
        }
    }
}
