//! The firewall rules rollout, reported by the elected controller's rollout
//! loop every tick period, apart from its ticks, while it runs.
//!
//! * `firewall_rules.rollout.items` (gauge): the unfinished rollout's items.
//!   Tag: `phase` (`unissued`, `awaiting_proof`, `in_flight`, `done` or
//!   `failed`, the admin API's split); every phase is emitted, zero included,
//!   and all are zero when no rollout is unfinished.
//! * `firewall_rules.rollout.progress_age_seconds` (gauge): whole seconds,
//!   on the database clock, since the unfinished rollout started or changed
//!   phase, or any of its items was issued or reached done or failed. Tag:
//!   `phase` (`canary`, `rolling` or `paused`), the rollout's; the other
//!   phases, and every phase when no rollout is unfinished, report 0, so a
//!   phase change leaves no stale series. In canary it also grows while a
//!   done canary awaits promotion.
//!
//! A failed read reports nothing, and a read that never returns stops the
//! reports; a tick that never returns doesn't.

use pplx_space_metrics_emit::{gauge, tag};

/// Report how many of the unfinished rollout's items are in `phase`.
pub fn rollout_items(phase: &'static str, count: u64) {
    gauge(
        "firewall_rules.rollout.items",
        count as f64,
        &[tag("phase", phase)],
    );
}

/// Report the progress age of an unfinished rollout in `phase`.
pub fn rollout_progress_age(phase: &'static str, seconds: u64) {
    gauge(
        "firewall_rules.rollout.progress_age_seconds",
        seconds as f64,
        &[tag("phase", phase)],
    );
}
