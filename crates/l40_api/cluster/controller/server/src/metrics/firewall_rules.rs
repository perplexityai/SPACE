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
//! * `firewall_rules.rollout.skipped` (gauge): the unfinished rollout's
//!   pending targets it skipped. Tag: `reason` (`node_offline`,
//!   `node_unregistered` or `node_fenced`); every reason is emitted, and all
//!   are zero when no rollout is unfinished. While it runs only
//!   `node_offline` can be nonzero: the others are recorded at completion.
//! * `firewall_rules.rollout.last_completed_skipped` (gauge): the targets the
//!   most recently completed rollout skipped, which proved nothing. Tag:
//!   `reason`, as above, or `unrecorded` for one completed before skips were
//!   recorded by reason. It stays until a later rollout completes, so alert
//!   on it as something to review, not to page on: re-roll, as
//!   `crates/l50_app/admin/cli/README.md` says, and it clears when that
//!   rollout completes clean.
//! * `firewall_rules.rollout.offline_skip_held` (gauge): targets past the
//!   offline cutoff that the last rolling tick didn't skip. Tag: `cause`
//!   (`outage`: fewer than half of the rollout's registered targets were
//!   online; `budget`: the rollout had skipped its most). Emitted by each
//!   rolling tick, as zero while offline skips are off or when the skip
//!   failed, and as zero by the report while no rollout is rolling. Nonzero, the rollout waits on those nodes
//!   as it would without skips.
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

/// Report how many of the unfinished rollout's targets it skipped for `reason`.
pub fn rollout_skipped(reason: &'static str, count: u64) {
    gauge(
        "firewall_rules.rollout.skipped",
        count as f64,
        &[tag("reason", reason)],
    );
}

/// Report how many targets the latest completed rollout skipped for `reason`.
pub fn last_completed_skipped(reason: &'static str, count: u64) {
    gauge(
        "firewall_rules.rollout.last_completed_skipped",
        count as f64,
        &[tag("reason", reason)],
    );
}

/// Report how many offline targets a rolling tick didn't skip for `cause`.
pub fn rollout_offline_skip_held(cause: &'static str, count: u64) {
    gauge(
        "firewall_rules.rollout.offline_skip_held",
        count as f64,
        &[tag("cause", cause)],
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
