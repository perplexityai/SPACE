//! The auto-lifecycle scheduler and its delete admission and outbox.

use super::*;

/// Whether all auto-lifecycle transition slots are occupied at a scheduler tick.
pub fn auto_lifecycle_scheduler_saturated(saturated: bool) {
    gauge(
        "sandbox.worker.auto_lifecycle.scheduler.saturated",
        u8::from(saturated) as f64,
        &[],
    );
}

/// Seconds between a lifecycle stage becoming due and its authoritative
/// post-lock execution beginning.
pub fn auto_lifecycle_transition_lateness(value_secs: u64, action: AutoLifecycleIdleAction) {
    distribution(
        "sandbox.worker.auto_lifecycle.scheduler.lateness_secs",
        value_secs as f64,
        &[tag("action", action.as_str())],
    );
}

/// An auto-lifecycle transition exhausted its retry budget and parked; the
/// sandbox stays running until fresh activity re-arms its conditions.
pub fn auto_lifecycle_retries_exhausted(action: AutoLifecycleIdleAction) {
    counter(
        "sandbox.worker.auto_lifecycle.retries_exhausted",
        1,
        &[tag("action", action.as_str())],
    );
}

metric_vocabulary! {
    AutoLifecycleDeleteAdmissionDisposition {
        ReceiptClaimed => "receipt_claimed",
        Receiptless => "receiptless",
        Blocked => "blocked",
        Failed => "failed",
    }
}

pub fn auto_lifecycle_delete_admission(
    disposition: AutoLifecycleDeleteAdmissionDisposition,
    reason: AutoLifecycleDeleteAdmissionReason,
) {
    counter(
        "sandbox.worker.auto_lifecycle.delete_admission",
        1,
        &[tag("disposition", disposition), tag("reason", reason)],
    );
}

metric_vocabulary! {
    AutoLifecycleDeleteOutboxState {
        Pending => "pending",
        Completed => "completed",
    }
}

pub fn auto_lifecycle_delete_outbox_depth(value: u64, state: AutoLifecycleDeleteOutboxState) {
    gauge(
        "sandbox.worker.auto_lifecycle.delete_outbox.depth",
        value as f64,
        &[tag("state", state)],
    );
}

pub fn auto_lifecycle_delete_outbox_oldest_age_secs(
    value: u64,
    state: AutoLifecycleDeleteOutboxState,
) {
    gauge(
        "sandbox.worker.auto_lifecycle.delete_outbox.oldest_age_secs",
        value as f64,
        &[tag("state", state)],
    );
}

pub fn auto_lifecycle_delete_outbox_max_attempt_count(value: u64) {
    gauge(
        "sandbox.worker.auto_lifecycle.delete_outbox.max_attempt_count",
        value as f64,
        &[],
    );
}

pub fn auto_lifecycle_delete_blocked(
    count: u64,
    oldest_age_secs: u64,
    reason: AutoLifecycleDeleteAdmissionReason,
) {
    gauge(
        "sandbox.worker.auto_lifecycle.delete_blocked.count",
        count as f64,
        &[tag("reason", reason)],
    );
    gauge(
        "sandbox.worker.auto_lifecycle.delete_blocked.oldest_age_secs",
        oldest_age_secs as f64,
        &[tag("reason", reason)],
    );
}
