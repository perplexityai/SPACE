//! The public operation dispatcher's slot metrics, the backlog of public
//! operations queued and running, and public operation retention.
//!
//! The backlog gauges come from the elected leader's census of the
//! `public_operations` rows (`crate::public_operation_backlog`):
//!
//! - `operations.backlog.queued` and `operations.backlog.running`, tagged
//!   `api_product` and `kind`: the operations in that state.
//! - `operations.backlog.oldest_queued_age_seconds`, tagged `api_product`
//!   and `kind`: how long ago the oldest queued one was requested, 0 when
//!   none is queued.
//! - `operations.backlog.total.queued`, `operations.backlog.total.running`
//!   and `operations.backlog.total.oldest_queued_age_seconds`, untagged: the
//!   same over every product and kind, operations of a product or kind this
//!   build does not know included.
//!
//! Every known `(api_product, kind)` pair is emitted on every census, zeros
//! included. No org, sandbox or operation is ever a tag.
//!
//! Retention (`crate::public_operation_retention`) records, once per run:
//!
//! - `operations.retention.runs`, tagged `outcome` (`ok`, `failed`): the
//!   runs. A run fails when its deletes fail; a payload scrub that fails or
//!   times out does not fail it.
//! - `operations.retention.deleted`, tagged `table` (`operations`,
//!   `idempotency_records`): the rows the run deleted, zero included, so a
//!   cluster whose runs delete nothing reports zeros rather than no series.
//! - `operations.retention.duration_ms`, tagged `outcome`: how long the run
//!   took, its payload scrubs included.
//!
//! and once per payload scrub statement:
//!
//! - `operations.retention.scrub_batches`, tagged `kind` and `outcome`
//!   (`ok`, `timeout`, `error`): the scrubs of one rule's payload path from
//!   finished operations of that kind. A scrub that timed out or failed
//!   changed nothing; its rows are scrubbed by a later one.
//! - `operations.retention.scrubbed`, tagged `kind`: the operations those
//!   scrubs scrubbed, zero included.

use std::time::{Duration, Instant};

use pplx_space_metrics_emit::{counter, elapsed_ms, gauge, metric_vocabulary, tag, timing_ms};

/// Executions the cluster-controller dispatcher is running, against its
/// `execution_concurrency` slot limit; and of those, the executions other
/// than teardowns, against the slots they may hold, every slot but the
/// teardown reservation. A backlog of other work saturates the second pair
/// while the first still shows the reserved slots as headroom.
pub fn dispatcher_slots(
    in_flight: usize,
    capacity: usize,
    other_in_flight: usize,
    other_capacity: usize,
) {
    gauge("operations.dispatcher.in_flight", in_flight as f64, &[]);
    gauge("operations.dispatcher.capacity", capacity as f64, &[]);
    gauge(
        "operations.dispatcher.other_in_flight",
        other_in_flight as f64,
        &[],
    );
    gauge(
        "operations.dispatcher.other_capacity",
        other_capacity as f64,
        &[],
    );
}

/// Operations queued and running, and the age of the oldest queued one.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Backlog {
    pub queued: u64,
    pub running: u64,
    /// `None` when nothing is queued.
    pub oldest_queued_age: Option<Duration>,
}

impl Backlog {
    fn oldest_queued_age_seconds(self) -> f64 {
        self.oldest_queued_age.map_or(0.0, |age| age.as_secs_f64())
    }
}

/// One product and kind's backlog.
pub fn backlog(api_product: &str, kind: &str, backlog: Backlog) {
    let tags = [tag("api_product", api_product), tag("kind", kind)];
    gauge("operations.backlog.queued", backlog.queued as f64, &tags);
    gauge("operations.backlog.running", backlog.running as f64, &tags);
    gauge(
        "operations.backlog.oldest_queued_age_seconds",
        backlog.oldest_queued_age_seconds(),
        &tags,
    );
}

/// The backlog over every product and kind.
pub fn backlog_total(backlog: Backlog) {
    gauge(
        "operations.backlog.total.queued",
        backlog.queued as f64,
        &[],
    );
    gauge(
        "operations.backlog.total.running",
        backlog.running as f64,
        &[],
    );
    gauge(
        "operations.backlog.total.oldest_queued_age_seconds",
        backlog.oldest_queued_age_seconds(),
        &[],
    );
}

metric_vocabulary!(
    /// How a retention run ended; the `outcome` tag of
    /// `operations.retention.runs` and `operations.retention.duration_ms`.
    RetentionRunOutcome {
        Ok => "ok",
        /// Its deletes failed. The deletes of batches before the failure
        /// committed and are counted.
        Failed => "failed",
    }
);

metric_vocabulary!(
    /// How one payload scrub statement ended; the `outcome` tag of
    /// `operations.retention.scrub_batches`.
    PayloadScrubOutcome {
        Ok => "ok",
        /// Canceled by the scrub's own `statement_timeout`.
        Timeout => "timeout",
        Error => "error",
    }
);

/// One retention run: its outcome, the rows it deleted from each table, and
/// how long it took since `started_at`.
pub fn retention_run(
    outcome: RetentionRunOutcome,
    operations_deleted: u64,
    idempotency_records_deleted: u64,
    started_at: Instant,
) {
    let outcome_tags = [tag("outcome", outcome)];
    counter("operations.retention.runs", 1, &outcome_tags);
    counter(
        "operations.retention.deleted",
        operations_deleted,
        &[tag("table", "operations")],
    );
    counter(
        "operations.retention.deleted",
        idempotency_records_deleted,
        &[tag("table", "idempotency_records")],
    );
    timing_ms(
        "operations.retention.duration_ms",
        elapsed_ms(started_at),
        &outcome_tags,
    );
}

/// One payload scrub statement over finished operations of `kind`, and the
/// operations it scrubbed.
pub fn retention_payload_scrub(kind: &str, outcome: PayloadScrubOutcome, scrubbed: u64) {
    counter(
        "operations.retention.scrub_batches",
        1,
        &[tag("kind", kind), tag("outcome", outcome)],
    );
    counter(
        "operations.retention.scrubbed",
        scrubbed,
        &[tag("kind", kind)],
    );
}
