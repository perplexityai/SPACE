//! The public operation dispatcher's slot metrics, and the backlog of
//! public operations queued and running.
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

use std::time::Duration;

use pplx_space_metrics_emit::{gauge, tag};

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
