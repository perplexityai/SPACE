use pplx_space_metrics_emit::{counter, tag};

/// A step that would have slept before retrying returned to the
/// dispatcher instead, freeing its execution slot. `site` names the step.
pub fn retry_wait_deferred(site: &str) {
    counter("operations.retry_wait_deferred", 1, &[tag("site", site)]);
}
