//! The API's view of a v2 drain's seal, which the Kubernetes adapter and the
//! API server's admin drain preview both record. The API server's other drain
//! metrics are its `metrics::node_drain`.

use pplx_space_metrics_emit::{counter, tag};

/// A node refused a call because it is sealed against VM activations, a
/// drain preview included, while Postgres records no v2 drain of it: an
/// orphaned seal, which nothing heals on its own (a `:drain` then
/// `:undrain` does). The API warns with the same facts.
pub fn v2_orphaned_seal_refusal(node_id: &str) {
    counter(
        "node_drain.v2.orphaned_seal_refusals",
        1,
        &[tag("node_id", node_id)],
    );
}
