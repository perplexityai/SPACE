//! Node-drain metrics the Kubernetes adapter records: its node inventory's
//! deferred v2 registrations, and the substrate core's seal refusal.

use pplx_space_metrics_emit::{counter, tag};

pub use pplx_space_substrate::metrics::node_drain::v2_orphaned_seal_refusal;

/// Registration deferred a Node under a new UID that reports no EC2 instance
/// yet, for a node with a v2 drain: the next sync decides once the Node
/// reports its `providerID`, keeping the drain for the same instance or
/// clearing it for another.
pub fn v2_registration_deferred(node: &str) {
    counter(
        "node_drain.v2.registration_deferred",
        1,
        &[tag("node", node)],
    );
}
