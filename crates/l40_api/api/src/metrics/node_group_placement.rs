//! Per-sandbox node-group placement resolution, as performed by every service
//! that builds a sandbox pod (`space-api` on create/restore/evacuation,
//! `space-cluster-controller` on warm-pool fill).
//!
//! Counters, not gauges: each series here is one pod build's decision, and the
//! interesting quantity is the rate at which each outcome occurs. That is the
//! opposite of `node_group_labeler`, whose conditions are standing fleet states.
//!
//! Nothing is emitted while `SPACE_SANDBOX_NODE_GROUP_PLACEMENT` is off — the
//! resolver returns before it queries anything — so total silence is the
//! signal that the gate is closed in an environment, and the appearance of
//! `outcome:unprovisioned` is the signal that it was opened before any node
//! group existed.

pub use pplx_space_substrate_placement::metrics::node_group_placement::{
    LocalRestorePreflight, ResolveOutcome, ResolvePath, local_restore_preflight, resolved,
};
