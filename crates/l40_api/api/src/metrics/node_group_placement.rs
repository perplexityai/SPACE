//! Re-exports `pplx-space-substrate-placement`'s node-group placement
//! items, so this public path keeps resolving.

pub use pplx_space_substrate_placement::metrics::node_group_placement::{
    LocalRestorePreflight, ResolveOutcome, ResolvePath, local_restore_preflight, resolved,
};
