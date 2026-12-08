//! Where a sandbox may run: the node-group candidate set a Kubernetes pod
//! build resolves (`node_group_placement`, with `kubernetes`), and the
//! environment placement gate every placement path applies
//! ([`environment_placement`]). Placement names the substrate contract's
//! vocabulary; the contract names nothing here.

pub mod environment_placement;
pub mod metrics;
#[cfg(feature = "kubernetes")]
pub mod node_group_placement;
