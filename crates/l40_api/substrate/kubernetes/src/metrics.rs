//! The metric recorders only the Kubernetes adapter calls. Their metric names
//! and tags are the ones the adapter recorded inside `pplx-space-api`.

pub mod node_drain;
pub mod node_group_placement;
pub mod node_service_readiness;
pub mod runtime_upgrade;
pub mod sandbox;
