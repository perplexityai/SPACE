//! Node registry vocabulary, node groups and the template ↔ node-group
//! compatibility relation.

mod node;
mod node_group;

pub use node::*;
pub use node_group::*;

#[cfg(feature = "sqlx")]
pplx_space_uuid_id::postgres_uuid!(NodeGroupId);

/// What a sandbox needs from the node it is placed on, on account of volumes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeVolumeNeed {
    Nothing,
    /// The node must be able to serve volumes kept in the object store.
    ServeS3Volumes,
}
