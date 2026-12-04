//! Kubernetes worker nodes for tests, registered through
//! `pplx-space-node-registration-store`'s production writer.
//!
//! [`insert_ready_worker_node`] writes no row itself: it registers a `ready`
//! Kubernetes worker, its `nodes` row and its `node_k8s` identity, through
//! `register_k8s_node`, for tests that need a node with that identity but no
//! particular Node name. Its node id isn't derived from its Node name, as a
//! synced node's is. [`ready_worker_node_uid`] is the Node UID it registers,
//! for a test whose code under test compares it.
//!
//! [`register_k8s_node_fixture`] registers one under a Node name, with the
//! node id the inventory derives from that name.
//!
//! Any other kind of crate in the stack reaches this crate only through
//! `[dev-dependencies]`: it is a test-fixtures crate beside the store whose
//! rows it writes (`crates/l30_storage/AGENTS.md`). The store's own tests,
//! and those of the stores it depends on, can't use it without a dependency
//! cycle; they keep `pplx_space_db_test_fixtures::insert_ready_worker_node`.

mod nodes;

pub use nodes::{insert_ready_worker_node, ready_worker_node_uid, register_k8s_node_fixture};
