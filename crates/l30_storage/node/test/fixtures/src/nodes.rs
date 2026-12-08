//! `nodes` rows, registered through the production writer.

use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::TestDbResult;
use pplx_space_k8s_node_id::space_k8s_node_id;
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use sqlx::PgPool;

/// The Kubernetes Node UID [`insert_ready_worker_node`] registers `node_id`
/// under, which a guarded node delete such as the orphaned-nodes sweep's
/// compares.
pub fn ready_worker_node_uid(node_id: NodeId) -> String {
    format!("uid-{node_id}")
}

/// Register a `ready` Kubernetes worker node at `127.0.0.1` under `node_id`,
/// with a `node_k8s` identity (Node name `ip-test-<node_id>`, UID
/// [`ready_worker_node_uid`], no instance), through `register_k8s_node`: the
/// registration the Kubernetes node inventory runs for each Node it syncs.
///
/// The inventory derives a node's id from its Node name
/// (`pplx_space_k8s_node_id::space_k8s_node_id`); this helper keeps the
/// caller's `node_id`, so the two don't agree. A test whose node id was
/// derived from a Node name, or whose code under test derives an id from
/// the name, needs a registration under that name instead.
///
/// An id that already has a Kubernetes row is registered again, where the
/// old helper's plain `INSERT` failed: its address, state, Node name and UID
/// are rewritten, and if it was registered under another UID, a drain
/// without an engine is cleared and a drain under one is refused.
///
/// Same signature as `pplx_space_db_test_fixtures::insert_ready_worker_node`,
/// whose bare `managed_by = 'k8s'` row has no `node_k8s` row, a shape no
/// writer produces. The tests of a store this crate depends on, such as the
/// node-registration store itself or the node-status store it builds on,
/// still call that one: they can't call this one without a dependency cycle.
pub async fn insert_ready_worker_node(pool: &PgPool, node_id: NodeId) -> TestDbResult<()> {
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name: &format!("ip-test-{node_id}"),
            uid: &ready_worker_node_uid(node_id),
            role: NodeRole::Worker,
            address: Some("127.0.0.1"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Register a `ready` Kubernetes node named `name` in `role` at `address`,
/// with a `node_k8s` identity (UID `<name>-uid`, no instance), through
/// `register_k8s_node`, and return its id.
///
/// Unlike [`insert_ready_worker_node`], the id is the one the Kubernetes node
/// inventory derives from the Node name and role
/// (`pplx_space_k8s_node_id::space_k8s_node_id`), so a test whose code under
/// test derives an id from a Node name finds this row.
pub async fn register_k8s_node_fixture(
    pool: &PgPool,
    name: &str,
    role: NodeRole,
    address: &str,
) -> TestDbResult<NodeId> {
    let node_id = space_k8s_node_id(name, role.as_str());
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name,
            uid: &format!("{name}-uid"),
            role,
            address: Some(address),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(node_id)
}
