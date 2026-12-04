//! Node-registry statements scope by the substrate value they bind. Each case
//! seeds one node per substrate, registered as that substrate registers its
//! nodes: the Direct node with its `node_direct` row, the Kubernetes node with
//! its `node_k8s` row. Each substrate's joins exclude the other's node too, so
//! the `managed_by` filters are not isolated here.

use super::*;
use crate::template_releases_store::{TemplateReadScope, TemplateReleasesStore};
use pplx_space_node_model::SubstrateKind;
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};

/// Register `node_id`'s existing Kubernetes `nodes` row as Kubernetes node
/// `name` with UID `uid` through `register_k8s_node`, keeping the row's
/// state, writing `role`, and moving its address to `address` when given.
/// Fails when the row is missing or the registration changed nothing.
pub(super) async fn name_k8s_node(
    pool: &sqlx::PgPool,
    node_id: NodeId,
    role: pplx_space_node_model::NodeRole,
    name: &str,
    uid: &str,
    address: Option<&str>,
) -> TestResult {
    pplx_space_node_registration_store::direct::admin_node::<serde_json::Value, serde_json::Value>(
        pool, node_id,
    )
    .await?
    .ok_or("no nodes row to register")?;
    let mut tx = pool.begin().await?;
    let changed = pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name,
            uid,
            role,
            address,
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    changed
        .then_some(())
        .ok_or("the registration changed nothing")?;
    Ok(())
}

/// A worker at `address` managed by `managed_by`, registered as that
/// substrate registers its nodes: a Kubernetes node under Kubernetes node name
/// `node_name`, a Direct node with an endpoint on `node_name`.
async fn insert_registered_node(
    pool: &sqlx::PgPool,
    managed_by: SubstrateKind,
    address: &str,
    node_name: &str,
) -> TestResult<NodeId> {
    let id = NodeId::new();
    if managed_by == SubstrateKind::Kubernetes {
        let mut tx = pool.begin().await?;
        pplx_space_node_registration_store::register_k8s_node(
            &mut *tx,
            pplx_space_node_registration_store::K8sNodeRegistration {
                node_id: id,
                name: node_name,
                uid: &format!("{node_name}-uid"),
                role: pplx_space_node_model::NodeRole::Worker,
                address: Some(address),
                state: "ready",
                manage_state: true,
                instance_id: None,
            },
            |_| {},
        )
        .await?;
        tx.commit().await?;
    } else {
        register_node(
            pool,
            id,
            &RegistryNodeWrite {
                address: Some(address),
                role: pplx_space_node_model::NodeRole::Worker,
                managed_by,
                state: Some("ready"),
                stamp_heartbeat: false,
            },
        )
        .await?;
        insert_data_plane_direct_node_endpoint(pool, id, &format!("{node_name}:9802")).await?;
    }
    Ok(id)
}

#[tokio::test(flavor = "current_thread")]
async fn node_lookups_select_only_their_substrate() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let address = "192.0.2.40";
    let direct = insert_registered_node(
        pool,
        SubstrateKind::Space,
        address,
        "substrate-scope-direct",
    )
    .await?;
    let kubernetes = insert_registered_node(
        pool,
        SubstrateKind::Kubernetes,
        address,
        "substrate-scope-kubernetes",
    )
    .await?;
    let listed = |rows: Vec<NodeRow>| -> Vec<String> {
        rows.into_iter()
            .map(|row| row.id)
            .filter(|id| *id == direct.to_string() || *id == kubernetes.to_string())
            .collect()
    };

    // Direct listing: only the Direct node.
    assert_eq!(
        listed(fixture.service.fetch_nodes(None, false).await?),
        vec![direct.to_string()]
    );
    // Kubernetes listing: only the Kubernetes node.
    assert_eq!(
        listed(node_inventory::list_kubernetes(pool, None, false).await?),
        vec![kubernetes.to_string()]
    );

    // A Kubernetes node name resolves only to its Kubernetes registration; a
    // name with none, such as the Direct node's, is NotFound rather than a new
    // row.
    let resolved = fixture
        .service
        .resolve_origin_node_id("substrate-scope-kubernetes", Some(SpaceNodeRole::Worker))
        .await?;
    assert_eq!(resolved.id, kubernetes);
    let err = fixture
        .service
        .resolve_origin_node_id("substrate-scope-direct", Some(SpaceNodeRole::Worker))
        .await
        .expect_err("a Direct node's name is not a Kubernetes registration");
    assert_eq!(err.code(), Code::NotFound);

    // Both substrates are valid registered origins by id, and both share the
    // caller address's template scope.
    for node_id in [direct, kubernetes] {
        let origin = fixture
            .service
            .resolve_origin_node_id(&node_id.to_string(), Some(SpaceNodeRole::Worker))
            .await?;
        assert_eq!(origin.id, node_id);
    }
    let TemplateReadScope::NodeScoped { mut node_ids } =
        TemplateReleasesStore::new(pplx_space_postgres_pool::Db::from(pool.clone()))
            .node_scope_for_address(address.parse()?)
            .await?
    else {
        panic!("an address lookup is node-scoped");
    };
    node_ids.sort();
    let mut expected = vec![direct, kubernetes];
    expected.sort();
    assert_eq!(node_ids, expected);
    Ok(())
}
