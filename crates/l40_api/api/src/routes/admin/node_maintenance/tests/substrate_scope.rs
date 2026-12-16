//! The Direct node registry writes, and `verify` proceeds for, only Direct
//! (`'space'`) nodes.
//!
//! No Kubernetes node has a `node_direct` row: `register_k8s_node` writes
//! none, and the registry records every node it registers as Direct. The
//! registry still reads Kubernetes nodes, so an update of one, with or
//! without `verify`, must answer 404 and leave its row alone.

use pplx_space_direct_coordinator::DirectNodeRegistration;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::{admin_node, delete_direct_node};
use pplx_space_postgres_pool::Db;

use super::*;

/// Register a live Direct node at `endpoint`, named `registry-node`, as the
/// registry's create does.
async fn register_live_node(pool: &sqlx::PgPool, node_id: NodeId, endpoint: &str) -> TestResult {
    pplx_space_direct_coordinator::create_node(
        &Db::from(pool.clone()),
        &DirectNodeRegistration {
            node_id,
            name: Some("registry-node"),
            address: Some("10.0.0.70"),
            node_api_endpoint: endpoint,
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: Some("registered"),
            metadata: &serde_json::json!({}),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

/// The node's substrate, Direct name and whether its Direct registration is
/// deleted. A node with no `node_direct` row is an error.
async fn registration(
    pool: &sqlx::PgPool,
    node_id: NodeId,
) -> TestResult<(String, Option<String>, bool)> {
    let node = admin_node::<serde_json::Value, serde_json::Value>(pool, node_id)
        .await?
        .ok_or("no nodes row")?;
    // `node_api_endpoint` is NOT NULL in `node_direct`: absent only when the
    // row is.
    node.node_api_endpoint
        .as_ref()
        .ok_or("no node_direct row")?;
    Ok((
        node.managed_by.as_str().to_owned(),
        node.name,
        node.deleted_at.is_some(),
    ))
}

async fn response_json(
    response: axum::response::Response,
) -> TestResult<(StatusCode, serde_json::Value)> {
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 100_000).await?;
    Ok((status, serde_json::from_slice(&body)?))
}

#[tokio::test(flavor = "current_thread")]
async fn node_registry_writes_only_direct_nodes() -> TestResult {
    // `AppState::from_pool` chooses its substrate from the process
    // environment; the registry routes need Direct.
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_K8S_CONTROL_PLANE",
        Some(std::ffi::OsStr::new("false")),
    )]) {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let actor = managing_org_admin(pool).await?;
    let state = crate::routes::test_app_state_from_pool(pool.clone()).await?;
    let create = |request: serde_json::Value| {
        let state = state.clone();
        let actor = actor.clone();
        async move {
            let request: CreateNodeRequest = serde_json::from_value(request)?;
            let response = create_node(State(state), Extension(AuthUser(actor)), Json(request))
                .await
                .into_response();
            response_json(response).await
        }
    };

    // A new endpoint registers a new Direct node under the requested name.
    let (status, body) = create(serde_json::json!({
        "node_api_endpoint": "10.0.0.72:9802",
        "role": "worker",
        "name": "registered",
    }))
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let registered: NodeId = serde_json::from_value(body["id"].clone())?;
    assert_eq!(
        registration(pool, registered).await?,
        ("space".into(), Some("registered".into()), false)
    );

    // A create may leave the name out: the node registers with none.
    let (status, body) = create(serde_json::json!({
        "node_api_endpoint": "10.0.0.75:9802",
        "role": "worker",
    }))
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let nameless: NodeId = serde_json::from_value(body["id"].clone())?;
    assert_eq!(
        registration(pool, nameless).await?,
        ("space".into(), None, false)
    );

    // Updates and deletes reach the Direct node.
    let live_direct = NodeId::new();
    register_live_node(pool, live_direct, "10.0.0.73:9802").await?;
    for (node_id, verify, expected_status, expected_name) in
        [(live_direct, false, StatusCode::OK, "renamed")]
    {
        let request: UpdateNodeRequest =
            serde_json::from_value(serde_json::json!({ "name": "renamed", "verify": verify }))?;
        let response = update_node(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(node_id),
            Json(request),
        )
        .await
        .into_response();
        let (status, body) = response_json(response).await?;
        assert_eq!(status, expected_status, "{body}");
        assert_eq!(
            registration(pool, node_id).await?.1.as_deref(),
            Some(expected_name)
        );
    }

    assert_eq!(
        delete_direct_node(pool, live_direct, REGISTRY_SUBSTRATE).await?,
        1
    );

    // A Kubernetes node, which the registry reads but never writes: an
    // update with or without `verify` answers 404 and leaves its row alone.
    // With `verify`, the substrate check refuses it before looking for an
    // endpoint to dial (it has none). Without, the registry's `nodes` update
    // matches no row, so the `state` it carries is never written.
    let kubernetes = NodeId::new();
    let mut conn = pool.acquire().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *conn,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id: kubernetes,
            name: &format!("registry-k8s-{kubernetes}"),
            uid: &format!("uid-{kubernetes}"),
            role: NodeRole::Worker,
            address: Some("10.0.0.74"),
            state: "registered",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    drop(conn);
    if !registered {
        return Err("the Kubernetes node wasn't registered".into());
    }
    for verify in [false, true] {
        let request: UpdateNodeRequest = serde_json::from_value(serde_json::json!({
            "name": "renamed",
            "state": "ready",
            "verify": verify,
        }))?;
        let response = update_node(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(kubernetes),
            Json(request),
        )
        .await
        .into_response();
        let (status, body) = response_json(response).await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "verify {verify}: {body}");
        let node = admin_node::<serde_json::Value, serde_json::Value>(pool, kubernetes)
            .await?
            .ok_or("the Kubernetes node's row is gone")?;
        assert_eq!(
            (node.managed_by.as_str(), node.state.as_deref()),
            ("k8s", Some("registered")),
            "verify {verify}"
        );
    }
    Ok(())
}
