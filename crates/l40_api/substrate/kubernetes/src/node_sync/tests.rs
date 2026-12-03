use super::*;
use k8s_openapi::api::core::v1::{Node, Pod, PodSpec};
use kube::{
    api::ObjectMeta,
    runtime::{reflector, watcher::Event},
};
use std::sync::Arc;

fn labels(role: &str) -> BTreeMap<String, String> {
    BTreeMap::from([(NODE_ROLE_LABEL.to_string(), role.to_string())])
}

fn node(name: &str) -> Node {
    Node {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn node_api_pod(name: &str, node: &str, app: &str) -> Arc<Pod> {
    let mut labels = BTreeMap::new();
    labels.insert("app.kubernetes.io/name".to_string(), app.to_string());
    Arc::new(Pod {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            labels: Some(labels),
            ..Default::default()
        },
        spec: Some(PodSpec {
            node_name: Some(node.to_string()),
            ..Default::default()
        }),
        ..Default::default()
    })
}

#[test]
fn node_role_label_defaults_to_worker() {
    assert_eq!(
        node_role_from_labels("node-a", None),
        Some(NodeRole::Worker)
    );
    assert_eq!(
        node_role_from_labels("node-a", Some(&BTreeMap::new())),
        Some(NodeRole::Worker)
    );
}

#[test]
fn node_role_label_parses_known_roles() {
    assert_eq!(
        node_role_from_labels("node-a", Some(&labels("worker"))),
        Some(NodeRole::Worker)
    );
    assert_eq!(
        node_role_from_labels("node-a", Some(&labels("builder"))),
        Some(NodeRole::Builder)
    );
    assert_eq!(
        node_role_from_labels("node-a", Some(&labels("cluster"))),
        Some(NodeRole::Cluster)
    );
}

#[test]
fn node_role_label_rejects_unknown_roles() {
    assert_eq!(node_role_from_labels("node-a", Some(&labels("gpu"))), None);
}

#[test]
fn inventory_includes_builders_outside_the_sandbox_selector() {
    let sandbox_node = node("worker-a");
    let builder_node = node("builder-a");
    let infra_node = node("infra-a");
    let node_api_pods = vec![node_api_pod(
        "space-builder-node-api",
        "builder-a",
        "space-builder",
    )];
    let (pod_store, mut pod_writer) = reflector::store::<Pod>();
    pod_writer.apply_watcher_event(&Event::Init);
    for pod in &node_api_pods {
        pod_writer.apply_watcher_event(&Event::InitApply((**pod).clone()));
    }
    pod_writer.apply_watcher_event(&Event::InitDone);
    let (node_store, mut node_writer) = reflector::store::<Node>();
    node_writer.apply_watcher_event(&Event::Init);
    for node in [builder_node, infra_node] {
        node_writer.apply_watcher_event(&Event::InitApply(node));
    }
    node_writer.apply_watcher_event(&Event::InitDone);
    let caches = super::super::K8sCaches::for_test(pod_store, node_store, true);

    let inventory = inventory_nodes(vec![sandbox_node], &caches)
        .into_iter()
        .map(|(node, role)| (node.metadata.name.unwrap(), role))
        .collect::<Vec<_>>();

    assert_eq!(
        inventory,
        vec![
            ("builder-a".to_string(), NodeRole::Builder),
            ("worker-a".to_string(), NodeRole::Worker),
        ]
    );
}

#[test]
fn demotion_snapshot_includes_live_nodes_outside_worker_selector() {
    let selected_workers = vec!["worker-a".to_string()];
    let all_live_nodes = HashSet::from(["builder-a".to_string(), "worker-a".to_string()]);

    let snapshot = demotion_membership_snapshot(&selected_workers, Some(all_live_nodes));

    assert_eq!(
        snapshot,
        Some(vec!["builder-a".to_string(), "worker-a".to_string()])
    );
}

#[test]
fn demotion_snapshot_fails_closed_without_both_credible_snapshots() {
    let selected_workers = vec!["worker-a".to_string()];
    let live_nodes = HashSet::from(["worker-a".to_string()]);

    assert_eq!(
        demotion_membership_snapshot(&[], Some(live_nodes.clone())),
        None
    );
    assert_eq!(demotion_membership_snapshot(&selected_workers, None), None);
    assert_eq!(
        demotion_membership_snapshot(&selected_workers, Some(HashSet::new())),
        None
    );
}

fn node_json(name: &str, uid: &str) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "Node",
        "metadata": {"name": name, "uid": uid},
        "status": {
            "addresses": [{"type": "InternalIP", "address": "10.0.0.5"}],
            "conditions": [{"type": "Ready", "status": "True"}]
        }
    })
}

/// The credential-manager authority admits a caller only from a node
/// registered under its Kubernetes name and UID (`registered_node`), and
/// internal-api registers a builder without the UID. A sync binds the UID of
/// the Node running the builder's node-api pod onto that same registration,
/// so the authority's node check finds it.
#[tokio::test(flavor = "current_thread")]
async fn sync_binds_a_registered_builder_to_its_node_uid() -> pplx_space_test_env::TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_client_pods_and_nodes;
    use axum::http::{Method, Request, Response, StatusCode};
    use kube::client::{Body, ClientBuilder};
    use pplx_space_k8s_ids::{K8sNodeName, K8sNodeUid};
    use pplx_space_node_registration_store::registered_node;
    use pplx_space_sql_locator::sql;

    type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let worker = node_json("worker-a", "worker-a-uid");
    let nodes = [&worker, &node_json("builder-a", "builder-a-uid")]
        .into_iter()
        .map(|node| serde_json::from_value::<Node>(node.clone()))
        .collect::<Result<Vec<_>, _>>()?;
    let builder_node_api = node_api_pod("space-builder-node-api", "builder-a", "space-builder");
    // The sandbox-selector LIST answers with the worker; the builder comes
    // from the reflectors. Any other request fails the sync.
    let service = tower::service_fn(move |req: Request<Body>| {
        let worker = worker.clone();
        async move {
            let (status, body) = match (req.method(), req.uri().path()) {
                (&Method::GET, "/api/v1/nodes") => (
                    StatusCode::OK,
                    serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "NodeList",
                        "metadata": {},
                        "items": [worker]
                    }),
                ),
                (method, path) => (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    serde_json::json!({
                        "kind": "Status",
                        "apiVersion": "v1",
                        "status": "Failure",
                        "message": format!("unexpected mock Kubernetes request: {method} {path}"),
                        "code": 500
                    }),
                ),
            };
            Ok::<_, BoxError>(
                Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body)?))?,
            )
        }
    });
    let substrate = substrate_with_store_client_pods_and_nodes(
        db.pool.clone(),
        ClientBuilder::new(service, "space").build(),
        vec![(*builder_node_api).clone()],
        nodes,
    );

    // A registered builder: its node row, and its node_k8s row with no UID
    // yet, as an older release's node bootstrap registered it.
    let builder_id = space_k8s_node_id("builder-a", NodeRole::Builder.as_str());
    let mut tx = db.pool.begin().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id: builder_id,
            name: "builder-a",
            uid: "builder-a-bootstrap-uid",
            role: NodeRole::Builder,
            address: Some("10.0.0.5"),
            state: "registered",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if !registered {
        return Err("the node registration wrote nothing".into());
    }
    tx.commit().await?;
    // Raw: today's registration always records the Node's UID.
    let cleared = sqlx::query(sql!(
        "UPDATE node_k8s SET k8s_node_uid = NULL WHERE node_id = $1"
    ))
    .bind(builder_id)
    .execute(&db.pool)
    .await?
    .rows_affected();
    if cleared != 1 {
        return Err("no node_k8s row to clear".into());
    }

    substrate
        .sync_labeled_nodes_to_db(Duration::from_secs(600), 10)
        .await?;

    assert_eq!(
        registered_node(
            &db.pool,
            &K8sNodeName::parse("builder-a")?,
            &K8sNodeUid::parse("builder-a-uid")?
        )
        .await?,
        Some(builder_id),
        "the authority's node check must find the builder's registration under its Node's UID"
    );
    Ok(())
}

/// Node sync records the EC2 instance each Node's AWS `providerID` names.
/// A Node with Kind's `providerID`, an AWS one that names no instance, or
/// none records nothing and still registers, and under an unchanged UID
/// keeps an instance its row already names.
#[tokio::test(flavor = "current_thread")]
async fn sync_records_the_instance_an_aws_provider_id_names() -> pplx_space_test_env::TestResult {
    use crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store_client_pods_and_nodes;
    use axum::http::{Request, Response, StatusCode};
    use kube::client::{Body, ClientBuilder};

    type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let with_provider_id = |name: &str, provider_id: Option<&str>| {
        let mut node = node_json(name, &format!("{name}-uid"));
        if let Some(provider_id) = provider_id {
            node["spec"] = serde_json::json!({"providerID": provider_id});
        }
        node
    };
    let items = vec![
        with_provider_id("worker-aws", Some("aws:///us-west-2a/i-0a1b2c3d")),
        with_provider_id("worker-kind", Some("kind://docker/space/worker-kind")),
        with_provider_id("worker-malformed", Some("aws:///us-west-2a/not-an-id")),
        with_provider_id("worker-none", None),
        with_provider_id("worker-kept", None),
    ];
    let service = tower::service_fn(move |req: Request<Body>| {
        let items = items.clone();
        async move {
            assert_eq!(req.uri().path(), "/api/v1/nodes");
            let body = serde_json::json!({
                "apiVersion": "v1",
                "kind": "NodeList",
                "metadata": {},
                "items": items
            });
            Ok::<_, BoxError>(
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_vec(&body)?))?,
            )
        }
    });
    let substrate = substrate_with_store_client_pods_and_nodes(
        db.pool.clone(),
        ClientBuilder::new(service, "space").build(),
        Vec::new(),
        Vec::new(),
    );

    // A row that already names an instance, from an earlier registration.
    let kept_id = space_k8s_node_id("worker-kept", NodeRole::Worker.as_str());
    let kept_instance = pplx_space_k8s_node_id::Ec2InstanceId::parse("i-0000000c")
        .ok_or("static instance id parses")?;
    let mut tx = db.pool.begin().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id: kept_id,
            name: "worker-kept",
            uid: "worker-kept-uid",
            role: NodeRole::Worker,
            address: Some("10.0.0.5"),
            state: "ready",
            manage_state: true,
            instance_id: Some(&kept_instance),
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;

    substrate
        .sync_labeled_nodes_to_db(Duration::from_secs(600), 10)
        .await?;

    for (name, expected) in [
        ("worker-aws", Some("i-0a1b2c3d")),
        ("worker-kind", None),
        ("worker-malformed", None),
        ("worker-none", None),
        ("worker-kept", Some("i-0000000c")),
    ] {
        let mut tx = db.pool.begin().await?;
        let (_, instance_id) = pplx_space_node_registration_store::locks::share_lock_k8s_identity(
            &mut *tx,
            space_k8s_node_id(name, NodeRole::Worker.as_str()),
        )
        .await?
        .ok_or("no node_k8s row")?;
        tx.commit().await?;
        assert_eq!(instance_id.as_deref(), expected, "{name}");
    }
    Ok(())
}
