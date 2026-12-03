//! The admin inventory listing and pod placement register a Kubernetes node
//! with the EC2 instance its Node's `providerID` names, as node sync does: a
//! Node under a new UID takes the instance it names, and one that names none
//! clears the recorded instance, since a new Node may be another machine.

use k8s_openapi::api::core::v1::{
    Node, NodeAddress as K8sNodeAddress, NodeSpec as K8sNodeSpec, NodeStatus as K8sNodeStatus, Pod,
    PodSpec as K8sPodSpec,
};
use pplx_space_accounts::NodeId;
use pplx_space_k8s_node_id::Ec2InstanceId;
use pplx_space_node_model::NodeRole;
use pplx_space_node_registration_store::locks::share_lock_k8s_identity;
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::*;
use crate::controllers::substrate::kubernetes::store::PlacementRetryDisposition;

const NODE_NAME: &str = "space-test-instance-node";

/// The `providerID` each case gives the Node, and the instance its row must
/// name afterwards. The Node's new UID is a new machine: an AWS `providerID`
/// names its instance, and any other leaves none, never the recorded
/// `i-0000000a`.
const CASES: [(Option<&str>, Option<&str>); 3] = [
    (Some("aws:///us-west-2a/i-0c3d4e5f"), Some("i-0c3d4e5f")),
    (None, None),
    (Some("kind://docker/space/space-test-instance-node"), None),
];

/// The Node as registration now sees it: UID `uid-2`, and `provider_id`.
fn node(provider_id: Option<&str>) -> Node {
    Node {
        metadata: kube::api::ObjectMeta {
            name: Some(NODE_NAME.to_string()),
            uid: Some("uid-2".to_string()),
            ..Default::default()
        },
        spec: Some(K8sNodeSpec {
            provider_id: provider_id.map(str::to_string),
            ..Default::default()
        }),
        status: Some(K8sNodeStatus {
            addresses: Some(vec![K8sNodeAddress {
                type_: "InternalIP".to_string(),
                address: "10.0.0.70".to_string(),
            }]),
            ..Default::default()
        }),
    }
}

/// The node's rows as an earlier registration left them: UID `uid-1` on
/// instance `i-0000000a`.
async fn seed(pool: &PgPool) -> TestResult<NodeId> {
    let node_id = space_k8s_node_id(NODE_NAME, NodeRole::Worker.as_str());
    let instance_id = Ec2InstanceId::parse("i-0000000a").ok_or("static instance id parses")?;
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name: NODE_NAME,
            uid: "uid-1",
            role: NodeRole::Worker,
            address: Some("10.0.0.70"),
            state: "ready",
            manage_state: true,
            instance_id: Some(&instance_id),
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(node_id)
}

type Recorded = (Option<String>, Option<String>);

/// The row's `(k8s_node_uid, instance_id)`.
async fn recorded(pool: &PgPool, node_id: NodeId) -> TestResult<Recorded> {
    let mut tx = pool.begin().await?;
    let recorded = share_lock_k8s_identity(&mut *tx, node_id)
        .await?
        .ok_or("no node_k8s row")?;
    tx.commit().await?;
    Ok(recorded)
}

fn expected(instance_id: Option<&str>) -> Recorded {
    (Some("uid-2".to_string()), instance_id.map(str::to_string))
}

#[tokio::test(flavor = "current_thread")]
async fn pod_placement_records_the_instance_its_node_names() -> TestResult {
    for (provider_id, instance_id) in CASES {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let node_id = seed(&db.pool).await?;
        let substrate = substrate_with_inventory_caches_and_pool(
            Vec::new(),
            vec![node(provider_id)],
            db.pool.clone(),
        );
        let pod = SandboxPodView::from(Pod {
            metadata: kube::api::ObjectMeta {
                name: Some("space-sbx-instance-g1".to_string()),
                ..Default::default()
            },
            spec: Some(K8sPodSpec {
                node_name: Some(NODE_NAME.to_string()),
                ..Default::default()
            }),
            ..Default::default()
        });

        let placed = substrate
            .remember_pod_node_placement(
                SandboxId::new(),
                &pod,
                PlacementRetryDisposition::RetryConverges,
            )
            .await?;

        assert_eq!(placed, Some(node_id), "{provider_id:?}");
        assert_eq!(
            recorded(&db.pool, node_id).await?,
            expected(instance_id),
            "{provider_id:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn inventory_listing_records_the_instance_its_node_names() -> TestResult {
    for (provider_id, instance_id) in CASES {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let node_id = seed(&db.pool).await?;
        let substrate = substrate_with_inventory_caches_and_pool(
            vec![node_api_pod_on_node("space-worker-instance", NODE_NAME)],
            vec![node(provider_id)],
            db.pool.clone(),
        );

        let entries = substrate
            .list_inventory_nodes(Some(NodeRole::Worker.as_str()))
            .await?
            .expect("kubernetes substrate supplies inventory");

        assert_eq!(
            entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
            vec![node_id],
            "{provider_id:?}"
        );
        assert_eq!(
            recorded(&db.pool, node_id).await?,
            expected(instance_id),
            "{provider_id:?}"
        );
    }
    Ok(())
}
