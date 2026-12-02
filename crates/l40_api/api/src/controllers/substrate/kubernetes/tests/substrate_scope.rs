//! The control path's dormant-wake fallback is taken only for Kubernetes
//! (`'k8s'`) rows, and the builder lookup reads only Kubernetes nodes.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::Pod;
use pplx_space_accounts::NodeId;
use pplx_space_test_env::TestResult;

use super::*;

/// A ready builder node-api pod on `node_name` at `127.0.0.1:{port}`.
fn builder_pod_on_node(name: &str, node_name: &str, port: u16) -> Pod {
    let mut pod = node_api_pod_on_node(name, node_name);
    pod.metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/name".to_string(),
        "space-builder".to_string(),
    )]));
    pod.metadata.annotations = Some(BTreeMap::from([(
        "space.pplx.net/node-api-port".to_string(),
        port.to_string(),
    )]));
    if let Some(status) = pod.status.as_mut() {
        status.pod_ip = Some("127.0.0.1".to_string());
    }
    pod
}

/// A Kubernetes builder, registered with its `node_k8s` row, and a Direct
/// builder, registered as the Direct coordinator registers one, with its
/// `node_direct` row and no `node_k8s` row, each with a ready builder pod. The
/// Direct builder is refused as unregistered; the Kubernetes builder's pod
/// points at a listener, so a dial past the lookup is observable.
#[tokio::test(flavor = "current_thread")]
async fn builder_lookup_reads_only_kubernetes_nodes() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let kubernetes = NodeId::new();
    let direct = NodeId::new();
    let mut tx = db.pool.begin().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id: kubernetes,
            name: "builder-kubernetes",
            uid: "builder-kubernetes-uid",
            role: pplx_space_node_model::NodeRole::Builder,
            address: Some("127.0.0.1"),
            state: "ready",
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
    pplx_space_direct_coordinator::create_node(
        &pplx_space_postgres_pool::Db::from(db.pool.clone()),
        &pplx_space_direct_coordinator::DirectNodeRegistration {
            node_id: direct,
            name: None,
            address: Some("127.0.0.1"),
            node_api_endpoint: "127.0.0.1:1",
            role: pplx_space_node_model::NodeRole::Builder,
            managed_by: pplx_space_node_model::SubstrateKind::Space,
            state: Some("ready"),
            metadata: &serde_json::json!({}),
            stamp_heartbeat: false,
        },
    )
    .await?;
    let substrate = Arc::new(substrate_with_inventory_caches_and_pool(
        vec![
            builder_pod_on_node("builder-api-kubernetes", "builder-kubernetes", port),
            builder_pod_on_node("builder-api-direct", "builder-direct", port),
        ],
        Vec::new(),
        db.pool.clone(),
    ));

    let refused = match substrate.builder_client_for_node(direct).await {
        Ok(_) => panic!("a Direct builder must not be dialed through Kubernetes"),
        Err(error) => error,
    };
    assert_eq!(
        refused.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(
        refused.to_string().contains("is not registered"),
        "{refused}"
    );

    // Aborted when dropped, including when the bound below fails the test.
    let dialing = Arc::clone(&substrate);
    let mut dial = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async move {
        dialing.builder_client_for_node(kubernetes).await
    }));
    // Past the lookup the client either dials or fails on transport
    // configuration first; either way it was not refused as unregistered.
    let outcome: TestResult<Option<_>> = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            accepted = listener.accept() => {
                accepted?;
                Ok(None)
            }
            dialed = &mut dial => Ok(Some(dialed?)),
        }
    })
    .await
    .expect("the Kubernetes builder is dialed or fails past the lookup");
    drop(dial);
    if let Some(Err(error)) = outcome? {
        assert!(!error.to_string().contains("is not registered"), "{error}");
    }
    Ok(())
}
