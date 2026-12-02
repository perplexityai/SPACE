//! The control path's dormant-wake fallback is taken only for Kubernetes
//! (`'k8s'`) rows, and the builder lookup reads only Kubernetes nodes.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use k8s_openapi::api::core::v1::Pod;
use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;

use super::*;
use crate::controllers::substrate::Substrate;

/// A `suspended`, unplaced sandbox labelled `managed_by`: a create on that
/// substrate inserts it and the post-action suspend stamp writes `suspended`.
/// The stamp is Direct's (`ActionStamp::Suspend`); on a `'k8s'` row it stands
/// in for the Kubernetes suspend's finalize, which also leaves the row
/// `suspended` and unplaced.
async fn insert_suspended_sandbox(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    managed_by: &str,
) -> TestResult {
    use pplx_space_sandbox_store::action_stamp::{ActionStamp, stamp_action_lifecycle};

    let network_policy = serde_json::to_value(pplx_space_net_common::NetworkPolicyV1::default())?;
    pplx_space_sandbox_store::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by,
            template: "seed",
            content_hash: "sha256:seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: Default::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &Default::default(),
            network_policy_override_json: Some(&network_policy),
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    if !stamp_action_lifecycle(pool, sandbox_id, ActionStamp::Suspend).await? {
        return Err("no created row to stamp suspended".into());
    }
    Ok(())
}

/// A dormant row has no runtime to reach, so the first runtime_client fails
/// without charging. Only a `'k8s'` row then takes the dormant-wake fallback,
/// whose activation charge the zero-capacity admission refuses (429) before
/// any pod is created. An otherwise identical `'space'` row returns the
/// runtime error instead.
#[tokio::test(flavor = "current_thread")]
async fn control_runtime_client_wakes_only_kubernetes_rows_after_an_unreachable_runtime()
-> TestResult {
    for (managed_by, takes_wake_fallback) in [("k8s", true), ("space", false)] {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let sandbox_id = SandboxId::new();
        insert_suspended_sandbox(&pool, sandbox_id, managed_by).await?;
        let sandbox = crate::controllers::sandbox::fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("sandbox row");

        let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
        let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
            pool.clone(),
            mock_kubernetes_client(Arc::clone(&captured_pod_creates)),
        ));
        let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
            // Direct is only a placeholder capacity source: it reports zero
            // eligible nodes, as a synced, empty Kubernetes node cache would.
            Substrate::from_direct(crate::controllers::substrate::direct::DirectSubstrate::new(
                pool.clone(),
            )),
            crate::test_support::enabled_config(),
            pplx_space_feature_flags::FeatureFlagClient::disabled(),
        );
        let controller = crate::controllers::sandbox::SandboxController::with_cluster_admission(
            substrate, admission,
        );

        let status = match controller
            .control_runtime_client(
                &pplx_space_postgres_pool::Db::from(pool.clone()),
                &sandbox,
                crate::controllers::sandbox::lifecycle::SandboxAction::Update,
            )
            .await
        {
            Ok(_) => panic!("{managed_by}: a suspended sandbox has no runtime to reach"),
            Err(error) => error.status(),
        };
        assert_eq!(
            status == axum::http::StatusCode::TOO_MANY_REQUESTS,
            takes_wake_fallback,
            "{managed_by}: {status}",
        );
        assert!(
            captured_pod_creates
                .lock()
                .expect("capture mutex poisoned")
                .is_empty(),
            "{managed_by}: no pod is created",
        );
    }
    Ok(())
}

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

/// An Update that cannot reach a dormant `'k8s'` sandbox's runtime admits the
/// wake its fallback runs, once, named by the Update, before the activation
/// charge refuses it. A `'space'` row takes no fallback wake and admits nothing.
#[tokio::test(flavor = "current_thread")]
async fn control_runtime_client_admits_the_fallback_wake_it_runs() -> TestResult {
    use crate::controllers::sandbox::lifecycle::{
        SandboxAction,
        user_admission::{UserLifecycleRequest, recorded::admitted},
    };
    for (managed_by, expected) in [
        (
            "k8s",
            vec![UserLifecycleRequest::ControlWake(SandboxAction::Update)],
        ),
        ("space", vec![]),
    ] {
        let db = pplx_space_db_test_fixtures::pg_test_db().await?;
        let pool = db.pool.clone();
        let sandbox_id = SandboxId::new();
        insert_suspended_sandbox(&pool, sandbox_id, managed_by).await?;
        let sandbox = crate::controllers::sandbox::fetch_sandbox(&pool, sandbox_id)
            .await?
            .expect("sandbox row");
        let substrate = Substrate::from_kubernetes(substrate_with_store_and_client(
            pool.clone(),
            mock_kubernetes_client(Arc::new(Mutex::new(Vec::new()))),
        ));
        // Zero eligible nodes, so the fallback's activation charge refuses
        // before any pod is created.
        let admission = crate::cluster_admission::ClusterSandboxAdmission::with_config(
            Substrate::from_direct(crate::controllers::substrate::direct::DirectSubstrate::new(
                pool.clone(),
            )),
            crate::cluster_admission::ClusterSandboxAdmissionConfig {
                enabled: true,
                refill_rps: 6.0,
                burst: 60.0,
                redis_url: None,
                slot_check_enabled: false,
                ..Default::default()
            },
            pplx_space_feature_flags::FeatureFlagClient::disabled(),
        );
        let controller = crate::controllers::sandbox::SandboxController::with_cluster_admission(
            substrate, admission,
        );

        let connected = controller
            .control_runtime_client(
                &pplx_space_postgres_pool::Db::from(pool.clone()),
                &sandbox,
                SandboxAction::Update,
            )
            .await;

        assert!(connected.is_err(), "{managed_by}: no runtime to reach");
        assert_eq!(admitted(sandbox_id), expected, "{managed_by}");
    }
    Ok(())
}
