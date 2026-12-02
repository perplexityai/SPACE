//! `create_snapshot_from_durable_artifact` through the `Substrate` wrapper: a
//! refusal can be replayed with the same identity, and a classed copy needs a
//! matching receipt.

use pplx_space_node_api_sim::{
    ScriptedReply, ScriptedWorkerConfig, WORKER_NODE, start_scripted_worker,
};
use pplx_space_node_model::{NodeManagedBy, NodeRole};
use pplx_space_public_api::OperationId;
use pplx_space_sbx_mgr_client::proto as sbx;

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::adapter_characterization_tests::TestResult;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    node_api_pod_on_node, substrate_with_inventory_caches_and_pool,
};
use crate::controllers::substrate::{
    CopyDurableArtifact, DurableSnapshotError, NodeApiTarget, Substrate,
};

#[tokio::test]
async fn durable_copy_refusal_can_be_replayed_with_the_same_identity() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    const COPY: &str = "WorkerApi/CreateSandboxSnapshot";
    let destination = "s3://snapshots/fork/destination";
    let refused = pplx_space_common_grpc::refused_before_start(
        tonic::Status::resource_exhausted("copy admission is busy"),
        Duration::from_secs(1),
    );
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([(
        COPY,
        ScriptedReply::Sequence(std::sync::Arc::from([
            ScriptedReply::Status(refused),
            ScriptedReply::message(&sbx::CreateSnapshotResponse {
                published_durable_artifact: Some(sbx::PublishedDurableArtifact {
                    storage_uri: destination.to_string(),
                    bytes_published: 42,
                    verified_disk_storage_class: None,
                }),
                ..Default::default()
            }),
        ])),
    )]))
    .await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(1))
        .connect_lazy("postgres://postgres@127.0.0.1:1/postgres")?;
    let mut pod = node_api_pod_on_node("space-worker-node-a", WORKER_NODE);
    pod.status.as_mut().unwrap().pod_ip = Some("127.0.0.1".to_string());
    let mut substrate = substrate_with_inventory_caches_and_pool(vec![pod], Vec::new(), pool);
    substrate.k8s.node_api_port = worker.port;
    let substrate = Substrate::from_kubernetes(substrate);
    let target = NodeApiTarget {
        managed_by: NodeManagedBy::Kubernetes,
        role: NodeRole::Worker,
        direct_endpoint: None,
        substrate_node_id: Some(WORKER_NODE),
    };
    let operation_id = OperationId::new();
    let source = SandboxId::new();
    let child = SandboxId::new();
    let copy = || {
        substrate.create_snapshot_from_durable_artifact(
            &target,
            CopyDurableArtifact {
                operation_id,
                source_sandbox_id: source,
                target_sandbox_id: child,
                source_storage_uri: "s3://snapshots/source".to_string(),
                destination_storage_uri: destination.to_string(),
                disk_storage_class: None,
            },
        )
    };

    assert!(matches!(
        copy().await,
        Err(DurableSnapshotError::Backpressure)
    ));
    assert_eq!(
        worker.received(COPY).len(),
        1,
        "RPC hops must not replay a refusal"
    );
    assert_eq!(copy().await?.storage_uri, destination);
    let requests = worker.received(COPY);
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0], requests[1],
        "retry must preserve the artifact and target identity"
    );
    Ok(())
}

#[tokio::test]
async fn classed_durable_copy_requires_a_matching_class_receipt() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }

    const COPY: &str = "WorkerApi/CreateSandboxSnapshot";
    let destination = "s3://snapshots/fork/destination";
    let receipt = |class: Option<sbx::ForkDiskStorageClass>| {
        ScriptedReply::message(&sbx::CreateSnapshotResponse {
            published_durable_artifact: Some(sbx::PublishedDurableArtifact {
                storage_uri: destination.to_string(),
                bytes_published: 42,
                verified_disk_storage_class: class.map(|class| class as i32),
            }),
            ..Default::default()
        })
    };
    let worker = start_scripted_worker(ScriptedWorkerConfig::new([(
        COPY,
        ScriptedReply::Sequence(std::sync::Arc::from([
            receipt(None),
            receipt(Some(sbx::ForkDiskStorageClass::Hot)),
            receipt(Some(sbx::ForkDiskStorageClass::Cold)),
        ])),
    )]))
    .await?;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(1))
        .connect_lazy("postgres://postgres@127.0.0.1:1/postgres")?;
    let mut pod = node_api_pod_on_node("space-worker-node-a", WORKER_NODE);
    pod.status.as_mut().unwrap().pod_ip = Some("127.0.0.1".to_string());
    let mut substrate = substrate_with_inventory_caches_and_pool(vec![pod], Vec::new(), pool);
    substrate.k8s.node_api_port = worker.port;
    let substrate = Substrate::from_kubernetes(substrate);
    let target = NodeApiTarget {
        managed_by: NodeManagedBy::Kubernetes,
        role: NodeRole::Worker,
        direct_endpoint: None,
        substrate_node_id: Some(WORKER_NODE),
    };
    let operation_id = OperationId::new();
    let copy = || {
        substrate.create_snapshot_from_durable_artifact(
            &target,
            CopyDurableArtifact {
                operation_id,
                source_sandbox_id: SandboxId::new(),
                target_sandbox_id: SandboxId::new(),
                source_storage_uri: "s3://snapshots/source".to_string(),
                destination_storage_uri: destination.to_string(),
                disk_storage_class: Some(sbx::ForkDiskStorageClass::Cold),
            },
        )
    };

    // The first two receipts are missing and the wrong class.
    for _ in 0..2 {
        assert!(matches!(
            copy().await,
            Err(DurableSnapshotError::StorageClassUnverified)
        ));
    }
    assert_eq!(copy().await?.storage_uri, destination);
    Ok(())
}
