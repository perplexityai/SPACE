//! Tests that reach the adapter through the `Substrate` wrapper's dispatch.

// This file is loaded through `#[path]`, so a bare `mod` would resolve beside
// it rather than under `dispatch/`.
#[path = "dispatch/durable_snapshot_tests.rs"]
mod durable_snapshot;
#[path = "dispatch/hydration_and_suspend_tests.rs"]
mod hydration_and_suspend;

use std::time::Duration;

use pplx_space_node_model::{NodeManagedBy as SpaceNodeManagedBy, NodeRole as SpaceNodeRole};
use pplx_space_sandbox_model::SandboxId;

use crate::controllers::substrate::SubstrateError;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    kube_status, pod_reply, sandbox_pod, scripted_kube_client, substrate_with_unreachable_store,
};
use crate::controllers::substrate::kubernetes::tests::insert_test_sandbox_row;
use crate::controllers::substrate::{NodeApiTarget, Substrate, SubstrateAdapter};

#[tokio::test(flavor = "current_thread")]
async fn substrate_enum_forwards_observed_delete_to_kubernetes_override() {
    let substrate = Substrate::from_kubernetes(substrate_with_unreachable_store());
    let target = NodeApiTarget {
        managed_by: SpaceNodeManagedBy::Kubernetes,
        role: SpaceNodeRole::Worker,
        direct_endpoint: None,
        substrate_node_id: None,
    };

    let err = substrate
        .delete_observed_execution(SandboxId::new(), &target)
        .await
        .expect_err("unreachable store should fail inside the Kubernetes override");

    assert!(
        matches!(&err, SubstrateError::Failed { message } if message.contains("failed to start pool slot delete transaction")),
        "unexpected error: {err:?}"
    );
}
