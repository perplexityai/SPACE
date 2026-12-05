//! A start of a `stopped` sandbox reuses the execution the stop left active,
//! and so its pod name. When the reflector misses a terminal pod at that
//! name, the start POSTs, gets a 409, deletes the stale pod and retires the
//! execution without creating a pod. The row must keep the node holding its
//! disk through that retirement.

use std::sync::{Arc, Mutex};

use pplx_space_sandbox_model::SandboxId;
use pplx_space_test_env::TestResult;

use super::*;
use crate::test_fixtures::{POD_IP, WORKER_NODE};
use pplx_space_node_test_fixtures::register_k8s_node_fixture;
use pplx_space_substrate::fetch_sandbox;

/// The start that meets the stale pod retires its execution and creates no
/// pod, but the row stays `stopped` on the node holding its disk. The retry
/// then restarts it on that node under a new generation.
#[tokio::test(flavor = "current_thread")]
async fn a_start_that_meets_a_stale_pod_keeps_the_stopped_sandbox_on_its_node() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&pool, sandbox_id, "creating").await?;
    let node_id = register_k8s_node_fixture(
        &pool,
        WORKER_NODE,
        pplx_space_node_model::NodeRole::Worker,
        POD_IP,
    )
    .await?;
    pplx_space_sandbox_store::create::record_created_placement(&pool, sandbox_id, node_id).await?;
    // The execution the stop left active: claimed before the stop, its pod
    // recorded, and recording no node, so only the row's placement says
    // where the disk is.
    let pod_name = format!("space-sbx-{}-g1", sandbox_id.as_uuid().simple());
    pplx_space_sandbox_store::k8s_executions::claim::insert_creating_claim(
        &pool, sandbox_id, 1, &pod_name, "space",
    )
    .await?
    .ok_or("the execution claim conflicted")?;
    if !pplx_space_sandbox_store::k8s_executions::materialize::record_pod_metadata(
        &pool,
        sandbox_id,
        1,
        Some("uid-stale"),
        None,
    )
    .await?
    {
        return Err("no execution to record the pod on".into());
    }
    super::stamp_test_sandbox_lifecycle(&pool, sandbox_id, "started").await?;
    if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
        &pool,
        sandbox_id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Stop,
    )
    .await?
    {
        return Err("no started row to stamp stopped".into());
    }
    let captured_pod_creates = Arc::new(Mutex::new(Vec::new()));
    // The reflector is empty, so the stale pod is a cache miss; the apiserver
    // answers the first POST 409 and GETs back a `Succeeded` pod at the name.
    let substrate = substrate_with_store_and_client(
        pool.clone(),
        conflict_then_created_kubernetes_client(Arc::clone(&captured_pod_creates)),
    );
    let sandbox = fetch_sandbox(&pool, sandbox_id)
        .await?
        .expect("the fixture just inserted this sandbox");

    substrate
        .ensure_pod_exists(&sandbox, None, None, None, Default::default())
        .await
        .map_err(|error| error.into_error())?;

    let row = pplx_space_sandbox_store::get(&pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?;
    let execution = pplx_space_sandbox_store::debug_reads::executions(&pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == 1)
        .ok_or("no generation-1 execution")?;
    let after_conflict = (
        row.lifecycle,
        execution.state,
        execution.active,
        row.active_node_id,
    );
    assert_eq!(
        after_conflict,
        (
            "stopped".to_string(),
            "replaced".to_string(),
            false,
            Some(node_id)
        ),
        "the conflict retires the stale execution, and the stopped sandbox stays on the node \
         holding its disk, where a drain sees it"
    );

    substrate
        .ensure_pod_exists(&sandbox, None, None, None, Default::default())
        .await
        .map_err(|error| error.into_error())?;

    let creates = captured_pod_creates
        .lock()
        .expect("capture mutex poisoned")
        .clone();
    assert_eq!(creates.len(), 2, "one conflicted POST, then the retry's");
    let retry = creates.last().expect("two creates were just counted");
    assert_eq!(
        (
            retry.pointer("/metadata/name").and_then(|v| v.as_str()),
            retry.pointer("/spec/nodeName").and_then(|v| v.as_str()),
        ),
        (
            Some(format!("space-sbx-{}-g2", sandbox_id.as_uuid().simple()).as_str()),
            Some(WORKER_NODE),
        ),
        "the retry must restart the sandbox on its disk's node under a new generation"
    );
    Ok(())
}
