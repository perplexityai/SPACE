//! A committed policy write queues a `runtime-provisioning` reconcile on
//! every worker and builder node in its own transaction, due at once even
//! where a ref is backing off; a refused write, or one whose enqueue fails,
//! queues nothing.

use pplx_space_cluster_trigger_queue::{
    self as trigger_queue, QueuedRefConflict, queue_node_reconcile_refs, reconcile_queue_depth,
    ref_claims, trigger_queue_depth,
};

use super::*;
use crate::routes::admin::test_fixtures::seed_k8s_node;

/// The claim token this suite's reads and drains claim refs with.
const CLAIM_TOKEN: &str = "runtime-environment-tests";

/// Seeds three Kubernetes workers, two builders and a Direct worker with a
/// registration, which a write reconciles, plus a cluster-role node and a
/// Direct worker with no registration, which it doesn't. Returns the ones it
/// reconciles, sorted.
async fn seed_nodes(pool: &PgPool) -> TestResult<Vec<NodeId>> {
    let mut targets = Vec::new();
    for (index, (role, managed_by, registered, target)) in [
        (NodeRole::Worker, SubstrateKind::Kubernetes, false, true),
        (NodeRole::Worker, SubstrateKind::Kubernetes, false, true),
        (NodeRole::Worker, SubstrateKind::Kubernetes, false, true),
        (NodeRole::Builder, SubstrateKind::Kubernetes, false, true),
        (NodeRole::Builder, SubstrateKind::Kubernetes, false, true),
        (NodeRole::Cluster, SubstrateKind::Kubernetes, false, false),
        (NodeRole::Worker, SubstrateKind::Space, true, true),
        (NodeRole::Worker, SubstrateKind::Space, false, false),
    ]
    .into_iter()
    .enumerate()
    {
        let node_id = NodeId::new();
        if managed_by == SubstrateKind::Kubernetes {
            seed_k8s_node(pool, node_id, "10.0.0.90", role).await?;
        } else {
            seed_node(pool, node_id, "10.0.0.90", role, managed_by, "ready").await?;
        }
        if registered {
            pplx_space_direct_store::nodes::register(
                pool,
                node_id,
                &pplx_space_direct_store::nodes::NodeDirectWrite {
                    name: Some(&format!("direct-{index}")),
                    node_api_endpoint: "http://127.0.0.1:1",
                    metadata: &json!({}),
                },
            )
            .await?;
        }
        if target {
            targets.push(node_id);
        }
    }
    targets.sort();
    Ok(targets)
}

/// The queued triggers of `nodes`, with each one's reasons, and how many
/// triggers are queued in all: `nodes`' are all of them when the two agree.
async fn queued_triggers(
    pool: &PgPool,
    nodes: &[NodeId],
) -> TestResult<(Vec<(NodeId, Vec<String>)>, i64)> {
    let triggers = trigger_queue::queued_triggers(pool, nodes)
        .await?
        .into_iter()
        .map(|trigger| (trigger.node_id, trigger.reasons))
        .collect();
    let total = trigger_queue_depth(pool)
        .await?
        .iter()
        .map(|depth| depth.count)
        .sum();
    Ok((triggers, total))
}

/// The refs queued on `nodes`, as each node's reconciler claims them, by
/// node, facet and element, and how many refs are queued in all: `nodes`'
/// are all of them when the two agree. Takes over any claim on them.
async fn claimed_refs(
    pool: &PgPool,
    nodes: &[NodeId],
) -> TestResult<(Vec<(NodeId, String, String)>, i64)> {
    let mut refs = Vec::new();
    for node_id in nodes {
        for claimed in ref_claims::claim_node_refs(pool, *node_id, 100, 0, CLAIM_TOKEN).await? {
            refs.push((*node_id, claimed.facet, claimed.element.unwrap_or_default()));
        }
    }
    refs.sort();
    let total = reconcile_queue_depth(pool)
        .await?
        .iter()
        .map(|depth| depth.count)
        .sum();
    Ok((refs, total))
}

/// Empties both queues, as a drained controller and node-ctl would leave
/// them: every trigger and the refs on its node are claimed and completed.
async fn drain_queues(pool: &PgPool) -> TestResult {
    let claim = trigger_queue::claim_triggers(pool, 100).await?;
    let nodes: Vec<NodeId> = claim
        .triggers
        .iter()
        .map(|trigger| trigger.node_id)
        .collect();
    trigger_queue::complete_claim(
        &pplx_space_postgres_pool::Db::from(pool.clone()),
        &claim.claim_token,
        &nodes,
        &[],
    )
    .await?;
    for node_id in &nodes {
        for claimed in ref_claims::claim_node_refs(pool, *node_id, 100, 0, CLAIM_TOKEN).await? {
            ref_claims::complete_claimed_ref(
                pool,
                *node_id,
                &claimed.facet,
                claimed.element.as_deref(),
                CLAIM_TOKEN,
            )
            .await?;
        }
    }
    if !trigger_queue_depth(pool).await?.is_empty()
        || !reconcile_queue_depth(pool).await?.is_empty()
    {
        return Err("the queues did not drain".into());
    }
    Ok(())
}

async fn assert_nothing_queued(pool: &PgPool) -> TestResult {
    assert_eq!(trigger_queue_depth(pool).await?, []);
    assert_eq!(reconcile_queue_depth(pool).await?, []);
    Ok(())
}

/// One `node_updated` trigger and one whole-facet `runtime-provisioning` ref
/// on each target, and nothing anywhere else.
/// Leaves those refs claimed by [`CLAIM_TOKEN`].
async fn assert_each_target_queued(pool: &PgPool, targets: &[NodeId]) -> TestResult {
    let queued = i64::try_from(targets.len())?;
    assert_eq!(
        queued_triggers(pool, targets).await?,
        (
            targets
                .iter()
                .map(|node_id| (*node_id, vec!["node_updated".to_owned()]))
                .collect::<Vec<_>>(),
            queued
        )
    );
    assert_eq!(
        claimed_refs(pool, targets).await?,
        (
            targets
                .iter()
                .map(|node_id| (*node_id, "runtime-provisioning".to_owned(), String::new()))
                .collect::<Vec<_>>(),
            queued
        )
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn each_committed_write_reconciles_every_worker_and_builder() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    let targets = seed_nodes(&h.db.pool).await?;
    let (e0, e1) = (environment(0), environment(1));

    let (status, body) = h.set_default(e0).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_each_target_queued(&h.db.pool, &targets).await?;

    // With the queues drained, the state write queues the same again.
    drain_queues(&h.db.pool).await?;
    let (status, body) = h
        .set_state(e1, json!({"state": "deprecated", "reason": "superseded"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_each_target_queued(&h.db.pool, &targets).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_write_makes_a_backing_off_ref_due_at_once() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    let targets = seed_nodes(&h.db.pool).await?;
    // A ref that failed three times to apply the previous policy and won't
    // be due for an hour.
    let refs = [("runtime-provisioning".to_owned(), String::new())];
    queue_node_reconcile_refs(
        &h.db.pool,
        &[targets[0]],
        &refs,
        QueuedRefConflict::KeepProgress,
    )
    .await?;
    for delay_secs in [0, 0, 3600] {
        let claimed =
            ref_claims::claim_node_refs(&h.db.pool, targets[0], 1, 0, CLAIM_TOKEN).await?;
        if claimed.len() != 1 {
            return Err("the ref was not due for its next attempt".into());
        }
        let retried = ref_claims::retry_claimed_ref(
            &h.db.pool,
            targets[0],
            "runtime-provisioning",
            None,
            CLAIM_TOKEN,
            "synthetic failure",
            delay_secs,
        )
        .await?;
        if retried != 1 {
            return Err("the failed attempt was not recorded".into());
        }
    }

    let (status, body) = h.set_default(environment(0)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_each_target_queued(&h.db.pool, &targets).await?;
    let queued = trigger_queue::test_support::node_refs(&h.db.pool, targets[0]).await?;
    let queued = queued
        .iter()
        .find(|queued| queued.facet == "runtime-provisioning" && queued.element.is_none())
        .ok_or("the ref is not queued")?;
    assert_eq!(
        (queued.attempts, queued.last_error.as_str(), queued.due),
        (0, "", true)
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_write_queues_nothing() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    seed_nodes(&h.db.pool).await?;
    let (e0, e1) = (environment(0), environment(1));

    // The store refuses it: no default to block under.
    let (status, body) = h
        .set_state(
            e1,
            json!({"state": "blocked", "reason": "0-day", "strand": true}),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_nothing_queued(&h.db.pool).await?;

    // A stale If-Match.
    let (status, body) = h
        .put_if_match(
            "/admin/api/v1/runtime-environments/default",
            json!({"environment_ref": e1.to_string(), "reason": "stale"}),
            "5",
        )
        .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    assert_nothing_queued(&h.db.pool).await?;

    // The strand check: E0 has work and no state, so the first default
    // would stop it.
    let worker = NodeId::new();
    seed_k8s_node(&h.db.pool, worker, "127.0.0.1", NodeRole::Worker).await?;
    let sandbox = create_started_sandbox(&h.db.pool, worker).await?;
    publish_running(&h.db.pool, sandbox, worker, Some(metadata(Some(e0)))).await?;
    let (status, body) = h.set_default(e1).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, "strand: true");
    assert_nothing_queued(&h.db.pool).await?;
    assert_eq!(h.generation().await?, 0);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_refused_state_write_queues_nothing() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    seed_nodes(&h.db.pool).await?;
    let (e0, e1) = (environment(0), environment(1));
    // E1 is the default and E0 is allowed, with a sandbox bound to E0, so
    // blocking E0 needs strand.
    let (status, body) = h.set_default(e1).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = h
        .set_state(e0, json!({"state": "allowed", "reason": "in use"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let worker = NodeId::new();
    seed_k8s_node(&h.db.pool, worker, "127.0.0.1", NodeRole::Worker).await?;
    let sandbox = create_started_sandbox(&h.db.pool, worker).await?;
    publish_running(&h.db.pool, sandbox, worker, Some(metadata(Some(e0)))).await?;
    drain_queues(&h.db.pool).await?;
    let generation = h.generation().await?;

    // The strand check.
    let (status, body) = h
        .set_state(e0, json!({"state": "blocked", "reason": "0-day"}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_error_contains(&body, "strand: true");
    assert_nothing_queued(&h.db.pool).await?;

    // A stale If-Match.
    let (status, body) = h
        .put_if_match(
            &state_path(e0),
            json!({"state": "deprecated", "reason": "stale"}),
            &(generation - 1).to_string(),
        )
        .await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    assert_nothing_queued(&h.db.pool).await?;
    assert_eq!(h.generation().await?, generation);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_failed_enqueue_rolls_the_write_back() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    let targets = seed_nodes(&h.db.pool).await?;
    // Fail the trigger insert, after the ref insert has run in the same
    // transaction.
    sqlx::query(sql!(
        "CREATE FUNCTION test_refuse_trigger_insert() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'synthetic enqueue failure';
         END;
         $$"
    ))
    .execute(&h.db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER test_refuse_trigger_insert
         BEFORE INSERT ON node_reconcile_triggers
         FOR EACH ROW EXECUTE FUNCTION test_refuse_trigger_insert()"
    ))
    .execute(&h.db.pool)
    .await?;

    let (status, body) = h.set_default(environment(0)).await;
    assert!(status.is_server_error(), "{status}: {body}");
    assert_eq!(h.generation().await?, 0);
    assert_eq!(
        policy_store::get(&h.db.pool).await?.default_environment,
        None
    );
    assert_nothing_queued(&h.db.pool).await?;

    let (status, body) = h
        .set_state(
            environment(1),
            json!({"state": "deprecated", "reason": "superseded"}),
        )
        .await;
    assert!(status.is_server_error(), "{status}: {body}");
    assert_eq!(h.generation().await?, 0);
    assert_nothing_queued(&h.db.pool).await?;

    // The synthetic failure is what refused them: without it, the same write
    // commits and queues.
    sqlx::query(sql!(
        "DROP TRIGGER test_refuse_trigger_insert ON node_reconcile_triggers"
    ))
    .execute(&h.db.pool)
    .await?;
    let (status, body) = h.set_default(environment(0)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_each_target_queued(&h.db.pool, &targets).await?;
    Ok(())
}

/// Nodes don't read the restore-upgrade flag, but they report the policy
/// generation they applied, which its writes bump too.
#[tokio::test(flavor = "current_thread")]
async fn a_restore_upgrade_write_reconciles_and_a_refused_one_queues_nothing() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    let targets = seed_nodes(&h.db.pool).await?;
    let path = "/admin/api/v1/runtime-environments/restore-upgrade";
    let enable = json!({"action": "enable", "reason": "canary"});

    // Refused: no If-Match, then a stale one.
    let (status, body) = h.put(path, enable.clone()).await;
    assert_eq!(status, StatusCode::PRECONDITION_REQUIRED, "{body}");
    assert_nothing_queued(&h.db.pool).await?;
    let (status, body) = h.put_if_match(path, enable.clone(), "5").await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED, "{body}");
    assert_nothing_queued(&h.db.pool).await?;

    let (status, body) = h.put_if_match(path, enable, "0").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_each_target_queued(&h.db.pool, &targets).await?;

    drain_queues(&h.db.pool).await?;
    let (status, body) = h
        .put(path, json!({"action": "pause", "reason": "rollback"}))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_each_target_queued(&h.db.pool, &targets).await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_restore_upgrade_write_whose_enqueue_fails_rolls_back() -> TestResult {
    let Some(h) = harness().await? else {
        return Ok(());
    };
    seed_nodes(&h.db.pool).await?;
    sqlx::query(sql!(
        "CREATE FUNCTION test_refuse_restore_upgrade_trigger() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             RAISE EXCEPTION 'synthetic enqueue failure';
         END;
         $$"
    ))
    .execute(&h.db.pool)
    .await?;
    sqlx::query(sql!(
        "CREATE TRIGGER test_refuse_restore_upgrade_trigger
         BEFORE INSERT ON node_reconcile_triggers
         FOR EACH ROW EXECUTE FUNCTION test_refuse_restore_upgrade_trigger()"
    ))
    .execute(&h.db.pool)
    .await?;

    let (status, body) = h
        .put_if_match(
            "/admin/api/v1/runtime-environments/restore-upgrade",
            json!({"action": "enable", "reason": "canary"}),
            "0",
        )
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert_eq!(h.generation().await?, 0);
    assert!(!policy_store::get_upgrade_on_restore_enabled(&h.db.pool).await?);
    assert_nothing_queued(&h.db.pool).await?;
    Ok(())
}
