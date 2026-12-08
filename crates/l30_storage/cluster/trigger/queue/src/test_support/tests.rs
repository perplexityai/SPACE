use pplx_space_accounts::NodeId;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_test_fixtures::insert_ready_worker_node;
use pplx_space_postgres_pool::Db;
use pplx_space_state_reconciliation::ReconcileReason;
use uuid::Uuid;

use super::*;
use crate::ref_claims::{claim_node_refs, dead_letter_claimed_ref, retry_claimed_ref};
use crate::{
    QueuedRefConflict, claim_triggers, complete_claim, dead_letter_claim, enqueue_triggers,
    queue_node_reconcile_refs,
};

type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const CALLER: &str = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
const CALLER_TRACE: &str = "00-0af7651916cd43dd8448eb211c80319c-";

/// Catches a read that drops or swaps a column the claim transitions write:
/// each step's verb decides what the next read must show.
#[tokio::test(flavor = "current_thread")]
async fn node_refs_reads_back_what_the_queue_verbs_wrote() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let other_node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_ready_worker_node(&db.pool, other_node_id).await?;
    let element = format!("sandbox:{}", Uuid::now_v7());
    let refs = [
        ("runtime-provisioning".to_owned(), String::new()),
        ("network-policy".to_owned(), element.clone()),
    ];
    pplx_space_observability::test_trace::in_remote_parent_span(
        CALLER,
        queue_node_reconcile_refs(&db.pool, &[node_id], &refs, QueuedRefConflict::KeepProgress),
    )
    .await?;
    queue_node_reconcile_refs(
        &db.pool,
        &[other_node_id],
        &refs[..1],
        QueuedRefConflict::KeepProgress,
    )
    .await?;

    let queued = node_refs(&db.pool, node_id).await?;
    let [policy, provisioning] = queued.as_slice() else {
        return Err(format!("expected two refs, found {queued:?}").into());
    };
    for (queued, facet, element) in [
        (policy, "network-policy", Some(element.as_str())),
        (provisioning, "runtime-provisioning", None),
    ] {
        assert_eq!(
            (queued.facet.as_str(), queued.element.as_deref()),
            (facet, element)
        );
        assert_eq!(
            (
                queued.generation,
                queued.attempts,
                queued.last_error.as_str(),
                queued.claim_token.as_str(),
                queued.claim_generation,
                queued.claimed_at,
                queued.due,
                queued.dead_at,
                queued.dead_reason.as_str(),
            ),
            (0, 0, "", "", 0, None, true, None, ""),
            "{facet}"
        );
        assert_eq!(queued.requested_at, queued.updated_at, "{facet}");
        assert_eq!(queued.next_attempt_at, queued.updated_at, "{facet}");
        assert!(
            queued
                .traceparent
                .as_deref()
                .is_some_and(|saved| saved.starts_with(CALLER_TRACE)),
            "{facet}: {:?}",
            queued.traceparent
        );
    }
    assert_eq!(node_refs(&db.pool, other_node_id).await?.len(), 1);

    // A coalescing enqueue moves the generation and keeps the request time.
    queue_node_reconcile_refs(
        &db.pool,
        &[node_id],
        &refs[1..],
        QueuedRefConflict::KeepProgress,
    )
    .await?;
    let claimed = claim_node_refs(&db.pool, node_id, 10, 60, "claimant").await?;
    assert_eq!(claimed.len(), 2, "{claimed:?}");
    let queued = node_refs(&db.pool, node_id).await?;
    let [policy, provisioning] = queued.as_slice() else {
        return Err(format!("expected two refs, found {queued:?}").into());
    };
    for (queued, generation) in [(policy, 1), (provisioning, 0)] {
        let claim = claimed
            .iter()
            .find(|claim| claim.facet == queued.facet)
            .ok_or("unclaimed")?;
        assert_eq!(
            (
                queued.generation,
                queued.claim_token.as_str(),
                queued.claim_generation,
                queued.claimed_at.is_some(),
                queued.requested_at,
            ),
            (generation, "claimant", generation, true, claim.requested_at),
            "{}",
            queued.facet
        );
        // The claim stamps both with one `NOW()`, after the enqueue's request time.
        assert_eq!(
            queued.claimed_at,
            Some(queued.updated_at),
            "{}",
            queued.facet
        );
    }

    let retried = retry_claimed_ref(
        &db.pool,
        node_id,
        "network-policy",
        Some(&element),
        "claimant",
        "synthetic failure",
        3600,
    )
    .await?;
    let dead = dead_letter_claimed_ref(
        &db.pool,
        node_id,
        "runtime-provisioning",
        None,
        "claimant",
        "synthetic dead letter",
    )
    .await?;
    assert_eq!((retried, dead), (1, 1));
    let queued = node_refs(&db.pool, node_id).await?;
    let [policy, provisioning] = queued.as_slice() else {
        return Err(format!("expected two refs, found {queued:?}").into());
    };
    assert_eq!(
        (
            policy.generation,
            policy.attempts,
            policy.last_error.as_str(),
            policy.claim_token.as_str(),
            policy.claim_generation,
            policy.claimed_at,
            policy.due,
            policy.dead_at,
            policy.dead_reason.as_str(),
        ),
        (1, 1, "synthetic failure", "", 0, None, false, None, "")
    );
    assert!(policy.next_attempt_at > policy.updated_at, "{policy:?}");
    assert_eq!(
        (
            provisioning.attempts,
            provisioning.last_error.as_str(),
            provisioning.claim_token.as_str(),
            provisioning.dead_at.is_some(),
            provisioning.dead_reason.as_str(),
        ),
        (
            1,
            "synthetic dead letter",
            "",
            true,
            "synthetic dead letter"
        )
    );
    Ok(())
}

/// `node_id`'s row of [`all_node_triggers`], `None` when it has none.
async fn trigger_of(pool: &sqlx::PgPool, node_id: NodeId) -> TestResult<Option<NodeTrigger>> {
    Ok(all_node_triggers(pool)
        .await?
        .into_iter()
        .find(|trigger| trigger.node_id == node_id))
}

/// Catches a read that drops or swaps a column an enqueue, a claim or a
/// failed completion writes.
#[tokio::test(flavor = "current_thread")]
async fn all_node_triggers_reads_back_what_the_trigger_verbs_wrote() -> TestResult {
    let db = pg_test_db().await?;
    let node_id = NodeId::new();
    let other_node_id = NodeId::new();
    insert_ready_worker_node(&db.pool, node_id).await?;
    insert_ready_worker_node(&db.pool, other_node_id).await?;
    assert_eq!(trigger_of(&db.pool, node_id).await?, None);

    let (first, second) = (
        ReconcileReason::ManualNodeReconcile,
        ReconcileReason::SandboxDesiredStateUpdated,
    );
    enqueue_triggers(&db.pool, [node_id], first).await?;
    enqueue_triggers(&db.pool, [node_id], second).await?;
    let trigger = trigger_of(&db.pool, node_id).await?.ok_or("no trigger")?;
    assert_eq!(trigger.node_id, node_id);
    assert_eq!(trigger.reasons, [second.as_str(), first.as_str()]);
    assert_eq!(
        trigger.reason,
        format!("{},{}", second.as_str(), first.as_str())
    );
    assert_eq!(
        (
            trigger.generation,
            trigger.attempts,
            trigger.last_error.as_str(),
            trigger.claim_token.as_str(),
            trigger.claim_generation,
            trigger.claimed_at,
            trigger.dead_at,
            trigger.dead_reason.as_str(),
        ),
        (1, 0, "", "", 0, None, None, "")
    );
    assert_eq!(trigger.next_attempt_at, trigger.updated_at);
    assert_eq!(trigger_of(&db.pool, other_node_id).await?, None);

    let claim = claim_triggers(&db.pool, 10).await?;
    let claimed = trigger_of(&db.pool, node_id).await?.ok_or("no trigger")?;
    assert_eq!(
        (
            claimed.claim_token.as_str(),
            claimed.claim_generation,
            claimed.claimed_at.is_some(),
            claimed.requested_at,
        ),
        (claim.claim_token.as_str(), 1, true, trigger.requested_at)
    );
    // The claim stamps both with one `NOW()` and leaves the dead columns alone.
    assert_eq!(
        (
            claimed.claimed_at,
            claimed.dead_at,
            claimed.dead_reason.as_str()
        ),
        (Some(claimed.updated_at), None, "")
    );

    complete_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[],
        &[(node_id, "synthetic failure".to_owned())],
    )
    .await?;
    let failed = trigger_of(&db.pool, node_id).await?.ok_or("no trigger")?;
    assert_eq!(
        (
            failed.generation,
            failed.attempts,
            failed.last_error.as_str(),
            failed.claim_token.as_str(),
            failed.claim_generation,
            failed.claimed_at,
            failed.dead_at,
            failed.dead_reason.as_str(),
            failed.requested_at,
        ),
        (
            1,
            1,
            "synthetic failure",
            "",
            0,
            None,
            None,
            "",
            trigger.requested_at
        )
    );
    assert!(failed.next_attempt_at > failed.updated_at, "{failed:?}");
    Ok(())
}

/// Catches an all-rows read that filters a node out, drops the dead, repeats
/// a node or loses the node order.
#[tokio::test(flavor = "current_thread")]
async fn all_node_triggers_reads_every_nodes_trigger_by_node() -> TestResult {
    let db = pg_test_db().await?;
    let mut nodes = [NodeId::new(), NodeId::new(), NodeId::new()];
    for node_id in nodes {
        insert_ready_worker_node(&db.pool, node_id).await?;
    }
    assert_eq!(all_node_triggers(&db.pool).await?, []);

    nodes.sort_by_key(|node_id| node_id.as_uuid());
    // The middle node gets no trigger; the first is queued twice, then
    // dead-lettered, so its row is written last and has the higher generation.
    let [first, _untriggered, last] = nodes;
    enqueue_triggers(
        &db.pool,
        [first, last],
        ReconcileReason::ManualNodeReconcile,
    )
    .await?;
    enqueue_triggers(
        &db.pool,
        [first],
        ReconcileReason::SandboxDesiredStateUpdated,
    )
    .await?;
    let claim = claim_triggers(&db.pool, 10).await?;
    dead_letter_claim(
        &Db::from(db.pool.clone()),
        &claim.claim_token,
        &[(first, "synthetic dead letter".to_owned())],
    )
    .await?;

    let triggers = all_node_triggers(&db.pool).await?;
    assert_eq!(
        triggers
            .iter()
            .map(|trigger| (
                trigger.node_id,
                trigger.reasons.clone(),
                trigger.generation,
                trigger.dead_at.is_some(),
                trigger.dead_reason.as_str(),
            ))
            .collect::<Vec<_>>(),
        [
            (
                first,
                vec![
                    ReconcileReason::SandboxDesiredStateUpdated
                        .as_str()
                        .to_owned(),
                    ReconcileReason::ManualNodeReconcile.as_str().to_owned(),
                ],
                1,
                true,
                "synthetic dead letter",
            ),
            (
                last,
                vec![ReconcileReason::ManualNodeReconcile.as_str().to_owned()],
                0,
                false,
                "",
            ),
        ]
    );
    Ok(())
}
