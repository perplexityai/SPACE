use pplx_space_accounts::NodeId;

use std::collections::BTreeMap;

use pplx_space_cluster_trigger_queue::ref_claims::{
    claim_node_refs, dead_letter_claimed_ref, retry_claimed_ref,
};
use pplx_space_cluster_trigger_queue::{
    QueuedRefConflict, claimed_ref_attempts, queue_node_reconcile_refs,
};
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::registry::{
    RegistryNodeUpdate, RegistryNodeWrite, register_node, update_registered_node,
};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sql_locator::sql;
use pplx_space_state_reconciliation::{
    FACET_NETWORK_POLICY, FACET_NODE_STATUS, FACET_SANDBOX_DESIRED_STATE, FACET_TEMPLATE_INVENTORY,
    NODE_RECONCILE_CLAIM_STALE_SECS, RECONCILE_FACETS,
};
use sqlx::PgPool;

use super::*;

use pplx_space_test_env::TestResult;

/// Register `node_id` as a ready Kubernetes worker, with its `node_k8s` row.
async fn insert_node(pool: &PgPool, node_id: NodeId) -> TestResult {
    let name = format!("worker-{node_id}");
    let mut conn = pool.acquire().await?;
    register_k8s_node(
        &mut *conn,
        K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &format!("{name}-uid"),
            role: NodeRole::Worker,
            address: Some("127.0.0.1"),
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    drop(conn);
    Ok(())
}

/// What a queued ref has been through when a test reads the queue.
#[derive(Clone, Copy)]
enum QueuedRef {
    /// Queued by a writer.
    Ready,
    /// Claimed by the node's reconciler.
    Claimed,
    /// Claimed and failed `failures` times, each time released to retry
    /// `delay_secs` later; before each claim after the first, its backoff
    /// window has passed.
    Backoff { failures: i32, delay_secs: i64 },
    /// Claimed, then failed and dead-lettered.
    Dead,
    /// Claimed longer ago than the stale-claim cutoff.
    Stale,
}

const CLAIM_TOKEN: &str = "claim-token";

/// Queue `element` on `node_id` and take it to `state` through the queue's
/// own writers. A claim takes the oldest claimable ref, so every ref the node
/// already has must be claimed, backing off or dead: the helper fails when
/// its claim picks another ref or a transition matches no row.
async fn insert_queue_row(
    pool: &PgPool,
    node_id: NodeId,
    facet: &str,
    element: &str,
    state: QueuedRef,
) -> TestResult {
    queue_node_reconcile_refs(
        pool,
        &[node_id],
        &[(facet.to_owned(), element.to_owned())],
        QueuedRefConflict::KeepProgress,
    )
    .await?;
    if matches!(state, QueuedRef::Ready) {
        return Ok(());
    }
    claim_queue_row(pool, node_id, facet, element).await?;
    let transitioned = match state {
        QueuedRef::Ready | QueuedRef::Claimed => 1,
        QueuedRef::Backoff {
            failures,
            delay_secs,
        } => {
            for failure in 1..failures {
                if retry_claimed_ref(
                    pool,
                    node_id,
                    facet,
                    Some(element),
                    CLAIM_TOKEN,
                    "apply failed",
                    delay_secs,
                )
                .await?
                    != 1
                {
                    return Err(format!("failure {failure} of {element} matched no claim").into());
                }
                // Time passing: the backoff window has run out.
                backdate_queue_row(
                    pool,
                    node_id,
                    element,
                    Backdate {
                        next_attempt_secs: Some(1),
                        ..Backdate::default()
                    },
                )
                .await?;
                claim_queue_row(pool, node_id, facet, element).await?;
            }
            let attempts =
                claimed_ref_attempts(pool, node_id, facet, Some(element), CLAIM_TOKEN).await?;
            if attempts != Some(failures - 1) {
                return Err(format!("{element} has {attempts:?} failed attempts").into());
            }
            retry_claimed_ref(
                pool,
                node_id,
                facet,
                Some(element),
                CLAIM_TOKEN,
                "apply failed",
                delay_secs,
            )
            .await?
        }
        QueuedRef::Dead => {
            dead_letter_claimed_ref(
                pool,
                node_id,
                facet,
                Some(element),
                CLAIM_TOKEN,
                "apply failed",
            )
            .await?
        }
        // Time passing: the claim was taken more than the stale cutoff ago.
        QueuedRef::Stale => {
            backdate_queue_row(
                pool,
                node_id,
                element,
                Backdate {
                    claimed_secs: Some(NODE_RECONCILE_CLAIM_STALE_SECS + 1),
                    ..Backdate::default()
                },
            )
            .await?;
            1
        }
    };
    if transitioned != 1 {
        return Err(format!("{facet}/{element} did not reach its state").into());
    }
    Ok(())
}

/// Claim `element` on `node_id` as the node's reconciler does; fails when the
/// claim takes another ref.
async fn claim_queue_row(pool: &PgPool, node_id: NodeId, facet: &str, element: &str) -> TestResult {
    let claimed = claim_node_refs(
        pool,
        node_id,
        1,
        NODE_RECONCILE_CLAIM_STALE_SECS,
        CLAIM_TOKEN,
    )
    .await?;
    if claimed.len() != 1
        || claimed[0].facet != facet
        || claimed[0].element.as_deref() != Some(element)
    {
        return Err(format!("the claim took {claimed:?}, not {facet}/{element}").into());
    }
    Ok(())
}

/// How long ago, in seconds, a queued ref's clocks read; `None` leaves one
/// as its writers stamped it.
#[derive(Clone, Copy, Default)]
struct Backdate {
    requested_secs: Option<i64>,
    next_attempt_secs: Option<i64>,
    claimed_secs: Option<i64>,
}

/// Time passing: move `element`'s ref on `node_id` back by `backdate`, as if
/// it had been queued, become due or been claimed that long ago.
async fn backdate_queue_row(
    pool: &PgPool,
    node_id: NodeId,
    element: &str,
    backdate: Backdate,
) -> TestResult {
    let updated = sqlx::query(sql!(
        "UPDATE node_reconcile_queue
         SET requested_at = COALESCE(
                 NOW() - make_interval(secs => $3::BIGINT), requested_at),
             next_attempt_at = COALESCE(
                 NOW() - make_interval(secs => $4::BIGINT), next_attempt_at),
             claimed_at = COALESCE(
                 NOW() - make_interval(secs => $5::BIGINT), claimed_at)
         WHERE node_id = $1 AND element = $2"
    ))
    .bind(node_id)
    .bind(element)
    .bind(backdate.requested_secs)
    .bind(backdate.next_attempt_secs)
    .bind(backdate.claimed_secs)
    .execute(pool)
    .await?
    .rows_affected();
    if updated != 1 {
        return Err(format!("no queued ref {element} to backdate").into());
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn node_queue_metrics_cover_depth_and_stale_claim_counts() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id).await?;
    // Claims first: a claim takes the oldest claimable ref.
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "claimed",
        QueuedRef::Claimed,
    )
    .await?;
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_TEMPLATE_INVENTORY,
        "backoff",
        QueuedRef::Backoff {
            failures: 1,
            delay_secs: 60,
        },
    )
    .await?;
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_NODE_STATUS,
        "dead",
        QueuedRef::Dead,
    )
    .await?;
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_NETWORK_POLICY,
        "stale",
        QueuedRef::Stale,
    )
    .await?;
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_NETWORK_POLICY,
        "ready",
        QueuedRef::Ready,
    )
    .await?;

    let depth = pplx_space_cluster_trigger_queue::reconcile_queue_depth(&db.pool)
        .await?
        .into_iter()
        .map(|row| ((row.facet, row.state), row.count))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        depth.get(&(FACET_NETWORK_POLICY.to_string(), "ready".to_string())),
        Some(&1)
    );
    assert_eq!(
        depth.get(&(FACET_NETWORK_POLICY.to_string(), "claimed".to_string())),
        Some(&1)
    );
    assert_eq!(
        depth.get(&(
            FACET_SANDBOX_DESIRED_STATE.to_string(),
            "claimed".to_string()
        )),
        Some(&1)
    );
    assert_eq!(
        depth.get(&(FACET_TEMPLATE_INVENTORY.to_string(), "backoff".to_string())),
        Some(&1)
    );
    assert_eq!(
        depth.get(&(FACET_NODE_STATUS.to_string(), "dead".to_string())),
        Some(&1)
    );

    let stale_claims = pplx_space_cluster_trigger_queue::reconcile_queue_stale_claims(&db.pool)
        .await?
        .into_iter()
        .map(|row| (row.facet, row.count))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(stale_claims.len(), 1);
    assert_eq!(stale_claims.get(FACET_NETWORK_POLICY), Some(&1));

    let queue_db = Db::from(db.pool.clone());
    emit_node_queue_depth(&queue_db).await;
    emit_node_queue_stale_claims(&queue_db).await;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn node_queue_lag_only_includes_ready_nodes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let ready_node_id = NodeId::new();
    let inactive_node_id = NodeId::new();
    insert_node(&db.pool, ready_node_id).await?;
    insert_node(&db.pool, inactive_node_id).await?;
    // Kubernetes node sync, the node's lifecycle owner, moves a Node that
    // is not Ready back to `registered`.
    let name = format!("worker-{inactive_node_id}");
    let mut conn = db.pool.acquire().await?;
    register_k8s_node(
        &mut *conn,
        K8sNodeRegistration {
            node_id: inactive_node_id,
            name: &name,
            uid: &format!("{name}-uid"),
            role: NodeRole::Worker,
            address: None,
            state: "registered",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    drop(conn);
    // An operator took a Direct worker offline: the admin node update writes
    // the requested state through the registry.
    let offline_node_id = NodeId::new();
    register_node(
        &db.pool,
        offline_node_id,
        &RegistryNodeWrite {
            address: Some("127.0.0.2"),
            role: NodeRole::Worker,
            managed_by: SubstrateKind::Space,
            state: Some("ready"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    update_registered_node(
        &db.pool,
        offline_node_id,
        SubstrateKind::Space,
        &RegistryNodeUpdate {
            address: None,
            role: None,
            state: Some("offline"),
            stamp_heartbeat: false,
        },
    )
    .await?
    .ok_or("the Direct worker is registered")?;
    insert_queue_row(
        &db.pool,
        ready_node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "ready",
        QueuedRef::Ready,
    )
    .await?;
    insert_queue_row(
        &db.pool,
        inactive_node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "inactive",
        QueuedRef::Ready,
    )
    .await?;
    insert_queue_row(
        &db.pool,
        offline_node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "offline",
        QueuedRef::Ready,
    )
    .await?;
    for (node_id, element) in [(inactive_node_id, "inactive"), (offline_node_id, "offline")] {
        backdate_queue_row(
            &db.pool,
            node_id,
            element,
            Backdate {
                requested_secs: Some(6 * 3600),
                ..Backdate::default()
            },
        )
        .await?;
    }

    let claim_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Claim).await?;
    assert!(
        claim_lag < 60.0,
        "a registered or offline node's ref inflated actionable lag to {claim_lag}s"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn retrying_ref_does_not_inflate_claim_stage_lag() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id).await?;
    // A ref that has failed 12 applies and is cycling through backoff keeps
    // its original `requested_at`, so its age reflects the retry schedule
    // (~40 minutes to the attempts cap), not claim latency.
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "retrying",
        QueuedRef::Backoff {
            failures: 12,
            delay_secs: 60,
        },
    )
    .await?;
    backdate_queue_row(
        &db.pool,
        node_id,
        "retrying",
        Backdate {
            requested_secs: Some(40 * 60),
            ..Backdate::default()
        },
    )
    .await?;
    // A freshly enqueued ref on the same facet: this is the one whose age
    // answers "is cluster intent reaching nodes?".
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "fresh",
        QueuedRef::Ready,
    )
    .await?;

    let claim_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Claim).await?;
    let retry_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Retry).await?;
    assert!(
        claim_lag < 60.0,
        "retrying ref inflated claim-stage lag to {claim_lag}s"
    );
    assert!(
        retry_lag > 2_000.0,
        "retry-stage lag lost the backoff-aged ref: {retry_lag}s"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn retry_ref_past_its_backoff_window_surfaces_as_claim_lag() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id).await?;
    // A ref that failed one apply and whose backoff expired 20 minutes ago
    // with nobody claiming it: the node's node-ctl has stopped claiming.
    // `attempts` cannot fall back to 0 without a completion that is never
    // coming, so keying the claim clock off `attempts` would hide this
    // stall forever while the dead-letter counter also stayed quiet.
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "stalled-retry",
        QueuedRef::Backoff {
            failures: 1,
            delay_secs: 60,
        },
    )
    .await?;
    backdate_queue_row(
        &db.pool,
        node_id,
        "stalled-retry",
        Backdate {
            requested_secs: Some(25 * 60),
            next_attempt_secs: Some(20 * 60),
            ..Backdate::default()
        },
    )
    .await?;

    let claim_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Claim).await?;
    assert!(
        (1_100.0..1_300.0).contains(&claim_lag),
        "claim lag must be the ~1200s wait since the backoff window opened, got {claim_lag}s"
    );
    // The same row still reports its full lifetime on the retry clock.
    let retry_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Retry).await?;
    assert!(
        retry_lag > 1_400.0,
        "retry lag must be the ref's total lifetime, got {retry_lag}s"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn ref_inside_its_backoff_window_is_not_claim_lag() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id).await?;
    // Still inside its backoff window: nothing is supposed to claim it yet,
    // so it must not read as a claim stall.
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "backing-off",
        QueuedRef::Backoff {
            failures: 9,
            delay_secs: 4 * 60,
        },
    )
    .await?;
    backdate_queue_row(
        &db.pool,
        node_id,
        "backing-off",
        Backdate {
            requested_secs: Some(30 * 60),
            ..Backdate::default()
        },
    )
    .await?;

    let claim_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Claim).await?;
    assert!(
        claim_lag <= 0.0,
        "a ref inside its backoff window inflated claim lag to {claim_lag}s"
    );
    let retry_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Retry).await?;
    assert!(
        retry_lag > 1_700.0,
        "retry lag lost the backing-off ref: {retry_lag}s"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn re_enqueueing_an_unclaimed_ref_does_not_restart_claim_lag() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id).await?;
    // The revival upsert re-stamps `next_attempt_at = NOW()` on an unclaimed
    // never-failed row while preserving `requested_at`. A claim clock keyed
    // off `next_attempt_at` would reset here on every republish, letting a
    // frequently-updated element mask a node that has stopped claiming.
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "republished",
        QueuedRef::Ready,
    )
    .await?;
    backdate_queue_row(
        &db.pool,
        node_id,
        "republished",
        Backdate {
            requested_secs: Some(10 * 60),
            next_attempt_secs: Some(10 * 60),
            ..Backdate::default()
        },
    )
    .await?;
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "republished",
        QueuedRef::Ready,
    )
    .await?;

    let claim_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Claim).await?;
    assert!(
        claim_lag > 500.0,
        "re-enqueue restarted the claim clock: {claim_lag}s, expected ~600s"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn actively_claimed_ref_is_not_claim_lag() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id).await?;
    // A node holds a fresh claim and is applying. `ClaimNodeReconcileRefs`
    // would not hand this row out, so a long-but-healthy apply must not read
    // as a queue stall; `reconcile.queue.stale_claims` owns the stuck-claim
    // case.
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "in-flight",
        QueuedRef::Claimed,
    )
    .await?;
    backdate_queue_row(
        &db.pool,
        node_id,
        "in-flight",
        Backdate {
            requested_secs: Some(30 * 60),
            next_attempt_secs: Some(30 * 60),
            ..Backdate::default()
        },
    )
    .await?;

    let claim_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Claim).await?;
    assert!(
        claim_lag <= 0.0,
        "an actively claimed ref inflated claim lag to {claim_lag}s"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stale_claim_counts_as_claim_lag_from_when_it_went_stale() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    insert_node(&db.pool, node_id).await?;
    // Claimed 10 minutes ago and never completed: the claim went stale
    // `NODE_RECONCILE_CLAIM_STALE_SECS` after it was taken, and the claim RPC
    // has been offering the row again ever since. The clock runs from
    // staleness, not from the original request.
    insert_queue_row(
        &db.pool,
        node_id,
        FACET_SANDBOX_DESIRED_STATE,
        "stale-claim",
        QueuedRef::Claimed,
    )
    .await?;
    backdate_queue_row(
        &db.pool,
        node_id,
        "stale-claim",
        Backdate {
            requested_secs: Some(60 * 60),
            claimed_secs: Some(10 * 60),
            ..Backdate::default()
        },
    )
    .await?;

    let claim_lag = lag_for(&db.pool, FACET_SANDBOX_DESIRED_STATE, QueueLagStage::Claim).await?;
    let expected = 600.0 - NODE_RECONCILE_CLAIM_STALE_SECS as f64;
    assert!(
        (claim_lag - expected).abs() < 60.0,
        "stale claim should age from staleness (~{expected}s), got {claim_lag}s"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn every_facet_emits_both_stages_when_queue_is_empty() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    for facet in RECONCILE_FACETS {
        for stage in [QueueLagStage::Claim, QueueLagStage::Retry] {
            // `lag_for` panics unless the facet emitted a row at all, so
            // this covers both halves of the zero-fill contract: the series
            // exists, and it carries no lag.
            let lag = lag_for(&db.pool, facet.as_str(), stage).await?;
            assert!(
                lag <= 0.0,
                "facet {facet} stage {stage} must emit zero with an empty queue, got {lag}s"
            );
        }
    }
    Ok(())
}

async fn lag_for(pool: &PgPool, facet: &str, stage: QueueLagStage) -> TestResult<f64> {
    let lag = pplx_space_cluster_trigger_queue::reconcile_queue_lag(pool)
        .await?
        .into_iter()
        .find(|row| row.facet == facet)
        .unwrap_or_else(|| panic!("known facet {facet} must emit a lag value"));
    Ok(match stage {
        QueueLagStage::Claim => lag.claim_lag_seconds,
        QueueLagStage::Retry => lag.retry_lag_seconds,
    })
}
