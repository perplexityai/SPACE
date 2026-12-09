//! Skipping offline targets, against real Postgres, through leasing,
//! completion, abort and a re-roll.

use std::num::NonZeroU32;

use pplx_space_accounts::UserId;
use pplx_space_firewall_rules_model::Enrollment;

use super::*;
use crate::skip::SKIPPED_OFFLINE;

/// Issue `target`, the outcome tests' way.
async fn issued_stamp(pool: &PgPool, target: &LeasedTarget) -> TestResult {
    issued(pool, target).await?;
    Ok(())
}

/// Ten minutes past going stale, as the controller's default.
const AFTER: Duration = Duration::from_secs(600);

fn policy(max_percent: u8) -> OfflineSkipPolicy {
    OfflineSkipPolicy {
        after: AFTER,
        max_percent,
    }
}

async fn skip(pool: &PgPool, rollout: RolloutId, max_percent: u8) -> TestResult<OfflineSkips> {
    let mut conn = pool.acquire().await?;
    Ok(skip_offline_targets(&mut conn, rollout, policy(max_percent)).await?)
}

/// Take `node` offline, its status gone stale `secs_ago` seconds ago.
async fn offline(pool: &PgPool, node: NodeId, secs_ago: f64) -> TestResult {
    set_status(pool, node, false, -secs_ago).await
}

async fn online(pool: &PgPool, node: NodeId) -> TestResult {
    set_status(pool, node, true, 60.0).await
}

/// `node`'s skip reason, whether it has a skip time and an offline-since, and
/// its last error.
async fn mark(
    pool: &PgPool,
    rollout: RolloutId,
    node: NodeId,
) -> TestResult<(Option<String>, bool, bool, Option<String>)> {
    Ok(sqlx::query_as(sql!(
        "SELECT skip_reason, skipped_at IS NOT NULL, offline_since IS NOT NULL, last_error
         FROM firewall_rules_rollout_items
         WHERE rollout_id = $1 AND node_id = $2"
    ))
    .bind(rollout)
    .bind(node)
    .fetch_one(pool)
    .await?)
}

fn offline_mark() -> (Option<String>, bool, bool, Option<String>) {
    (
        Some("node_offline".to_owned()),
        true,
        true,
        Some(SKIPPED_OFFLINE.to_owned()),
    )
}

fn unmarked() -> (Option<String>, bool, bool, Option<String>) {
    (None, false, false, None)
}

async fn items(pool: &PgPool, rollout: RolloutId) -> TestResult<Vec<RolloutItem>> {
    Ok(list_rollout_items(
        pool,
        rollout,
        None,
        None,
        NonZeroU32::new(100).ok_or("zero")?,
    )
    .await?
    .ok_or("no rollout")?
    .items)
}

/// Catches a skip in canary or paused; a node offline for less than the
/// cutoff skipped; a budget that isn't a percentage of the targets, counts
/// only this tick's skips, or picks other than the longest offline first;
/// a mark without its time, offline-since or error; and a skipped target
/// leased again once its node returns.
#[tokio::test(flavor = "current_thread")]
async fn offline_targets_are_skipped_longest_first_within_the_budget() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let rollout = rollout(&db.pool, "canary").await?;
    let nodes = online_nodes(&db.pool, 20).await?;
    save_targets(&db.pool, rollout, &nodes).await?;
    // Past the cutoff: nodes[1] longest, then nodes[3], then nodes[2].
    offline(&db.pool, nodes[1], 900.0).await?;
    offline(&db.pool, nodes[2], 700.0).await?;
    offline(&db.pool, nodes[3], 800.0).await?;
    // Short of it.
    offline(&db.pool, nodes[4], 500.0).await?;

    for phase in ["canary", "paused"] {
        set_phase(&db.pool, rollout, phase).await?;
        assert_eq!(
            skip(&db.pool, rollout, 10).await?,
            OfflineSkips::default(),
            "{phase}"
        );
    }
    set_phase(&db.pool, rollout, "rolling").await?;
    // 10% of 20.
    assert_eq!(
        skip(&db.pool, rollout, 10).await?,
        OfflineSkips {
            skipped: vec![nodes[1], nodes[3]],
            held_by_budget: 1,
            held_by_outage: 0,
        }
    );
    // The budget is the rollout's, not the tick's.
    assert_eq!(
        skip(&db.pool, rollout, 10).await?,
        OfflineSkips {
            skipped: vec![],
            held_by_budget: 1,
            held_by_outage: 0,
        }
    );
    for node in [nodes[1], nodes[3]] {
        assert_eq!(mark(&db.pool, rollout, node).await?, offline_mark());
    }
    for node in [nodes[2], nodes[4], nodes[0]] {
        assert_eq!(mark(&db.pool, rollout, node).await?, unmarked());
    }
    let status = read_rollout(&db.pool, rollout).await?.ok_or("no rollout")?;
    assert_eq!(status.items.skipped.node_offline, 2);
    assert_eq!(status.skipped(), 0, "counted as completion's before it ran");

    // Back online, they stay skipped: only the 16 other online targets are
    // leased.
    online(&db.pool, nodes[1]).await?;
    online(&db.pool, nodes[3]).await?;
    let leased = nodes_of(&lease(&db.pool, rollout, 20).await?);
    assert!(
        !leased.contains(&nodes[1]) && !leased.contains(&nodes[3]),
        "{leased:?}"
    );
    assert_eq!(leased.len(), 16);
    Ok(())
}

/// Catches skips while most of the targets look offline, as a control-plane
/// or status outage makes them, which would let completion adopt a revision
/// few proved; and a budget that rounds down to none on a small rollout.
#[tokio::test(flavor = "current_thread")]
async fn an_apparent_outage_holds_every_skip() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let rollout = rollout(&db.pool, "rolling").await?;
    let nodes = online_nodes(&db.pool, 4).await?;
    save_targets(&db.pool, rollout, &nodes).await?;
    for node in &nodes[1..] {
        offline(&db.pool, *node, 900.0).await?;
    }
    assert_eq!(
        skip(&db.pool, rollout, 100).await?,
        OfflineSkips {
            skipped: vec![],
            held_by_budget: 0,
            held_by_outage: 3,
        }
    );
    for node in &nodes {
        assert_eq!(mark(&db.pool, rollout, *node).await?, unmarked());
    }
    // Half online passes; 10% of 4 is still one.
    online(&db.pool, nodes[1]).await?;
    let skipped = skip(&db.pool, rollout, 10).await?;
    assert_eq!(skipped.skipped.len(), 1, "{skipped:?}");
    assert_eq!(skipped.held_by_budget, 1);
    Ok(())
}

/// Catches two controllers' skips that don't serialize on the header, each
/// spending the whole budget.
#[tokio::test(flavor = "current_thread")]
async fn racing_skips_share_one_budget() -> TestResult {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(());
    };
    let rollout = rollout(&db.pool, "rolling").await?;
    let nodes = online_nodes(&db.pool, 10).await?;
    save_targets(&db.pool, rollout, &nodes).await?;
    for node in &nodes[..3] {
        offline(&db.pool, *node, 900.0).await?;
    }
    let holder = hold_header(&Db::from(db.pool.clone()), rollout).await?;
    let skips: Vec<_> = (0..2)
        .map(|_| {
            let pool = db.pool.clone();
            tokio::spawn(async move {
                let mut conn = pool.acquire().await?;
                skip_offline_targets(&mut conn, rollout, policy(10)).await
            })
        })
        .collect();
    wait_for_lock_waiters(&db.pool, 2).await?;
    holder.commit().await?;
    let mut skipped = Vec::new();
    for skip in skips {
        skipped.extend(skip.await??.skipped);
    }
    assert_eq!(skipped, vec![nodes[0]]);
    Ok(())
}

/// Catches a skipped target that holds completion; a completion that doesn't
/// count it by reason, leaves its issued node unwoken once it's back, or
/// counts a mark left on a done item (as an image that predates marks can
/// finish one); a status or listing that shows that mark; and a re-roll
/// that leaves the skipped node out, carries its skip over, or can't issue it
/// a new generation and prove it done.
#[tokio::test(flavor = "current_thread")]
async fn completion_counts_offline_skips_and_a_re_roll_proves_the_returned_node() -> TestResult {
    use Fate::{Done, Issued, Unissued};
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let previous = adopt(&db.pool, 1, "[]").await?;
    let (rollout, leased) =
        rollout_with(&db.pool, "rolling", &[Done, Done, Done, Issued, Unissued]).await?;
    let nodes = nodes_of(&leased);
    let (issued, unissued) = (nodes[3], nodes[4]);
    offline(&db.pool, issued, 900.0).await?;
    offline(&db.pool, unissued, 800.0).await?;
    assert!(!all_targets_done(&db.pool, rollout).await?);
    assert_eq!(
        skip(&db.pool, rollout, 100).await?.skipped,
        vec![issued, unissued]
    );
    assert!(all_targets_done(&db.pool, rollout).await?);
    // A mark on a done item, as an older image could leave it.
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items
         SET skip_reason = 'node_offline', skipped_at = now(), offline_since = now()
         WHERE rollout_id = $1 AND node_id = $2"
    ))
    .bind(rollout)
    .bind(nodes[0])
    .execute(&db.pool)
    .await?;

    // The issued one returns before completion, its trigger held since its
    // issuance, so nothing asked it to fetch.
    online(&db.pool, issued).await?;
    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers
         SET attempts = 1, reasons = '{}', next_attempt_at = now() + interval '1 hour'
         WHERE node_id = $1"
    ))
    .bind(issued)
    .execute(&db.pool)
    .await?;
    let assigned = moved(&db.pool, issued).await?;
    let revision = RevisionId(revision_of(&db.pool, rollout).await?);
    assert_eq!(
        completion(&db.pool, rollout).await?,
        Completion::Completed {
            revision,
            previous: AdoptedRevision::Revision(previous),
            skipped: SkipCounts {
                node_offline: 2,
                ..SkipCounts::default()
            },
        }
    );
    assert_eq!(moved(&db.pool, issued).await?.0, assigned.0);
    let revived = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT attempts = 0 AND next_attempt_at <= now()
                AND 'firewall_rules_changed' = ANY(reasons::text[])
         FROM node_reconcile_triggers WHERE node_id = $1"
    ))
    .bind(issued)
    .fetch_one(&db.pool)
    .await?;
    assert!(revived);
    for node in [issued, unissued] {
        assert_eq!(mark(&db.pool, rollout, node).await?, offline_mark());
    }

    let status = read_rollout(&db.pool, rollout).await?.ok_or("no rollout")?;
    assert_eq!((status.skipped(), status.unrecorded_skips()), (2, 0));
    assert_eq!(status.items.skipped.node_offline, 2);
    assert_eq!(
        latest_completed_rollout(&db.pool)
            .await?
            .map(|latest| latest.id),
        Some(rollout)
    );
    let listed = items(&db.pool, rollout).await?;
    let skips: Vec<_> = listed
        .iter()
        .map(|item| item.skip.map(|skip| skip.reason))
        .collect();
    assert_eq!(
        skips,
        [
            None,
            None,
            None,
            Some(SkipReason::NodeOffline),
            Some(SkipReason::NodeOffline)
        ]
    );
    assert!(listed.iter().all(|item| item.blocker.is_none()));

    // The re-roll targets every live worker again, the skipped ones
    // included, with no skip, and leases the one that's back.
    let rerolled = start_rollback(
        &Db::from(db.pool.clone()),
        &StartRollback {
            actor: UserId::from_uuid(SEED_USER_ID),
            reason: "prove the skipped nodes".to_owned(),
            target: Some(revision),
            expected_adopted: AdoptedRevision::Revision(revision),
        },
        Enrollment::EveryWorker,
    )
    .await?;
    let targets: Vec<_> = items(&db.pool, rerolled.rollout_id)
        .await?
        .into_iter()
        .map(|item| (item.node_id, item.skip))
        .collect();
    assert_eq!(
        targets,
        nodes.iter().map(|node| (*node, None)).collect::<Vec<_>>()
    );
    set_phase(&db.pool, rerolled.rollout_id, "rolling").await?;
    let leased = lease(&db.pool, rerolled.rollout_id, 10).await?;
    let target = leased
        .iter()
        .find(|target| target.node_id == issued)
        .ok_or("the returned node wasn't leased")?;
    let (Some((before, _)), _) = moved(&db.pool, issued).await? else {
        panic!("the returned node has no assignment");
    };
    issued_stamp(&db.pool, target).await?;
    let (Some((after, revision_now)), _) = moved(&db.pool, issued).await? else {
        panic!("the returned node lost its assignment");
    };
    assert!(after > before, "{before} -> {after}");
    assert_eq!(revision_now, revision.0);
    make_checks_due(&db.pool, rerolled.rollout_id).await?;
    let question = opened(&db.pool, target).await?;
    answer(
        &db.pool,
        rerolled.rollout_id,
        issued,
        question,
        Census::Complete,
        &PROOF,
    )
    .await?;
    let done = checked(&db.pool, target).await?;
    assert!(matches!(done, Check::Done { .. }), "{done:?}");
    Ok(())
}

/// Catches a skipped issued target that still holds its slot, so the rollout
/// stalls as it did before skipping; and an abort that leaves its node on the
/// aborted revision: the skip leaves its issued assignment as it is, so abort
/// must still move it back.
#[tokio::test(flavor = "current_thread")]
async fn abort_moves_a_skipped_issued_target_back() -> TestResult {
    use Fate::{Done, Issued};
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let previous = adopt(&db.pool, 1, "[]").await?;
    let (rollout, leased) =
        rollout_with(&db.pool, "rolling", &[Done, Done, Issued, Fate::Unissued]).await?;
    let (issued, unissued) = (leased[2].node_id, leased[3].node_id);
    offline(&db.pool, issued, 900.0).await?;
    assert!(
        lease(&db.pool, rollout, 1).await?.is_empty(),
        "the slot was free"
    );
    assert_eq!(skip(&db.pool, rollout, 100).await?.skipped, vec![issued]);
    assert_eq!(
        nodes_of(&lease(&db.pool, rollout, 1).await?),
        vec![unissued]
    );
    let (Some((generation, _)), _) = moved(&db.pool, issued).await? else {
        panic!("the issued target has no assignment");
    };
    let generation_now = read_rollout(&db.pool, rollout)
        .await?
        .ok_or("no rollout")?
        .generation;
    abort_rollout(
        &Db::from(db.pool.clone()),
        rollout,
        &PhaseChange {
            actor: None,
            expected_generation: generation_now,
        },
        &mut Queue::Wake,
    )
    .await?;
    assert_eq!(
        moved(&db.pool, issued).await?.0,
        Some((generation + 1, previous.0))
    );
    Ok(())
}
